use std::{
    any::TypeId,
    collections::{BTreeSet, HashSet},
    marker::PhantomData,
    panic::{AssertUnwindSafe, RefUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use serde::{Deserialize, Serialize};

use crate::{
    BindError, EncodedParams, EncodedRow, ExecutionError, Params, Pipeline, PrepareError,
    ReadOperation, Schema, StoredColumn, StreamError, WriteOperation,
    database::Data,
    operation::sealed::Operation,
    persistent::Layout,
    schema::{Invariant, logical_name},
    stream::{Cursor, ScanWork},
    transaction::IdentitySlot,
};

use super::{Encoding, LogicalSchema};

/// Failure to register or execute a custom migration transform.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TransformError {
    /// A name, schema, or pipeline cannot be bound to a migration contract.
    #[error("invalid transform declaration")]
    InvalidDeclaration,
    /// Typed encoding or validation of an operation failed.
    #[error("invalid transform pipeline: {0}")]
    Pipeline(String),
    /// An input or output belongs to a different registration.
    #[error("the transform capability belongs to a different registration")]
    WrongRegistration,
    /// A transform tried to reopen the same registered input cursor.
    #[error("each registered input may be opened once per invocation")]
    InputAlreadyOpened,
    /// A supplied parameter did not match the registered scalar shape.
    #[error("transform parameters do not match their registered fields")]
    ParameterShape,
    /// A declared query failed before it completed.
    #[error(transparent)]
    Read(#[from] StreamError),
    /// A declared write or its constraints rejected the output.
    #[error(transparent)]
    Write(#[from] ExecutionError),
    /// The transform exceeded its declared row limit for writes.
    #[error("the transform exceeded its output row limit ({0})")]
    OutputBudget(usize),
    /// The application rejected an input or could not compute an output.
    #[error("transform rejected an input: {0}")]
    Rejected(String),
    /// A recoverable panic ended the callback.
    #[error("transform panicked")]
    Panicked,
    /// The caller canceled before publication.
    #[error("transform canceled")]
    Canceled,
}

impl From<PrepareError> for TransformError {
    fn from(error: PrepareError) -> Self {
        Self::Pipeline(error.to_string())
    }
}

impl From<BindError> for TransformError {
    fn from(error: BindError) -> Self {
        Self::Pipeline(error.to_string())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct TransformSpec {
    pub(super) name: String,
    pub(super) version: u64,
    digest: [u8; 32],
    pub(super) reads: BTreeSet<String>,
    pub(super) writes: BTreeSet<String>,
}

impl TransformSpec {
    pub(super) fn encode(&self, out: &mut Encoding) {
        out.string(&self.name);
        out.u64(self.version);
        out.raw(&self.digest);
        for tables in [&self.reads, &self.writes] {
            out.u64(tables.len() as u64);
            for table in tables {
                out.string(table);
            }
        }
    }
}

/// Limits on the engine's scan work per registered input and rows per callback.
///
/// The scan bound counts rows examined and join candidate pairs. The output
/// bound counts input rows supplied to insert batches and the work of
/// invoking ordinary single-input operations. Scalar payload bytes and
/// application-owned memory or external effects are independent of these
/// limits. A query that sorts or groups can buffer work within its scan bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransformLimits {
    scan_work: usize,
    output_rows: usize,
}

impl TransformLimits {
    /// Specify the maximum scan work per input and output budget per invocation.
    pub const fn new(scan_work: usize, output_rows: usize) -> Self {
        Self {
            scan_work,
            output_rows,
        }
    }
}

/// Registers the typed queries and writes a custom transform may use.
///
/// An input sees the private contents at the start of the callback, including
/// changes by earlier transforms. Declare complete ordering in the query
/// if the transform depends on input order. Output writes run in the order
/// the callback supplies their inputs and are validated within the staged
/// database. No live database handle is passed to the callback.
pub struct TransformBuilder<S> {
    id: Arc<()>,
    name: String,
    version: u64,
    limits: TransformLimits,
    layout: Layout,
    reads: BTreeSet<String>,
    writes: BTreeSet<String>,
    inputs: Vec<[u8; 32]>,
    outputs: Vec<[u8; 32]>,
    schema: Invariant<S>,
}

impl<S: Schema> TransformBuilder<S> {
    /// Start a transform registration for the Rust schema at its execution point.
    ///
    /// Keep the name and contract version in application sources. A change in
    /// behavior needs a new migration with a new registration. The engine
    /// checks the declared pipelines, types and dependencies. The application
    /// maintains callback semantics and external effects across releases.
    pub fn new(
        name: impl Into<String>,
        version: u64,
        limits: TransformLimits,
    ) -> Result<Self, TransformError> {
        let name = name.into();
        if name.is_empty() {
            return Err(TransformError::InvalidDeclaration);
        }
        let layout = Layout::unbound::<S>(&S::__constraints(), true)
            .map_err(|error| TransformError::Pipeline(error.to_string()))?;
        Ok(Self {
            id: Arc::new(()),
            name,
            version,
            limits,
            layout,
            reads: BTreeSet::new(),
            writes: BTreeSet::new(),
            inputs: Vec::new(),
            outputs: Vec::new(),
            schema: PhantomData,
        })
    }

    /// Register a typed input query with its bound parameters.
    ///
    /// The callback may open its cursor once. Reads acquire no row locks in
    /// the private migration. Queries using `for_update` fail registration.
    pub fn input<P: Params, O: ReadOperation>(
        &mut self,
        pipeline: &Pipeline<S, P, O>,
        params: P,
    ) -> Result<TransformInput<O::Row>, TransformError> {
        let operation = pipeline.operation.clone();
        let (mut digest, fields, tables) =
            describe::<P, O>(&self.layout, &*operation, b"vitreon.migration.input.v1")?;
        let bound = params.__encode_params()?;
        let EncodedParams::Scalars(values) = &bound else {
            return Err(TransformError::ParameterShape);
        };
        verify_fields(values, &fields)?;
        for value in values {
            value.persistent_value().encode_history(&mut digest);
        }
        let index = self.inputs.len();
        self.inputs.push(digest.digest());
        self.reads.extend(tables);
        Ok(TransformInput {
            id: self.id.clone(),
            index,
            bound: Arc::new(bound),
            open: Box::new(move || operation.clone().cursor()),
        })
    }

    /// Register a typed mutation whose inputs the callback will supply.
    ///
    /// Use insert or upsert pipelines, or update and delete pipelines that
    /// constrain every column of a declared primary or unique key by
    /// equality with a parameter or literal. Generated identities are
    /// unavailable inside a migration transform.
    pub fn output<P: Params, O: WriteOperation>(
        &mut self,
        pipeline: &Pipeline<S, P, O>,
    ) -> Result<TransformOutput<P>, TransformError> {
        let operation = pipeline.operation.clone();
        let (digest, fields, tables) =
            describe::<P, O>(&self.layout, &*operation, b"vitreon.migration.output.v1")?;
        let dependencies = operation.tables();
        self.outputs.push(digest.digest());
        self.writes.extend(tables);
        Ok(TransformOutput {
            id: self.id.clone(),
            apply: Box::new(move |data, params, allowance| {
                let batch_length = params.__migration_batch_rows();
                let units = batch_length.unwrap_or(1).max(1);
                if units > allowance {
                    return Err(TransformError::OutputBudget(allowance));
                }
                let encoded = params.__encode_params()?;
                match &encoded {
                    EncodedParams::Scalars(values) => verify_fields(values, &fields)?,
                    EncodedParams::Batch(rows) => {
                        if batch_length != Some(rows.len()) {
                            return Err(TransformError::ParameterShape);
                        }
                        for row in rows {
                            verify_fields(row, &fields)?;
                        }
                    }
                }
                operation.execute(
                    data,
                    &encoded,
                    &mut IdentitySlot::Migration,
                    &mut HashSet::new(),
                )?;
                let mut validated = HashSet::new();
                for &table in &dependencies {
                    data.validate(table, &mut validated)?;
                }
                Ok(units)
            }),
        })
    }

    /// Attach an unwind-safe callback to the frozen input and output contract.
    ///
    /// Calls run serially on the migration worker. A recoverable panic or
    /// error discards the database changes in the entire request. A retry may
    /// call the application again. External effects are the application's
    /// responsibility.
    pub fn finish(
        self,
        callback: impl Fn(&mut TransformContext<'_>) -> Result<(), TransformError>
        + RefUnwindSafe
        + Send
        + Sync
        + 'static,
    ) -> Transform<S> {
        let mut contract = Encoding::new(b"vitreon.migration.transform.v1");
        for operations in [&self.inputs, &self.outputs] {
            contract.u64(operations.len() as u64);
            for digest in operations {
                contract.raw(digest);
            }
        }
        contract.u64(self.limits.scan_work as u64);
        contract.u64(self.limits.output_rows as u64);
        Transform {
            registration: Registration {
                spec: TransformSpec {
                    name: self.name,
                    version: self.version,
                    digest: contract.digest(),
                    reads: self.reads,
                    writes: self.writes,
                },
                id: self.id,
                limits: self.limits,
                callback: Arc::new(callback),
            },
            logical: LogicalSchema::from_layout(&self.layout),
            schema: PhantomData,
        }
    }
}

fn verify_fields(values: &EncodedRow, fields: &[StoredColumn]) -> Result<(), TransformError> {
    if values.len() == fields.len()
        && values
            .iter()
            .zip(fields)
            .all(|(value, field)| value.persistent_type() == field.scalar)
    {
        Ok(())
    } else {
        Err(TransformError::ParameterShape)
    }
}

fn describe<P: Params, O: Operation>(
    layout: &Layout,
    operation: &O,
    domain: &[u8],
) -> Result<(Encoding, Vec<StoredColumn>, BTreeSet<String>), TransformError> {
    if let Some(name) = P::__invalid_type() {
        return Err(PrepareError::InvalidParameterType(name).into());
    }
    operation.validate(TypeId::of::<P>())?;
    let tables = operation
        .tables()
        .into_iter()
        .map(|table| {
            layout
                .table(table)
                .map(|table| table.definition.name.clone())
                .ok_or(PrepareError::TableNotInSchema)
        })
        .collect::<Result<_, _>>()?;
    let fields = P::__migration_fields().ok_or(TransformError::InvalidDeclaration)?;
    let mut digest = Encoding::new(domain);
    digest.raw(
        &operation
            .migration_fingerprint(layout)
            .ok_or(TransformError::InvalidDeclaration)?,
    );
    digest.u64(fields.len() as u64);
    for field in &fields {
        digest.string(logical_name(field.name));
        field.scalar.encode_history(&mut digest);
    }
    Ok((digest, fields, tables))
}

/// A typed transform with a stable, verified registration contract.
pub struct Transform<S> {
    pub(super) registration: Registration,
    pub(super) logical: LogicalSchema,
    schema: Invariant<S>,
}

/// A callback's capability to open a registered typed input query.
pub struct TransformInput<R> {
    id: Arc<()>,
    index: usize,
    bound: Arc<EncodedParams>,
    open: Box<dyn Fn() -> Cursor<R> + Send + Sync>,
}

// Capabilities retain immutable engine arguments. A cursor's mutable state
// belongs to one invocation and is discarded if the callback unwinds.
impl<R> RefUnwindSafe for TransformInput<R> {}

/// A callback's capability to supply typed parameters to a registered write.
pub struct TransformOutput<P> {
    id: Arc<()>,
    apply: Box<Apply<P>>,
}

impl<P> RefUnwindSafe for TransformOutput<P> {}

type Apply<P> = dyn Fn(&mut Data, P, usize) -> Result<usize, TransformError> + Send + Sync;
type Callback =
    dyn Fn(&mut TransformContext<'_>) -> Result<(), TransformError> + RefUnwindSafe + Send + Sync;

#[derive(Clone)]
pub(crate) struct Registration {
    pub(super) spec: TransformSpec,
    id: Arc<()>,
    limits: TransformLimits,
    callback: Arc<Callback>,
}

impl Registration {
    pub(crate) fn name(&self) -> &str {
        &self.spec.name
    }

    pub(crate) fn run(
        &self,
        output: &mut Data,
        canceled: &Arc<AtomicBool>,
    ) -> Result<(), TransformError> {
        let input = output.clone();
        let control = Control {
            canceled,
            failure: Mutex::new(None),
        };
        let context = AssertUnwindSafe(TransformContext {
            id: &self.id,
            input: &input,
            output,
            limits: self.limits,
            written: 0,
            opened: HashSet::new(),
            control: &control,
        });
        // Only the private attempt is asserted unwind-safe. The callback must
        // independently satisfy RefUnwindSafe for its captured application state.
        let invoke = catch_unwind(|| invoke_callback(context, &*self.callback));
        match invoke {
            Ok(app) => {
                control.check()?;
                app
            }
            Err(payload) => {
                // A custom panic payload can itself panic on drop.
                if let Err(during_drop) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                    std::mem::forget(during_drop);
                }
                Err(TransformError::Panicked)
            }
        }
    }
}

fn invoke_callback(
    AssertUnwindSafe(mut context): AssertUnwindSafe<TransformContext<'_>>,
    callback: &Callback,
) -> Result<(), TransformError> {
    callback(&mut context)
}

struct Control<'a> {
    canceled: &'a Arc<AtomicBool>,
    failure: Mutex<Option<TransformError>>,
}

impl Control<'_> {
    fn check(&self) -> Result<(), TransformError> {
        if self.canceled.load(Ordering::Acquire) {
            return Err(TransformError::Canceled);
        }
        match &*self.failure.lock().unwrap() {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }

    fn track<T>(&self, result: Result<T, TransformError>) -> Result<T, TransformError> {
        if let Err(error) = &result {
            self.failure
                .lock()
                .unwrap()
                .get_or_insert_with(|| error.clone());
        }
        result
    }
}

/// Read the declared inputs and supply typed writes to the current draft.
pub struct TransformContext<'a> {
    id: &'a Arc<()>,
    input: &'a Data,
    output: &'a mut Data,
    limits: TransformLimits,
    written: usize,
    opened: HashSet<usize>,
    control: &'a Control<'a>,
}

impl<'a> TransformContext<'a> {
    /// Check whether the caller requested cancellation.
    pub fn is_canceled(&self) -> bool {
        self.control.canceled.load(Ordering::Acquire)
    }

    /// Open a registered query against the start-of-transform snapshot.
    pub fn rows<R>(
        &mut self,
        input: &TransformInput<R>,
    ) -> Result<TransformRows<'a, R>, TransformError> {
        self.control.check()?;
        if !Arc::ptr_eq(self.id, &input.id) {
            return self.control.track(Err(TransformError::WrongRegistration));
        }
        if !self.opened.insert(input.index) {
            return self.control.track(Err(TransformError::InputAlreadyOpened));
        }
        Ok(TransformRows {
            data: self.input,
            params: input.bound.clone(),
            cursor: (input.open)(),
            work: ScanWork::migration(self.limits.scan_work, self.control.canceled.clone()),
            control: self.control,
            ended: false,
        })
    }

    /// Supply parameters for one declared mutation and check its result.
    ///
    /// An output failure aborts the request even if the callback continues.
    pub fn write<P: Params>(
        &mut self,
        output: &TransformOutput<P>,
        params: P,
    ) -> Result<(), TransformError> {
        self.control.check()?;
        if !Arc::ptr_eq(self.id, &output.id) {
            return self.control.track(Err(TransformError::WrongRegistration));
        }
        let allowance = self.limits.output_rows - self.written;
        let checked = (output.apply)(self.output, params, allowance).map_err(|error| {
            if matches!(error, TransformError::OutputBudget(_)) {
                TransformError::OutputBudget(self.limits.output_rows)
            } else {
                error
            }
        });
        self.written += self.control.track(checked)?;
        Ok(())
    }
}

/// A bounded, typed cursor over a custom transform input.
pub struct TransformRows<'a, R> {
    data: &'a Data,
    params: Arc<EncodedParams>,
    cursor: Cursor<R>,
    work: ScanWork,
    control: &'a Control<'a>,
    ended: bool,
}

impl<R> TransformRows<'_, R> {
    /// Read one result or observe normal end. Input errors abort the request.
    pub fn try_next(&mut self) -> Result<Option<R>, TransformError> {
        self.control.check()?;
        if self.ended {
            return Ok(None);
        }
        let row = self
            .control
            .track((self.cursor)(self.data, &self.params, &mut self.work).map_err(Into::into))?;
        self.ended = row.is_none();
        Ok(row)
    }
}
