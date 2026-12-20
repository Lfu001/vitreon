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
    BatchInsert, BindError, EncodedParams, EncodedRow, ExecutionError, Insert, Params, Pipeline,
    PointMutation, PrepareError, ReadOnly, ReadOperation, Schema, StoredColumn, StreamError, Table,
    WriteOperation,
    database::Data,
    operation::sealed::Operation,
    persistent::Layout,
    record::{ParameterInput, Record, ScalarInput},
    schema::{Invariant, logical_name},
    stream::{Cursor, ScanWork},
    transaction::IdentitySlot,
};

use super::{Encoding, LogicalSchema};

mod handles;
use handles::Invocation;
pub use handles::{
    RegisteredTransformInput, RegisteredTransformOutput, TransformHandles, TransformInput,
    TransformOutput,
};

mod supported {
    use super::*;

    pub trait AllowedWrite {}
    impl<T: Table, P: Params> AllowedWrite for Insert<T, P> {}
    impl<T: Table> AllowedWrite for BatchInsert<T> {}
    impl<O: WriteOperation<Output = u64>> AllowedWrite for PointMutation<O> {}
}

/// A mutation supported by a migration transform. Insert and upsert operations
/// use their typed mappings. Updates and deletions require a declared unique key.
pub trait TransformWrite: WriteOperation + supported::AllowedWrite {}
impl<O: WriteOperation + supported::AllowedWrite> TransformWrite for O {}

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
    /// A declared input or output belongs to a different registration.
    #[error("the transform capability belongs to a different registration")]
    WrongRegistration,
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
        let layout = Layout::unbound::<S>(&crate::membership::constraints::<S>(), true)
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
    /// the private migration. The input layout must contain scalar fields.
    ///
    /// ```compile_fail,E0271
    /// use vitreon::{Schema, Table, TransformBuilder, TransformLimits, pipeline};
    ///
    /// #[derive(Table)]
    /// struct Item { id: i64 }
    /// #[derive(Schema)]
    /// struct Shop { items: Item }
    ///
    /// let mut builder = TransformBuilder::<Shop>::new("load", 1, TransformLimits::new(10, 10)).unwrap();
    /// let query = pipeline! { schema: Shop, operation: Item::select(Item::id).for_update() };
    /// let invalid = builder.input(&query, ());
    /// ```
    ///
    /// ```compile_fail,E0271
    /// use vitreon::{Batch, Schema, Table, TransformBuilder, TransformLimits, pipeline};
    ///
    /// #[derive(Table)]
    /// struct Item { id: i64 }
    /// #[derive(Schema)]
    /// struct Shop { items: Item }
    ///
    /// let mut builder = TransformBuilder::<Shop>::new("load", 1, TransformLimits::new(10, 10)).unwrap();
    /// let query = pipeline! {
    ///     schema: Shop,
    ///     params: Batch<Item> as _batch,
    ///     operation: Item::select(Item::id),
    /// };
    /// let invalid = builder.input(&query, Batch::new(vec![]));
    /// ```
    pub fn input<P, O, R>(
        &mut self,
        pipeline: &Pipeline<S, P, O>,
        params: P,
    ) -> Result<RegisteredTransformInput<O::Row>, TransformError>
    where
        P: Params<__Input = ScalarInput<R>>,
        O: ReadOperation<Access = ReadOnly>,
        R: Record,
    {
        let operation = pipeline.operation.clone();
        let (mut digest, fields, tables) =
            describe::<P, O>(&self.layout, &*operation, b"vitreon.migration.input.v1")?;
        let bound = crate::record::encode_params(&params);
        let EncodedParams::Scalars(values) = &bound else {
            return Err(TransformError::ParameterShape);
        };
        verify_fields(values, &fields)?;
        for value in values {
            value.persistent_value().encode_history(&mut digest);
        }
        self.inputs.push(digest.digest());
        self.reads.extend(tables);
        Ok(RegisteredTransformInput {
            registration: self.id.clone(),
            bound: Arc::new(bound),
            open: Arc::new(move || operation.clone().cursor()),
        })
    }

    /// Register a typed mutation whose inputs the callback will supply.
    ///
    /// Use insert or upsert pipelines, or update and delete pipelines that
    /// use `filter_key` with a [`crate::PointKey`] for a declared key.
    ///
    /// ```compile_fail,E0277
    /// use vitreon::{Schema, Table, TransformBuilder, TransformLimits, pipeline};
    ///
    /// #[derive(Table)]
    /// struct Item { #[vitreon(primary_key)] id: i64, count: i64 }
    /// #[derive(Schema)]
    /// struct Shop { items: Item }
    ///
    /// let mut builder = TransformBuilder::<Shop>::new("load", 1, TransformLimits::new(10, 10)).unwrap();
    /// let update = pipeline! {
    ///     schema: Shop,
    ///     operation: Item::update().set(Item::count, 5).filter(Item::id.eq(1)),
    /// };
    /// let invalid = builder.output(&update);
    /// ```
    ///
    /// ```compile_fail,E0277
    /// use vitreon::{Schema, Table, TransformBuilder, TransformLimits, pipeline};
    ///
    /// #[derive(Table)]
    /// struct Item { #[vitreon(primary_key)] id: i64 }
    /// #[derive(Schema)]
    /// struct Shop { items: Item }
    ///
    /// let mut builder = TransformBuilder::<Shop>::new("load", 1, TransformLimits::new(10, 10)).unwrap();
    /// let insert = pipeline! {
    ///     schema: Shop,
    ///     operation: Item::insert().generated_identity::<(), _>(()),
    /// };
    /// let invalid = builder.output(&insert);
    /// ```
    pub fn output<P: Params, O: TransformWrite>(
        &mut self,
        pipeline: &Pipeline<S, P, O>,
    ) -> Result<RegisteredTransformOutput<P>, TransformError> {
        let operation = pipeline.operation.clone();
        let (digest, fields, tables) =
            describe::<P, O>(&self.layout, &*operation, b"vitreon.migration.output.v1")?;
        let dependencies = operation.tables();
        self.outputs.push(digest.digest());
        self.writes.extend(tables);
        Ok(RegisteredTransformOutput {
            registration: self.id.clone(),
            apply: Arc::new(move |data, params, allowance| {
                let input = params.__input();
                let batch_length = P::__Input::batch_len(&input);
                let units = batch_length.unwrap_or(1).max(1);
                if units > allowance {
                    return Err(TransformError::OutputBudget(allowance));
                }
                let encoded = P::__Input::encode(input);
                match &encoded {
                    EncodedParams::Scalars(values) => verify_fields(values, &fields)?,
                    EncodedParams::Batch(rows) => {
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
    /// Pass the registered declarations the callback may use. Each invocation
    /// receives fresh capabilities in the same shape, including on retry.
    ///
    /// Calls run serially on the migration worker. A recoverable panic or
    /// error discards the database changes in the entire request. A retry may
    /// call the application again. External effects are the application's
    /// responsibility.
    pub fn finish<H: TransformHandles>(
        self,
        handles: H,
        callback: impl for<'id> Fn(
            &mut TransformContext<'id>,
            H::Scoped<'id>,
        ) -> Result<(), TransformError>
        + RefUnwindSafe
        + Send
        + Sync
        + 'static,
    ) -> Result<Transform<S>, TransformError> {
        if !handles.in_registration(&self.id) {
            return Err(TransformError::WrongRegistration);
        }
        let mut contract = Encoding::new(b"vitreon.migration.transform.v1");
        for operations in [&self.inputs, &self.outputs] {
            contract.u64(operations.len() as u64);
            for digest in operations {
                contract.raw(digest);
            }
        }
        contract.u64(self.limits.scan_work as u64);
        contract.u64(self.limits.output_rows as u64);
        Ok(Transform {
            registration: Registration {
                spec: TransformSpec {
                    name: self.name,
                    version: self.version,
                    digest: contract.digest(),
                    reads: self.reads,
                    writes: self.writes,
                },
                limits: self.limits,
                callback: Arc::new(move |context: &mut TransformContext<'_>| {
                    let scoped = handles.scope(&context.invocation);
                    callback(context, scoped)
                }),
            },
            logical: LogicalSchema::from_layout(&self.layout)
                .map_err(|error| TransformError::Pipeline(error.to_string()))?,
            schema: PhantomData,
        })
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
    let fields = crate::record::param_columns::<P>().ok_or(TransformError::InvalidDeclaration)?;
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

type Callback =
    dyn Fn(&mut TransformContext<'_>) -> Result<(), TransformError> + RefUnwindSafe + Send + Sync;

#[derive(Clone)]
pub(crate) struct Registration {
    pub(super) spec: TransformSpec,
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
            invocation: Invocation::new(),
            input: &input,
            output,
            limits: self.limits,
            written: 0,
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
    invocation: Invocation<'a>,
    input: &'a Data,
    output: &'a mut Data,
    limits: TransformLimits,
    written: usize,
    control: &'a Control<'a>,
}

impl<'a> TransformContext<'a> {
    /// Check whether the caller requested cancellation.
    pub fn is_canceled(&self) -> bool {
        self.control.canceled.load(Ordering::Acquire)
    }

    /// Open a registered query against the start-of-transform snapshot.
    ///
    /// Opening a cursor consumes the input capability.
    ///
    /// ```compile_fail,E0382
    /// use vitreon::{TransformContext, TransformError, TransformInput};
    ///
    /// fn open_twice<'id>(
    ///     context: &mut TransformContext<'id>,
    ///     input: TransformInput<'id, i64>,
    /// ) -> Result<(), TransformError> {
    ///     drop(context.rows(input)?);
    ///     drop(context.rows(input)?);
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ```compile_fail
    /// use vitreon::{TransformContext, TransformError, TransformInput};
    ///
    /// fn open_elsewhere<'first, 'second>(
    ///     context: &mut TransformContext<'second>,
    ///     input: TransformInput<'first, i64>,
    /// ) -> Result<(), TransformError> {
    ///     drop(context.rows(input)?);
    ///     Ok(())
    /// }
    /// ```
    pub fn rows<R>(
        &mut self,
        input: TransformInput<'a, R>,
    ) -> Result<TransformRows<'a, R>, TransformError> {
        self.control.check()?;
        Ok(TransformRows {
            data: self.input,
            params: input.bound,
            cursor: (input.open)(),
            work: ScanWork::migration(self.limits.scan_work, self.control.canceled.clone()),
            control: self.control,
            ended: false,
        })
    }

    /// Supply parameters for one declared mutation and check its result.
    ///
    /// An output failure aborts the request even if the callback continues.
    ///
    /// ```compile_fail
    /// use vitreon::{TransformContext, TransformError, TransformOutput};
    ///
    /// fn write_elsewhere<'first, 'second>(
    ///     context: &mut TransformContext<'second>,
    ///     output: &TransformOutput<'first, i64>,
    /// ) -> Result<(), TransformError> {
    ///     context.write(output, 0)
    /// }
    /// ```
    pub fn write<P: Params>(
        &mut self,
        output: &TransformOutput<'a, P>,
        params: P,
    ) -> Result<(), TransformError> {
        self.control.check()?;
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
