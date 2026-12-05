use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    future::poll_fn,
    marker::PhantomData,
    sync::{Arc, Mutex},
    task::Poll,
};

use crate::{
    BeginError, Column, Constraints, CreateError, EncodedRow, EncodedScalar, EvalRow,
    ExecutionError, OpenError, Operation, Params, Pipeline, PrepareError, Prepared, RetryPolicy,
    ScalarValue, Schema, Table, Transaction,
    concurrency::{Locks, Owner, RowId},
    schema::Invariant,
};

/// The location and lifetime of an embedded database.
#[derive(Clone)]
pub struct Target {
    temporary: Arc<Mutex<Option<Arc<Store>>>>,
}

impl Target {
    /// Create a fresh, independent target for a temporary database.
    ///
    /// The target and its clones refer to the same database once created. The
    /// data lives in this process while a target or database handle owns it.
    pub fn temporary() -> Self {
        Self {
            temporary: Arc::new(Mutex::new(None)),
        }
    }
}

/// A database handle whose table set is defined by `S`.
///
/// The schema type is fixed when opening or creating the database.
///
/// ```compile_fail
/// use std::{any::TypeId, marker::PhantomData};
/// use vitreon::{Database, Schema};
///
/// struct TypedSchema<T>(PhantomData<T>);
///
/// impl<T: Send + Sync + 'static> Schema for TypedSchema<T> {
///     fn __table_ids() -> &'static [TypeId] {
///         &[]
///     }
/// }
///
/// fn replace_schema(
///     db: Database<TypedSchema<fn(&u8)>>,
/// ) -> Database<TypedSchema<fn(&'static u8)>> {
///     db
/// }
/// ```
pub struct Database<S> {
    store: Arc<Store>,
    read_only: bool,
    schema: Invariant<S>,
}

impl<S: Schema> Clone for Database<S> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            read_only: self.read_only,
            schema: PhantomData,
        }
    }
}

impl<S: Schema> Database<S> {
    /// Create an empty database. Fails if the target already contains one.
    pub async fn create(target: &Target) -> Result<Self, CreateError> {
        if target.temporary.lock().unwrap().is_some() {
            return Err(CreateError::AlreadyExists);
        }

        S::__validate_columns()?;
        let constraints = S::__constraints();
        constraints.validate_schema::<S>()?;
        let mut slot = target.temporary.lock().unwrap();
        if slot.is_some() {
            return Err(CreateError::AlreadyExists);
        }
        let store = Arc::new(Store {
            schema: TypeId::of::<S>(),
            state: Mutex::new(State {
                data: Arc::new(Data {
                    constraints: Arc::new(constraints),
                    tables: HashMap::new(),
                }),
                locks: Locks::default(),
            }),
            sequences: Mutex::new(HashMap::new()),
            identity: Arc::new(()),
        });
        *slot = Some(store.clone());
        Ok(Self {
            store,
            read_only: false,
            schema: PhantomData,
        })
    }

    /// Open an existing database, checking that its schema matches `S`.
    pub async fn open(target: &Target) -> Result<Self, OpenError> {
        Self::open_with_access(target, false)
    }

    /// Open an existing database for reading, checking that its schema matches `S`.
    pub async fn open_read_only(target: &Target) -> Result<Self, OpenError> {
        Self::open_with_access(target, true)
    }

    fn open_with_access(target: &Target, read_only: bool) -> Result<Self, OpenError> {
        let store = target
            .temporary
            .lock()
            .unwrap()
            .clone()
            .ok_or(OpenError::NotFound)?;
        if store.schema != TypeId::of::<S>() {
            return Err(OpenError::SchemaMismatch);
        }

        Ok(Self {
            store,
            read_only,
            schema: PhantomData,
        })
    }

    /// Validate a logical pipeline for this database and prepare it for binding.
    pub async fn prepare<P: Params, O: Operation>(
        &self,
        pipeline: &Pipeline<S, P, O>,
    ) -> Result<Prepared<S, P, O>, PrepareError> {
        if !pipeline
            .operation
            .tables()
            .into_iter()
            .all(|id| S::__table_ids().contains(&id))
        {
            return Err(PrepareError::TableNotInSchema);
        }

        if let Some(name) = P::__invalid_type() {
            return Err(PrepareError::InvalidParameterType(name));
        }
        pipeline.operation.validate(TypeId::of::<P>())?;
        Ok(Prepared::new(
            self.store.identity.clone(),
            pipeline.operation.clone(),
        ))
    }

    /// Begin a serializable transaction using the default [`RetryPolicy`].
    pub async fn begin(&self) -> Result<Transaction<S>, BeginError> {
        self.begin_with_retry_policy(RetryPolicy::default()).await
    }

    /// Begin a serializable transaction with a custom retry limit.
    pub async fn begin_with_retry_policy(
        &self,
        retry_policy: RetryPolicy,
    ) -> Result<Transaction<S>, BeginError> {
        Ok(Transaction::new(
            self.store.clone(),
            self.read_only,
            retry_policy,
        ))
    }
}

pub(crate) struct Store {
    schema: TypeId,
    state: Mutex<State>,
    sequences: Mutex<HashMap<TypeId, i64>>,
    pub(crate) identity: Arc<()>,
}

struct State {
    data: Arc<Data>,
    locks: Locks,
}

pub(crate) enum Admission {
    Granted,
    Stale,
    Deadlock,
}

impl Store {
    pub(crate) fn snapshot(&self) -> Arc<Data> {
        self.state.lock().unwrap().data.clone()
    }

    pub(crate) async fn admit(
        &self,
        owner: Owner,
        base: &Data,
        deps: &HashSet<TypeId>,
        requested: Option<&HashSet<RowId>>,
        touched: &HashSet<RowId>,
        grant: bool,
    ) -> Admission {
        poll_fn(|cx| {
            // Waker callbacks can run when it is cloned or dropped. Keep
            // those operations outside the state mutex.
            let waker = Arc::new(cx.waker().clone());
            let mut retired = None;
            let mut state = self.state.lock().unwrap();
            match state.locks.check(
                owner,
                requested.into_iter().flatten().chain(touched),
                &waker,
                &mut retired,
            ) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(false) => Poll::Ready(Admission::Deadlock),
                Poll::Ready(true) => {
                    if (requested.is_some() || retired.is_some()) && !state.data.matches(base, deps)
                    {
                        return Poll::Ready(Admission::Stale);
                    }
                    if grant && let Some(requested) = requested {
                        state.locks.hold(owner, requested);
                    }
                    Poll::Ready(Admission::Granted)
                }
            }
        })
        .await
    }

    pub(crate) async fn publish(
        &self,
        owner: Owner,
        base: &Data,
        deps: &HashSet<TypeId>,
        data: &Data,
        touched: &HashSet<RowId>,
    ) -> Admission {
        poll_fn(|cx| {
            // Waker callbacks can run when it is cloned or dropped. Keep
            // those operations outside the state mutex.
            let waker = Arc::new(cx.waker().clone());
            let mut retired = None;
            let mut state = self.state.lock().unwrap();
            match state
                .locks
                .check(owner, touched.iter(), &waker, &mut retired)
            {
                Poll::Pending => Poll::Pending,
                Poll::Ready(false) => Poll::Ready(Admission::Deadlock),
                Poll::Ready(true) => {
                    if !state.data.matches(base, deps) {
                        return Poll::Ready(Admission::Stale);
                    }
                    Arc::make_mut(&mut state.data).apply(base, data);
                    Poll::Ready(Admission::Granted)
                }
            }
        })
        .await
    }

    pub(crate) fn release(&self, owner: Owner) {
        let (_retired, wakers) = self.state.lock().unwrap().locks.release(owner);
        for waker in wakers {
            waker.wake_by_ref();
        }
    }

    pub(crate) fn reserve_identity(&self, table: TypeId) -> Result<i64, ExecutionError> {
        let mut sequences = self.sequences.lock().unwrap();
        let sequence = sequences.entry(table).or_default();
        *sequence = sequence
            .checked_add(1)
            .ok_or(ExecutionError::IdentityExhausted)?;
        Ok(*sequence)
    }
}

#[derive(Clone)]
pub(crate) struct Data {
    constraints: Arc<Constraints>,
    tables: HashMap<TypeId, Arc<TableData>>,
}

impl Data {
    pub(crate) fn validate(
        &self,
        changed: TypeId,
        deps: &mut HashSet<TypeId>,
    ) -> Result<(), ExecutionError> {
        self.constraints.validate_data(self, changed, deps)
    }

    fn matches(&self, base: &Self, deps: &HashSet<TypeId>) -> bool {
        deps.iter().all(|table| self.same_table(base, table))
    }

    fn same_table(&self, other: &Self, table: &TypeId) -> bool {
        match (self.tables.get(table), other.tables.get(table)) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    fn apply(&mut self, base: &Self, staged: &Self) {
        for (table, rows) in &staged.tables {
            if !base.same_table(staged, table) {
                self.tables.insert(*table, rows.clone());
            }
        }
    }

    pub(crate) fn rows<T: Table>(&self) -> &[EvalRow] {
        self.tables
            .get(&TypeId::of::<T>())
            .map_or(&[], |table| table.rows.as_slice())
    }

    pub(crate) fn rows_mut<T: Table>(&mut self) -> &mut Vec<EvalRow> {
        let table = Arc::make_mut(self.tables.entry(TypeId::of::<T>()).or_default());
        table.indexes.get_mut().unwrap().clear();
        &mut table.rows
    }

    pub(crate) fn lookup<T: Table, V: ScalarValue>(
        &self,
        column: Column<T, V>,
        value: V,
    ) -> impl Iterator<Item = &EvalRow> {
        let value = EncodedScalar::new(value);
        self.tables
            .get(&TypeId::of::<T>())
            .filter(|_| !value.is_null())
            .into_iter()
            .flat_map(move |table| table.lookup(column.index, &value))
    }
}

type EqualityIndex = HashMap<EncodedScalar, Arc<Vec<usize>>>;

#[derive(Default)]
struct TableData {
    rows: Vec<EvalRow>,
    indexes: Mutex<HashMap<usize, Arc<EqualityIndex>>>,
}

impl Clone for TableData {
    fn clone(&self) -> Self {
        Self {
            rows: self.rows.clone(),
            indexes: Mutex::new(HashMap::new()),
        }
    }
}

impl TableData {
    fn lookup<'a>(
        &'a self,
        column: usize,
        value: &EncodedScalar,
    ) -> impl Iterator<Item = &'a EvalRow> + use<'a> {
        let index = self.index(column);
        let matches = index.get(value).cloned().unwrap_or_default();
        (0..matches.len()).map(move |i| &self.rows[matches[i]])
    }

    fn index(&self, column: usize) -> Arc<EqualityIndex> {
        if let Some(index) = self.indexes.lock().unwrap().get(&column) {
            return index.clone();
        }

        // Build from this immutable row version without serializing scans of
        // other columns. Concurrent builders may share the first publication.
        let mut index = EqualityIndex::new();
        for (position, row) in self.rows.iter().enumerate() {
            let field = &row.get::<EncodedRow>()[column];
            if !field.is_null() {
                Arc::make_mut(index.entry(field.clone()).or_default()).push(position);
            }
        }
        self.indexes
            .lock()
            .unwrap()
            .entry(column)
            .or_insert_with(|| Arc::new(index))
            .clone()
    }
}
