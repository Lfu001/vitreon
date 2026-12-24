use std::{
    any::TypeId,
    borrow::Cow,
    collections::{HashMap, HashSet},
    future::poll_fn,
    marker::PhantomData,
    sync::{Arc, Mutex, atomic::AtomicBool},
    task::{Poll, Waker},
};

use crate::{
    AccessMode, BeginError, Column, CommitError, Committed, Completion, Constraints, CreateError,
    EncodedRow, EncodedScalar, EvalRow, ExecutionError, ForkError, MigrationError, MigrationPlan,
    ObjectId, OpenError, Operation, Params, PersistentStorage, Pipeline, PrepareError, Prepared,
    ReadOnly, ReadWrite, RequestId, RequestStatus, RequestStatusError, RetryPolicy, ScalarValue,
    Schema, SchemaError, SchemaHistory, SchemaPoint, StorageError, StorageMode, Table, Target,
    TransactionError, Tx,
    concurrency::{Locks, Owner, RowId, WaitResult},
    persistent::{LookupPositions, Persistent, RequestLease, RowIdentities, StoredRows},
    schema::{Invariant, logical_name},
    target::Location,
    transaction::Transaction,
};

mod backup;
mod migration;
pub use backup::{BackupError, BackupInfo, BackupOptions};
pub use migration::Admin;
use migration::{SchemaAdmission, SchemaBinding};

/// A database handle whose table set is defined by `S`.
///
/// Creating or opening a database fixes its schema type. Clone the handle to
/// share the same database and access mode.
///
/// # Reopen a temporary database
///
/// Keep the same [target](Target::temporary) alive to retain the database
/// after dropping the last handle.
///
/// ```
/// use vitreon::{Database, Schema, Table, Target};
///
/// #[derive(Table)]
/// struct Item { id: i64 }
///
/// #[derive(Schema)]
/// struct Shop { items: Item }
///
/// # futures::executor::block_on(async {
/// let target = Target::temporary();
/// let db = Database::<Shop>::create(&target).await?;
/// drop(db);
/// let reopened = Database::<Shop>::open(&target).await?;
/// # Ok::<_, Box<dyn std::error::Error>>(())
/// # })?;
/// # Ok::<_, Box<dyn std::error::Error>>(())
/// ```
pub struct Database<S, A = ReadWrite, P = PersistentStorage> {
    store: Arc<Store>,
    view: Arc<Data>,
    types: Invariant<(S, A, P)>,
}

impl<S: Schema, A: AccessMode, P: StorageMode> Clone for Database<S, A, P> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            view: self.view.clone(),
            types: PhantomData,
        }
    }
}

impl Admin {
    /// Explicitly upgrade a closed persistent target to the current storage format.
    ///
    /// This operation acquires exclusive ownership and preserves the database's
    /// rows, schema, lineage, and published request completions. Upon an unknown
    /// outcome, reopen the target to check the format. Repeating the operation
    /// on an already upgraded target leaves its data and publication unchanged.
    pub async fn upgrade_storage_format(
        target: &Target,
    ) -> Result<crate::StorageFormat, crate::FormatUpgradeError> {
        Persistent::open_for_format_upgrade(target)?.upgrade_storage_format()
    }
}

impl<S: Schema> Database<S> {
    /// Create an empty database and return a writable handle.
    ///
    /// An occupied target returns [CreateError::AlreadyExists]. Persistent
    /// creation also checks the complete table layout and any bound history.
    /// See [Target::path] for placement and durability requirements.
    pub async fn create<P: StorageMode>(
        target: &Target<P>,
    ) -> Result<Database<S, ReadWrite, P>, CreateError> {
        let store = match &target.0 {
            Location::Temporary(slot) => {
                if slot.lock().unwrap().is_some() {
                    return Err(CreateError::AlreadyExists);
                }
                let constraints = crate::membership::constraints::<S>();
                constraints.validate_schema::<S>()?;
                let mut slot = slot.lock().unwrap();
                if slot.is_some() {
                    return Err(CreateError::AlreadyExists);
                }
                let store = Arc::new(Store::new::<S>(
                    Data::new(constraints),
                    None,
                    HashMap::new(),
                ));
                *slot = Some(store.clone());
                store
            }
            location => {
                let path = location.persistent_path(true)?;
                let (persistent, data) =
                    Persistent::create::<S>(&path, crate::membership::constraints::<S>())?;
                Arc::new(Store::new::<S>(data, Some(persistent), HashMap::new()))
            }
        };
        Ok(Database::new(store))
    }

    /// Open an existing database, checking that its schema matches `S`.
    ///
    /// A missing database returns [OpenError::NotFound]. Temporary databases
    /// require the same Rust schema type. Persistent databases require a
    /// matching logical schema and, if versioned, the same lineage and
    /// history point. Opening can finish storage recovery but never migrates
    /// the schema or upgrades the [storage format](crate::StorageFormat).
    ///
    /// A persistent open takes exclusive ownership, even for readers.
    /// Another open returns [StorageError::InUse] through [OpenError::Storage].
    /// Clone the handle to share it. Release all handles and transactions
    /// and let background work finish before opening the target again.
    pub async fn open<P: StorageMode>(
        target: &Target<P>,
    ) -> Result<Database<S, ReadWrite, P>, OpenError> {
        Self::open_with_access(target)
    }

    /// Open an existing database for reading, checking that its schema matches `S`.
    ///
    /// The ownership and schema checks of [Self::open] still apply. If the
    /// database needs [write recovery](StorageError::RecoveryRequired), use
    /// [Self::open] to finish it first. Its transactions accept ordinary reads.
    pub async fn open_read_only<P: StorageMode>(
        target: &Target<P>,
    ) -> Result<Database<S, ReadOnly, P>, OpenError> {
        Self::open_with_access(target)
    }

    /// Apply one declared schema migration to a closed persistent target.
    ///
    /// `Previous` must match the entire committed predecessor, and this
    /// schema must bind its strict, direct successor. The same publication
    /// replaces the data and appends the history. An existing owner prevents
    /// migration. After an unknown outcome, use typed open to check the
    /// committed version before making another request.
    pub async fn migrate_from<Previous: Schema>(target: &Target) -> Result<Self, MigrationError> {
        let previous = Previous::__history().ok_or(MigrationError::HistoryMismatch)?;
        previous
            .verify_schema::<Previous>()
            .map_err(|_| SchemaError::HistoryMismatch)?;
        Self::migrate(target, previous).await
    }

    /// Apply a declared direct successor to a closed persistent database.
    ///
    /// The predecessor comes from a derived history or its adopted lock.
    /// Vitreon verifies the complete stored predecessor against that history
    /// and the proposed successor against the current Rust schema `S`.
    pub async fn migrate(
        target: &Target,
        previous: &SchemaHistory,
    ) -> Result<Self, MigrationError> {
        let plan = MigrationPlan::from(previous).then::<S>()?;
        let admin = Admin::open_for_migration(target, Some(previous))?;
        let request = admin.request(&plan).await?;
        admin.migrate(&plan, &request).await?;
        Ok(admin.typed::<S>().await?)
    }

    /// Retry a persistent request with the same operations and inputs.
    ///
    /// If the request is active or has already committed, the callback will
    /// not run. See [Self::request_status] for recovery from a lost response.
    pub async fn transaction_with_request<W, V, E>(
        &self,
        request: RequestId,
        callback: impl for<'id> AsyncFnOnce(&mut Tx<'id, S>) -> Result<Completion<'id, W, V>, E>,
    ) -> Result<Committed<W, V>, TransactionError<E>> {
        let engine = self.begin_inner(RetryPolicy::default(), Some(request))?;
        Tx::run(engine, callback).await
    }

    fn open_with_access<A: AccessMode, P: StorageMode>(
        target: &Target<P>,
    ) -> Result<Database<S, A, P>, OpenError> {
        let store = match &target.0 {
            Location::Temporary(slot) => {
                let store = slot.lock().unwrap().clone().ok_or(OpenError::NotFound)?;
                if store.schema != TypeId::of::<S>() {
                    return Err(OpenError::SchemaMismatch);
                }
                store
            }
            location => {
                let path = location.persistent_path(false)?;
                let (persistent, data, sequences) = Persistent::open::<S>(&path, A::READ_ONLY)?;
                Arc::new(Store::new::<S>(data, Some(persistent), sequences))
            }
        };
        Ok(Database::new(store))
    }

    /// Copy a closed persistent seed to a fresh, independent target.
    ///
    /// The seed is opened exclusively and read-only. Its committed rows and
    /// identity reservation floors are copied. The destination starts with
    /// its own ownership and request history. A temporary destination uses
    /// the same engine and remains available for the lifetime of its handles.
    /// Persistent forks use a filesystem clone when available and copy the
    /// authenticated table pages otherwise.
    pub async fn fork<P: StorageMode>(
        seed: &Target,
        destination: &Target<P>,
    ) -> Result<Database<S, ReadWrite, P>, ForkError> {
        let seed_path = seed.0.persistent_path(false).map_err(OpenError::from)?;
        let (mut seed, data, sequences) = Persistent::open::<S>(&seed_path, true)?;
        let store = match &destination.0 {
            Location::Temporary(slot) => {
                let data = data.materialized()?;
                let mut slot = slot.lock().unwrap();
                if slot.is_some() {
                    return Err(CreateError::AlreadyExists.into());
                }
                let store = Arc::new(Store::new::<S>(data, None, sequences));
                *slot = Some(store.clone());
                store
            }
            location => {
                let path = location.persistent_path(true).map_err(CreateError::from)?;
                let (persistent, data) = seed.fork_to::<S>(&path, data, &sequences)?;
                Arc::new(Store::new::<S>(data, Some(persistent), sequences))
            }
        };
        Ok(Database::new(store))
    }
}

impl<S: Schema, A: AccessMode, Storage: StorageMode> Database<S, A, Storage> {
    /// The active persistent storage format, or `None` for a temporary database.
    pub fn storage_format(&self) -> Option<crate::StorageFormat> {
        self.store
            .state
            .lock()
            .unwrap()
            .persistent
            .as_ref()
            .map(Persistent::storage_format)
    }

    /// The validated history point of this persistent database, if bound.
    pub fn schema_point(&self) -> Option<SchemaPoint> {
        self.store
            .state
            .lock()
            .unwrap()
            .persistent
            .as_ref()?
            .schema_point()
    }

    /// The durable identity of table `T` in the bound schema history.
    pub fn table_id<T: Table>(&self) -> Option<ObjectId> {
        Some(
            self.view
                .binding
                .as_ref()?
                .layout
                .history_table(TypeId::of::<T>())?
                .id,
        )
    }

    /// The durable identity of a typed column in the bound schema history.
    pub fn column_id<T: Table, V: ScalarValue>(&self, column: Column<T, V>) -> Option<ObjectId> {
        self.view
            .binding
            .as_ref()?
            .layout
            .history_table(TypeId::of::<T>())?
            .columns
            .get(logical_name(column.name()))
            .copied()
    }

    /// Read and verify all stored schema history records.
    ///
    /// Returns `false` for a database without a persistent versioned history.
    /// Ordinary open verifies the descriptor and history header. This
    /// operation also reads the body and matches it to the bound history.
    pub async fn audit_schema_history(&self) -> Result<bool, StorageError> {
        self.store.with_stop_notification(|state| {
            state
                .persistent
                .as_mut()
                .map_or(Ok(false), Persistent::audit_history)
        })
    }

    fn new(store: Arc<Store>) -> Self {
        let view = Arc::new(store.state.lock().unwrap().data.empty_view());
        Self {
            store,
            view,
            types: PhantomData,
        }
    }

    /// Validate a logical pipeline for this database and prepare it for binding.
    ///
    /// The schema and input layout are checked when the pipeline is defined.
    /// Preparation verifies the live database and returns a reusable [Prepared]
    /// handle. Recording a bound operation on a different database fails with
    /// [crate::RecordError::WrongDatabase]. Prepare the pipeline again after
    /// reopening a persistent target.
    pub async fn prepare<P: Params, O: Operation>(
        &self,
        pipeline: &Pipeline<S, P, O>,
    ) -> Result<Prepared<S, P, O>, PrepareError> {
        self.store.verify()?;
        if !self
            .store
            .state
            .lock()
            .unwrap()
            .data
            .same_schema(&self.view)
        {
            return Err(PrepareError::SchemaChanged);
        }
        if !pipeline
            .operation
            .tables()
            .into_iter()
            .all(crate::membership::contains_table::<S>)
        {
            return Err(PrepareError::TableNotInSchema);
        }

        pipeline.operation.validate(TypeId::of::<P>())?;
        Ok(Prepared::new(
            self.store.identity.clone(),
            pipeline.operation.clone(),
        ))
    }

    /// Run a serializable transaction and commit when the callback succeeds.
    ///
    /// The callback runs once. Returning an error aborts staged writes and
    /// preserves the application error. Returning a completion requests a
    /// commit. Committed outputs describe the final successful attempt.
    ///
    /// The driver may automatically replay recorded commands with the same
    /// inputs before successful readback. To customize that policy, use
    /// [Self::transaction_with_retry_policy]. For a persistent unknown
    /// outcome, use the error's request ID with [Database::request_status].
    ///
    /// The callback handle keeps uncommitted writes under the driver's control.
    ///
    /// ```compile_fail,E0599
    /// # use vitreon::{Database, Schema};
    /// async fn begin<S: Schema>(db: &Database<S>) {
    ///     let _ = db.begin().await;
    /// }
    /// ```
    ///
    /// ```compile_fail,E0599
    /// # use vitreon::{Schema, Tx};
    /// async fn commit<S: Schema>(tx: &mut Tx<'_, S>) {
    ///     let _ = tx.commit().await;
    /// }
    /// ```
    pub async fn transaction<W, V, E>(
        &self,
        callback: impl for<'id> AsyncFnOnce(
            &mut Tx<'id, S, A, Storage>,
        ) -> Result<Completion<'id, W, V>, E>,
    ) -> Result<Committed<W, V>, TransactionError<E>> {
        self.transaction_with_retry_policy(RetryPolicy::default(), callback)
            .await
    }

    /// Run a scoped transaction with a custom retry limit.
    pub async fn transaction_with_retry_policy<W, V, E>(
        &self,
        retry_policy: RetryPolicy,
        callback: impl for<'id> AsyncFnOnce(
            &mut Tx<'id, S, A, Storage>,
        ) -> Result<Completion<'id, W, V>, E>,
    ) -> Result<Committed<W, V>, TransactionError<E>> {
        let engine = self.begin_inner(retry_policy, None)?;
        Tx::run(engine, callback).await
    }

    /// Begin a serializable transaction using the default [`RetryPolicy`].
    ///
    /// The transaction inherits the handle's access mode. A migration can
    /// invalidate the handle and return [BeginError::SchemaChanged]. In that
    /// case use [Admin::typed] to bind the current schema.
    #[cfg(test)]
    pub(crate) async fn begin(&self) -> Result<Transaction<S>, BeginError> {
        self.begin_with_retry_policy(RetryPolicy::default()).await
    }

    /// Begin a serializable transaction with a custom retry limit.
    #[cfg(test)]
    pub(crate) async fn begin_with_retry_policy(
        &self,
        retry_policy: RetryPolicy,
    ) -> Result<Transaction<S>, BeginError> {
        self.begin_inner(retry_policy, None)
    }

    /// Start a transaction to retry the same logical request.
    ///
    /// Use the ID from a previous transaction on this database. This rejects
    /// a committed or active request before recording or executing any new
    /// commands. A retry must resubmit the same logical operations and inputs.
    #[cfg(test)]
    pub(crate) async fn begin_with_request(
        &self,
        request: RequestId,
    ) -> Result<Transaction<S>, BeginError> {
        self.begin_inner(RetryPolicy::default(), Some(request))
    }

    fn begin_inner(
        &self,
        retry_policy: RetryPolicy,
        request: Option<RequestId>,
    ) -> Result<Transaction<S>, BeginError> {
        let (base, request) = self.store.begin(&self.view, A::READ_ONLY, request)?;
        Ok(Transaction::new(
            self.store.clone(),
            base,
            A::READ_ONLY,
            retry_policy,
            request,
        ))
    }
}

impl<S: Schema, A: AccessMode> Database<S, A> {
    /// Return the verified status of a persistent commit request.
    ///
    /// After an unknown outcome, drop all handles and transactions for the
    /// stopped database, reopen it read-write if recovery is needed, and
    /// query the original ID. An error leaves the outcome unresolved.
    ///
    /// # Resolve a lost write response
    ///
    /// During the [transaction callback](Self::transaction), save the
    /// [request ID](Tx::request_id) with the logical inputs in
    /// durable application storage. Recover the ID with [RequestId::from_bytes]
    /// and check it on the original database. A fork or restore has a new
    /// request namespace.
    ///
    /// | Status | Action |
    /// | --- | --- |
    /// | [RequestStatus::Committed] | The write took effect. Query the data if you need its results. |
    /// | [RequestStatus::Pending] | Wait for the active transaction and check again. |
    /// | [RequestStatus::NotCommitted] | Retry the same logical write with [Database::transaction_with_request]. |
    ///
    /// A status check does not reserve the ID. Another caller could acquire
    /// it first. Handle [BeginError::RequestPending] or [BeginError::AlreadyCommitted]
    /// by checking again. Transactions with only reads publish no completion record.
    pub async fn request_status(
        &self,
        request: RequestId,
    ) -> Result<RequestStatus, RequestStatusError> {
        self.store.request_status(request)
    }

    #[cfg(feature = "fault-injection")]
    pub(crate) fn persistence_bytes_read(&self) -> u64 {
        self.store
            .state
            .lock()
            .unwrap()
            .persistent
            .as_ref()
            .expect("persistent database")
            .bytes_read()
    }

    #[cfg(feature = "fault-injection")]
    pub(crate) fn observe_persistence(&self, observer: crate::persistence_testing::Observer) {
        self.store
            .state
            .lock()
            .unwrap()
            .persistent
            .as_mut()
            .expect("persistent database")
            .set_observer(observer);
    }
}

pub(crate) struct Store {
    schema: TypeId,
    state: Mutex<State>,
    sequences: Mutex<HashMap<TypeId, i64>>,
    backup_active: AtomicBool,
    pub(crate) identity: Arc<()>,
}

struct State {
    data: Arc<Data>,
    locks: Locks,
    persistent: Option<Persistent>,
    migration: SchemaAdmission,
    typed_layout: bool,
}

impl State {
    fn stopped_waiters(&mut self) -> Vec<Arc<Waker>> {
        if self.check_running().is_err() {
            self.locks.take_waiters()
        } else {
            Vec::new()
        }
    }

    fn check_running(&self) -> Result<(), StorageError> {
        self.persistent
            .as_ref()
            .map_or(Ok(()), Persistent::check_running)
    }
}

pub(crate) enum Admission {
    Granted,
    Stale,
    Deadlock,
}

impl Store {
    fn new<S: Schema>(
        data: Data,
        persistent: Option<Persistent>,
        sequences: HashMap<TypeId, i64>,
    ) -> Self {
        Self::with_layout(TypeId::of::<S>(), data, persistent, sequences, true)
    }

    fn with_layout(
        schema: TypeId,
        mut data: Data,
        persistent: Option<Persistent>,
        sequences: HashMap<TypeId, i64>,
        typed_layout: bool,
    ) -> Self {
        if let Some(persistent) = &persistent {
            data.binding = SchemaBinding::initial(persistent.layout.clone());
        }
        Self {
            schema,
            state: Mutex::new(State {
                data: Arc::new(data),
                locks: Locks::default(),
                persistent,
                migration: SchemaAdmission::default(),
                typed_layout,
            }),
            sequences: Mutex::new(sequences),
            backup_active: AtomicBool::new(false),
            identity: Arc::new(()),
        }
    }

    fn begin(
        self: &Arc<Self>,
        view: &Data,
        read_only: bool,
        id: Option<RequestId>,
    ) -> Result<(Arc<Data>, Option<RequestLease>), BeginError> {
        self.with_stop_notification(|state| {
            if !state.data.same_schema(view) {
                return Err(BeginError::SchemaChanged);
            }
            let request = match &mut state.persistent {
                Some(persistent) if read_only => {
                    if id.is_some() {
                        return Err(BeginError::ReadOnly);
                    }
                    persistent.verify()?;
                    None
                }
                Some(persistent) => Some(RequestLease::new(self.clone(), persistent.register(id)?)),
                None if id.is_some() => return Err(RequestStatusError::Temporary.into()),
                None => None,
            };
            let data = match (&state.data.binding, &view.binding) {
                (Some(current), Some(old)) if !Arc::ptr_eq(current, old) => {
                    Arc::new(state.data.rebound(view))
                }
                _ => state.data.clone(),
            };
            Ok((data, request))
        })
    }

    pub(crate) fn release_request(&self, id: RequestId) {
        if let Some(persistent) = &mut self.state.lock().unwrap().persistent {
            persistent.release(id);
        }
    }

    fn request_status(&self, id: RequestId) -> Result<RequestStatus, RequestStatusError> {
        self.with_stop_notification(|state| {
            state
                .persistent
                .as_mut()
                .ok_or(RequestStatusError::Temporary)?
                .status(id)
        })
    }

    pub(crate) fn verify(&self) -> Result<(), StorageError> {
        self.with_stop_notification(|state| {
            if let Some(persistent) = &mut state.persistent {
                persistent.verify()?;
            }
            Ok(())
        })
    }

    pub(crate) fn check_running(&self) -> Result<(), StorageError> {
        self.with_stop_notification(|state| state.check_running())
    }

    fn with_stop_notification<T, E: From<StorageError>>(
        &self,
        operation: impl FnOnce(&mut State) -> Result<T, E>,
    ) -> Result<T, E> {
        let (result, running, waiters) = {
            let mut state = self.state.lock().unwrap();
            let result = operation(&mut state);
            let running = state.check_running();
            let waiters = if running.is_err() {
                state.locks.take_waiters()
            } else {
                Vec::new()
            };
            (result, running, waiters)
        };
        for waiter in waiters {
            waiter.wake_by_ref();
        }
        // Keep the discovering operation's error. Drop an otherwise unused
        // result outside the state mutex, since it may own a request lease.
        result.and_then(|value| running.map(|()| value).map_err(E::from))
    }

    pub(crate) fn snapshot(&self, previous: &Data) -> Arc<Data> {
        let active = &self.state.lock().unwrap().data;
        match (&active.binding, &previous.binding) {
            (Some(current), Some(old)) if !Arc::ptr_eq(current, old) => {
                Arc::new(active.rebound(previous))
            }
            _ => active.clone(),
        }
    }

    pub(crate) async fn admit(
        &self,
        owner: Owner,
        base: &Data,
        deps: &HashSet<TypeId>,
        requested: Option<&HashSet<RowId>>,
        touched: &HashSet<RowId>,
        grant: bool,
    ) -> Result<Admission, ExecutionError> {
        poll_fn(|cx| {
            // Waker callbacks can run when it is cloned or dropped. Keep
            // those operations outside the state mutex.
            let waker = Arc::new(cx.waker().clone());
            let mut retired = None;
            let mut state = self.state.lock().unwrap();
            state.check_running().map_err(ExecutionError::from)?;
            let migration = state.migration.owner();
            match state.locks.check(
                owner,
                requested.into_iter().flatten().chain(touched),
                migration,
                &waker,
                &mut retired,
            ) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(WaitResult::AbortMigration) => {
                    state.migration.abort_deadlock();
                    Poll::Pending
                }
                Poll::Ready(WaitResult::Deadlock) => Poll::Ready(Ok(Admission::Deadlock)),
                Poll::Ready(WaitResult::Granted) => {
                    if (requested.is_some() || retired.is_some()) && !state.data.matches(base, deps)
                    {
                        return Poll::Ready(Ok(Admission::Stale));
                    }
                    if grant && let Some(requested) = requested {
                        state.locks.hold(owner, requested);
                    }
                    Poll::Ready(Ok(Admission::Granted))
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
        request: Option<RequestId>,
    ) -> Result<Admission, CommitError> {
        poll_fn(|cx| {
            // Waker callbacks can run when it is cloned or dropped. Keep
            // those operations outside the state mutex.
            let waker = Arc::new(cx.waker().clone());
            let mut retired = None;
            let mut state = self.state.lock().unwrap();
            state.check_running().map_err(|error| {
                CommitError::NotCommitted(ExecutionError::Storage(error).into())
            })?;
            let migration = state.migration.owner();
            match state
                .locks
                .check(owner, touched.iter(), migration, &waker, &mut retired)
            {
                Poll::Pending => Poll::Pending,
                Poll::Ready(WaitResult::AbortMigration) => {
                    state.migration.abort_deadlock();
                    Poll::Pending
                }
                Poll::Ready(WaitResult::Deadlock) => Poll::Ready(Ok(Admission::Deadlock)),
                Poll::Ready(WaitResult::Granted) => {
                    if !state.data.matches(base, deps) {
                        return Poll::Ready(Ok(Admission::Stale));
                    }
                    if let Some(request) = request {
                        let mut successor = (*state.data).clone();
                        successor.apply(base, data);
                        let sequences = self.sequences.lock().unwrap();
                        let persistent = state.persistent.as_mut().expect("persistent request");
                        let committed = persistent.commit(request, &successor, &sequences)?;
                        state.data = Arc::new(committed);
                    } else {
                        Arc::make_mut(&mut state.data).apply(base, data);
                    }
                    Poll::Ready(Ok(Admission::Granted))
                }
            }
        })
        .await
    }

    pub(crate) fn release(&self, owner: Owner) {
        let (_retired, ready, stopped) = {
            let mut state = self.state.lock().unwrap();
            let stopped = state.stopped_waiters();
            state.migration.release(owner);
            let (retired, ready) = state.locks.release(owner);
            (retired, ready, stopped)
        };
        for waker in ready.into_iter().chain(stopped) {
            waker.wake_by_ref();
        }
    }

    pub(crate) fn reserve_identity(
        &self,
        view: &Data,
        table: TypeId,
    ) -> Result<i64, ExecutionError> {
        let mut state = self.state.lock().unwrap();
        state.check_running()?;
        let table = state
            .data
            .active_table(view, table)
            .ok_or(ExecutionError::SchemaChanged)?;
        let mut sequences = self.sequences.lock().unwrap();
        let sequence = sequences.entry(table).or_default();
        let next = sequence
            .checked_add(1)
            .ok_or(ExecutionError::IdentityExhausted)?;
        if let Some(persistent) = &mut state.persistent {
            persistent.reserve_identity(table, next)?;
        }
        *sequence = next;
        Ok(next)
    }
}

#[derive(Clone)]
pub(crate) struct Data {
    pub(crate) constraints: Arc<Constraints>,
    pub(crate) tables: HashMap<TypeId, Arc<TableData>>,
    pub(crate) binding: Option<Arc<SchemaBinding>>,
}

impl Data {
    pub(crate) fn new(constraints: Constraints) -> Self {
        Self {
            constraints: Arc::new(constraints),
            tables: HashMap::new(),
            binding: None,
        }
    }

    fn same_schema(&self, previous: &Self) -> bool {
        let point = |data: &Self| {
            data.binding
                .as_ref()
                .and_then(|binding| binding.layout.history)
                .map(SchemaHistory::point)
        };
        point(self) == point(previous)
    }

    fn empty_view(&self) -> Self {
        Self {
            constraints: self.constraints.clone(),
            binding: self.binding.clone(),
            tables: HashMap::new(),
        }
    }

    fn materialized(&self) -> Result<Self, ExecutionError> {
        let mut tables = HashMap::with_capacity(self.tables.len());
        for (&id, table) in &self.tables {
            tables.insert(
                id,
                Arc::new(TableData {
                    rows: TableRows::Loaded(table.rows()?.into_owned()),
                    ..TableData::default()
                }),
            );
        }
        Ok(Self {
            constraints: self.constraints.clone(),
            tables,
            binding: None,
        })
    }

    pub(crate) fn validate(
        &self,
        changed: TypeId,
        deps: &mut HashSet<TypeId>,
    ) -> Result<(), ExecutionError> {
        self.constraints.validate_data(self, changed, deps)
    }

    fn matches(&self, base: &Self, deps: &HashSet<TypeId>) -> bool {
        deps.iter().all(|&table| {
            self.active_table(base, table).is_some_and(|active| {
                Self::same_rows(self.tables.get(&active), base.tables.get(&table))
            })
        })
    }

    fn same_table(&self, other: &Self, table: &TypeId) -> bool {
        Self::same_rows(self.tables.get(table), other.tables.get(table))
    }

    fn same_rows(a: Option<&Arc<TableData>>, b: Option<&Arc<TableData>>) -> bool {
        match (a, b) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(&a.version, &b.version),
            _ => false,
        }
    }

    fn apply(&mut self, base: &Self, staged: &Self) {
        for (&table, rows) in &staged.tables {
            if !base.same_table(staged, &table) {
                let active = self
                    .active_table(base, table)
                    .expect("write dependencies are pinned");
                let rows = Self::rebind_rows(rows, base, table, self, active);
                self.tables.insert(active, rows);
            }
        }
    }

    fn active_table(&self, previous: &Self, table: TypeId) -> Option<TypeId> {
        match (&self.binding, &previous.binding) {
            (Some(active), Some(previous)) => active.resolve(previous, table),
            _ => Some(table),
        }
    }

    fn rebound(&self, view: &Self) -> Self {
        let mut tables = HashMap::new();
        for &table in view.binding.as_ref().expect("versioned view").tables.keys() {
            if let Some(active) = self.active_table(view, table)
                && let Some(rows) = self.tables.get(&active)
            {
                tables.insert(table, Self::rebind_rows(rows, self, active, view, table));
            }
        }
        Self {
            tables,
            constraints: view.constraints.clone(),
            binding: view.binding.clone(),
        }
    }

    fn rebind_rows(
        rows: &Arc<TableData>,
        before: &Self,
        source: TypeId,
        after: &Self,
        target: TypeId,
    ) -> Arc<TableData> {
        if source == target {
            return rows.clone();
        }
        let source = before
            .binding
            .as_ref()
            .expect("versioned source")
            .runtime(source);
        let target = after
            .binding
            .as_ref()
            .expect("versioned destination")
            .runtime(target);
        Arc::new(rows.rebind(source, target))
    }

    pub(crate) fn rows<T: Table>(&self) -> Result<Cow<'_, [EvalRow]>, ExecutionError> {
        self.tables
            .get(&TypeId::of::<T>())
            .map_or(Ok(Cow::Borrowed(&[])), |table| table.rows())
    }

    pub(crate) fn row_count<T: Table>(&self) -> usize {
        self.tables
            .get(&TypeId::of::<T>())
            .map_or(0, |table| table.len())
    }

    pub(crate) fn row<T: Table>(&self, index: usize) -> Result<Option<EvalRow>, ExecutionError> {
        self.tables
            .get(&TypeId::of::<T>())
            .map_or(Ok(None), |table| table.row(index))
    }

    pub(crate) fn rows_mut<T: Table>(&mut self) -> Result<&mut Vec<EvalRow>, ExecutionError> {
        let table = Arc::make_mut(self.tables.entry(TypeId::of::<T>()).or_default());
        table.edit()
    }

    pub(crate) fn has_stored_index<T: Table>(&self) -> bool {
        self.tables
            .get(&TypeId::of::<T>())
            .is_some_and(|table| matches!(table.rows, TableRows::Stored(_)))
    }

    pub(crate) fn lookup_positions<T: Table, V: ScalarValue>(
        &self,
        column: Column<T, V>,
        value: &EncodedScalar,
    ) -> Result<LookupPositions, ExecutionError> {
        self.tables.get(&TypeId::of::<T>()).map_or_else(
            || Ok(LookupPositions::default()),
            |table| table.lookup(column.index, value),
        )
    }
}

type EqualityIndex = HashMap<EncodedScalar, Arc<Vec<usize>>>;

#[derive(Clone)]
enum TableRows {
    Loaded(Vec<EvalRow>),
    Stored(StoredRows),
}

pub(crate) struct TableData {
    pub(crate) version: Arc<()>,
    rows: TableRows,
    indexes: Mutex<HashMap<usize, Arc<EqualityIndex>>>,
}

impl Default for TableData {
    fn default() -> Self {
        Self {
            version: Arc::new(()),
            rows: TableRows::Loaded(Vec::new()),
            indexes: Mutex::default(),
        }
    }
}

impl Clone for TableData {
    fn clone(&self) -> Self {
        Self {
            version: self.version.clone(),
            rows: self.rows.clone(),
            indexes: Mutex::default(),
        }
    }
}

impl TableData {
    fn rebind(&self, source: &crate::StoredTable, target: &crate::StoredTable) -> Self {
        let rows = match &self.rows {
            TableRows::Loaded(rows) => {
                let order = target.column_order_from(source);
                let rows = rows
                    .iter()
                    .map(|row| {
                        let fields = row.get::<EncodedRow>();
                        row.replacement(order.iter().map(|&index| fields[index].clone()).collect())
                    })
                    .collect();
                TableRows::Loaded(rows)
            }
            TableRows::Stored(rows) => TableRows::Stored(rows.rebind(target.columns.clone())),
        };
        Self {
            version: self.version.clone(),
            rows,
            indexes: Mutex::default(),
        }
    }

    pub(crate) fn loaded(rows: Vec<EvalRow>) -> Self {
        Self {
            rows: TableRows::Loaded(rows),
            ..Self::default()
        }
    }

    pub(crate) fn stored(rows: StoredRows, version: Arc<()>) -> Self {
        Self {
            version,
            rows: TableRows::Stored(rows),
            indexes: Mutex::default(),
        }
    }

    pub(crate) fn rows(&self) -> Result<Cow<'_, [EvalRow]>, ExecutionError> {
        match &self.rows {
            TableRows::Loaded(rows) => Ok(Cow::Borrowed(rows)),
            TableRows::Stored(rows) => Self::materialize(rows).map(Cow::Owned),
        }
    }

    pub(crate) fn identities(&self) -> RowIdentities {
        match &self.rows {
            TableRows::Loaded(rows) => {
                RowIdentities::Existing(rows.iter().map(|row| row.id().clone()).collect())
            }
            TableRows::Stored(rows) => rows.identities(),
        }
    }

    fn materialize(rows: &StoredRows) -> Result<Vec<EvalRow>, ExecutionError> {
        (0..rows.len())
            .map(|index| {
                rows.row(index)
                    .map(|row| row.expect("index comes from the same row count"))
            })
            .collect()
    }

    fn edit(&mut self) -> Result<&mut Vec<EvalRow>, ExecutionError> {
        if let TableRows::Stored(rows) = &self.rows {
            self.rows = TableRows::Loaded(Self::materialize(rows)?);
        }
        self.version = Arc::new(());
        self.indexes.get_mut().unwrap().clear();
        let TableRows::Loaded(rows) = &mut self.rows else {
            unreachable!()
        };
        Ok(rows)
    }

    fn len(&self) -> usize {
        match &self.rows {
            TableRows::Loaded(rows) => rows.len(),
            TableRows::Stored(rows) => rows.len(),
        }
    }

    fn row(&self, index: usize) -> Result<Option<EvalRow>, ExecutionError> {
        match &self.rows {
            TableRows::Loaded(rows) => Ok(rows.get(index).cloned()),
            TableRows::Stored(rows) => rows.row(index),
        }
    }

    fn lookup(
        &self,
        column: usize,
        value: &EncodedScalar,
    ) -> Result<LookupPositions, ExecutionError> {
        match &self.rows {
            TableRows::Stored(rows) => rows.positions(column, value),
            TableRows::Loaded(rows) => Ok(LookupPositions::Loaded(
                self.index(rows, column)
                    .get(value)
                    .cloned()
                    .unwrap_or_default(),
            )),
        }
    }

    fn index(&self, rows: &[EvalRow], column: usize) -> Arc<EqualityIndex> {
        if let Some(index) = self.indexes.lock().unwrap().get(&column) {
            return index.clone();
        }

        // Build from this immutable row version without serializing scans of
        // other columns. Concurrent builders may share the first publication.
        let mut index = EqualityIndex::new();
        for (position, row) in rows.iter().enumerate() {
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
