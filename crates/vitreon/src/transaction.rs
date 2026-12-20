use std::{
    any::{Any, TypeId},
    collections::{HashMap, HashSet},
    marker::PhantomData,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    vec::IntoIter,
};

use crate::{
    AbortCause, AccessMode, BatchedError, Bound, CommitError, EncodedParams, EncodedScalar,
    ExecutionError, Params, Predicate, Prepared, ReadError, ReadOperation, RecordError, RequestId,
    ScalarValue, StreamError, StreamOptions, SubmitError, TicketError, WriteOperation,
    concurrency::{Lease, Owner, RowId},
    database::{Admission, Data, Store},
    persistent::RequestLease,
    schema::Invariant,
    stream::{Cursor, ScanWork},
};

mod scoped;

pub use scoped::{
    CommandError, Commands, Committed, Completion, NamedOutputs, PendingWrites,
    ScopedBatchedReadTicket, ScopedReadTicket, Submitted, TransactionError, Tx,
};

/// The maximum number of automatic retries for a transaction.
///
/// The default allows three retries after the initial attempt. A policy of zero
/// retries disables automatic replay. Retries apply to serialization conflicts
/// before successful readback and do not repeat a transaction after an execution
/// failure or an unknown commit outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    max_retries: u32,
}

impl RetryPolicy {
    /// Set the maximum number of retries after the initial attempt.
    pub const fn new(max_retries: u32) -> Self {
        Self { max_retries }
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::new(3)
    }
}

/// A serializable transaction. Each attempt sees one snapshot and its own writes.
///
/// Until a readback succeeds, a conflicting attempt can be discarded and the
/// submitted commands rerun against a fresh snapshot. Readback gives the
/// application control of any subsequent retry.
pub(crate) struct Transaction<S> {
    store: Arc<Store>,
    base: Arc<Data>,
    context: Arc<RecordContext>,
    attempt: Attempt,
    replay: Option<Vec<Command>>,
    retry_policy: RetryPolicy,
    retries_left: u32,
    lease: Option<Lease>,
    identities: HashMap<u64, i64>,
    aborted: Option<TransactionAbort>,
    incomplete_read: bool,
    request: Option<RequestLease>,
    schema: Invariant<S>,
}

impl<S> Transaction<S> {
    pub(crate) fn new(
        store: Arc<Store>,
        base: Arc<Data>,
        read_only: bool,
        retry_policy: RetryPolicy,
        request: Option<RequestLease>,
    ) -> Self {
        Self {
            context: Arc::new(RecordContext {
                database: store.identity.clone(),
                next_id: AtomicU64::new(0),
                read_only,
            }),
            attempt: Attempt::new(&base),
            base,
            lease: Some(Lease::new(store.clone())),
            store,
            replay: Some(Vec::new()),
            retry_policy,
            retries_left: retry_policy.max_retries,
            identities: HashMap::new(),
            aborted: None,
            incomplete_read: false,
            request,
            schema: PhantomData,
        }
    }

    /// Identify the persistent commit before awaiting its result.
    ///
    /// A transaction begun on a read-write persistent handle has an ID.
    /// Commits that submit writes publish a completion record. Transactions
    /// with only reads finish without publishing one.
    pub(crate) fn request_id(&self) -> Option<RequestId> {
        self.request.as_ref().map(|request| request.id)
    }

    /// Start recording operations for this transaction. Only submission executes them.
    pub(crate) fn encoder(&self) -> CommandEncoder<S> {
        CommandEncoder {
            context: self.context.clone(),
            recorded: Vec::new(),
            schema: PhantomData,
        }
    }

    /// Execute a command buffer in its recorded order for the current attempt.
    ///
    /// A successful submission appends these commands to the transaction's
    /// execution sequence. Automatic retry executes that sequence again with
    /// the same bound parameters and newly evaluated reads and writes.
    /// An ordinary [batched read](CommandEncoder::read_batched) captures its
    /// inputs during submission and may finish evaluation later.
    ///
    /// A locking selection or mutation may wait for another transaction.
    /// After the wait, the attempt is checked for intervening commits before
    /// proceeding with later commands or reporting an execution error.
    /// Dropping an in-progress submission aborts the transaction and releases
    /// locks. Execution failure also aborts the transaction and discards every
    /// staged write.
    /// A wait cycle can abort with [ExecutionError::Deadlock]. A buffer
    /// from a different transaction returns [SubmitError::WrongTransaction]
    /// before executing commands.
    /// [`submit_batched`](Self::submit_batched) reports batched work limits
    /// and stream cancellation directly.
    #[cfg(test)]
    pub(crate) async fn submit(&mut self, buffer: CommandBuffer) -> Result<(), SubmitError> {
        self.submit_batched(buffer)
            .await
            .map_err(|error| match error {
                BatchedError::Submit(error) => error,
                BatchedError::Stream(error) => SubmitError::Aborted(error.into_execution_error()),
                _ => unreachable!("submission errors"),
            })
    }

    /// Submit a buffer and report batched work limits and cancellation directly.
    ///
    /// Accepts ordinary commands and batched reads in the same buffer.
    /// See [`submit`](Self::submit) for order and locking guarantees.
    pub(crate) async fn submit_batched(
        &mut self,
        buffer: CommandBuffer,
    ) -> Result<(), BatchedError> {
        if !Arc::ptr_eq(&self.context, &buffer.context) {
            return Err(SubmitError::WrongTransaction.into());
        }
        self.verify().map_err(TransactionAbort::submit_error)?;
        let lease = self.take_lease().map_err(TransactionAbort::submit_error)?;
        let result = self
            .run_attempt(&lease, &buffer.recorded, false)
            .await
            .and_then(|()| {
                self.store
                    .check_running()
                    .map_err(|error| AbortCause::from(ExecutionError::Storage(error)).into())
            });
        if let Err(cause) = result {
            self.replay = None;
            self.aborted = Some(cause.clone());
            return Err(cause.submit_error());
        }
        if let Some(replay) = &mut self.replay {
            replay.extend(buffer.recorded);
        }
        self.lease = Some(lease);
        Ok(())
    }

    async fn run_attempt(
        &mut self,
        lease: &Lease,
        commands: &[Command],
        mut replayed: bool,
    ) -> Result<(), TransactionAbort> {
        loop {
            let replay = if replayed {
                self.replay.as_deref().expect("restart verified replay")
            } else {
                &[]
            };
            let execution = Execution {
                owner: lease.owner(),
                store: &self.store,
                base: &self.base,
            };
            let result = self
                .attempt
                .run(
                    replay.iter().chain(commands),
                    &execution,
                    &mut self.identities,
                )
                .await;
            match result {
                Ok(()) => return Ok(()),
                Err(AttemptFailure::Execution(error)) => return Err(error.into()),
                Err(AttemptFailure::Stale) => {
                    self.restart()?;
                    replayed = true;
                }
            }
        }
    }

    /// Retrieve the row stream for a submitted read on this transaction.
    ///
    /// A successful call disables automatic replay for the transaction, even
    /// if the stream is empty or the application drops it without reading rows.
    /// The rows describe the attempt at that command's position in the submitted
    /// sequence. If a later conflict prevents commit, begin a fresh transaction
    /// and repeat the read and any application decisions that depended on it.
    /// A rejected ticket returns [ReadError::Ticket] without disabling replay.
    pub(crate) async fn readback<R: Send + Sync + 'static>(
        &mut self,
        ticket: ReadTicket<R>,
    ) -> Result<Rows<'_, R>, ReadError> {
        if let Some(cause) = self.abort_cause() {
            return Err(read_abort(cause.into_legacy()));
        }
        self.verify()
            .map_err(|cause| read_abort(cause.into_legacy()))?;
        let ReadRows::Buffered(rows) = self.take_read(ticket)? else {
            unreachable!("eager reads are buffered");
        };
        Ok(Rows {
            rows,
            store: self.store.clone(),
            tx: PhantomData,
        })
    }

    /// Open the stream for a submitted batched read.
    ///
    /// Opening a stream disables automatic replay. The stream holds the
    /// transaction borrow until it is consumed or dropped. Dropping the
    /// stream before observing its end aborts the transaction. Even after
    /// the last nonempty batch, fetch again until [BatchedRows::try_next_batch]
    /// returns `Ok(None)`. See [crate::Database::backup] for a complete example.
    pub(crate) async fn readback_batched<R: Send + Sync + 'static>(
        &mut self,
        ticket: BatchedReadTicket<R>,
    ) -> Result<BatchedRows<'_, R>, BatchedError> {
        if let Some(cause) = self.abort_cause() {
            return Err(cause.read_error());
        }
        self.verify().map_err(TransactionAbort::read_error)?;
        let rows = self.take_read(ticket.read).map_err(ReadError::from)?;
        self.incomplete_read = true;
        Ok(BatchedRows::new(
            rows,
            self.store.clone(),
            ticket.options,
            ReadAbort {
                cause: &mut self.aborted,
                lease: &mut self.lease,
                attempt: &mut self.attempt,
                base: &self.base,
                incomplete: &mut self.incomplete_read,
            },
        ))
    }

    fn take_read<R: Send + Sync + 'static>(
        &mut self,
        ticket: ReadTicket<R>,
    ) -> Result<ReadRows<R>, TicketError> {
        if !Arc::ptr_eq(&self.context, &ticket.ticket.context) {
            return Err(TicketError::WrongTransaction);
        }
        let rows = self
            .attempt
            .reads
            .remove(&ticket.ticket.id)
            .ok_or(TicketError::NotSubmitted)?;
        let rows = *rows
            .into_value()
            .downcast::<ReadRows<R>>()
            .expect("the command and ticket share a row type");
        self.replay = None;
        Ok(rows)
    }

    /// Commit the writes and make their outputs available.
    ///
    /// On a serialization conflict, discard the attempt and start again from a
    /// fresh snapshot if the retry policy permits it and no readback succeeded.
    /// The returned write outputs come from the successful attempt. Dropping
    /// a commit that is still waiting for a row lock discards the transaction's
    /// writes and releases its locks. Once persistent publication starts it
    /// runs to completion without another await point. Save the request ID
    /// before waiting if the response may be lost.
    ///
    /// [CommitError::NotCommitted] reports a known abort. An
    /// [AbortCause::Conflict] requires a fresh transaction after readback.
    /// For [CommitError::OutcomeUnknown], check [crate::Database::request_status]
    /// before considering a retry.
    ///
    /// [`commit_batched`](Self::commit_batched) reports batched work limits
    /// and stream cancellation directly.
    #[cfg(test)]
    pub(crate) async fn commit(self) -> Result<ManualCommit, CommitError> {
        self.commit_batched().await.map_err(|error| match error {
            BatchedError::Commit(error) => error,
            BatchedError::Stream(error) => {
                CommitError::NotCommitted(error.into_execution_error().into())
            }
            _ => unreachable!("commit errors"),
        })
    }

    /// Commit and report batched work limits and cancellation directly.
    ///
    /// A submitted batched read is checked before publication, even when it
    /// was never opened. See [`commit`](Self::commit) for retry guarantees.
    pub(crate) async fn commit_batched(mut self) -> Result<ManualCommit, BatchedError> {
        self.verify().map_err(TransactionAbort::commit_error)?;
        let lease = self.take_lease().map_err(TransactionAbort::commit_error)?;
        loop {
            self.attempt
                .finish_pending()
                .map_err(|error| TransactionAbort::from(error).commit_error())?;
            let publication = if self.attempt.writes.is_empty() {
                Admission::Granted
            } else {
                self.store
                    .publish(
                        lease.owner(),
                        &self.base,
                        &self.attempt.access.dependencies,
                        &self.attempt.data,
                        &self.attempt.access.touched,
                        self.request_id(),
                    )
                    .await?
            };
            match publication {
                Admission::Granted => {
                    if let Err(error) = self.store.check_running() {
                        return Err(
                            if self.request_id().is_some() && !self.attempt.writes.is_empty() {
                                CommitError::OutcomeUnknown(Box::new(error))
                            } else {
                                CommitError::NotCommitted(ExecutionError::Storage(error).into())
                            }
                            .into(),
                        );
                    }
                    return Ok(ManualCommit {
                        context: self.context,
                        writes: Mutex::new(self.attempt.writes),
                    });
                }
                Admission::Deadlock => {
                    return Err(CommitError::NotCommitted(ExecutionError::Deadlock.into()).into());
                }
                Admission::Stale => {
                    self.restart().map_err(CommitError::NotCommitted)?;
                    self.run_attempt(&lease, &[], true)
                        .await
                        .map_err(TransactionAbort::commit_error)?;
                }
            }
        }
    }

    fn verify(&mut self) -> Result<(), TransactionAbort> {
        if let Err(error) = self.store.verify() {
            let cause = TransactionAbort::from(StreamError::Execution(error.into()));
            self.aborted = Some(cause.clone());
            self.lease.take();
            return Err(cause);
        }
        Ok(())
    }

    fn restart(&mut self) -> Result<(), AbortCause> {
        if self.replay.is_none() {
            return Err(AbortCause::Conflict);
        }
        if self.retries_left == 0 {
            return Err(AbortCause::RetryLimitExceeded {
                max_retries: self.retry_policy.max_retries,
            });
        }
        self.retries_left -= 1;
        self.base = self.store.snapshot(&self.base);
        self.attempt = Attempt::new(&self.base);
        Ok(())
    }

    fn abort_cause(&self) -> Option<TransactionAbort> {
        self.aborted
            .clone()
            .or_else(|| self.incomplete_read.then(|| StreamError::Canceled.into()))
            .or_else(|| {
                self.lease
                    .is_none()
                    .then(|| AbortCause::from(ExecutionError::Canceled).into())
            })
    }

    fn take_lease(&mut self) -> Result<Lease, TransactionAbort> {
        if let Some(cause) = self.abort_cause() {
            self.lease.take();
            return Err(cause);
        }
        Ok(self
            .lease
            .take()
            .expect("an active transaction owns its lease"))
    }
}

fn submit_abort(cause: AbortCause) -> SubmitError {
    match cause {
        AbortCause::Execution(cause) => SubmitError::Aborted(cause),
        cause => SubmitError::Serialization(cause),
    }
}

fn read_abort(cause: AbortCause) -> ReadError {
    match cause {
        AbortCause::Execution(cause) => ReadError::Aborted(cause),
        cause => ReadError::Serialization(cause),
    }
}

#[derive(Clone)]
enum TransactionAbort {
    Ordinary(AbortCause),
    Stream(StreamError),
}

impl From<AbortCause> for TransactionAbort {
    fn from(cause: AbortCause) -> Self {
        Self::Ordinary(cause)
    }
}

impl From<StreamError> for TransactionAbort {
    fn from(error: StreamError) -> Self {
        match error {
            StreamError::Execution(error) => Self::Ordinary(error.into()),
            error => Self::Stream(error),
        }
    }
}

impl TransactionAbort {
    fn into_legacy(self) -> AbortCause {
        match self {
            Self::Ordinary(cause) => cause,
            Self::Stream(error) => error.into_execution_error().into(),
        }
    }

    fn submit_error(self) -> BatchedError {
        match self {
            Self::Ordinary(cause) => submit_abort(cause).into(),
            Self::Stream(error) => error.into(),
        }
    }

    fn read_error(self) -> BatchedError {
        match self {
            Self::Ordinary(cause) => read_abort(cause).into(),
            Self::Stream(error) => error.into(),
        }
    }

    fn commit_error(self) -> BatchedError {
        match self {
            Self::Ordinary(cause) => CommitError::NotCommitted(cause).into(),
            Self::Stream(error) => error.into(),
        }
    }
}

#[derive(Default)]
struct Access {
    dependencies: HashSet<TypeId>,
    locked: Option<HashSet<RowId>>,
    touched: HashSet<RowId>,
}

struct Attempt {
    data: Data,
    reads: HashMap<u64, Box<dyn StoredRead>>,
    pending: Vec<u64>,
    writes: Results,
    access: Access,
}

struct Execution<'a> {
    owner: Owner,
    store: &'a Store,
    base: &'a Data,
}

enum AttemptFailure {
    Stale,
    Execution(StreamError),
}

impl Attempt {
    fn new(base: &Data) -> Self {
        Self {
            data: base.clone(),
            reads: HashMap::new(),
            pending: Vec::new(),
            writes: HashMap::new(),
            access: Access::default(),
        }
    }

    async fn run<'command>(
        &mut self,
        commands: impl Iterator<Item = &'command Command>,
        execution: &Execution<'_>,
        identities: &mut HashMap<u64, i64>,
    ) -> Result<(), AttemptFailure> {
        for command in commands {
            execution.pin(&command.read_tables, false).await?;
            let mut identity = IdentitySlot::Transaction {
                store: execution.store,
                view: execution.base,
                command: command.id,
                identities,
            };
            let written = match &command.kind {
                Kind::Read { read, deferred } => {
                    let rows = self.read(read, execution).await?;
                    if *deferred {
                        self.pending.push(command.id);
                    }
                    self.reads.insert(command.id, rows);
                    continue;
                }
                Kind::Write(write) => {
                    execution.pin(&command.write_tables, true).await?;
                    let result = write(&mut self.data, &mut self.access, &mut identity);
                    self.admit(execution, result).await?
                }
                Kind::Conditional {
                    predicate,
                    write,
                    skipped,
                } => {
                    let condition = self.read(predicate, execution).await?;
                    if condition {
                        execution.pin(&command.write_tables, true).await?;
                        let result = write(&mut self.data, &mut self.access, &mut identity);
                        self.admit(execution, result).await?
                    } else {
                        skipped()
                    }
                }
                Kind::Derived { source, write } => {
                    let params = self.read(source, execution).await?;
                    execution.pin(&command.write_tables, true).await?;
                    let result = write(&params, &mut self.data, &mut self.access, &mut identity);
                    self.admit(execution, result).await?
                }
            };
            self.writes.insert(command.id, written);
        }
        Ok(())
    }

    fn finish_pending(&mut self) -> Result<(), StreamError> {
        for id in self.pending.drain(..) {
            if let Some(mut rows) = self.reads.remove(&id) {
                rows.finish()?;
            }
        }
        Ok(())
    }

    async fn read<R: Send, E: Send + Into<StreamError>>(
        &mut self,
        read: &Read<R, E>,
        execution: &Execution<'_>,
    ) -> Result<R, AttemptFailure> {
        let result = read(&self.data, &mut self.access);
        self.admit(execution, result).await
    }

    async fn admit<R: Send, E: Send + Into<StreamError>>(
        &self,
        execution: &Execution<'_>,
        result: Result<R, E>,
    ) -> Result<R, AttemptFailure> {
        let result = result.map_err(Into::into);
        if matches!(
            result,
            Err(StreamError::Execution(ExecutionError::Storage(_)))
        ) || self.access.locked.is_none() && self.access.touched.is_empty()
        {
            return result.map_err(AttemptFailure::Execution);
        }
        // Validate after waiting before delivering a result or a tentative
        // error. An admitted locking read precedes commands that consume it.
        let admission = execution
            .store
            .admit(
                execution.owner,
                execution.base,
                &self.access.dependencies,
                self.access.locked.as_ref(),
                &self.access.touched,
                result.is_ok(),
            )
            .await
            .map_err(|error| AttemptFailure::Execution(error.into()))?;
        match admission {
            Admission::Granted => result.map_err(AttemptFailure::Execution),
            Admission::Stale => Err(AttemptFailure::Stale),
            Admission::Deadlock => Err(AttemptFailure::Execution(ExecutionError::Deadlock.into())),
        }
    }
}

impl Execution<'_> {
    async fn pin(&self, tables: &[TypeId], writing: bool) -> Result<(), AttemptFailure> {
        self.store
            .pin_schema(self.owner, self.base, tables, writing)
            .await
            .map_err(|error| AttemptFailure::Execution(error.into()))
    }
}

pub(crate) enum IdentitySlot<'a> {
    Transaction {
        store: &'a Store,
        view: &'a Data,
        command: u64,
        identities: &'a mut HashMap<u64, i64>,
    },
    Migration,
}

impl IdentitySlot<'_> {
    pub(crate) fn reserve(&mut self, table: TypeId) -> Result<i64, ExecutionError> {
        let Self::Transaction {
            store,
            view,
            command,
            identities,
        } = self
        else {
            unreachable!("migration outputs cannot reserve generated identities");
        };
        match identities.entry(*command) {
            std::collections::hash_map::Entry::Occupied(value) => Ok(*value.get()),
            std::collections::hash_map::Entry::Vacant(slot) => {
                let value = store.reserve_identity(view, table)?;
                slot.insert(value);
                Ok(value)
            }
        }
    }
}

struct RecordContext {
    database: Arc<()>,
    next_id: AtomicU64,
    read_only: bool,
}

/// Records prepared operations without accessing the database.
pub(crate) struct CommandEncoder<S> {
    context: Arc<RecordContext>,
    recorded: Vec<Command>,
    schema: Invariant<S>,
}

impl<S> CommandEncoder<S> {
    /// Record a bound read and return the ticket for its rows.
    ///
    pub(crate) fn read<P: Params, O: ReadOperation>(
        &mut self,
        bound: Bound<S, P, O>,
    ) -> Result<ReadTicket<O::Row>, RecordError> {
        self.record_read(bound, None)
    }

    /// Record a bounded, typed result stream and return its read ticket.
    ///
    /// The attempt captures the read's input at this position in the command
    /// sequence. Ordinary reads evaluate on demand during readback and can
    /// report execution errors after yielding rows. Sorting can require
    /// examining the input before any rows are returned.
    ///
    /// A locking read evaluates and acquires its locks during submission.
    /// An unopened non-locking read is checked before commit, even when its
    /// ticket was discarded. Opening any stream disables automatic replay.
    /// Dropping an opened batched stream before observing its normal end
    /// aborts the transaction. Use [`Transaction::readback_batched`] to open
    /// the stream and confirm its completion before committing.
    pub(crate) fn read_batched<P: Params, O: ReadOperation>(
        &mut self,
        bound: Bound<S, P, O>,
        options: StreamOptions,
    ) -> Result<BatchedReadTicket<O::Row>, RecordError> {
        let read = self.record_read(bound, Some(options))?;
        Ok(BatchedReadTicket { read, options })
    }

    fn record_read<P: Params, O: ReadOperation>(
        &mut self,
        bound: Bound<S, P, O>,
        options: Option<StreamOptions>,
    ) -> Result<ReadTicket<O::Row>, RecordError> {
        let locks_rows = !O::Access::READ_ONLY;
        if locks_rows {
            self.check_write(&bound.database)?;
        } else {
            self.check_database(&bound.database)?;
        }

        let params = Arc::new(bound.params);
        let deferred = options.filter(|_| !locks_rows);
        let tables = bound.operation.tables();
        let read: Read<Box<dyn StoredRead>, StreamError> = Box::new(move |data, access| {
            let rows = if let Some(options) = deferred {
                access.dependencies.extend(bound.operation.tables());
                ReadRows::Deferred {
                    cursor: bound.operation.clone().cursor(),
                    data: data.clone(),
                    params: params.clone(),
                    work: options.work(),
                }
            } else {
                let mut work = options.map_or_else(ScanWork::default, StreamOptions::work);
                let rows =
                    execute_read_with_work(&*bound.operation, &params, data, access, &mut work)?;
                ReadRows::Buffered(rows.into_iter())
            };
            Ok(Box::new(rows))
        });
        Ok(ReadTicket {
            ticket: self.record(
                Kind::Read {
                    read,
                    deferred: deferred.is_some(),
                },
                tables,
                Vec::new(),
            )?,
            row: PhantomData,
        })
    }

    /// Record a bound write and return the ticket for its committed output.
    ///
    /// The command remains recorded if its ticket is discarded.
    /// Resolve a retained ticket with [ManualCommit::output]. Ordinary inserts,
    /// upserts, updates and deletes return a `u64` row count. Updates count
    /// matched rows. An [identity insert](crate::IdentityInsert) returns
    /// the generated `i64` key.
    pub(crate) fn write<P: Params, O: WriteOperation>(
        &mut self,
        bound: Bound<S, P, O>,
    ) -> Result<WriteTicket<O::Output>, RecordError> {
        self.check_write(&bound.database)?;
        let tables = bound.operation.tables();
        let write = Box::new(
            move |data: &mut Data, access: &mut Access, identity: &mut IdentitySlot<'_>| {
                execute_write(&*bound.operation, &bound.params, data, access, identity).map(boxed)
            },
        );
        Ok(WriteTicket {
            ticket: self.record(Kind::Write(write), Vec::new(), tables)?,
            output: PhantomData,
        })
    }

    /// Record a write guarded by a bound Boolean query.
    ///
    /// Evaluate the query at this position in the command sequence during every
    /// attempt. If any row is TRUE, execute the write and return `Some(output)`
    /// after commit. A locking condition completes its wait before evaluating
    /// the write. If the query is empty or every row is FALSE or NULL, skip
    /// the write and return `None`. An execution error in the query aborts the
    /// transaction. Both operations must be prepared on the same database as
    /// the transaction.
    pub(crate) fn write_if<P, O, Q, R>(
        &mut self,
        condition: Bound<S, Q, R>,
        bound: Bound<S, P, O>,
    ) -> Result<WriteTicket<Option<O::Output>>, RecordError>
    where
        P: Params,
        O: WriteOperation,
        Q: Params,
        R: ReadOperation,
        R::Row: Predicate,
    {
        self.check_database(&condition.database)?;
        self.check_write(&bound.database)?;
        let read_tables = condition.operation.tables();
        let write_tables = bound.operation.tables();
        let predicate = Box::new(move |data: &Data, access: &mut Access| {
            let rows = execute_read(&*condition.operation, &condition.params, data, access)?;
            Ok(rows.into_iter().any(|row| row.__into_truth() == Some(true)))
        });
        let write = Box::new(
            move |data: &mut Data, access: &mut Access, identity: &mut IdentitySlot<'_>| {
                execute_write(&*bound.operation, &bound.params, data, access, identity)
                    .map(|output| boxed(Some(output)))
            },
        );
        let command = Kind::Conditional {
            predicate,
            write,
            skipped: || boxed(None::<O::Output>),
        };
        Ok(WriteTicket {
            ticket: self.record(command, read_tables, write_tables)?,
            output: PhantomData,
        })
    }

    /// Record a write whose scalar parameter is calculated by a bound query.
    ///
    /// Prepare the write with a [`crate::ParamLayout`] for the query's scalar
    /// type. On each attempt, evaluate the query at this position in the
    /// command sequence and use its single row as the write parameter. A query
    /// returning zero or multiple rows aborts with
    /// [`ExecutionError::WriteSourceCardinality`]. A single NULL row supplies a
    /// NULL value to the write. A locking query completes its wait before the
    /// write runs. Both operations must belong to this database.
    pub(crate) fn write_from<P, R, O>(
        &mut self,
        source: Bound<S, P, R>,
        write: &Prepared<S, R::Row, O>,
    ) -> Result<WriteTicket<O::Output>, RecordError>
    where
        P: Params,
        R: ReadOperation,
        R::Row: ScalarValue,
        O: WriteOperation,
    {
        self.check_database(&source.database)?;
        self.check_write(&write.database)?;
        let read_tables = source.operation.tables();
        let write_tables = write.operation.tables();
        let source = Box::new(move |data: &Data, access: &mut Access| {
            let mut rows = execute_read(&*source.operation, &source.params, data, access)?;
            if rows.len() != 1 {
                return Err(ExecutionError::WriteSourceCardinality { actual: rows.len() });
            }
            let value = rows.pop().expect("the query returned one row");
            Ok(EncodedParams::Scalars(vec![EncodedScalar::new(value)]))
        });
        let operation = write.operation.clone();
        let write = Box::new(
            move |params: &EncodedParams,
                  data: &mut Data,
                  access: &mut Access,
                  identity: &mut IdentitySlot<'_>| {
                execute_write(&*operation, params, data, access, identity).map(boxed)
            },
        );
        Ok(WriteTicket {
            ticket: self.record(Kind::Derived { source, write }, read_tables, write_tables)?,
            output: PhantomData,
        })
    }

    /// Close the encoder and return its recorded commands.
    pub(crate) fn finish(self) -> CommandBuffer {
        CommandBuffer {
            context: self.context,
            recorded: self.recorded,
        }
    }

    fn check_database(&self, database: &Arc<()>) -> Result<(), RecordError> {
        if Arc::ptr_eq(&self.context.database, database) {
            Ok(())
        } else {
            Err(RecordError::WrongDatabase)
        }
    }

    fn check_write(&self, database: &Arc<()>) -> Result<(), RecordError> {
        self.check_database(database)?;
        if self.context.read_only {
            return Err(RecordError::ReadOnly);
        }
        Ok(())
    }

    fn record(
        &mut self,
        kind: Kind,
        read_tables: Vec<TypeId>,
        write_tables: Vec<TypeId>,
    ) -> Result<Ticket, RecordError> {
        let id = self
            .context
            .next_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| RecordError::TooManyCommands)?;
        self.recorded.push(Command {
            id,
            kind,
            read_tables,
            write_tables,
        });
        Ok(Ticket {
            id,
            context: self.context.clone(),
        })
    }
}

/// A one-use buffer to submit to the transaction that recorded it.
pub(crate) struct CommandBuffer {
    context: Arc<RecordContext>,
    recorded: Vec<Command>,
}

type Value = Box<dyn Any + Send + Sync>;
type Results = HashMap<u64, Value>;
type Read<R, E = ExecutionError> = Box<dyn Fn(&Data, &mut Access) -> Result<R, E> + Send + Sync>;
type Write = Box<
    dyn Fn(&mut Data, &mut Access, &mut IdentitySlot<'_>) -> Result<Value, ExecutionError>
        + Send
        + Sync,
>;

type DerivedWrite = Box<
    dyn Fn(
            &EncodedParams,
            &mut Data,
            &mut Access,
            &mut IdentitySlot<'_>,
        ) -> Result<Value, ExecutionError>
        + Send
        + Sync,
>;

fn boxed<T: Send + Sync + 'static>(value: T) -> Value {
    Box::new(value)
}

fn execute_read<O: ReadOperation>(
    operation: &O,
    params: &EncodedParams,
    data: &Data,
    access: &mut Access,
) -> Result<Vec<O::Row>, ExecutionError> {
    execute_read_with_work(operation, params, data, access, &mut ScanWork::default())
        .map_err(StreamError::into_execution_error)
}

fn execute_read_with_work<O: ReadOperation>(
    operation: &O,
    params: &EncodedParams,
    data: &Data,
    access: &mut Access,
    work: &mut ScanWork,
) -> Result<Vec<O::Row>, StreamError> {
    access.dependencies.extend(operation.tables());
    operation.execute(data, params, &mut access.locked, work)
}

fn execute_write<O: WriteOperation>(
    operation: &O,
    params: &EncodedParams,
    data: &mut Data,
    access: &mut Access,
    identity: &mut IdentitySlot<'_>,
) -> Result<O::Output, ExecutionError> {
    let tables = operation.tables();
    access.dependencies.extend(tables.iter().copied());
    let value = operation.execute(data, params, identity, &mut access.touched)?;
    for table in tables {
        data.validate(table, &mut access.dependencies)?;
    }
    Ok(value)
}

enum Kind {
    Read {
        read: Read<Box<dyn StoredRead>, StreamError>,
        deferred: bool,
    },
    Write(Write),
    Conditional {
        predicate: Read<bool>,
        write: Write,
        skipped: fn() -> Value,
    },
    Derived {
        source: Read<EncodedParams>,
        write: DerivedWrite,
    },
}

struct Command {
    id: u64,
    kind: Kind,
    read_tables: Vec<TypeId>,
    write_tables: Vec<TypeId>,
}

struct Ticket {
    id: u64,
    context: Arc<RecordContext>,
}

/// A reference to one recorded read operation and the type of row it returns.
pub(crate) struct ReadTicket<R> {
    ticket: Ticket,
    row: Invariant<R>,
}

/// A reference to one recorded batched read and the type of row it returns.
pub(crate) struct BatchedReadTicket<R> {
    read: ReadTicket<R>,
    options: StreamOptions,
}

/// A reference to one recorded write operation and the type it outputs.
pub(crate) struct WriteTicket<O> {
    ticket: Ticket,
    output: Invariant<O>,
}

trait StoredRead: Send + Sync {
    fn finish(&mut self) -> Result<(), StreamError>;
    fn into_value(self: Box<Self>) -> Value;
}

enum ReadRows<R> {
    Buffered(IntoIter<R>),
    Deferred {
        cursor: Cursor<R>,
        data: Data,
        params: Arc<EncodedParams>,
        work: ScanWork,
    },
}

impl<R> ReadRows<R> {
    fn next(&mut self) -> Result<Option<R>, StreamError> {
        match self {
            Self::Buffered(rows) => Ok(rows.next()),
            Self::Deferred {
                cursor,
                data,
                params,
                work,
                ..
            } => cursor(data, params, work),
        }
    }
}

impl<R: Send + Sync + 'static> StoredRead for ReadRows<R> {
    fn finish(&mut self) -> Result<(), StreamError> {
        if matches!(self, Self::Deferred { .. }) {
            while self.next()?.is_some() {}
        }
        Ok(())
    }

    fn into_value(self: Box<Self>) -> Value {
        self
    }
}

struct ReadAbort<'tx> {
    cause: &'tx mut Option<TransactionAbort>,
    lease: &'tx mut Option<Lease>,
    attempt: &'tx mut Attempt,
    base: &'tx Data,
    incomplete: &'tx mut bool,
}

impl ReadAbort<'_> {
    fn abort(self, error: StreamError) {
        *self.incomplete = false;
        *self.cause = Some(error.into());
        *self.attempt = Attempt::new(self.base);
        self.lease.take();
    }

    fn complete(self) {
        *self.incomplete = false;
    }
}

/// Rows from a submitted eager read. Holds the transaction borrow while in use.
pub struct Rows<'tx, R> {
    rows: IntoIter<R>,
    store: Arc<Store>,
    tx: PhantomData<&'tx mut ()>,
}

impl<R> Rows<'_, R> {
    /// Return the next row, or `None` at the end of the results.
    pub async fn try_next(&mut self) -> Result<Option<R>, ReadError> {
        self.store
            .check_running()
            .map_err(|error| ReadError::Aborted(error.into()))?;
        Ok(self.rows.next())
    }
}

/// Rows from a submitted batched read.
///
/// A returned row or batch is provisional until normal end-of-stream is
/// observed. A terminal error aborts the transaction, discards staged writes,
/// and is returned again on subsequent fetches. Successful completion of the
/// stream does not commit the transaction.
pub struct BatchedRows<'tx, R> {
    rows: Option<ReadRows<R>>,
    store: Arc<Store>,
    failure: Option<StreamError>,
    abort: Option<ReadAbort<'tx>>,
    options: StreamOptions,
}

impl<'tx, R> BatchedRows<'tx, R> {
    fn new(
        rows: ReadRows<R>,
        store: Arc<Store>,
        options: StreamOptions,
        abort: ReadAbort<'tx>,
    ) -> Self {
        Self {
            options,
            rows: Some(rows),
            store,
            failure: None,
            abort: Some(abort),
        }
    }

    /// Fetch one row. `Ok(None)` confirms normal completion, even for no rows.
    pub async fn try_next(&mut self) -> Result<Option<R>, StreamError> {
        let next = self.step()?;
        if next.is_none() {
            self.complete();
        }
        Ok(next)
    }

    /// Fetch a nonempty batch in result order.
    ///
    /// Batches contain up to the configured number of rows. A storage failure
    /// discards the entire batch. When an evaluation error follows rows in
    /// the same batch, the next fetch reports the error. Keep fetching until `Ok(None)` to
    /// confirm normal completion.
    pub async fn try_next_batch(&mut self) -> Result<Option<Vec<R>>, StreamError> {
        let mut batch = Vec::new();
        let max_rows = self.options.batch_rows();
        while batch.len() < max_rows {
            match self.step() {
                Ok(Some(row)) => batch.push(row),
                Ok(None) if batch.is_empty() => {
                    self.complete();
                    return Ok(None);
                }
                Err(error)
                    if batch.is_empty()
                        || matches!(error, StreamError::Execution(ExecutionError::Storage(_))) =>
                {
                    return Err(error);
                }
                Ok(None) | Err(_) => break,
            }
        }
        self.check_storage()?;
        Ok(Some(batch))
    }

    /// Collect all remaining rows, returning them only after normal completion.
    ///
    /// On failure, any accumulated rows are dropped and the error is returned.
    /// Rows the application already fetched are outside this operation.
    pub async fn try_collect(mut self) -> Result<Vec<R>, StreamError> {
        let mut complete = Vec::new();
        while let Some(batch) = self.try_next_batch().await? {
            complete.extend(batch);
        }
        Ok(complete)
    }

    /// Cancel an unfinished stream and abort its transaction.
    ///
    /// Subsequent fetches return [`StreamError::Canceled`]. Canceling
    /// after observing normal completion or a terminal error has no effect.
    pub fn cancel(&mut self) {
        if self.abort.is_some() {
            self.fail(StreamError::Canceled);
        }
    }

    fn step(&mut self) -> Result<Option<R>, StreamError> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        if self.abort.is_none() {
            return Ok(None);
        }
        self.check_storage()?;
        let Some(rows) = self.rows.as_mut() else {
            return Ok(None);
        };
        match rows.next() {
            Ok(next) => {
                self.check_storage()?;
                if next.is_none() {
                    self.rows = None;
                }
                Ok(next)
            }
            Err(error) => {
                self.fail(error.clone());
                Err(error)
            }
        }
    }

    fn check_storage(&mut self) -> Result<(), StreamError> {
        if let Err(error) = self.store.check_running() {
            let error = StreamError::Execution(error.into());
            self.fail(error.clone());
            return Err(error);
        }
        Ok(())
    }

    fn fail(&mut self, error: StreamError) {
        self.rows = None;
        self.failure = Some(error.clone());
        if let Some(abort) = self.abort.take() {
            abort.abort(error);
        }
    }

    fn complete(&mut self) {
        if let Some(abort) = self.abort.take() {
            abort.complete();
        }
    }
}

impl<R> Drop for BatchedRows<'_, R> {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// A successfully committed transaction and its write outputs.
pub(crate) struct ManualCommit {
    context: Arc<RecordContext>,
    writes: Mutex<Results>,
}

impl ManualCommit {
    fn take_output<O: Send + Sync + 'static>(&mut self, ticket: WriteTicket<O>) -> O {
        resolve(&self.context, ticket.ticket, self.writes.get_mut().unwrap())
            .expect("the scoped selection contains only successfully submitted commands")
    }

    /// Retrieve the output of a write in this transaction.
    ///
    /// Lookup errors only describe the supplied ticket. The transaction has
    /// already committed and its writes remain applied.
    #[cfg(test)]
    pub(crate) fn output<O: Send + Sync + 'static>(
        &self,
        ticket: WriteTicket<O>,
    ) -> Result<O, TicketError> {
        resolve(
            &self.context,
            ticket.ticket,
            &mut self.writes.lock().unwrap(),
        )
    }
}

fn resolve<T: 'static>(
    context: &Arc<RecordContext>,
    ticket: Ticket,
    results: &mut Results,
) -> Result<T, TicketError> {
    if !Arc::ptr_eq(context, &ticket.context) {
        return Err(TicketError::WrongTransaction);
    }
    let result = results
        .remove(&ticket.id)
        .ok_or(TicketError::NotSubmitted)?;
    Ok(*result
        .downcast::<T>()
        .expect("the command and ticket share an output type"))
}
