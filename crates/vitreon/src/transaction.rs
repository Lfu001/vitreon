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
    AbortCause, Bound, CommitError, EncodedParams, EncodedScalar, ExecutionError, Params,
    Predicate, Prepared, ReadError, ReadOperation, RecordError, ScalarValue, SubmitError,
    TicketError, WriteOperation,
    concurrency::{Lease, Owner, RowId},
    database::{Admission, Data, Store},
    schema::Invariant,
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
pub struct Transaction<S> {
    store: Arc<Store>,
    base: Arc<Data>,
    context: Arc<RecordContext>,
    attempt: Attempt,
    replay: Option<Vec<Command>>,
    retry_policy: RetryPolicy,
    retries_left: u32,
    lease: Option<Lease>,
    identities: HashMap<u64, i64>,
    aborted: Option<AbortCause>,
    schema: Invariant<S>,
}

impl<S> Transaction<S> {
    pub(crate) fn new(store: Arc<Store>, read_only: bool, retry_policy: RetryPolicy) -> Self {
        let base = store.snapshot();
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
            schema: PhantomData,
        }
    }

    /// Start recording operations for this transaction. Only submission executes them.
    pub fn encoder(&self) -> CommandEncoder<S> {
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
    ///
    /// A locking selection or mutation may wait for another transaction.
    /// After the wait, the attempt is checked for intervening commits before
    /// proceeding with later commands or reporting an execution error.
    /// Dropping an in-progress submission aborts the transaction and releases
    /// locks. Execution failure also aborts the transaction and discards every
    /// staged write.
    pub async fn submit(&mut self, buffer: CommandBuffer) -> Result<(), SubmitError> {
        if !Arc::ptr_eq(&self.context, &buffer.context) {
            return Err(SubmitError::WrongTransaction);
        }
        let lease = self.take_lease().map_err(submit_abort)?;
        let result = self.run_attempt(&lease, &buffer.recorded, false).await;
        if let Err(cause) = result {
            self.replay = None;
            self.aborted = Some(cause.clone());
            return Err(submit_abort(cause));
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
    ) -> Result<(), AbortCause> {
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
    pub async fn readback<R: Send + Sync + 'static>(
        &mut self,
        ticket: ReadTicket<R>,
    ) -> Result<Rows<'_, R>, ReadError> {
        if let Some(cause) = self.abort_cause() {
            return Err(match cause {
                AbortCause::Execution(cause) => ReadError::Aborted(cause),
                cause => ReadError::Serialization(cause),
            });
        }
        let rows: Vec<R> = resolve(&self.context, ticket.ticket, &mut self.attempt.reads)?;
        self.replay = None;
        Ok(Rows {
            rows: rows.into_iter(),
            tx: PhantomData,
        })
    }

    /// Commit the writes and make their outputs available.
    ///
    /// On a serialization conflict, discard the attempt and start again from a
    /// fresh snapshot if the retry policy permits it and no readback succeeded.
    /// The returned write outputs come from the successful attempt. Dropping
    /// a commit that is still waiting for a row lock discards the transaction's
    /// writes and releases its locks.
    pub async fn commit(mut self) -> Result<Committed, CommitError> {
        let lease = self.take_lease().map_err(CommitError::NotCommitted)?;
        loop {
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
                    )
                    .await
            };
            match publication {
                Admission::Granted => {
                    return Ok(Committed {
                        context: self.context,
                        writes: Mutex::new(self.attempt.writes),
                    });
                }
                Admission::Deadlock => {
                    return Err(CommitError::NotCommitted(ExecutionError::Deadlock.into()));
                }
                Admission::Stale => {
                    self.restart().map_err(CommitError::NotCommitted)?;
                    self.run_attempt(&lease, &[], true)
                        .await
                        .map_err(CommitError::NotCommitted)?;
                }
            }
        }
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
        self.base = self.store.snapshot();
        self.attempt = Attempt::new(&self.base);
        Ok(())
    }

    fn abort_cause(&self) -> Option<AbortCause> {
        self.aborted.clone().or_else(|| {
            self.lease
                .is_none()
                .then(|| ExecutionError::Canceled.into())
        })
    }

    fn take_lease(&mut self) -> Result<Lease, AbortCause> {
        self.lease.take().ok_or_else(|| {
            self.aborted
                .clone()
                .unwrap_or_else(|| ExecutionError::Canceled.into())
        })
    }
}

fn submit_abort(cause: AbortCause) -> SubmitError {
    match cause {
        AbortCause::Execution(cause) => SubmitError::Aborted(cause),
        cause => SubmitError::Serialization(cause),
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
    reads: Results,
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
    Execution(ExecutionError),
}

impl Attempt {
    fn new(base: &Data) -> Self {
        Self {
            data: base.clone(),
            reads: HashMap::new(),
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
            let mut identity = IdentitySlot {
                store: execution.store,
                command: command.id,
                identities,
            };
            let written = match &command.kind {
                Kind::Read(read) => {
                    let rows = self.read(read, execution).await?;
                    self.reads.insert(command.id, rows);
                    continue;
                }
                Kind::Write(write) => {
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
                        let result = write(&mut self.data, &mut self.access, &mut identity);
                        self.admit(execution, result).await?
                    } else {
                        skipped()
                    }
                }
                Kind::Derived { source, write } => {
                    let params = self.read(source, execution).await?;
                    let result = write(&params, &mut self.data, &mut self.access, &mut identity);
                    self.admit(execution, result).await?
                }
            };
            self.writes.insert(command.id, written);
        }
        Ok(())
    }

    async fn read<R: Send>(
        &mut self,
        read: &Read<R>,
        execution: &Execution<'_>,
    ) -> Result<R, AttemptFailure> {
        let result = read(&self.data, &mut self.access);
        self.admit(execution, result).await
    }

    async fn admit<R: Send>(
        &self,
        execution: &Execution<'_>,
        result: Result<R, ExecutionError>,
    ) -> Result<R, AttemptFailure> {
        if self.access.locked.is_none() && self.access.touched.is_empty() {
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
            .await;
        match admission {
            Admission::Granted => result.map_err(AttemptFailure::Execution),
            Admission::Stale => Err(AttemptFailure::Stale),
            Admission::Deadlock => Err(AttemptFailure::Execution(ExecutionError::Deadlock)),
        }
    }
}

pub(crate) struct IdentitySlot<'a> {
    store: &'a Store,
    command: u64,
    identities: &'a mut HashMap<u64, i64>,
}

impl IdentitySlot<'_> {
    pub(crate) fn reserve(&mut self, table: TypeId) -> Result<i64, ExecutionError> {
        match self.identities.entry(self.command) {
            std::collections::hash_map::Entry::Occupied(value) => Ok(*value.get()),
            std::collections::hash_map::Entry::Vacant(slot) => {
                let value = self.store.reserve_identity(table)?;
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
pub struct CommandEncoder<S> {
    context: Arc<RecordContext>,
    recorded: Vec<Command>,
    schema: Invariant<S>,
}

impl<S> CommandEncoder<S> {
    /// Record a bound read and return the ticket for its rows.
    ///
    /// A prepared write cannot be recorded with this method.
    ///
    /// ```compile_fail,E0277
    /// use vitreon::{Bound, CommandEncoder, Insert};
    ///
    /// #[derive(vitreon::Table, vitreon::Params)]
    /// struct Item {
    ///     #[vitreon(primary_key)]
    ///     id: i64,
    /// }
    ///
    /// fn record(encoder: &mut CommandEncoder<()>, insert: Bound<(), Item, Insert<Item>>) {
    ///     encoder.read(insert);
    /// }
    /// ```
    pub fn read<P: Params, O: ReadOperation>(
        &mut self,
        bound: Bound<S, P, O>,
    ) -> Result<ReadTicket<O::Row>, RecordError> {
        if bound.operation.locks_rows() {
            self.check_write(&bound.database)?;
        } else {
            self.check_database(&bound.database)?;
        }
        let read = Box::new(move |data: &Data, access: &mut Access| {
            execute_read(&*bound.operation, &bound.params, data, access).map(boxed)
        });
        Ok(ReadTicket {
            ticket: self.record(Kind::Read(read))?,
            row: PhantomData,
        })
    }

    /// Record a bound write and return the ticket for its committed output.
    ///
    /// The command remains recorded if its ticket is discarded.
    pub fn write<P: Params, O: WriteOperation>(
        &mut self,
        bound: Bound<S, P, O>,
    ) -> Result<WriteTicket<O::Output>, RecordError> {
        self.check_write(&bound.database)?;
        let write = Box::new(
            move |data: &mut Data, access: &mut Access, identity: &mut IdentitySlot<'_>| {
                execute_write(&*bound.operation, &bound.params, data, access, identity).map(boxed)
            },
        );
        Ok(WriteTicket {
            ticket: self.record(Kind::Write(write))?,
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
    pub fn write_if<P, O, Q, R>(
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
            ticket: self.record(command)?,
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
    pub fn write_from<P, R, O>(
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
            ticket: self.record(Kind::Derived { source, write })?,
            output: PhantomData,
        })
    }

    /// Close the encoder and return its recorded commands.
    pub fn finish(self) -> CommandBuffer {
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

    fn record(&mut self, kind: Kind) -> Result<Ticket, RecordError> {
        let id = self
            .context
            .next_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| RecordError::TooManyCommands)?;
        self.recorded.push(Command { id, kind });
        Ok(Ticket {
            id,
            context: self.context.clone(),
        })
    }
}

/// A one-use buffer to submit to the transaction that recorded it.
pub struct CommandBuffer {
    context: Arc<RecordContext>,
    recorded: Vec<Command>,
}

type Value = Box<dyn Any + Send + Sync>;
type Results = HashMap<u64, Value>;
type Read<R> = Box<dyn Fn(&Data, &mut Access) -> Result<R, ExecutionError> + Send + Sync>;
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
    access.dependencies.extend(operation.tables());
    operation.execute(data, params, &mut access.locked)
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
    Read(Read<Value>),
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
}

struct Ticket {
    id: u64,
    context: Arc<RecordContext>,
}

/// A reference to one recorded read operation and the type of row it returns.
pub struct ReadTicket<R> {
    ticket: Ticket,
    row: Invariant<R>,
}

/// A reference to one recorded write operation and the type it outputs.
pub struct WriteTicket<O> {
    ticket: Ticket,
    output: Invariant<O>,
}

/// Rows from a submitted read. Holds the transaction borrow while in use.
pub struct Rows<'tx, R> {
    rows: IntoIter<R>,
    tx: PhantomData<&'tx mut ()>,
}

impl<R> Rows<'_, R> {
    /// Return the next row, or `None` at the end of the results.
    pub async fn try_next(&mut self) -> Result<Option<R>, ReadError> {
        Ok(self.rows.next())
    }
}

/// A successfully committed transaction and its write outputs.
pub struct Committed {
    context: Arc<RecordContext>,
    writes: Mutex<Results>,
}

impl Committed {
    /// Retrieve the output of a write in this transaction.
    ///
    /// Lookup errors only describe the supplied ticket. The transaction has
    /// already committed and its writes remain applied.
    pub fn output<O: Send + Sync + 'static>(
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
