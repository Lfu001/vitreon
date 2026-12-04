use std::{
    any::Any,
    collections::HashMap,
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
    database::{Data, Store},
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
    aborted: Option<ExecutionError>,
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
            store,
            replay: Some(Vec::new()),
            retry_policy,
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
    /// Execution failure aborts the transaction. Earlier writes in an aborted
    /// transaction are discarded, including writes from earlier buffers.
    pub async fn submit(&mut self, buffer: CommandBuffer) -> Result<(), SubmitError> {
        if !Arc::ptr_eq(&self.context, &buffer.context) {
            return Err(SubmitError::WrongTransaction);
        }
        if let Some(cause) = &self.aborted {
            return Err(SubmitError::Aborted(cause.clone()));
        }

        if let Err(cause) = self.attempt.execute(&buffer.recorded) {
            self.replay = None;
            self.aborted = Some(cause.clone());
            return Err(SubmitError::Aborted(cause));
        }
        if let Some(replay) = &mut self.replay {
            replay.extend(buffer.recorded);
        }
        Ok(())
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
        if let Some(cause) = &self.aborted {
            return Err(ReadError::Aborted(cause.clone()));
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
    /// The returned write outputs come from the successful attempt.
    pub async fn commit(self) -> Result<Committed, CommitError> {
        if let Some(cause) = self.aborted {
            return Err(CommitError::NotCommitted(cause.into()));
        }
        let mut base = self.base;
        let mut attempt = self.attempt;
        let max_retries = self.retry_policy.max_retries;
        let mut retries_left = max_retries;
        loop {
            if attempt.writes.is_empty() || self.store.publish(&base, attempt.data) {
                return Ok(Committed {
                    context: self.context,
                    writes: Mutex::new(attempt.writes),
                });
            }
            let Some(replay) = &self.replay else {
                return Err(CommitError::NotCommitted(AbortCause::Conflict));
            };
            if retries_left == 0 {
                return Err(CommitError::NotCommitted(AbortCause::RetryLimitExceeded {
                    max_retries,
                }));
            }
            retries_left -= 1;
            base = self.store.snapshot();
            attempt = Attempt::new(&base);
            attempt
                .execute(replay)
                .map_err(|cause| CommitError::NotCommitted(cause.into()))?;
        }
    }
}

struct Attempt {
    data: Data,
    reads: Results,
    writes: Results,
}

impl Attempt {
    fn new(base: &Data) -> Self {
        Self {
            data: base.clone(),
            reads: HashMap::new(),
            writes: HashMap::new(),
        }
    }

    fn execute(&mut self, commands: &[Command]) -> Result<(), ExecutionError> {
        for command in commands {
            match &command.kind {
                Kind::Read(read) => {
                    let value = read(&self.data)?;
                    self.reads.insert(command.id, value);
                }
                Kind::Write(write) => {
                    let value = write(&mut self.data)?;
                    self.writes.insert(command.id, value);
                }
            }
        }
        Ok(())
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
        self.check_database(&bound.database)?;
        let read =
            Box::new(move |data: &Data| bound.operation.execute(data, &bound.params).map(boxed));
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
        let write = Box::new(move |data: &mut Data| {
            execute_write(&*bound.operation, &bound.params, data).map(boxed)
        });
        Ok(WriteTicket {
            ticket: self.record(Kind::Write(write))?,
            output: PhantomData,
        })
    }

    /// Record a write guarded by a bound Boolean query.
    ///
    /// Evaluate the query at this position in the command sequence during every
    /// attempt. If any row is TRUE, execute the write and return `Some(output)`
    /// after commit. If the query is empty or every row is FALSE or NULL, skip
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
        let write = Box::new(move |data: &mut Data| {
            let rows = condition.operation.execute(data, &condition.params)?;
            let value = if rows.into_iter().any(|row| row.__into_truth() == Some(true)) {
                Some(execute_write(&*bound.operation, &bound.params, data)?)
            } else {
                None
            };
            Ok(boxed(value))
        });
        Ok(WriteTicket {
            ticket: self.record(Kind::Write(write))?,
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
    /// NULL value to the write. Both operations must belong to this database.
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
        let operation = write.operation.clone();
        let write = Box::new(move |data: &mut Data| {
            let mut rows = source.operation.execute(data, &source.params)?;
            if rows.len() != 1 {
                return Err(ExecutionError::WriteSourceCardinality { actual: rows.len() });
            }
            let value = rows.pop().expect("the query returned one row");
            let params = EncodedParams::Scalars(vec![EncodedScalar::new(value)]);
            execute_write(&*operation, &params, data).map(boxed)
        });
        Ok(WriteTicket {
            ticket: self.record(Kind::Write(write))?,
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
type Read = Box<dyn Fn(&Data) -> Result<Value, ExecutionError> + Send>;
type Write = Box<dyn Fn(&mut Data) -> Result<Value, ExecutionError> + Send>;

fn boxed<T: Send + Sync + 'static>(value: T) -> Value {
    Box::new(value)
}

fn execute_write<O: WriteOperation>(
    operation: &O,
    params: &EncodedParams,
    data: &mut Data,
) -> Result<O::Output, ExecutionError> {
    let value = operation.execute(data, params)?;
    for table in operation.tables() {
        data.validate(table)?;
    }
    Ok(value)
}

enum Kind {
    Read(Read),
    Write(Write),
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
