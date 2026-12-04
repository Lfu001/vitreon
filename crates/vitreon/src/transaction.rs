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
    AbortCause, Bound, CommitError, ExecutionError, Params, ReadError, ReadOperation, RecordError,
    SubmitError, TicketError, WriteOperation,
    database::{Data, Store},
    schema::Invariant,
};

/// A transaction with a stable starting snapshot and its own submitted writes.
pub struct Transaction<S> {
    store: Arc<Store>,
    base: Arc<Data>,
    data: Data,
    context: Arc<RecordContext>,
    reads: Results,
    writes: Results,
    aborted: Option<ExecutionError>,
    schema: Invariant<S>,
}

impl<S> Transaction<S> {
    pub(crate) fn new(store: Arc<Store>, read_only: bool) -> Self {
        let base = store.snapshot();
        Self {
            context: Arc::new(RecordContext {
                database: store.identity.clone(),
                next_id: AtomicU64::new(0),
                read_only,
            }),
            data: (*base).clone(),
            base,
            store,
            reads: HashMap::new(),
            writes: HashMap::new(),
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

    /// Execute a command buffer once in its recorded order.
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

        for command in buffer.recorded {
            let result = match command.kind {
                Kind::Read(read) => read(&self.data).map(|value| {
                    self.reads.insert(command.id, value);
                }),
                Kind::Write(write) => write(&mut self.data).map(|value| {
                    self.writes.insert(command.id, value);
                }),
            };
            if let Err(cause) = result {
                self.aborted = Some(cause.clone());
                return Err(SubmitError::Aborted(cause));
            }
        }
        Ok(())
    }

    /// Retrieve the row stream for a submitted read on this transaction.
    pub async fn readback<R: Send + Sync + 'static>(
        &mut self,
        ticket: ReadTicket<R>,
    ) -> Result<Rows<'_, R>, ReadError> {
        if let Some(cause) = &self.aborted {
            return Err(ReadError::Aborted(cause.clone()));
        }
        let rows: Vec<R> = resolve(&self.context, ticket.ticket, &mut self.reads)?;
        Ok(Rows {
            rows: rows.into_iter(),
            tx: PhantomData,
        })
    }

    /// Commit the writes and make their outputs available.
    pub async fn commit(self) -> Result<Committed, CommitError> {
        if let Some(cause) = self.aborted {
            return Err(CommitError::NotCommitted(cause.into()));
        }
        if !self.writes.is_empty() && !self.store.publish(&self.base, self.data) {
            return Err(CommitError::NotCommitted(AbortCause::Conflict));
        }
        Ok(Committed {
            context: self.context,
            writes: Mutex::new(self.writes),
        })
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
        self.check_database(&bound.database)?;
        if self.context.read_only {
            return Err(RecordError::ReadOnly);
        }

        let write = Box::new(move |data: &mut Data| {
            let value = bound.operation.execute(data, &bound.params)?;
            for table in bound.operation.tables() {
                data.validate(table)?;
            }
            Ok(boxed(value))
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
type Read = Box<dyn FnOnce(&Data) -> Result<Value, ExecutionError> + Send>;
type Write = Box<dyn FnOnce(&mut Data) -> Result<Value, ExecutionError> + Send>;

fn boxed<T: Send + Sync + 'static>(value: T) -> Value {
    Box::new(value)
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
