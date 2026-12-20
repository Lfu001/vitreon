use std::marker::PhantomData;

use crate::{
    AccessMode, Allows, BatchedError, BeginError, Bound, CommitError, Params, PersistentStorage,
    Predicate, Prepared, ReadError, ReadOperation, ReadWrite, RecordError, RequestId, ScalarValue,
    StorageMode, StreamError, StreamOptions, WriteOperation, schema::Invariant,
};

use super::{
    BatchedReadTicket, BatchedRows, CommandEncoder, ManualCommit, ReadTicket, Rows, Transaction,
    WriteTicket,
};

/// An error encountered while recording or submitting a command list.
#[derive(Debug, thiserror::Error)]
pub enum CommandError {
    /// A command could not be recorded for this database.
    #[error(transparent)]
    Record(#[from] RecordError),
    /// The recorded commands could not be executed.
    #[error(transparent)]
    Execution(#[from] BatchedError),
}

/// Why a scoped transaction did not return a committed result.
#[derive(Debug, thiserror::Error)]
pub enum TransactionError<E> {
    /// The transaction could not begin. The callback was not called.
    #[error(transparent)]
    Begin(#[from] BeginError),
    /// The callback aborted the transaction with this error.
    #[error("the transaction callback failed: {0}")]
    Callback(E),
    /// The callback returned successfully after a recording failure.
    #[error("the transaction did not commit: {0}")]
    Record(#[source] RecordError),
    /// A batched read prevented the transaction from committing.
    #[error("the transaction did not commit: {0}")]
    Stream(#[source] StreamError),
    /// The engine could not confirm a successful commit.
    #[error("{source}")]
    Commit {
        /// Whether the transaction was aborted or its outcome is unknown.
        source: CommitError,
        /// The persistent request ID, when available.
        request_id: Option<RequestId>,
    },
}

type ReadSelection<'id, R> = Box<dyn FnOnce() -> R + Send + 'id>;
type WriteSelection<W> = Box<dyn FnOnce(&mut ManualCommit) -> W + Send>;
type Selections<'id, R, W> = (ReadSelection<'id, R>, WriteSelection<W>);
type Recorder<'id, S, R, W> = Box<
    dyn FnOnce(&mut CommandEncoder<S>) -> Result<Selections<'id, R, W>, RecordError> + Send + 'id,
>;

/// A one-use list of bound operations and their typed result selections.
///
/// Construction captures the operations and their inputs. [Tx::submit] records
/// every command for its database before executing any of them. A failed
/// recording or submission aborts the transaction.
///
/// Both the builder and the macro enforce the operation kind.
///
/// ```compile_fail,E0277
/// # use vitreon::{Bound, Commands, Schema, WriteOperation};
/// fn wrong_kind<S: Schema, W: WriteOperation>(write: Bound<S, (), W>) {
///     let _ = Commands::read(write);
/// }
/// ```
///
/// ```compile_fail,E0277
/// # use vitreon::{Bound, Schema, WriteOperation, commands};
/// fn wrong_kind<S: Schema, W: WriteOperation>(write: Bound<S, (), W>) {
///     let _ = commands! { result: read(write) };
/// }
/// ```
///
/// A label identifies exactly one command across the list.
///
/// ```compile_fail
/// # use vitreon::{Bound, ReadOperation, Schema, WriteOperation, commands};
/// fn duplicate<S: Schema, R: ReadOperation, W: WriteOperation>(
///     read: Bound<S, (), R>,
///     write: Bound<S, (), W>,
/// ) {
///     let _ = commands! { result: read(read), result: write(write) };
/// }
/// ```
pub struct Commands<'id, S, R = (), W = (), A = ReadWrite> {
    record: Recorder<'id, S, R, W>,
    access: Invariant<A>,
}

impl<'id, S: 'static, A: AccessMode> Commands<'id, S, (), (), A> {
    /// Construct an empty list with no reads or write outputs.
    pub fn empty() -> Self {
        Self {
            record: Box::new(|_| Ok((Box::new(|| ()), Box::new(|_| ())))),
            access: PhantomData,
        }
    }

    /// Capture a bound read.
    pub fn read<P: Params, O: ReadOperation>(
        bound: Bound<S, P, O>,
    ) -> Commands<'id, S, ScopedReadTicket<'id, O::Row>, (), A>
    where
        A: Allows<O::Access>,
    {
        recording_read(move |encoder| {
            let ticket = encoder.read(bound)?;
            Ok(ScopedReadTicket {
                ticket,
                tx: PhantomData,
            })
        })
    }

    /// Capture a bound batched read with a work limit.
    pub fn read_batched<P: Params, O: ReadOperation>(
        bound: Bound<S, P, O>,
        options: StreamOptions,
    ) -> Commands<'id, S, ScopedBatchedReadTicket<'id, O::Row>, (), A>
    where
        A: Allows<O::Access>,
    {
        recording_read(move |encoder| {
            let ticket = encoder.read_batched(bound, options)?;
            Ok(ScopedBatchedReadTicket {
                ticket,
                tx: PhantomData,
            })
        })
    }

    /// Capture a runtime-sized group of reads with the same row type.
    pub fn read_many<P: Params, O: ReadOperation>(
        bound: impl IntoIterator<Item = Bound<S, P, O>>,
    ) -> Commands<'id, S, Vec<ScopedReadTicket<'id, O::Row>>, Vec<()>, A>
    where
        A: Allows<O::Access>,
    {
        Commands::group(bound.into_iter().map(Commands::read))
    }
}

impl<'id, S: 'static> Commands<'id, S> {
    /// Capture a bound write.
    pub fn write<P: Params, O: WriteOperation>(
        bound: Bound<S, P, O>,
    ) -> Commands<'id, S, (), O::Output> {
        recording_write(move |encoder| encoder.write(bound))
    }

    /// Capture a runtime-sized group of writes with the same output type.
    pub fn write_many<P: Params, O: WriteOperation>(
        bound: impl IntoIterator<Item = Bound<S, P, O>>,
    ) -> Commands<'id, S, Vec<()>, Vec<O::Output>> {
        Commands::group(bound.into_iter().map(Commands::write))
    }

    /// Capture a write controlled by a bound Boolean query.
    ///
    /// The write runs when any row of the condition is TRUE. Its committed
    /// output is `None` when the write is skipped and `Some` when it runs.
    /// Both operations must be prepared on the transaction's database.
    pub fn write_if<P, O, Q, R>(
        condition: Bound<S, Q, R>,
        bound: Bound<S, P, O>,
    ) -> Commands<'id, S, (), Option<O::Output>>
    where
        P: Params,
        O: WriteOperation,
        Q: Params,
        R: ReadOperation,
        R::Row: Predicate,
    {
        recording_write(move |encoder| encoder.write_if(condition, bound))
    }

    /// Capture a write whose parameter is calculated by a bound query.
    ///
    /// The source must return exactly one row. Its scalar value becomes the
    /// write's parameter. Both operations must be prepared on this database.
    pub fn write_from<P, R, O>(
        source: Bound<S, P, R>,
        write: &Prepared<S, R::Row, O>,
    ) -> Commands<'id, S, (), O::Output>
    where
        P: Params,
        R: ReadOperation,
        R::Row: ScalarValue,
        O: WriteOperation,
    {
        let write = Prepared::new(write.database.clone(), write.operation.clone());
        recording_write(move |encoder| encoder.write_from(source, &write))
    }
}

impl<'id, S: 'id, R: 'id, W: 'static, A: AccessMode> Commands<'id, S, R, W, A> {
    /// Append another list and pair the two read and write selections.
    pub fn and<R2: 'id, W2: 'static>(
        self,
        next: Commands<'id, S, R2, W2, A>,
    ) -> Commands<'id, S, (R, R2), (W, W2), A> {
        Commands {
            record: Box::new(move |encoder| {
                let (reads, writes) = (self.record)(encoder)?;
                let (more_reads, more_writes) = (next.record)(encoder)?;
                Ok((
                    Box::new(move || (reads(), more_reads())),
                    Box::new(move |committed| (writes(committed), more_writes(committed))),
                ))
            }),
            access: PhantomData,
        }
    }

    /// Combine a runtime-sized group of lists with the same result types.
    ///
    /// The iterator is consumed immediately. Commands execute in its order.
    pub fn group(commands: impl IntoIterator<Item = Self>) -> Commands<'id, S, Vec<R>, Vec<W>, A> {
        let commands: Vec<_> = commands.into_iter().collect();
        Commands {
            record: Box::new(move |encoder| {
                let mut reads = Vec::with_capacity(commands.len());
                let mut writes = Vec::with_capacity(commands.len());
                for command in commands {
                    let (read, write) = (command.record)(encoder)?;
                    reads.push(read);
                    writes.push(write);
                }
                Ok((
                    Box::new(move || reads.into_iter().map(|read| read()).collect()),
                    Box::new(move |committed| {
                        writes.into_iter().map(|write| write(committed)).collect()
                    }),
                ))
            }),
            access: PhantomData,
        }
    }

    /// Arrange the read tickets returned by a successful submission.
    ///
    /// The mapping runs once after submission succeeds and does not run on
    /// replay. Each ticket retains the lifetime of this transaction.
    pub fn map_reads<R2>(
        self,
        map: impl FnOnce(R) -> R2 + Send + 'id,
    ) -> Commands<'id, S, R2, W, A> {
        Commands {
            record: Box::new(move |encoder| {
                let (reads, writes) = (self.record)(encoder)?;
                Ok((Box::new(move || map(reads())), writes))
            }),
            access: PhantomData,
        }
    }

    /// Attach a mapping for the owned write values.
    ///
    /// The transaction driver resolves the values after commit. The mapping
    /// runs only when the caller invokes [NamedOutputs::into_named].
    pub fn map_writes<N: 'static>(
        self,
        map: impl FnOnce(W) -> N + Send + 'static,
    ) -> Commands<'id, S, R, NamedOutputs<W, N>, A> {
        Commands {
            record: Box::new(move |encoder| {
                let (reads, writes) = (self.record)(encoder)?;
                Ok((
                    reads,
                    Box::new(move |committed| NamedOutputs {
                        values: writes(committed),
                        map: Box::new(map),
                    }),
                ))
            }),
            access: PhantomData,
        }
    }
}

fn recording_read<'id, S, R: Send + 'id, A: AccessMode>(
    record: impl FnOnce(&mut CommandEncoder<S>) -> Result<R, RecordError> + Send + 'id,
) -> Commands<'id, S, R, (), A> {
    Commands {
        record: Box::new(move |encoder| {
            let read = record(encoder)?;
            Ok((Box::new(move || read), Box::new(|_| ())))
        }),
        access: PhantomData,
    }
}

fn recording_write<'id, S, W: Send + Sync + 'static>(
    record: impl FnOnce(&mut CommandEncoder<S>) -> Result<WriteTicket<W>, RecordError> + Send + 'id,
) -> Commands<'id, S, (), W> {
    Commands {
        record: Box::new(move |encoder| {
            let write = record(encoder)?;
            Ok((
                Box::new(|| ()),
                Box::new(move |committed| committed.take_output(write)),
            ))
        }),
        access: PhantomData,
    }
}

/// Owned write results with a separate mapping to their public names.
pub struct NamedOutputs<W, N> {
    values: W,
    map: Box<dyn FnOnce(W) -> N + Send>,
}

impl<W, N> NamedOutputs<W, N> {
    /// Consume the committed results and apply the naming function.
    pub fn into_named(self) -> N {
        (self.map)(self.values)
    }
}

/// A consuming read ticket for one scoped transaction.
pub struct ScopedReadTicket<'id, R> {
    ticket: ReadTicket<R>,
    tx: Invariant<&'id ()>,
}

/// A consuming batched read ticket for one scoped transaction.
pub struct ScopedBatchedReadTicket<'id, R> {
    ticket: BatchedReadTicket<R>,
    tx: Invariant<&'id ()>,
}

/// Read tickets and opaque write selections from a successful submission.
pub struct Submitted<'id, R, W> {
    /// The read tickets for the submitted commands.
    pub reads: R,
    /// A selection of write outputs to make available after commit.
    pub writes: PendingWrites<'id, W>,
}

/// An opaque selection of the write outputs from a scoped transaction.
pub struct PendingWrites<'id, W> {
    resolve: WriteSelection<W>,
    tx: Invariant<&'id ()>,
}

impl<'id, W: 'static> PendingWrites<'id, W> {
    /// Pair the outputs selected from two submissions in this transaction.
    pub fn and<W2: 'static>(self, next: PendingWrites<'id, W2>) -> PendingWrites<'id, (W, W2)> {
        PendingWrites {
            resolve: Box::new(move |committed| {
                ((self.resolve)(committed), (next.resolve)(committed))
            }),
            tx: PhantomData,
        }
    }

    /// Return the selected outputs and an owned application value on commit.
    pub fn return_with_value<V>(self, value: V) -> Completion<'id, W, V> {
        Completion {
            writes: self,
            value,
        }
    }

    /// Return the selected outputs on commit.
    pub fn finish(self) -> Completion<'id, W> {
        self.return_with_value(())
    }
}

/// The callback's successful return value, to be handled by the driver.
pub struct Completion<'id, W, V = ()> {
    writes: PendingWrites<'id, W>,
    value: V,
}

/// The selected write outputs of the committed attempt and the callback's value.
pub struct Committed<W, V = ()> {
    /// The selected owned write outputs.
    pub outputs: W,
    /// The application value attached by the callback.
    pub value: V,
}

/// The application handle for a scoped serializable transaction.
///
/// Command lists submit through this handle. Returning [Completion] from the
/// callback requests a commit. The driver can replay commands before readback
/// but invokes the callback only once.
///
/// Readback takes a submitted read ticket by value.
///
/// ```compile_fail,E0382
/// # use vitreon::{Bound, Commands, ReadOperation, Schema, Tx};
/// async fn twice<S: Schema, R: ReadOperation>(tx: &mut Tx<'_, S>, query: Bound<S, (), R>) {
///     let ticket = tx.submit(Commands::read(query)).await.unwrap().reads;
///     tx.readback(ticket).await.unwrap();
///     tx.readback(ticket).await.unwrap();
/// }
/// ```
///
/// A read ticket cannot escape the callback as an application value.
///
/// ```compile_fail
/// # use vitreon::{Bound, Commands, Database, ReadOperation, Schema};
/// async fn escape<S: Schema, R: ReadOperation>(db: &Database<S>, query: Bound<S, (), R>) {
///     db.transaction(async |tx| {
///         let ticket = tx.submit(Commands::read(query)).await.unwrap().reads;
///         Ok::<_, ()>(tx.complete(ticket))
///     }).await.unwrap();
/// }
/// ```
///
/// A nested transaction cannot use the outer transaction's read ticket.
///
/// ```compile_fail
/// # use vitreon::{Bound, Commands, Database, ReadOperation, Schema};
/// async fn foreign<S: Schema, R: ReadOperation>(db: &Database<S>, query: Bound<S, (), R>) {
///     db.transaction(async |outer| {
///         let ticket = outer.submit(Commands::read(query)).await.unwrap().reads;
///         db.transaction(async move |inner| {
///             inner.readback(ticket).await.unwrap();
///             Ok::<_, ()>(inner.complete(()))
///         }).await.unwrap();
///         Ok::<_, ()>(outer.complete(()))
///     }).await.unwrap();
/// }
/// ```
///
/// A successful submission only exposes the names of its read tickets.
///
/// ```compile_fail,E0609
/// # use vitreon::{Bound, ReadOperation, Schema, Tx, commands};
/// async fn missing<S: Schema, R: ReadOperation>(tx: &mut Tx<'_, S>, query: Bound<S, (), R>) {
///     let tickets = tx.submit(commands! { found: read(query) }).await.unwrap();
///     tx.readback(tickets.reads.missing).await.unwrap();
/// }
/// ```
///
/// Write values become available only in the driver's committed result.
///
/// ```compile_fail,E0609
/// # use vitreon::{Bound, Schema, Tx, WriteOperation, commands};
/// async fn early<S: Schema, W: WriteOperation>(tx: &mut Tx<'_, S>, write: Bound<S, (), W>) {
///     let tickets = tx.submit(commands! { inserted: write(write) }).await.unwrap();
///     let _ = tickets.writes.inserted;
/// }
/// ```
pub struct Tx<'id, S, A = ReadWrite, P = PersistentStorage> {
    engine: Result<Transaction<S>, RecordError>,
    request_id: Option<RequestId>,
    tx: Invariant<(&'id (), A, P)>,
}

impl<S> Tx<'_, S> {
    /// Identify this persistent request before its outcome is known.
    ///
    /// Keep the ID with the inputs if the caller must recover a lost response.
    pub fn request_id(&self) -> RequestId {
        self.request_id
            .expect("a persistent write transaction has a request ID")
    }
}

impl<'id, S, A: AccessMode, P: StorageMode> Tx<'id, S, A, P> {
    /// Record and execute a one-use command list in source order.
    ///
    /// All commands must have been prepared on this database. An error while
    /// recording or executing keeps the transaction from committing even if
    /// the callback catches the error.
    pub async fn submit<R, W>(
        &mut self,
        commands: Commands<'id, S, R, W, A>,
    ) -> Result<Submitted<'id, R, W>, CommandError> {
        let engine = self.engine.as_mut().map_err(|error| error.clone())?;
        let mut encoder = engine.encoder();
        let (reads, writes) = match (commands.record)(&mut encoder) {
            Ok(selections) => selections,
            Err(error) => {
                self.engine = Err(error.clone());
                return Err(error.into());
            }
        };
        engine.submit_batched(encoder.finish()).await?;
        Ok(Submitted {
            reads: reads(),
            writes: PendingWrites {
                resolve: writes,
                tx: PhantomData,
            },
        })
    }

    /// Open a submitted read's rows and hand responsibility for retries to the caller.
    pub async fn readback<R: Send + Sync + 'static>(
        &mut self,
        ticket: ScopedReadTicket<'id, R>,
    ) -> Result<Rows<'_, R>, ReadError> {
        self.engine
            .as_mut()
            .map_err(|_| ReadError::Aborted(crate::ExecutionError::Canceled))?
            .readback(ticket.ticket)
            .await
    }

    /// Open a submitted batched read and hand responsibility for retries to the caller.
    ///
    /// Read through the terminal empty result to allow commit.
    pub async fn readback_batched<R: Send + Sync + 'static>(
        &mut self,
        ticket: ScopedBatchedReadTicket<'id, R>,
    ) -> Result<BatchedRows<'_, R>, BatchedError> {
        self.engine
            .as_mut()
            .map_err(|_| ReadError::Aborted(crate::ExecutionError::Canceled))?
            .readback_batched(ticket.ticket)
            .await
    }

    /// Request commit with an application value and no selected write outputs.
    pub fn complete<V>(&self, value: V) -> Completion<'id, (), V> {
        PendingWrites {
            resolve: Box::new(|_| ()),
            tx: PhantomData,
        }
        .return_with_value(value)
    }

    pub(crate) async fn run<W, V, E>(
        engine: Transaction<S>,
        callback: impl for<'scope> AsyncFnOnce(
            &mut Tx<'scope, S, A, P>,
        ) -> Result<Completion<'scope, W, V>, E>,
    ) -> Result<Committed<W, V>, TransactionError<E>> {
        let request_id = engine.request_id();
        let mut tx = Tx {
            engine: Ok(engine),
            request_id,
            tx: PhantomData,
        };
        let completion = callback(&mut tx)
            .await
            .map_err(TransactionError::Callback)?;
        let engine = tx.engine.map_err(TransactionError::Record)?;
        let mut committed = engine.commit_batched().await.map_err(|error| match error {
            BatchedError::Stream(error) => TransactionError::Stream(error),
            BatchedError::Commit(source) => TransactionError::Commit { source, request_id },
            _ => unreachable!("commit errors"),
        })?;
        Ok(Committed {
            outputs: (completion.writes.resolve)(&mut committed),
            value: completion.value,
        })
    }
}
