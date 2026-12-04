use thiserror::Error;

/// Failure to create a database.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CreateError {
    /// The target already contains a database.
    #[error("a database already exists at this target")]
    AlreadyExists,
}

/// Failure to open a database.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum OpenError {
    /// The target does not contain a database.
    #[error("no database exists at this target")]
    NotFound,
    /// The database has a different schema.
    #[error("the database schema does not match the requested schema")]
    SchemaMismatch,
}

/// Failure to prepare a pipeline for a database.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PrepareError {
    /// The operation's table is absent from the database schema.
    #[error("the table is not in the database schema")]
    TableNotInSchema,
    /// An expression references slots from a different parameter layout.
    #[error("the operation references a different parameter layout")]
    ParameterLayoutMismatch,
    /// An update has no column assignments.
    #[error("an update requires at least one column assignment")]
    MissingAssignments,
}

/// Failure to bind parameters to a prepared operation.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum BindError {}

/// Failure to begin a transaction.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum BeginError {}

/// Failure to add a command to an encoder.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum RecordError {
    /// The operation was prepared on a different database.
    #[error("the operation belongs to a different database")]
    WrongDatabase,
    /// The transaction was begun on a read-only handle.
    #[error("the transaction is read-only")]
    ReadOnly,
    /// The transaction cannot allocate any more command IDs.
    #[error("the transaction has exhausted its command IDs")]
    TooManyCommands,
}

/// A failure while executing an operation.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum ExecutionError {
    /// A table's primary key would no longer be unique.
    #[error("duplicate primary key")]
    DuplicatePrimaryKey,
    /// An integer result falls outside its type's range.
    #[error("integer overflow")]
    IntegerOverflow,
}

/// Failure to submit a command buffer.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SubmitError {
    /// The buffer was recorded on a different transaction.
    #[error("the command buffer belongs to a different transaction")]
    WrongTransaction,
    /// Execution aborted the transaction.
    #[error("the transaction was aborted: {0}")]
    Aborted(ExecutionError),
}

/// Failure to open or advance a result stream.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ReadError {
    /// The read ticket cannot be resolved in this transaction.
    #[error(transparent)]
    Ticket(#[from] TicketError),
    /// The transaction failed to execute.
    #[error("the transaction was aborted: {0}")]
    Aborted(ExecutionError),
}

/// The known cause of an uncommitted transaction.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum AbortCause {
    /// An operation failed.
    #[error(transparent)]
    Execution(#[from] ExecutionError),
    /// A concurrent commit invalidated the transaction's snapshot.
    #[error("the database changed since this transaction began")]
    Conflict,
}

/// Failure to commit a transaction.
#[derive(Debug, Error)]
pub enum CommitError {
    /// The transaction's writes were not applied.
    #[error("the transaction did not commit: {0}")]
    NotCommitted(#[source] AbortCause),
    /// The outcome could not be determined.
    #[error("the transaction outcome is unknown: {0}")]
    OutcomeUnknown(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Failure to resolve a command ticket.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum TicketError {
    /// The ticket belongs to another transaction.
    #[error("the ticket belongs to a different transaction")]
    WrongTransaction,
    /// The ticket's command was never submitted.
    #[error("the command has not been submitted")]
    NotSubmitted,
}
