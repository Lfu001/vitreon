use thiserror::Error;

/// Failure to create a database.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CreateError {
    /// The target already contains a database.
    #[error("a database already exists at this target")]
    AlreadyExists,
    /// The schema contains an invalid constraint declaration.
    #[error(transparent)]
    InvalidSchema(#[from] SchemaError),
}

/// An invalid relational constraint declaration.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchemaError {
    /// A column uses an invalid decimal definition.
    #[error("{table}.{column} has an invalid scalar type")]
    InvalidColumnType {
        /// The row type containing the column.
        table: &'static str,
        /// The name of the invalid column.
        column: &'static str,
    },
    /// Two constraints share the same name.
    #[error("duplicate constraint name {0}")]
    DuplicateConstraint(&'static str),
    /// A constraint uses a table outside the schema.
    #[error("constraint {0} references a table outside the schema")]
    ConstraintTableMissing(&'static str),
    /// A key declaration lists the same column twice.
    #[error("constraint {0} repeats a key column")]
    RepeatedKeyColumn(&'static str),
    /// A foreign key references columns with no primary or unique declaration.
    #[error("foreign key {0} does not reference a primary or unique key")]
    ForeignTargetNotUnique(&'static str),
    /// A CHECK predicate references bound inputs.
    #[error("check constraint {0} uses a parameter")]
    CheckUsesParams(&'static str),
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
    /// A parameter uses an invalid decimal definition.
    #[error("parameter {0} has an invalid scalar type")]
    InvalidParameterType(&'static str),
    /// The operation's table is absent from the database schema.
    #[error("the table is not in the database schema")]
    TableNotInSchema,
    /// An expression references slots from a different parameter layout.
    #[error("the operation references a different parameter layout")]
    ParameterLayoutMismatch,
    /// An update has no column assignments.
    #[error("an update requires at least one column assignment")]
    MissingAssignments,
    /// An upsert requires a declared primary key.
    #[error("an upsert requires a primary key")]
    MissingPrimaryKey,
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
    /// A primary key contains a NULL component.
    #[error("NULL primary key")]
    NullPrimaryKey,
    /// A UNIQUE constraint would contain a duplicate non-NULL key.
    #[error("unique constraint {0} violated")]
    UniqueViolation(&'static str),
    /// A foreign key would refer to a missing target row.
    #[error("foreign key {0} violated")]
    ForeignKeyViolation(&'static str),
    /// A CHECK predicate evaluated to FALSE.
    #[error("check constraint {0} violated")]
    CheckViolation(&'static str),
    /// An integer result falls outside its type's range.
    #[error("integer overflow")]
    IntegerOverflow,
    /// A decimal result falls outside its declared precision.
    #[error("decimal overflow")]
    DecimalOverflow,
    /// The precision or scale of a decimal falls outside supported limits.
    #[error("invalid decimal precision or scale")]
    InvalidDecimalType,
    /// A floating-point value or result is NaN or infinite.
    #[error("non-finite floating-point value")]
    NonFiniteFloat,
    /// A divisor is zero.
    #[error("division by zero")]
    DivisionByZero,
    /// The result would require rounding in its output type.
    #[error("inexact arithmetic result")]
    InexactResult,
    /// A checked cast cannot exactly represent its input.
    #[error("invalid numeric conversion")]
    InvalidConversion,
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
