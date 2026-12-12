use std::{fmt, io, path::PathBuf};

use thiserror::Error;

/// Failure to create a database.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CreateError {
    /// The target already contains a database.
    #[error("a database already exists at this target")]
    AlreadyExists,
    /// The schema definition or its history binding is invalid.
    #[error(transparent)]
    InvalidSchema(#[from] SchemaError),
    /// The target could not be resolved.
    #[error(transparent)]
    Target(#[from] TargetError),
    /// The persistent store could not be created.
    #[error(transparent)]
    Storage(#[from] StorageError),
}

/// An invalid schema definition, constraint declaration, or history binding.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchemaError {
    /// The bound history does not describe the schema's current Rust definition.
    #[error("the schema differs from the bound history descriptor")]
    HistoryMismatch,
    /// Persistent tables and schemas need column encodings supplied by their derives.
    #[error("the schema lacks a persistent table layout")]
    MissingPersistentLayout,
    /// Two schema fields use the same table type.
    #[error("a persistent schema repeats a table type")]
    DuplicatePersistentTable,
    /// A CHECK expression has no persistent definition.
    #[error("check constraint {0} has no persistent definition")]
    UnsupportedPersistentCheck(&'static str),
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
    /// The target could not be resolved.
    #[error(transparent)]
    Target(TargetError),
    /// The database has a different schema.
    #[error("the database schema does not match the requested schema")]
    SchemaMismatch,
    /// The requested persistent schema is invalid.
    #[error(transparent)]
    InvalidSchema(#[from] SchemaError),
    /// The persistent store could not be opened.
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl From<TargetError> for OpenError {
    fn from(error: TargetError) -> Self {
        match error {
            TargetError::DatabaseNotFound => Self::NotFound,
            error => Self::Target(error),
        }
    }
}

/// Failure to apply an explicit schema migration.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum MigrationError {
    /// The target must contain a persistent database.
    #[error("schema migration requires a persistent target")]
    Temporary,
    /// The destination is not a strict append-only extension of the source history.
    #[error("the destination history does not extend the source history")]
    HistoryMismatch,
    /// The request token names another database or history interval.
    #[error("the migration request does not match this database and history interval")]
    RequestMismatch,
    /// The administrative handle has read-only access.
    #[error("schema migration requires a read-write handle")]
    ReadOnly,
    /// The deadline for acquiring the migration gate and draining existing users expired.
    #[error("timed out waiting for migration admission")]
    WaitTimeout,
    /// The migration was canceled to let an existing transaction proceed.
    #[error("migration admission would cause a deadlock")]
    Deadlock,
    /// The migration was canceled before publication began.
    #[error("migration canceled before publication")]
    Canceled,
    /// The migration worker could not be started.
    #[error("failed to start the migration worker: {0}")]
    Worker(#[source] io::Error),
    /// The migration worker ended unexpectedly. Check the saved request.
    #[error("the migration worker stopped without a result")]
    WorkerStopped,
    /// The runtime callbacks do not exactly match the declared history.
    #[error("migration callback registrations do not match the verified history")]
    TransformRegistration,
    /// A callback or its input or output failed before publication.
    #[error("migration transform {name} failed: {error}")]
    Transform {
        /// The registered transform name.
        name: String,
        /// The failure that discarded the staged changes.
        #[source]
        error: crate::TransformError,
    },
    /// The predecessor database could not be opened and verified.
    #[error(transparent)]
    Source(#[from] OpenError),
    /// The destination schema or history is invalid.
    #[error(transparent)]
    InvalidSchema(#[from] SchemaError),
    /// Reading or verifying the candidate rows failed.
    #[error(transparent)]
    Data(#[from] ExecutionError),
    /// A durable migration could not be verified or published.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Publication may have completed. Check the saved request after recovery.
    #[error("the schema migration outcome is unknown: {0}")]
    OutcomeUnknown(#[source] StorageError),
}

/// Failure resolving a persistent database location.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum TargetError {
    /// A name or project ID does not use the supported portable spelling.
    #[error(
        "use 1 to 64 lowercase ASCII letters, digits, hyphens or underscores, starting with a letter or digit"
    )]
    InvalidName,
    /// No ancestor contains a project marker.
    #[error("no vitreon.toml project marker was found")]
    ProjectNotFound,
    /// The marker is invalid or its project ID has changed.
    #[error("vitreon.toml must contain the expected top-level project_id")]
    InvalidProject,
    /// The local checkout identifier is invalid.
    #[error("the project instance locator is invalid")]
    InvalidLocator,
    /// The OS user data directory could not be determined.
    #[error("the OS user data directory is unavailable")]
    DataDirectoryUnavailable,
    /// The target has no existing managed database.
    #[error("no database exists at this target")]
    DatabaseNotFound,
    /// A filesystem operation failed during target resolution.
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl TargetError {
    pub(crate) fn filesystem(operation: &'static str, source: io::Error) -> Self {
        StorageError::from(vitreon_storage::StorageError::Io {
            operation,
            path: PathBuf::new(),
            source,
        })
        .into()
    }
}

/// Failure to fork a closed persistent database.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum ForkError {
    /// A seed must be a closed persistent database.
    #[error("the seed database must be persistent")]
    TemporarySeed,
    /// The closed seed could not be opened and validated.
    #[error("could not open seed database: {0}")]
    Seed(#[from] OpenError),
    /// The seed's stored rows could not be fully read.
    #[error("could not copy seed data: {0}")]
    ReadSeed(#[from] ExecutionError),
    /// The independent destination could not be created.
    #[error("could not create fork destination: {0}")]
    Destination(#[from] CreateError),
}

/// Failure at the persistent storage boundary.
///
/// The standard error formats omit absolute paths and low-level error text.
/// Match on the fields explicitly when a trusted caller needs them.
#[derive(Clone, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum StorageError {
    /// The application's schema lock body differs from its validated descriptor.
    #[error("invalid application schema history body")]
    InvalidSchemaHistory,
    /// Another handle or process owns the store.
    #[error("the database is in use. Close its current owner before reopening")]
    InUse,
    /// The caller does not have the filesystem permissions for this operation.
    #[error("{operation} was denied")]
    PermissionDenied {
        /// The failed operation.
        operation: &'static str,
        /// The affected path.
        path: PathBuf,
        /// The filesystem diagnostic.
        detail: String,
    },
    /// A file operation or persistence barrier failed.
    #[error("{operation} failed ({kind:?})")]
    Io {
        /// The failed operation.
        operation: &'static str,
        /// The affected path.
        path: PathBuf,
        /// The I/O error category.
        kind: io::ErrorKind,
        /// The filesystem diagnostic.
        detail: String,
    },
    /// The database belongs to a different versioned schema lineage.
    #[error("the database schema belongs to a different lineage")]
    LineageMismatch,
    /// The published database evidence did not validate.
    #[error("corrupt database: {detail}")]
    Corruption {
        /// The location of the inconsistent evidence.
        path: PathBuf,
        /// The failed integrity check.
        detail: &'static str,
    },
    /// Reopening read-write is required to finish recovery.
    #[error("the database requires read-write recovery")]
    RecoveryRequired,
    /// The store stopped after a storage failure. Reopen it before proceeding.
    #[error("the database stopped after a storage failure")]
    Stopped,
    /// The persistent representation cannot be read by this library version.
    #[error("unsupported persistent database format")]
    UnsupportedFormat(PathBuf),
    /// The database uses a catalog generation this engine does not understand.
    #[error("unsupported persistent catalog generation {generation}")]
    UnsupportedCatalogFormat {
        /// The generation declared by the authenticated catalog.
        generation: u32,
    },
    /// The catalog declares capabilities outside the requested access mode.
    #[error("unrecognized persistent feature bits {bits:#x} (required: {required})")]
    UnsupportedFeature {
        /// Whether the features are required even for read-only access.
        required: bool,
        /// The unrecognized capability bits.
        bits: u64,
    },
    /// Persistent storage is unavailable on this operating system.
    #[error("persistent storage is unsupported on this platform")]
    UnsupportedPlatform,
    /// The database requires a supported local filesystem.
    #[error("the database filesystem is unsupported")]
    UnsupportedFilesystem,
    /// The filesystem store does not allow writes through this handle.
    #[error("the database is read-only")]
    ReadOnly,
    /// The store cannot allocate another commit generation.
    #[error("the database has exhausted its commit generations")]
    GenerationExhausted,
    /// Another publication invalidated the stored generation.
    #[error("the durable generation changed from {expected} to {actual}")]
    StaleSnapshot {
        /// The expected generation.
        expected: u64,
        /// The observed generation.
        actual: u64,
    },
    /// The system could not allocate a persistent identifier.
    #[error("could not generate a persistent identifier")]
    Identity(String),
}

impl fmt::Debug for StorageError {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, output)
    }
}

/// Failure to query a persistent commit request.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum RequestStatusError {
    /// The identifier belongs to a different database.
    #[error("the commit request belongs to a different database")]
    WrongDatabase,
    /// The database has no persistent request history.
    #[error("the database is temporary")]
    Temporary,
    /// The request history could not be verified.
    #[error(transparent)]
    Storage(#[from] StorageError),
}

/// Failure to prepare a pipeline for a database.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PrepareError {
    /// A migration changed the complete schema expected by this handle.
    #[error("the database schema changed after this handle was opened")]
    SchemaChanged,
    /// The persistent store is unavailable.
    #[error(transparent)]
    Storage(#[from] StorageError),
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
    /// A generated identity column must be the only primary key column.
    #[error("a generated identity requires a single i64 primary key column")]
    InvalidIdentityColumn,
    /// An identity insert must map every non-identity column exactly once.
    #[error("map every non-identity column exactly once")]
    InvalidIdentityMapping,
    /// An identity insert cannot replace an existing row.
    #[error("a generated identity is only supported for inserts")]
    IdentityUpsert,
    /// An upsert requires a declared primary key.
    #[error("an upsert requires a primary key")]
    MissingPrimaryKey,
}

/// Failure to bind parameters to a prepared operation.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum BindError {
    /// An input type did not provide the scalar encoding generated by a derive.
    #[error("the parameter or table type does not provide a scalar encoding")]
    MissingEncoding,
}

/// A batch input contained more rows than its configured limit.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("the batch exceeded its row limit ({limit})")]
pub struct BatchLimitError {
    /// The maximum number of input rows allowed in one batch.
    pub limit: usize,
}

/// Failure to begin a transaction.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum BeginError {
    /// A migration changed the complete schema expected by this handle.
    #[error("the database schema changed after this handle was opened")]
    SchemaChanged,
    /// The request cannot be checked against this database.
    #[error(transparent)]
    Request(#[from] RequestStatusError),
    /// The request has already committed. No new transaction was started.
    #[error("the commit request has already committed")]
    AlreadyCommitted,
    /// Another transaction holds this request.
    #[error("the commit request is already active")]
    RequestPending,
    /// The request cannot be submitted on a read-only handle.
    #[error("the database is read-only")]
    ReadOnly,
    /// The persistent store is unavailable.
    #[error(transparent)]
    Storage(#[from] StorageError),
}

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
    /// A table's schema changed after the transaction began.
    #[error("a table's schema changed after the transaction began")]
    SchemaChanged,
    /// The persistent database can no longer serve this operation.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Canceling submission aborted the transaction and released its locks.
    #[error("transaction submission was canceled")]
    Canceled,
    /// Continuing to wait would cause a cycle between transactions.
    #[error("transaction lock wait would cause a deadlock")]
    Deadlock,
    /// The table's identity sequence cannot allocate another value.
    #[error("the identity sequence is exhausted")]
    IdentityExhausted,
    /// A query supplying a mutation parameter produced zero or multiple rows.
    #[error("expected one row to supply the write parameter, got {actual}")]
    WriteSourceCardinality {
        /// The number of rows returned by the query.
        actual: usize,
    },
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

/// A terminal execution failure specific to a batched result stream.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum StreamError {
    /// The stream was canceled or abandoned before normal completion.
    #[error("the batched read was canceled")]
    Canceled,
    /// The read exceeded its configured work limit.
    #[error("the read exceeded its work limit ({limit})")]
    BudgetExceeded {
        /// The maximum input row visits and join pair comparisons.
        limit: usize,
    },
    /// An expression or other operation failed during evaluation.
    #[error(transparent)]
    Execution(#[from] ExecutionError),
}

impl StreamError {
    pub(crate) fn into_execution_error(self) -> ExecutionError {
        match self {
            Self::Execution(error) => error,
            Self::Canceled | Self::BudgetExceeded { .. } => ExecutionError::Canceled,
        }
    }
}

/// Failure when submitting, opening, or committing a batched read.
#[derive(Debug, Error)]
pub enum BatchedError {
    /// A batched read exhausted its work budget or was canceled.
    #[error(transparent)]
    Stream(#[from] StreamError),
    /// Submission failed for a reason shared with eager commands.
    #[error(transparent)]
    Submit(#[from] SubmitError),
    /// A ticket or transaction error prevented readback.
    #[error(transparent)]
    Read(#[from] ReadError),
    /// The transaction failed to commit.
    #[error(transparent)]
    Commit(#[from] CommitError),
}

/// Failure to submit a command buffer.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SubmitError {
    /// Lock admission found an outdated attempt that could not be replayed.
    #[error("the transaction was aborted: {0}")]
    Serialization(AbortCause),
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
    /// Lock admission aborted the transaction during serializable validation.
    #[error("the transaction was aborted: {0}")]
    Serialization(AbortCause),
    /// The read ticket cannot be resolved in this transaction.
    #[error(transparent)]
    Ticket(#[from] TicketError),
    /// The transaction failed to execute.
    #[error("the transaction was aborted: {0}")]
    Aborted(ExecutionError),
}

/// The known cause of an uncommitted transaction.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum AbortCause {
    /// An operation failed.
    #[error(transparent)]
    Execution(#[from] ExecutionError),
    /// A concurrent commit invalidated the snapshot after the application
    /// opened a readback stream. Any retry must begin with a new transaction.
    #[error("a serialization conflict requires a new transaction after readback")]
    Conflict,
    /// A serialization conflict occurred after the allowed retries were used.
    #[error("a serialization conflict exhausted the retry limit ({max_retries})")]
    RetryLimitExceeded {
        /// The maximum number of retries after the initial attempt.
        max_retries: u32,
    },
}

/// Failure to commit a transaction.
#[derive(Debug, Error)]
pub enum CommitError {
    /// The transaction's writes were not applied.
    #[error("the transaction did not commit: {0}")]
    NotCommitted(#[source] AbortCause),
    /// The outcome could not be determined. Repeating the write can apply it
    /// twice. Reopen the persistent database and check the transaction's
    /// request ID before attempting it again. Temporary databases do not
    /// produce this outcome.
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
