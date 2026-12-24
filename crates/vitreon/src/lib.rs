//! Embedded relational database with typed Rust schemas, parameters and results.
//!
//! # Core types
//!
//! | API | Contract |
//! | --- | --- |
//! | [`Target`], [`Database`] | A target determines the database's location and lifetime. A handle fixes its schema, access mode and storage mode. |
//! | [`Table`], [`Schema`] | Each table declares its columns and constraints. A schema groups tables. |
//! | [`Query`], [`Projection`] | The selected columns and expressions determine the row type. Nullable columns use `Option<T>`. |
//! | [`Pipeline`], [`Prepared`], [`Bound`] | A pipeline describes one operation and its inputs. Preparation checks the live database. Binding captures values for one execution. |
//! | [`Commands`], [`Tx`] | Commands execute in order inside [`Database::transaction`]. Read tickets stay in the callback. [`Committed`] carries selected write outputs after commit. |
//! | [`BatchedRows`], [`StreamOptions`] | [`BatchedRows::try_next_batch`] signals normal completion with `Ok(None)`. [`BatchedRows::try_collect`] requires normal completion. |
//! | [`Admin`], [`SchemaHistory`] | Administrative operations include explicit schema migrations, storage upgrades, backups and restores. |
//!
//! # Schema and query validity
//!
//! Rust checks schema declarations and the structure of each typed operation,
//! including table membership, column scope and the parameter layout.
//! Opening a database still checks the stored schema. Values and database
//! state can cause runtime errors such as division by zero or duplicate keys.
//!
//! # Transaction semantics
//!
//! Transactions are serializable. Dependencies include whole tables, even
//! for empty reads, [indexed lookups](Query::lookup) and foreign key checks.
//! A conflict can replay the same inputs on a fresh snapshot under the
//! [`RetryPolicy`]. Once a readback stream opens, the application owns any retry.
//! An expression or constraint failure aborts the transaction, including
//! earlier writes. [`Select::for_update`] acquires row locks.
//! [`InsertBuilder::generated_identity`] reuses a reserved key across attempts.
//! Aborts can leave gaps.
//!
//! # Persistent storage
//!
//! Under the [operating conditions](Target::path), committed writes survive
//! abnormal shutdown, including power loss. Each commit that writes data
//! publishes a complete database image. A lost response leaves the outcome
//! uncertain until [`Database::request_status`] resolves the original [`RequestId`].
//!
//! A clean open verifies publication metadata and the catalog. Reads verify
//! the pages and rows they access. Detected [corruption](StorageError::Corruption)
//! stops the store without falling back to an earlier snapshot.
//!
//! # Typed query
//!
//! This pipeline selects the first 20 items below a threshold. A missing
//! quantity makes the comparison unknown, so the filter excludes that row.
//! The item ID breaks ties between equal quantities.
//!
//! ```
//! use vitreon::{Nulls, Params, Pipeline, PipelineDescriptor, Schema, Table};
//!
//! #[derive(Table)]
//! struct Item {
//!     #[vitreon(primary_key)]
//!     id: i64,
//!     quantity: Option<i64>,
//! }
//! #[derive(Schema)]
//! struct Shop { items: Item }
//! #[derive(Params)]
//! struct Search { below: i32 }
//!
//! let params = Search::layout();
//! let query = Pipeline::<Shop>::new(PipelineDescriptor {
//!     operation: Item::select((Item::id, Item::quantity))
//!         .filter(Item::quantity.lt(params.slots().below))
//!         .order_by(Item::quantity.asc_nulls(Nulls::Last))
//!         .order_by(Item::id.asc())
//!         .page(0, 20),
//!     params,
//! });
//! ```

extern crate self as vitreon;

#[cfg(test)]
extern crate self as db;
#[cfg(test)]
mod engine_tests;

mod capability;
mod concurrency;
mod constraint;
mod database;
mod errors;
mod expression;
mod input;
mod membership;
mod migration;
mod mutation;
mod numeric;
mod operation;
mod persistent;
mod persistent_scalar;
mod query;
mod record;
mod row;
mod scalar;
mod schema;
mod stream;
pub mod table;
mod target;
mod transaction;

pub use capability::{
    AccessMode, Allows, PersistentStorage, ReadOnly, ReadWrite, StorageMode, TemporaryStorage,
};
#[doc(hidden)]
pub use constraint::check as check_declaration;
#[doc(hidden)]
pub use constraint::{
    ConstraintColumn, ConstraintName, Constraints, ForeignAbsent, ForeignDefinition,
    ForeignIdentity, ForeignKey, ForeignMember, ForeignPresent, ForeignTargets, Key,
    PositionedColumn, UniqueKey, UniqueKeys,
};
pub use database::{Admin, BackupError, BackupInfo, BackupOptions, Database};
pub use errors::*;
pub use expression::{Column, ComparisonOperand, Expr, IntoExpr, Nulls, Order, Param};
#[doc(hidden)]
pub use input::{AnyLayout, Combined, InputLayout, MergeLayout, Uses};
#[doc(hidden)]
pub use membership::{
    AnonymousTable, Here, JoinedSources, Next, NoTables, SchemaMember, SchemaNames, SchemaTables,
    TableList, TableName, TableSource, ValidSchemaTables,
};
pub use migration::{
    HistoricalColumn, HistoricalRow, HistoricalTable, HistoryError, Migration, MigrationPlan,
    MigrationPlanDraft, MigrationRequest, MigrationStatus, ObjectId, RegisteredTransformInput,
    RegisteredTransformOutput, SchemaHistory, SchemaPoint, Transform, TransformBuilder,
    TransformContext, TransformError, TransformHandles, TransformInput, TransformLimits,
    TransformOutput, TransformRows, TransformWrite,
};
pub use mutation::{
    Batch, BatchInsert, Delete, IdentityInsert, Insert, InsertBuilder, PointKey, PointMutation,
    Update, UpdateDraft,
};
#[doc(hidden)]
pub use mutation::{
    IdentityValues, InsertSlots, KeyValues, NewRow, PrimaryColumns, ReplaceRow, ShiftFirst,
    UniqueAt,
};
pub use numeric::{Number, Numeric};
pub use operation::{
    Bound, Operation, OperationFor, Pipeline, PipelineDescriptor, Prepared, ReadOperation,
    WriteOperation,
};
pub use persistent::{FormatUpgradeError, RequestId, RequestStatus, StorageFormat};
#[doc(hidden)]
pub use persistent::{StoredColumn, StoredTable};
pub use query::{
    FullJoin, Group, GroupKey, Grouped, InnerJoin, JoinRow, LeftJoin, Projection, Query, RightJoin,
    Select,
};
#[doc(hidden)]
pub use query::{Optional, Present};
#[doc(hidden)]
pub use record::name as field_names;
#[doc(hidden)]
pub use record::{
    Field, FieldToken, NoFields, ParameterFields, ParameterInput, Position, PrimaryColumn, Record,
    ScalarInput, TableFields, ValidInput, ValidRecord, Without,
};
#[doc(hidden)]
pub use row::{EncodedParams, EncodedRow, EncodedScalar, EvalRow};
pub use scalar::{
    Date, Decimal, DecimalPrecision, F64, Predicate, Scalar, ScalarValue, Timestamp, Uuid,
    ValidDecimalScale,
};
#[doc(hidden)]
pub use schema::{HasPrimaryKey, NoPrimaryKey, SingleKeyAt};
pub use schema::{ParamLayout, Params, Schema, Table};
pub use stream::StreamOptions;
pub use target::{ProjectDatabase, Target};
#[cfg(test)]
pub(crate) use transaction::{BatchedReadTicket, ReadTicket, Transaction, WriteTicket};
pub use transaction::{
    BatchedRows, CommandError, Commands, Committed, Completion, NamedOutputs, PendingWrites,
    RetryPolicy, Rows, ScopedBatchedReadTicket, ScopedReadTicket, Submitted, TransactionError, Tx,
};
pub use vitreon_derive::{Params, Schema, Table, commands, field_name};

/// Fault observers for testing the real persistent commit path.
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub mod persistence_testing {
    use crate::{AccessMode, Database, MigrationPlan, Schema};
    use std::io;

    pub use vitreon_storage::FaultPoint;

    pub(crate) type Observer = Box<dyn FnMut(FaultPoint) -> io::Result<()> + Send>;

    /// Return the storage bytes requested by this database since open.
    pub fn bytes_read<S: Schema, A: AccessMode>(database: &Database<S, A>) -> u64 {
        database.persistence_bytes_read()
    }

    /// Install an observer on a persistent database. Callbacks must not reenter
    /// the database. An error simulates failed I/O and stops that handle.
    pub fn observe<S: Schema, A: AccessMode>(
        database: &Database<S, A>,
        observer: impl FnMut(FaultPoint) -> io::Result<()> + Send + 'static,
    ) {
        database.observe_persistence(Box::new(observer));
    }

    /// Upgrade a database while observing the normal persistence boundaries.
    pub fn upgrade_with_observer(
        target: &crate::Target,
        observer: impl FnMut(FaultPoint) -> io::Result<()> + Send + 'static,
    ) -> Result<crate::StorageFormat, crate::FormatUpgradeError> {
        let mut persistent = crate::persistent::Persistent::open_for_format_upgrade(target)?;
        persistent.set_observer(Box::new(observer));
        persistent.upgrade_storage_format()
    }

    /// Observe attempts to encode a migration image after capturing its live base.
    pub fn observe_migration_encoding(
        plan: &mut MigrationPlan,
        observer: impl Fn() + Send + Sync + 'static,
    ) {
        plan.observe_encoding = Some(std::sync::Arc::new(observer));
    }
}
