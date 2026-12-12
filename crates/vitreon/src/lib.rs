//! Embedded relational operations with typed Rust schemas, parameters, and results.
//!
//! # Choose a workflow
//!
//! - [Insert a row and read it back](Database) in a temporary database.
//! - [Read results in batches](CommandEncoder::read_batched) with a work limit.
//! - [Resolve a lost write response](Database::request_status) before retrying.
//! - [Migrate an open database](Admin) through a verified [SchemaHistory].
//! - [Back up a database and check restored rows](Database::backup).
//!
//! # Run a transaction
//!
//! Define a schema with [`Schema`], assemble a [`Pipeline`] and prepare it on a
//! [`Database`]. Bind input values, record the bound operation in a
//! [`CommandEncoder`], and submit its command buffer to a [`Transaction`].
//! Read rows through their read ticket. Fetch write outputs using their write
//! tickets after the transaction commits. [`CommandEncoder::write_if`] uses a
//! typed query to conditionally execute a write within the same attempt.
//!
//! Record a read with [`CommandEncoder::read_batched`] and [`StreamOptions`]
//! to limit work and fetch rows incrementally. [`BatchedRows::try_next_batch`]
//! yields batches until explicit normal completion or a terminal error.
//! [`BatchedRows::try_collect`] requires normal completion before returning the
//! accumulated rows. [`Batch::try_from_iter`] limits the input to one
//! atomic batch insert or upsert.
//!
//! # Conflicts and locks
//!
//! Transactions are serializable. A conflicting attempt can be retried with
//! the same inputs against a fresh snapshot according to the [`RetryPolicy`].
//! After successfully opening either kind of readback stream, the application
//! owns any retry.
//! Databases validate dependencies at table granularity, including
//! empty reads, [indexed lookups](Query::lookup), and both sides of foreign
//! keys. A change elsewhere in a table on which the transaction depends can
//! cause it to retry.
//!
//! [`Select::for_update`] acquires row locks for transactions that need to
//! coordinate competing updates. [`InsertBuilder::generated_identity`]
//! reserves a primary key once per executed command and reuses it across
//! attempts. Aborted transactions can leave gaps in the generated keys.
//!
//! # Persistent storage and recovery
//!
//! Pass the result of [Target::path] to [Database::create] or [Database::open] on
//! supported local storage. A successful write commit survives an abnormal
//! process or system shutdown, including power loss under the target's
//! operating conditions. Save the transaction's [RequestId] before awaiting
//! commit. If the response is lost, check [Database::request_status] before
//! repeating a request. A read-only open reports when write recovery is needed.
//!
//! A clean open checks publication metadata and the catalog. Reads verify
//! the pages and rows they access. If a read detects [corruption](StorageError::Corruption),
//! the store stops. Preserve the files for diagnosis. Vitreon does not
//! silently fall back to a previous snapshot. A write commit publishes a
//! complete database image, so memory and write volume grow with database size.
//!
//! # Query and modify rows
//!
//! Queries use Rust's `Option<T>` for nullable columns and choose a null order
//! for each nullable sort term. Use an explicit sort and enough tie-breakers
//! for reproducible pages.
//!
//! Import [`table::TableOperations`] to use `query()`, `delete()`, and
//! `upsert()`. Use `query()` to join sources or form groups before selecting
//! a result.
//! Join predicates use [`InnerJoin`] to reference both inputs. In an outer join,
//! select columns through the corresponding join type to receive `Option<T>`
//! for a side that may be absent. Use [`Group`] for group keys and aggregates.
//!
//! An insert, update, delete, or upsert validates its completed set of changes.
//! A failed expression or constraint aborts the transaction, including earlier
//! submitted writes. Declare constraints on the schema with [`Constraints`].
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

mod concurrency;
mod constraint;
mod database;
mod errors;
mod expression;
mod migration;
mod mutation;
mod numeric;
mod operation;
mod persistent;
mod persistent_scalar;
mod query;
mod row;
mod scalar;
mod schema;
mod stream;
pub mod table;
mod target;
mod transaction;

pub use constraint::{Constraints, Key};
pub use database::{Admin, BackupError, BackupInfo, BackupOptions, Database};
pub use errors::*;
pub use expression::{Column, ComparisonOperand, Expr, IntoExpr, Nulls, Order, Param};
pub use migration::{
    HistoricalColumn, HistoricalRow, HistoricalTable, HistoryError, Migration, MigrationPlan,
    MigrationRequest, MigrationStatus, ObjectId, SchemaHistory, SchemaPoint, Transform,
    TransformBuilder, TransformContext, TransformError, TransformInput, TransformLimits,
    TransformOutput, TransformRows,
};
#[doc(hidden)]
pub use mutation::InsertSlots;
pub use mutation::{Batch, BatchInsert, Delete, IdentityInsert, Insert, InsertBuilder, Update};
pub use numeric::{Number, Numeric};
pub use operation::{
    Bound, Operation, Pipeline, PipelineDescriptor, Prepared, ReadOperation, WriteOperation,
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
pub use row::{EncodedParams, EncodedRow, EncodedScalar, EvalRow};
pub use scalar::{Date, Decimal, F64, Predicate, Scalar, ScalarValue, Timestamp, Uuid};
pub use schema::{__table_id, ParamLayout, Params, Schema, Table};
pub use stream::StreamOptions;
pub use target::{ProjectDatabase, Target};
pub use transaction::{
    BatchedReadTicket, BatchedRows, CommandBuffer, CommandEncoder, Committed, ReadTicket,
    RetryPolicy, Rows, Transaction, WriteTicket,
};
pub use vitreon_derive::{Params, Schema, Table};

/// Fault observers for testing the real persistent commit path.
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub mod persistence_testing {
    use crate::{Database, MigrationPlan, Schema};
    use std::io;

    pub use vitreon_storage::FaultPoint;

    pub(crate) type Observer = Box<dyn FnMut(FaultPoint) -> io::Result<()> + Send>;

    /// Return the storage bytes requested by this database since open.
    pub fn bytes_read<S: Schema>(database: &Database<S>) -> u64 {
        database.persistence_bytes_read()
    }

    /// Install an observer on a persistent database. Callbacks must not reenter
    /// the database. An error simulates failed I/O and stops that handle.
    pub fn observe<S: Schema>(
        database: &Database<S>,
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
