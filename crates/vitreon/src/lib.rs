//! Embedded relational operations with typed Rust schemas, parameters, and results.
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
//! Transactions are serializable. A conflicting attempt can be retried with
//! the same inputs against a fresh snapshot according to the [`RetryPolicy`].
//! After successful [`Transaction::readback`], the application owns any retry.
//! Temporary databases validate dependencies at table granularity, including
//! empty reads, [indexed lookups](Query::lookup), and both sides of foreign
//! keys. A change elsewhere in a table on which the transaction depends can
//! cause it to retry.
//!
//! [`Select::for_update`] acquires row locks for transactions that need to
//! coordinate competing updates. [`InsertBuilder::generated_identity`]
//! reserves a primary key once per executed command and reuses it across
//! attempts. Aborted transactions can leave gaps in the generated keys.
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
mod group;
mod join;
mod mutation;
mod numeric;
mod operation;
mod query;
mod row;
mod scalar;
mod schema;
mod stream;
pub mod table;
mod transaction;

pub use constraint::{Constraints, Key};
pub use database::{Database, Target};
pub use errors::*;
pub use expression::{Column, ComparisonOperand, Expr, IntoExpr, Nulls, Order, Param};
pub use group::{Group, GroupKey, Grouped};
pub use join::{FullJoin, InnerJoin, JoinRow, LeftJoin, RightJoin};
#[doc(hidden)]
pub use join::{Optional, Present};
#[doc(hidden)]
pub use mutation::InsertSlots;
pub use mutation::{Batch, BatchInsert, Delete, IdentityInsert, Insert, InsertBuilder, Update};
pub use numeric::{Number, Numeric};
pub use operation::{
    Bound, Operation, Pipeline, PipelineDescriptor, Prepared, ReadOperation, WriteOperation,
};
pub use query::{Projection, Query, Select};
#[doc(hidden)]
pub use row::{EncodedParams, EncodedRow, EncodedScalar, EvalRow};
pub use scalar::{Date, Decimal, F64, Predicate, Scalar, ScalarValue, Timestamp, Uuid};
pub use schema::{__table_id, ParamLayout, Params, Schema, Table};
pub use stream::StreamOptions;
pub use transaction::{
    BatchedReadTicket, BatchedRows, CommandBuffer, CommandEncoder, Committed, ReadTicket,
    RetryPolicy, Rows, Transaction, WriteTicket,
};
pub use vitreon_derive::{Params, Schema, Table};
