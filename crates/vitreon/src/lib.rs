//! Embedded relational operations with typed Rust schemas, parameters, and results.
//!
//! Define a schema with [`Schema`], assemble a [`Pipeline`] and prepare it on a
//! [`Database`]. Bind input values, record the bound operation in a
//! [`CommandEncoder`], and submit its command buffer to a [`Transaction`].
//! Read rows through their read ticket. Fetch write outputs using their write
//! tickets after the transaction commits.

extern crate self as vitreon;

mod database;
mod errors;
mod expression;
mod operation;
mod schema;
mod transaction;

pub use database::{Database, Target};
pub use errors::*;
pub use expression::{Column, Expr, IntoExpr, Order, Param, Scalar};
#[doc(hidden)]
pub use operation::InsertSlots;
pub use operation::{
    Bound, Insert, InsertBuilder, Operation, Pipeline, PipelineDescriptor, Prepared, Projection,
    ReadOperation, Select, Update, WriteOperation,
};
pub use schema::{__table_id, ParamLayout, Params, Schema, Table};
pub use transaction::{
    CommandBuffer, CommandEncoder, Committed, ReadTicket, Rows, Transaction, WriteTicket,
};
pub use vitreon_derive::{Params, Schema, Table};
