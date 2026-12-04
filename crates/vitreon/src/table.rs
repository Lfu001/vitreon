//! Opt-in operations for Vitreon tables.

use crate::{Delete, InsertBuilder, Query, Table};

/// Start a relational operation on a table.
///
/// Import this trait to call `Stock::query()`, `Stock::delete()`, or
/// `Stock::upsert()`. If the name is in use, qualify the operation as
/// `<Stock as TableOperations>::delete()`.
pub trait TableOperations: Table {
    /// Start a typed query from this table.
    fn query() -> Query<Self> {
        Query::__table()
    }

    /// Insert a row or replace the complete row with the same primary key.
    /// Batch input may contain each primary key at most once.
    fn upsert() -> InsertBuilder<Self> {
        InsertBuilder::__upsert()
    }

    /// Start a deletion from this table. A deletion without a filter removes every row.
    fn delete() -> Delete<Self> {
        Delete::__new()
    }
}

impl<T: Table> TableOperations for T {}
