use std::{any::TypeId, fmt::Write, marker::PhantomData};

use crate::{Column, ScalarValue, Schema, Table, persistent_scalar};

use super::{HistoryError, ObjectId, SchemaHistory, SchemaPoint};

/// A table reference derived from a specific historical schema point.
#[derive(Clone, Copy)]
pub struct HistoricalTable {
    pub(super) point: SchemaPoint,
    pub(super) id: ObjectId,
}

impl HistoricalTable {
    #[doc(hidden)]
    pub const fn __from_history(
        lineage: [u8; 16],
        version: u64,
        record: [u8; 32],
        id: [u8; 32],
    ) -> Self {
        Self {
            point: SchemaPoint {
                lineage,
                version,
                record,
            },
            id: ObjectId(id),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum TableSource {
    Rust(TypeId),
    History(HistoricalTable),
}

pub(super) enum ColumnSource {
    Rust(TypeId, &'static str),
    History(HistoricalTable, ObjectId),
}

/// A typed column reference derived from a specific historical schema point.
pub struct HistoricalColumn<V> {
    pub(super) source: ColumnSource,
    scalar: PhantomData<fn(V) -> V>,
}

impl<V: ScalarValue> HistoricalColumn<V> {
    #[doc(hidden)]
    pub const fn __from_history(table: HistoricalTable, id: [u8; 32]) -> Self {
        Self {
            source: ColumnSource::History(table, ObjectId(id)),
            scalar: PhantomData,
        }
    }
}

impl<T: Table, V: ScalarValue> From<Column<T, V>> for HistoricalColumn<V> {
    fn from(column: Column<T, V>) -> Self {
        Self {
            source: ColumnSource::Rust(TypeId::of::<T>(), column.name()),
            scalar: PhantomData,
        }
    }
}

impl SchemaHistory {
    /// Derive a table reference by its name at this point.
    pub fn table(&self, name: &str) -> Result<HistoricalTable, HistoryError> {
        self.tables
            .get(name)
            .map(|table| HistoricalTable {
                point: self.point,
                id: table.id,
            })
            .ok_or(HistoryError::InvalidReference)
    }

    /// Derive a typed column reference by its table and column names at this point.
    pub fn column<V: ScalarValue>(
        &self,
        table: &str,
        column: &str,
    ) -> Result<HistoricalColumn<V>, HistoryError> {
        let reference = self.table(table)?;
        let ty = persistent_scalar::scalar_type::<V>();
        if self.logical.tables[table].columns.get(column) != Some(&ty) {
            return Err(HistoryError::InvalidReference);
        }
        let id = self.tables[table].columns[column];
        Ok(HistoricalColumn::__from_history(reference, id.0))
    }

    /// Generate Rust constants for the historical table and column references.
    ///
    /// Include the emitted source in a module named for this schema version.
    /// The generated constants refer to the crate through the name `vitreon`.
    pub fn rust_references<S: Schema>(&self) -> Result<String, HistoryError> {
        self.rust_references_for::<S>(self)
    }

    /// Generate references for a verified ancestor after validating the current schema.
    pub fn rust_references_for<S: Schema>(
        &self,
        point: &SchemaHistory,
    ) -> Result<String, HistoryError> {
        self.verify_schema::<S>()?;
        self.verify_append(point)?;
        Ok(point.emit_references())
    }

    fn emit_references(&self) -> String {
        let mut source = String::new();
        for (name, table) in &self.tables {
            let table_name = rust_identifier(name);
            writeln!(
                source,
                "#[allow(non_upper_case_globals)]\npub const {table_name}: ::vitreon::HistoricalTable = ::vitreon::HistoricalTable::__from_history({:?}, {}, {:?}, {:?});",
                self.point.lineage, self.point.version, self.point.record, table.id.0,
            ).expect("writing to String");
            writeln!(source, "pub mod {table_name} {{").expect("writing to String");
            for (column, id) in &table.columns {
                let ty = self.logical.tables[name].columns[column].rust_type();
                writeln!(
                    source,
                    "    #[allow(non_upper_case_globals)]\n    pub const {}: ::vitreon::HistoricalColumn<{ty}> = ::vitreon::HistoricalColumn::__from_history(super::{table_name}, {:?});",
                    rust_identifier(column), id.0,
                ).expect("writing to String");
            }
            writeln!(source, "}}").expect("writing to String");
        }
        source
    }
}

fn rust_identifier(name: &str) -> String {
    let raw = name.strip_prefix("r#").unwrap_or(name);
    let valid = raw == name
        && !matches!(raw, "_" | "self" | "Self" | "crate" | "super")
        && !raw.starts_with("__vitreon_name_")
        && raw
            .bytes()
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && raw
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    if valid {
        format!("r#{raw}")
    } else {
        let mut escaped = String::from("__vitreon_name_");
        for byte in name.bytes() {
            write!(escaped, "{byte:02x}").expect("writing to String");
        }
        escaped
    }
}
