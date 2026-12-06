use std::{collections::HashMap, path::Path, sync::Arc};

use vitreon_storage::{AccessMode, CommitError, Publication, SnapshotReader, Store};

use crate::{
    Constraints, EvalRow, MigrationError, OpenError, RequestId, Schema, SchemaHistory,
    StorageError,
    database::{Data, TableData},
};

use super::{Catalog, Layout, Persistent, Reservations, Sequences, persistent_scalar::Value};

impl Persistent {
    pub(crate) fn migrate<Next: Schema>(
        path: &Path,
        before: &SchemaHistory,
    ) -> Result<(Self, Data, Sequences), MigrationError> {
        let destination_constraints = Next::__constraints();
        let destination = Layout::new::<Next>(&destination_constraints)?;
        let after = destination.history.ok_or(MigrationError::HistoryMismatch)?;
        if !after.is_extension_of(before) {
            return Err(MigrationError::HistoryMismatch);
        }
        let mode = AccessMode::ReadWrite;
        let (mut storage, (source, source_reader, generation, mut reservations)) =
            Store::open_paged(
                path,
                mode,
                |store, bytes, generation, reader| -> Result<_, OpenError> {
                    let catalog = Catalog::decode(bytes, &reader, path)?;
                    if catalog.schema != before.storage_definition() {
                        return Err(OpenError::SchemaMismatch);
                    }
                    let image = catalog.history.ok_or(OpenError::SchemaMismatch)?;
                    image.validate(before, &reader)?;
                    catalog.validate_tables(&reader)?;
                    image.audit(before, &reader)?;
                    let reservations = Reservations::open(store, mode, &catalog, path)?;
                    Ok((catalog, reader, generation, reservations))
                },
            )?;
        let revision = source
            .history
            .expect("versioned source")
            .revision
            .checked_add(1)
            .ok_or(StorageError::GenerationExhausted)?;
        let (data, sequences) = source.migrated_data(
            before,
            &source_reader,
            &reservations,
            &destination,
            destination_constraints,
        )?;

        let database = source.database;
        let mut receipts = storage.receipt_ids().map_err(StorageError::from)?;
        let request = loop {
            let request = RequestId::new(database)?.storage_id();
            if !receipts.contains(&request.0.to_le_bytes()) {
                break request;
            }
        };
        receipts.push(request.0.to_le_bytes());
        let (bytes, catalog_len) = Catalog::encode(
            database,
            &destination,
            &data,
            &sequences,
            &receipts,
            revision,
        )?;
        let generation = match storage.commit_admitted(generation, request, &bytes, catalog_len) {
            Ok(Publication::Published { generation }) => generation,
            Ok(Publication::AlreadyCommitted { .. }) => {
                return Err(MigrationError::OutcomeUnknown(
                    source_reader
                        .corruption("migration receipt unexpectedly already committed")
                        .into(),
                ));
            }
            Err(CommitError::NotCommitted(error)) => return Err(StorageError::from(error).into()),
            Err(CommitError::OutcomeUnknown(error)) => {
                return Err(MigrationError::OutcomeUnknown(error.into()));
            }
        };
        let (bytes, reader) = storage
            .read_catalog()
            .map_err(|error| MigrationError::OutcomeUnknown(error.into()))?;
        let catalog: Catalog = serde_json::from_slice(&bytes).map_err(|_| {
            MigrationError::OutcomeUnknown(
                reader.corruption("invalid newly published catalog").into(),
            )
        })?;
        let history = catalog.history;
        let receipts = catalog.receipts;
        let data = catalog.install(&destination, &reader, &data);
        reservations.rebase(revision, &destination, &sequences);
        let persistent = Self::new(
            destination,
            database,
            storage,
            generation,
            reader,
            receipts,
            history,
            reservations,
        );
        Ok((persistent, data, sequences))
    }
}

impl Catalog {
    fn migrated_data(
        &self,
        before: &SchemaHistory,
        reader: &SnapshotReader,
        reservations: &Reservations,
        destination: &Layout,
        constraints: Constraints,
    ) -> Result<(Data, Sequences), MigrationError> {
        let after = destination.history.expect("versioned destination");
        let fills = after
            .migration_fills()
            .map_err(|_| MigrationError::HistoryMismatch)?;
        let source_tables: HashMap<_, _> = self
            .schema
            .tables
            .iter()
            .zip(&self.tables)
            .enumerate()
            .map(|(index, (definition, table))| {
                (
                    before.tables[&definition.name].id,
                    (index, definition, table),
                )
            })
            .collect();
        let mut data = Data::new(constraints);
        let mut sequences = Sequences::new();
        for table in &destination.tables {
            let target_ids = &after.tables[&table.definition.name];
            let Some(&(index, definition, source)) = source_tables.get(&target_ids.id) else {
                continue;
            };
            let old_ids = &before.tables[&definition.name].columns;
            let source_columns: HashMap<_, _> = definition
                .columns
                .iter()
                .enumerate()
                .map(|(index, (name, _))| (old_ids[name], index))
                .collect();
            let mut migrated = Vec::with_capacity(source.pages.len());
            for position in 0..source.pages.len() {
                let mut old = source
                    .pages
                    .row_values(reader, position)?
                    .expect("row count was verified");
                let fields = table.columns.iter().map(|column| {
                    let id = target_ids.columns[column.name];
                    let value = if let Some(&index) = source_columns.get(&id) {
                        std::mem::replace(&mut old[index], Value::Null)
                    } else {
                        fills
                            .get(&id)
                            .cloned()
                            .ok_or(MigrationError::HistoryMismatch)?
                    };
                    (column.decode)(value).ok_or_else(|| {
                        MigrationError::Storage(
                            reader
                                .corruption("schema migration value does not match its column")
                                .into(),
                        )
                    })
                });
                migrated.push(EvalRow::table(fields.collect::<Result<_, _>>()?));
            }
            data.tables
                .insert(table.id, Arc::new(TableData::loaded(migrated)));
            sequences.insert(table.id, reservations.floor(index));
        }
        data.constraints.validate_all(&data)?;
        Ok((data, sequences))
    }
}
