use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use vitreon_storage::{AccessMode, SnapshotReader, Store};

use crate::{
    EvalRow, MigrationError, MigrationPlan, MigrationRequest, MigrationStatus, ObjectId, OpenError,
    SchemaHistory, StorageError,
    database::{Data, TableData},
    migration::MigrationStep,
};

use super::{
    Catalog, Encoding, ImageError, Layout, Persistent, Reservations, Sequences,
    pages::MigrationReceipts, persistent_scalar::Value,
};

pub(crate) struct MigrationSnapshot {
    catalog: Catalog,
    reader: SnapshotReader,
}

pub(crate) struct MigrationBasis {
    encoding: Encoding,
    generation: u64,
    revision: u64,
    receipts: Vec<[u8; 16]>,
    migrations: MigrationReceipts,
    reader: SnapshotReader,
}

pub(crate) struct MigrationPublication {
    generation: u64,
    revision: u64,
    bytes: Vec<u8>,
    catalog_len: usize,
}

impl Persistent {
    pub(crate) fn open_admin(
        path: &Path,
        expected: Option<&SchemaHistory>,
    ) -> Result<Self, OpenError> {
        let mode = AccessMode::ReadWrite;
        let (storage, (catalog, generation, reader, reservations)) = Store::open_paged(
            path,
            mode,
            |store, bytes, generation, reader| -> Result<_, OpenError> {
                let catalog = Catalog::decode(bytes, &reader, mode)?;
                catalog.validate_tables(&reader)?;
                if let Some(source) = expected {
                    catalog.check_migration_history(source, &reader)?;
                } else if let Some(image) = catalog.history {
                    image.points(&reader)?;
                }
                let reservations = Reservations::open(store, mode, &catalog, path)?;
                Ok((catalog, generation, reader, reservations))
            },
        )?;
        let encoding = catalog.encoding();
        let layout = Layout {
            tables: Vec::new(),
            definition: catalog.schema,
            history: None,
        };
        Ok(Self::new(
            layout,
            encoding,
            storage,
            generation,
            reader,
            catalog.receipts,
            catalog.migrations,
            catalog.history,
            reservations,
        ))
    }

    pub(crate) fn bind_layout(
        &mut self,
        layout: Arc<Layout>,
        empty: &Data,
    ) -> Result<(Data, Sequences), OpenError> {
        let snapshot = self.catalog_snapshot()?;
        snapshot.catalog.check_layout(&layout, &snapshot.reader)?;
        let sequences = layout
            .tables
            .iter()
            .enumerate()
            .map(|(index, table)| (table.id, self.reservations.floor(index)))
            .collect();
        let data = snapshot.catalog.install(&layout, &snapshot.reader, empty);
        self.layout = layout;
        Ok((data, sequences))
    }

    pub(crate) fn verify_layout(&mut self, layout: &Layout) -> Result<(), OpenError> {
        let snapshot = self.catalog_snapshot()?;
        snapshot.catalog.check_layout(layout, &snapshot.reader)
    }

    pub(crate) fn migration_request(
        &mut self,
        plan: &MigrationPlan,
    ) -> Result<MigrationRequest, MigrationError> {
        let request = MigrationRequest::new(self.encoding.database, plan)?;
        self.check_migration_source(&plan.source)?;
        Ok(request)
    }

    pub(crate) fn migration_status(
        &mut self,
        request: MigrationRequest,
    ) -> Result<MigrationStatus, MigrationError> {
        if request.database != self.encoding.database {
            return Ok(MigrationStatus::Mismatch);
        }
        let snapshot = self.catalog_snapshot()?;
        let Some(image) = snapshot.catalog.history else {
            return Ok(MigrationStatus::Mismatch);
        };
        let points = image.points(&snapshot.reader)?;
        let source = request.source();
        let destination = request.destination();
        if source.lineage() != image.point().lineage()
            || destination.lineage() != source.lineage()
            || destination.version() <= source.version()
        {
            return Ok(MigrationStatus::Mismatch);
        }
        let recorded = snapshot
            .catalog
            .migrations
            .contains(&snapshot.reader, request.receipt())?;
        if points.contains(&source) && points.contains(&destination) {
            return Ok(MigrationStatus::Reached { recorded });
        }
        if recorded {
            return Err(StorageError::from(
                snapshot
                    .reader
                    .corruption("migration receipt has no matching history"),
            )
            .into());
        }
        if image.point() == source {
            Ok(MigrationStatus::NotApplied)
        } else {
            Ok(MigrationStatus::Mismatch)
        }
    }

    pub(crate) fn check_migration_source(
        &mut self,
        source: &SchemaHistory,
    ) -> Result<MigrationSnapshot, MigrationError> {
        let snapshot = self.catalog_snapshot()?;
        snapshot
            .catalog
            .check_migration_history(source, &snapshot.reader)?;
        Ok(snapshot)
    }

    pub(crate) fn migration_sequences(
        &self,
        before: &SchemaHistory,
        after: &MigrationStep,
    ) -> Sequences {
        let floors: HashMap<_, _> = before
            .tables
            .values()
            .enumerate()
            .map(|(index, table)| (table.id, self.reservations.floor(index)))
            .collect();
        after
            .layout
            .tables
            .iter()
            .filter_map(|table| {
                let id = after.history().tables[&table.definition.name].id;
                floors.get(&id).copied().map(|floor| (table.id, floor))
            })
            .collect::<HashMap<TypeId, i64>>()
    }

    pub(crate) fn migration_basis(&mut self) -> Result<MigrationBasis, StorageError> {
        let revision = self
            .history_image
            .expect("versioned source")
            .revision
            .checked_add(1)
            .ok_or(StorageError::GenerationExhausted)?;
        Ok(MigrationBasis {
            encoding: self.encoding,
            generation: self.generation,
            revision,
            receipts: self.storage.receipt_ids()?,
            migrations: self.migrations,
            reader: self.reader.clone(),
        })
    }

    pub(crate) fn publish_migration(
        &mut self,
        request: MigrationRequest,
        destination: &MigrationStep,
        data: &Data,
        sequences: &Sequences,
        publication: MigrationPublication,
    ) -> Result<Data, MigrationError> {
        if publication.generation != self.generation {
            return Err(StorageError::StaleSnapshot {
                expected: publication.generation,
                actual: self.generation,
            }
            .into());
        }
        let (catalog, reader) = self
            .publish_image(
                request.commit_id(),
                &publication.bytes,
                publication.catalog_len,
            )
            .map_err(|error| match error {
                ImageError::Before(error) => MigrationError::Storage(error),
                ImageError::Unknown(error) => MigrationError::OutcomeUnknown(error),
                ImageError::Duplicate => MigrationError::RequestMismatch,
            })?;
        self.layout = destination.layout.clone();
        self.reservations
            .rebase(publication.revision, &self.layout, sequences);
        Ok(catalog.install(&self.layout, &reader, data))
    }

    fn catalog_snapshot(&mut self) -> Result<MigrationSnapshot, StorageError> {
        self.check_running()?;
        let (bytes, reader) = self.storage.read_catalog().map_err(StorageError::from)?;
        let catalog = serde_json::from_slice(&bytes)
            .map_err(|_| reader.corruption("invalid database catalog"))?;
        Ok(MigrationSnapshot { catalog, reader })
    }
}

impl MigrationBasis {
    pub(crate) fn encode(
        mut self,
        plan: &MigrationPlan,
        request: MigrationRequest,
        destination: &MigrationStep,
        data: &Data,
        sequences: &Sequences,
    ) -> Result<MigrationPublication, MigrationError> {
        #[cfg(feature = "fault-injection")]
        if let Some(observer) = &plan.observe_encoding {
            observer();
        }
        #[cfg(not(feature = "fault-injection"))]
        let _ = plan;
        let mut migrations = self.migrations.entries(&self.reader)?;
        let receipt = request.receipt();
        let Err(index) = migrations.binary_search(&receipt) else {
            return Err(MigrationError::RequestMismatch);
        };
        migrations.insert(index, receipt);
        self.receipts
            .push(request.commit_id().storage_id().0.to_le_bytes());
        let (bytes, catalog_len) = Catalog::encode(
            self.encoding,
            &destination.layout,
            data,
            sequences,
            &self.receipts,
            self.revision,
            &migrations,
        )?;
        Ok(MigrationPublication {
            generation: self.generation,
            revision: self.revision,
            bytes,
            catalog_len,
        })
    }
}

impl Catalog {
    fn check_migration_history(
        &self,
        source: &SchemaHistory,
        reader: &SnapshotReader,
    ) -> Result<(), OpenError> {
        let Some(image) = self.history else {
            return Err(OpenError::SchemaMismatch);
        };
        if self.schema != source.storage_definition() {
            return Err(OpenError::SchemaMismatch);
        }
        image.validate(source, reader)?;
        image.audit(source, reader)?;
        Ok(())
    }
}

impl MigrationSnapshot {
    pub(crate) fn prepare(
        self,
        plan: &MigrationPlan,
        affected: &HashSet<ObjectId>,
        canceled: &Arc<AtomicBool>,
    ) -> Result<Data, MigrationError> {
        let mut previous = None;
        let mut history = plan.source.as_ref();
        for step in &plan.steps {
            let mut data = self.project(history, previous.as_ref(), step, affected, canceled)?;
            step.constraints.validate_all(&data)?;
            data.constraints = step.constraints.clone();
            for transform in &step.transforms {
                check_canceled(canceled)?;
                transform
                    .run(&mut data, canceled)
                    .map_err(|error| MigrationError::Transform {
                        name: transform.name().to_owned(),
                        error,
                    })?;
            }
            previous = Some((step.layout.clone(), data));
            history = step.history();
        }
        Ok(previous.expect("nonempty migration plan").1)
    }

    fn project(
        &self,
        before: &SchemaHistory,
        previous: Option<&(Arc<Layout>, Data)>,
        step: &MigrationStep,
        affected: &HashSet<ObjectId>,
        canceled: &AtomicBool,
    ) -> Result<Data, MigrationError> {
        let after = step.history();
        let fills = after
            .migration_fills()
            .map_err(|_| MigrationError::HistoryMismatch)?;
        let source_names: HashMap<_, _> = before
            .tables
            .iter()
            .map(|(name, table)| (table.id, name))
            .collect();
        let mut data = Data::new(crate::Constraints::new());
        for target in &step.layout.tables {
            check_canceled(canceled)?;
            let target_ids = &after.tables[&target.definition.name];
            if !affected.contains(&target_ids.id) {
                continue;
            }
            let Some(&name) = source_names.get(&target_ids.id) else {
                continue;
            };
            let prior_ids = &before.tables[name].columns;
            let disk_columns: HashMap<_, _> = prior_ids
                .values()
                .copied()
                .enumerate()
                .map(|(index, id)| (id, index))
                .collect();
            let retype = |old: &mut [Value]| -> Result<EvalRow, MigrationError> {
                check_canceled(canceled)?;
                let fields = target
                    .columns
                    .iter()
                    .map(|column| {
                        let id = target_ids.columns[column.name];
                        let value = if let Some(&index) = disk_columns.get(&id) {
                            std::mem::replace(&mut old[index], Value::Null)
                        } else {
                            fills
                                .get(&id)
                                .cloned()
                                .ok_or(MigrationError::HistoryMismatch)?
                        };
                        (column.decode)(value).ok_or_else(|| {
                            MigrationError::Storage(
                                self.reader
                                    .corruption("migration value does not match its column")
                                    .into(),
                            )
                        })
                    })
                    .collect::<Result<_, _>>()?;
                Ok(EvalRow::table(fields))
            };
            let rows = match previous {
                Some((layout, previous)) => {
                    let definition = layout
                        .tables
                        .iter()
                        .find(|table| &table.definition.name == name)
                        .expect("previous migration step includes the source table");
                    let Some(rows) = previous.tables.get(&definition.id) else {
                        continue;
                    };
                    rows.rows()?
                        .iter()
                        .map(|row| {
                            let mut values = vec![Value::Null; definition.columns.len()];
                            for (column, value) in definition
                                .columns
                                .iter()
                                .zip(row.get::<crate::EncodedRow>())
                            {
                                values[column.disk_index] = value.persistent_value();
                            }
                            retype(&mut values)
                        })
                        .collect::<Result<_, _>>()?
                }
                None => {
                    let index = self
                        .catalog
                        .schema
                        .tables
                        .iter()
                        .position(|table| &table.name == name)
                        .expect("source catalog was checked against the history");
                    let pages = &self.catalog.tables[index].pages;
                    (0..pages.len())
                        .map(|position| {
                            let mut values = pages
                                .row_values(&self.reader, position)?
                                .expect("row count was verified");
                            retype(&mut values)
                        })
                        .collect::<Result<_, _>>()?
                }
            };
            data.tables
                .insert(target.id, Arc::new(TableData::loaded(rows)));
        }
        Ok(data)
    }
}

fn check_canceled(canceled: &AtomicBool) -> Result<(), MigrationError> {
    if canceled.load(Ordering::Acquire) {
        Err(MigrationError::Canceled)
    } else {
        Ok(())
    }
}
