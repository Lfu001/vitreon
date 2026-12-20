use std::{
    any::{TypeId, type_name},
    cmp::Ordering,
    collections::{BTreeMap, HashMap, HashSet},
    io,
    path::Path,
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use vitreon_storage::{AccessMode, SnapshotReader};

mod backup;
mod format;
mod history;
mod migration;
mod pages;
mod reservations;
use format::Features;
pub use format::{FormatUpgradeError, StorageFormat};
use history::HistoryImage;
pub(crate) use migration::MigrationSnapshot;
pub(crate) use pages::{LookupPositions, RowIdentities, StoredRows};
use pages::{MigrationReceipts, ReceiptIndex, TablePages};
use reservations::Reservations;

use crate::{
    BeginError, CommitError, Constraints, CreateError, EncodedScalar, ExecutionError, ForkError,
    OpenError, RequestStatusError, Schema, SchemaError, SchemaHistory, SchemaPoint, StorageError,
    Table,
    database::{Data, Store, TableData},
    expression::CheckProgram,
    migration::{HistoryTable, LogicalTable},
    persistent_scalar::{self, ScalarType, Value},
    schema::logical_name,
};

/// A durable identifier for one logical commit request, scoped to its database.
///
/// Save the bytes before waiting for a commit so the request can be checked
/// after recovery. Reuse an identifier only to retry the same logical request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RequestId([u8; 32]);

impl RequestId {
    /// Restore an identifier previously obtained from a transaction.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Return the bytes that identify this request in its originating database.
    pub const fn to_bytes(self) -> [u8; 32] {
        self.0
    }

    fn new(database: [u8; 16]) -> Result<Self, StorageError> {
        let mut bytes = [0; 32];
        bytes[..16].copy_from_slice(&database);
        bytes[16..].copy_from_slice(&random_id()?);
        Ok(Self(bytes))
    }

    fn database(self) -> [u8; 16] {
        self.0[..16].try_into().expect("database identifier size")
    }

    fn storage_id(self) -> vitreon_storage::RequestId {
        vitreon_storage::RequestId(u128::from_le_bytes(
            self.0[16..].try_into().expect("request identifier size"),
        ))
    }
}

/// The verified completion state for a persistent commit request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestStatus {
    /// The change and its completion record are part of the database.
    Committed,
    /// No transaction currently holds the request and it has no completion record.
    NotCommitted,
    /// A transaction currently holds the request.
    Pending,
}

#[doc(hidden)]
pub struct StoredColumn {
    pub(crate) name: &'static str,
    pub(crate) scalar: ScalarType,
    decode: fn(Value) -> Option<EncodedScalar>,
    disk_index: usize,
}

impl StoredColumn {
    #[doc(hidden)]
    pub fn __new<V: crate::ScalarValue>(name: &'static str) -> Self {
        Self {
            name,
            scalar: persistent_scalar::scalar_type::<V>(),
            decode: |value| persistent_scalar::decode::<V>(value).map(EncodedScalar::new),
            disk_index: 0,
        }
    }
}

#[doc(hidden)]
pub struct StoredTable {
    pub(crate) id: TypeId,
    pub(crate) definition: TableDefinition,
    pub(crate) columns: Arc<[StoredColumn]>,
}

impl StoredTable {
    #[doc(hidden)]
    pub fn __new<T: Table>(name: &'static str) -> Option<Self> {
        let mut columns = crate::record::table_columns::<T>()?;
        for (index, column) in columns.iter_mut().enumerate() {
            column.disk_index = index;
        }
        let definition = TableDefinition {
            name: name.to_owned(),
            row_type: type_name::<T>().to_owned(),
            columns: columns
                .iter()
                .map(|column| (column.name.to_owned(), column.scalar))
                .collect(),
            primary_key: crate::record::primary_key_columns::<T>()
                .map(|(index, _)| index)
                .collect(),
        };
        Some(Self {
            id: TypeId::of::<T>(),
            definition,
            columns: columns.into(),
        })
    }

    fn normalize_names(&mut self) {
        self.definition.name = logical_name(&self.definition.name).to_owned();
        let columns = Arc::get_mut(&mut self.columns).expect("new layout owns its columns");
        for (column, (name, _)) in columns.iter_mut().zip(&mut self.definition.columns) {
            column.name = logical_name(column.name);
            *name = column.name.to_owned();
        }
    }

    fn canonicalize(&mut self) {
        let mut order: Vec<_> = (0..self.columns.len()).collect();
        order.sort_by_key(|&index| self.columns[index].name);
        let columns = Arc::get_mut(&mut self.columns).expect("new layout owns its columns");
        for (disk, &runtime) in order.iter().enumerate() {
            columns[runtime].disk_index = disk;
        }
        self.definition.row_type.clear();
        self.definition.columns.sort_by(|a, b| a.0.cmp(&b.0));
        for index in &mut self.definition.primary_key {
            *index = columns[*index].disk_index;
        }
    }

    pub(crate) fn column_order_from(&self, source: &Self) -> Vec<usize> {
        let mut runtime = vec![0; source.columns.len()];
        for (index, column) in source.columns.iter().enumerate() {
            runtime[column.disk_index] = index;
        }
        self.columns
            .iter()
            .map(|column| runtime[column.disk_index])
            .collect()
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TableDefinition {
    pub(crate) name: String,
    row_type: String,
    columns: Vec<(String, ScalarType)>,
    primary_key: Vec<usize>,
}

pub(crate) fn duplicate_logical_name<'a>(
    names: impl IntoIterator<Item = &'a str>,
) -> Option<&'a str> {
    let mut names_seen = HashSet::new();
    names
        .into_iter()
        .map(logical_name)
        .find(|name| !names_seen.insert(*name))
}

impl TableDefinition {
    fn validate_names(&self) -> Result<(), SchemaError> {
        if let Some(column) =
            duplicate_logical_name(self.columns.iter().map(|(name, _)| name.as_str()))
        {
            return Err(SchemaError::DuplicateColumnName {
                table: logical_name(&self.name).to_owned(),
                column: column.to_owned(),
            });
        }
        Ok(())
    }

    pub(crate) fn logical_key(&self) -> Vec<String> {
        self.primary_key
            .iter()
            .map(|&position| logical_name(&self.columns[position].0).to_owned())
            .collect()
    }

    pub(crate) fn logical(&self) -> Result<LogicalTable, SchemaError> {
        self.validate_names()?;
        Ok(LogicalTable {
            columns: self
                .columns
                .iter()
                .map(|(name, ty)| (logical_name(name).to_owned(), *ty))
                .collect(),
            key: self.logical_key(),
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ConstraintDefinition {
    pub(crate) table: String,
    pub(crate) columns: Vec<String>,
    pub(crate) kind: ConstraintKind,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum ConstraintIdentity<'a> {
    Unique,
    Foreign(&'a str, &'a [String]),
    Check([u8; 32]),
}

impl ConstraintDefinition {
    /// Give a foreign-key mapping a stable representation for schema history.
    /// Reorder source and target together. A malformed mapping is left intact
    /// so validation can reject it without losing unmatched columns.
    pub(crate) fn canonicalize_foreign_pairs(&mut self) {
        let ConstraintKind::Foreign {
            columns: target, ..
        } = &mut self.kind
        else {
            return;
        };
        if self.columns.len() != target.len() || self.columns.is_sorted() {
            return;
        }
        let mut pairs: Vec<_> = std::mem::take(&mut self.columns)
            .into_iter()
            .zip(std::mem::take(target))
            .collect();
        pairs.sort_unstable();
        (self.columns, *target) = pairs.into_iter().unzip();
    }

    fn identity(&self) -> (&str, &[String], ConstraintIdentity<'_>) {
        let kind = match &self.kind {
            ConstraintKind::Unique => ConstraintIdentity::Unique,
            ConstraintKind::Foreign { table, columns } => {
                ConstraintIdentity::Foreign(table, columns)
            }
            ConstraintKind::Check { fingerprint, .. } => ConstraintIdentity::Check(*fingerprint),
        };
        (&self.table, &self.columns, kind)
    }

    pub(crate) fn compare(&self, other: &Self) -> Ordering {
        self.identity().cmp(&other.identity())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ConstraintKind {
    Unique,
    Foreign {
        table: String,
        columns: Vec<String>,
    },
    Check {
        fingerprint: [u8; 32],
        #[serde(default, skip_serializing_if = "Option::is_none")]
        program: Option<CheckProgram>,
    },
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SchemaDefinition {
    name: String,
    tables: Vec<TableDefinition>,
    pub(crate) constraints: Vec<ConstraintDefinition>,
}

impl SchemaDefinition {
    fn validate_names(&self) -> Result<(), SchemaError> {
        if let Some(name) =
            duplicate_logical_name(self.tables.iter().map(|table| table.name.as_str()))
        {
            return Err(SchemaError::DuplicateTableName(name.to_owned()));
        }
        self.tables
            .iter()
            .try_for_each(TableDefinition::validate_names)
    }

    pub(crate) fn versioned(
        tables: &BTreeMap<String, LogicalTable>,
        constraints: &[ConstraintDefinition],
    ) -> Self {
        Self {
            name: String::new(),
            tables: tables
                .iter()
                .map(|(name, table)| {
                    let columns: Vec<_> = table
                        .columns
                        .iter()
                        .map(|(name, ty)| (name.clone(), *ty))
                        .collect();
                    let primary_key = table
                        .key
                        .iter()
                        .map(|name| {
                            columns
                                .binary_search_by(|(column, _)| column.cmp(name))
                                .expect("verified primary-key column")
                        })
                        .collect();
                    TableDefinition {
                        name: name.clone(),
                        row_type: String::new(),
                        columns,
                        primary_key,
                    }
                })
                .collect(),
            constraints: constraints.to_vec(),
        }
    }
}

pub(crate) struct Layout {
    pub(crate) tables: Vec<StoredTable>,
    pub(crate) definition: SchemaDefinition,
    pub(crate) history: Option<&'static SchemaHistory>,
}

impl Layout {
    pub(crate) fn table(&self, id: TypeId) -> Option<&StoredTable> {
        self.tables.iter().find(|table| table.id == id)
    }

    pub(crate) fn new<S: Schema>(constraints: &Constraints) -> Result<Self, SchemaError> {
        let history = S::__history();
        let mut layout = Self::unbound::<S>(constraints, history.is_some())?;
        if let Some(history) = history {
            if !history.matches(&layout) {
                return Err(SchemaError::HistoryMismatch);
            }
            layout.history = Some(history);
            layout
                .tables
                .sort_by(|a, b| a.definition.name.cmp(&b.definition.name));
            for table in &mut layout.tables {
                table.canonicalize();
            }
            layout.definition.name.clear();
            layout.definition.tables = layout
                .tables
                .iter()
                .map(|table| table.definition.clone())
                .collect();
        }
        Ok(layout)
    }

    pub(crate) fn unbound<S: Schema>(
        constraints: &Constraints,
        versioned: bool,
    ) -> Result<Self, SchemaError> {
        constraints.validate_schema::<S>()?;
        let mut tables = crate::membership::persistent_tables::<S>()
            .ok_or(SchemaError::MissingPersistentLayout)?;
        if versioned {
            for table in &mut tables {
                table.normalize_names();
            }
        }
        let definition = SchemaDefinition {
            name: type_name::<S>().to_owned(),
            tables: tables
                .iter()
                .map(|table| table.definition.clone())
                .collect(),
            constraints: constraints.definitions(&tables, versioned)?,
        };
        definition.validate_names()?;
        Ok(Self {
            tables,
            definition,
            history: None,
        })
    }

    pub(crate) fn history_table(&self, id: TypeId) -> Option<&HistoryTable> {
        let history = self.history?;
        let table = self.tables.iter().find(|table| table.id == id)?;
        history.tables.get(&table.definition.name)
    }
}

#[derive(Deserialize, Serialize)]
struct Catalog {
    format: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    features: Option<Features>,
    database: [u8; 16],
    schema: SchemaDefinition,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    history: Option<HistoryImage>,
    tables: Vec<TableCatalog>,
    receipts: ReceiptIndex,
    #[serde(default, skip_serializing_if = "MigrationReceipts::is_empty")]
    migrations: MigrationReceipts,
}

#[derive(Serialize)]
struct CatalogRef<'a> {
    format: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    features: Option<Features>,
    database: [u8; 16],
    schema: &'a SchemaDefinition,
    #[serde(skip_serializing_if = "Option::is_none")]
    history: Option<HistoryImage>,
    tables: Vec<TableCatalog>,
    receipts: ReceiptIndex,
    #[serde(skip_serializing_if = "MigrationReceipts::is_empty")]
    migrations: MigrationReceipts,
}

#[derive(Serialize, Deserialize)]
struct TableCatalog {
    pages: TablePages,
    sequence: i64,
}

type Sequences = HashMap<TypeId, i64>;

#[derive(Clone, Copy)]
struct Encoding {
    database: [u8; 16],
    format: StorageFormat,
}

struct CatalogMetadata {
    receipts: ReceiptIndex,
    migrations: MigrationReceipts,
    history: Option<HistoryImage>,
}

impl Catalog {
    fn metadata(&self) -> CatalogMetadata {
        CatalogMetadata {
            receipts: self.receipts,
            migrations: self.migrations,
            history: self.history,
        }
    }

    fn encode(
        encoding: Encoding,
        layout: &Layout,
        data: &Data,
        sequences: &Sequences,
        receipts: &[[u8; 16]],
        revision: u64,
        migrations: &[[u8; 32]],
    ) -> Result<(Vec<u8>, usize), ExecutionError> {
        let mut bytes = Vec::new();
        let history = layout
            .history
            .map(|history| HistoryImage::write(history, revision, &mut bytes))
            .transpose()?;
        let mut tables = Vec::with_capacity(layout.tables.len());
        for table in &layout.tables {
            let rows = data.tables.get(&table.id).map_or_else(
                || Ok(std::borrow::Cow::Borrowed(&[][..])),
                |table| table.rows(),
            )?;
            tables.push(TableCatalog {
                pages: TablePages::write(&mut bytes, &rows, &table.columns),
                sequence: sequences.get(&table.id).copied().unwrap_or_default(),
            });
        }
        let receipts = ReceiptIndex::write(&mut bytes, receipts);
        let migrations = MigrationReceipts::write(&mut bytes, migrations);
        let offset = bytes.len();
        serde_json::to_writer(
            &mut bytes,
            &CatalogRef {
                format: encoding.format as u32,
                features: encoding.format.features(),
                database: encoding.database,
                schema: &layout.definition,
                history,
                tables,
                receipts,
                migrations,
            },
        )
        .expect("catalog values are serializable");
        let catalog_len = bytes.len() - offset;
        Ok((bytes, catalog_len))
    }

    fn open(
        bytes: &[u8],
        layout: &Layout,
        reader: &SnapshotReader,
        mode: AccessMode,
    ) -> Result<Self, OpenError> {
        let catalog = Self::decode(bytes, reader, mode)?;
        catalog.check_layout(layout, reader)?;
        Ok(catalog)
    }

    fn check_layout(&self, layout: &Layout, reader: &SnapshotReader) -> Result<(), OpenError> {
        if self.schema != layout.definition {
            return Err(OpenError::SchemaMismatch);
        }
        match (self.history, layout.history) {
            (Some(image), Some(expected)) => image.validate(expected, reader)?,
            (None, None) => {}
            _ => return Err(OpenError::SchemaMismatch),
        }
        self.validate_tables(reader)
    }

    fn decode(bytes: &[u8], reader: &SnapshotReader, mode: AccessMode) -> Result<Self, OpenError> {
        let corrupt = || StorageError::from(reader.corruption("invalid database catalog"));
        Self::check_format(bytes, mode, corrupt)?;
        let catalog: Self = serde_json::from_slice(bytes).map_err(|_| corrupt())?;
        catalog.schema.validate_names().map_err(|_| corrupt())?;
        Ok(catalog)
    }

    fn check_format(
        bytes: &[u8],
        mode: AccessMode,
        corrupt: impl Fn() -> StorageError,
    ) -> Result<(), StorageError> {
        #[derive(Deserialize)]
        struct Header {
            format: u32,
            features: Option<serde_json::Value>,
        }

        let header: Header = serde_json::from_slice(bytes).map_err(|_| corrupt())?;
        let format = StorageFormat::decode(header.format)?;
        match (format, header.features) {
            (StorageFormat::V1, None) => {}
            (StorageFormat::V2, Some(features)) => {
                let features: Features = serde_json::from_value(features).map_err(|_| corrupt())?;
                if !features.is_versioned() {
                    return Err(corrupt());
                }
                features.check_access(mode)?;
            }
            _ => return Err(corrupt()),
        }
        Ok(())
    }

    fn encoding(&self) -> Encoding {
        Encoding {
            database: self.database,
            format: StorageFormat::decode(self.format).expect("validated catalog format"),
        }
    }

    fn validate_tables(&self, reader: &SnapshotReader) -> Result<(), OpenError> {
        if self.tables.len() == self.schema.tables.len()
            && self
                .tables
                .iter()
                .zip(&self.schema.tables)
                .all(|(table, definition)| {
                    table.sequence >= 0 && table.pages.matches_columns(definition.columns.len())
                })
        {
            Ok(())
        } else {
            Err(reader
                .corruption("invalid table layout in the catalog")
                .into())
        }
    }

    fn install(self, layout: &Layout, reader: &SnapshotReader, previous: &Data) -> Data {
        let tables = self
            .tables
            .into_iter()
            .zip(&layout.tables)
            .map(|(table, definition)| {
                let predecessor = previous.tables.get(&definition.id);
                let version = predecessor.map_or_else(Arc::default, |table| table.version.clone());
                let identities =
                    predecessor.map_or_else(RowIdentities::new, |table| table.identities());
                let rows = StoredRows::new(
                    table.pages,
                    reader.clone(),
                    definition.columns.clone(),
                    identities,
                );
                (definition.id, Arc::new(TableData::stored(rows, version)))
            })
            .collect();
        Data {
            constraints: previous.constraints.clone(),
            tables,
            binding: previous.binding.clone(),
        }
    }
}

pub(crate) struct Persistent {
    pub(crate) layout: Arc<Layout>,
    encoding: Encoding,
    generation: u64,
    storage: vitreon_storage::Store,
    active: HashSet<RequestId>,
    reader: SnapshotReader,
    receipts: ReceiptIndex,
    migrations: MigrationReceipts,
    history_image: Option<HistoryImage>,
    reservations: Reservations,
    #[cfg(feature = "fault-injection")]
    observer: Option<crate::persistence_testing::Observer>,
}

impl Persistent {
    pub(crate) fn create<S: Schema>(
        path: &Path,
        constraints: Constraints,
    ) -> Result<(Self, Data), CreateError> {
        let data = Data::new(constraints);
        let layout = Layout::new::<S>(&data.constraints)?;
        let database = random_id()?;
        let encoding = Encoding {
            database,
            format: StorageFormat::V2,
        };
        let sequences = HashMap::new();
        let (bytes, catalog_len) =
            Catalog::encode(encoding, &layout, &data, &sequences, &[], 0, &[])
                .map_err(|_| SchemaError::HistoryMismatch)?;
        let storage = vitreon_storage::Store::create_paged(path, &bytes, catalog_len)
            .map_err(create_error)?;
        Self::finish_create(storage, encoding, layout, data, &sequences)
    }

    pub(crate) fn fork_to<S: Schema>(
        &mut self,
        path: &Path,
        data: Data,
        sequences: &Sequences,
    ) -> Result<(Self, Data), ForkError> {
        let (bytes, reader) = self
            .storage
            .read_catalog()
            .map_err(StorageError::from)
            .map_err(ExecutionError::from)?;
        let mut catalog = Catalog::open(&bytes, &self.layout, &reader, AccessMode::ReadWrite)?;
        let prefix_len = catalog
            .tables
            .iter()
            .try_fold(
                catalog.history.map_or(0, HistoryImage::end),
                |end, table| Some(end.max(table.pages.end()?)),
            )
            .ok_or_else(|| StorageError::from(reader.corruption("fork table pages overflow")))
            .map_err(ExecutionError::from)?;
        let database = random_id().map_err(CreateError::from)?;
        catalog.database = database;
        catalog.receipts = ReceiptIndex::default();
        catalog.migrations = MigrationReceipts::default();
        if let Some(image) = &mut catalog.history {
            image.revision = 0;
        }
        let bytes = serde_json::to_vec(&catalog).expect("catalog values are serializable");
        let data = Data {
            constraints: data.constraints,
            tables: HashMap::new(),
            binding: None,
        };
        let layout = Layout::new::<S>(&data.constraints).map_err(CreateError::from)?;
        let storage =
            self.storage
                .fork_paged(path, prefix_len, &bytes)
                .map_err(|error| match error {
                    vitreon_storage::ForkError::Seed(error) => {
                        ForkError::ReadSeed(ExecutionError::from(StorageError::from(error)))
                    }
                    vitreon_storage::ForkError::Destination(error) => {
                        ForkError::Destination(create_error(error))
                    }
                })?;
        Ok(Self::finish_create(
            storage,
            catalog.encoding(),
            layout,
            data,
            sequences,
        )?)
    }

    fn finish_create(
        mut storage: vitreon_storage::Store,
        encoding: Encoding,
        layout: Layout,
        data: Data,
        sequences: &Sequences,
    ) -> Result<(Self, Data), CreateError> {
        let reservations = Reservations::create(&storage, encoding.database, &layout, sequences)?;
        let (bytes, reader) = storage.read_catalog().map_err(StorageError::from)?;
        let catalog: Catalog =
            serde_json::from_slice(&bytes).expect("fresh catalog was encoded by this library");
        let metadata = catalog.metadata();
        let data = catalog.install(&layout, &reader, &data);
        Ok((
            Self::new(layout, encoding, storage, 0, reader, metadata, reservations),
            data,
        ))
    }

    pub(crate) fn open<S: Schema>(
        path: &Path,
        read_only: bool,
    ) -> Result<(Self, Data, Sequences), OpenError> {
        let constraints = crate::membership::constraints::<S>();
        let layout = Layout::new::<S>(&constraints)?;
        Self::open_layout(path, read_only, layout, constraints)
    }

    pub(crate) fn storage_format(&self) -> StorageFormat {
        self.encoding.format
    }

    pub(crate) fn schema_point(&self) -> Option<SchemaPoint> {
        self.layout.history.map(SchemaHistory::point)
    }

    pub(crate) fn audit_history(&mut self) -> Result<bool, StorageError> {
        self.verify()?;
        let Some((image, history)) = self.history_image.zip(self.layout.history) else {
            return Ok(false);
        };
        image.audit(history, &self.reader)?;
        Ok(true)
    }

    fn open_layout(
        path: &Path,
        read_only: bool,
        layout: Layout,
        constraints: Constraints,
    ) -> Result<(Self, Data, Sequences), OpenError> {
        let mode = if read_only {
            vitreon_storage::AccessMode::ReadOnly
        } else {
            vitreon_storage::AccessMode::ReadWrite
        };
        let (storage, (catalog, generation, reader, reservations)) =
            vitreon_storage::Store::open_paged(
                path,
                mode,
                |store, bytes, generation, reader| -> Result<_, OpenError> {
                    let catalog = Catalog::open(bytes, &layout, &reader, mode)?;
                    let reservations = Reservations::open(store, mode, &catalog, path)?;
                    Ok((catalog, generation, reader, reservations))
                },
            )?;
        let encoding = catalog.encoding();
        let metadata = catalog.metadata();
        let data = catalog.install(&layout, &reader, &Data::new(constraints));
        let sequences = layout
            .tables
            .iter()
            .enumerate()
            .map(|(index, table)| (table.id, reservations.floor(index)))
            .collect();
        let state = Self::new(
            layout,
            encoding,
            storage,
            generation,
            reader,
            metadata,
            reservations,
        );
        Ok((state, data, sequences))
    }

    fn new(
        layout: Layout,
        encoding: Encoding,
        storage: vitreon_storage::Store,
        generation: u64,
        reader: SnapshotReader,
        metadata: CatalogMetadata,
        reservations: Reservations,
    ) -> Self {
        Self {
            layout: Arc::new(layout),
            encoding,
            storage,
            generation,
            reader,
            receipts: metadata.receipts,
            migrations: metadata.migrations,
            history_image: metadata.history,
            reservations,
            active: HashSet::new(),
            #[cfg(feature = "fault-injection")]
            observer: None,
        }
    }

    pub(crate) fn check_running(&self) -> Result<(), StorageError> {
        self.storage.check_running()?;
        self.reservations.storage.check_running()?;
        Ok(())
    }

    pub(crate) fn verify(&mut self) -> Result<(), StorageError> {
        self.check_running()?;
        self.storage
            .read_catalog()
            .map(|_| ())
            .map_err(StorageError::from)
    }

    pub(crate) fn status(&mut self, id: RequestId) -> Result<RequestStatus, RequestStatusError> {
        if id.database() != self.encoding.database {
            return Err(RequestStatusError::WrongDatabase);
        }
        self.verify()?;
        let status = if self
            .receipts
            .contains(&self.reader, id.storage_id().0.to_le_bytes())?
        {
            RequestStatus::Committed
        } else if self.active.contains(&id) {
            RequestStatus::Pending
        } else {
            RequestStatus::NotCommitted
        };
        Ok(status)
    }

    pub(crate) fn register(&mut self, id: Option<RequestId>) -> Result<RequestId, BeginError> {
        if let Some(id) = id {
            match self.status(id)? {
                RequestStatus::Committed => return Err(BeginError::AlreadyCommitted),
                RequestStatus::Pending => return Err(BeginError::RequestPending),
                RequestStatus::NotCommitted => {
                    self.active.insert(id);
                    return Ok(id);
                }
            }
        }
        loop {
            let id = RequestId::new(self.encoding.database)?;
            if self.status(id)? == RequestStatus::NotCommitted {
                self.active.insert(id);
                return Ok(id);
            }
        }
    }

    pub(crate) fn reserve_identity(
        &mut self,
        table: TypeId,
        value: i64,
    ) -> Result<(), StorageError> {
        let index = self
            .layout
            .tables
            .iter()
            .position(|entry| entry.id == table)
            .expect("generated identity table belongs to the layout");
        self.reservations.reserve(index, value)
    }

    pub(crate) fn release(&mut self, id: RequestId) {
        self.active.remove(&id);
    }

    pub(crate) fn commit(
        &mut self,
        id: RequestId,
        data: &Data,
        sequences: &Sequences,
    ) -> Result<Data, CommitError> {
        let mut receipts = self.storage.receipt_ids().map_err(|error| {
            CommitError::NotCommitted(ExecutionError::Storage(error.into()).into())
        })?;
        receipts.push(id.storage_id().0.to_le_bytes());
        let migrations = self
            .migrations
            .entries(&self.reader)
            .map_err(|error| CommitError::NotCommitted(ExecutionError::from(error).into()))?;
        let revision = self.history_image.map_or(0, |image| image.revision);
        let (bytes, catalog_len) = Catalog::encode(
            self.encoding,
            &self.layout,
            data,
            sequences,
            &receipts,
            revision,
            &migrations,
        )
        .map_err(|error| CommitError::NotCommitted(error.into()))?;
        let (catalog, reader) = self
            .publish_image(id, &bytes, catalog_len)
            .map_err(|error| match error {
                ImageError::Before(error) => {
                    CommitError::NotCommitted(ExecutionError::from(error).into())
                }
                ImageError::Unknown(error) => CommitError::OutcomeUnknown(Box::new(error)),
                ImageError::Duplicate => {
                    CommitError::OutcomeUnknown(Box::new(BeginError::AlreadyCommitted))
                }
            })?;
        Ok(catalog.install(&self.layout, &reader, data))
    }

    fn publish_image(
        &mut self,
        id: RequestId,
        bytes: &[u8],
        catalog_len: usize,
    ) -> Result<(Catalog, SnapshotReader), ImageError> {
        use vitreon_storage::{CommitError as Failure, Publication};

        #[cfg(feature = "fault-injection")]
        let result = if let Some(observer) = &mut self.observer {
            self.storage.commit_admitted_with_observer(
                self.generation,
                id.storage_id(),
                bytes,
                catalog_len,
                observer,
            )
        } else {
            self.storage
                .commit_admitted(self.generation, id.storage_id(), bytes, catalog_len)
        };
        #[cfg(not(feature = "fault-injection"))]
        let result =
            self.storage
                .commit_admitted(self.generation, id.storage_id(), bytes, catalog_len);
        match result {
            Ok(Publication::Published { generation }) => {
                let (bytes, reader) = self
                    .storage
                    .read_catalog()
                    .map_err(|error| ImageError::Unknown(error.into()))?;
                let catalog: Catalog = serde_json::from_slice(&bytes).map_err(|_| {
                    ImageError::Unknown(reader.corruption("invalid newly published catalog").into())
                })?;
                self.generation = generation;
                self.encoding = catalog.encoding();
                self.receipts = catalog.receipts;
                self.migrations = catalog.migrations;
                self.history_image = catalog.history;
                self.reader = reader.clone();
                Ok((catalog, reader))
            }
            Ok(Publication::AlreadyCommitted { .. }) => Err(ImageError::Duplicate),
            Err(Failure::NotCommitted(error)) => Err(ImageError::Before(error.into())),
            Err(Failure::OutcomeUnknown(error)) => Err(ImageError::Unknown(error.into())),
        }
    }

    #[cfg(feature = "fault-injection")]
    pub(crate) fn bytes_read(&self) -> u64 {
        self.storage.bytes_read() + self.reservations.storage.bytes_read()
    }

    #[cfg(feature = "fault-injection")]
    pub(crate) fn set_observer(&mut self, observer: crate::persistence_testing::Observer) {
        self.observer = Some(observer);
    }
}

enum ImageError {
    Before(StorageError),
    Unknown(StorageError),
    Duplicate,
}

pub(crate) struct RequestLease {
    store: Arc<Store>,
    pub(crate) id: RequestId,
}

impl RequestLease {
    pub(crate) fn new(store: Arc<Store>, id: RequestId) -> Self {
        Self { store, id }
    }
}

impl Drop for RequestLease {
    fn drop(&mut self) {
        self.store.release_request(self.id);
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) fn random_id() -> Result<[u8; 16], StorageError> {
    let mut id = [0; 16];
    getrandom::fill(&mut id).map_err(|error| StorageError::Identity(error.to_string()))?;
    Ok(id)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) fn random_id() -> Result<[u8; 16], StorageError> {
    Err(StorageError::UnsupportedPlatform)
}

fn create_error(error: vitreon_storage::StorageError) -> CreateError {
    if matches!(&error, vitreon_storage::StorageError::Io { source, .. }
        if source.kind() == io::ErrorKind::AlreadyExists)
    {
        CreateError::AlreadyExists
    } else {
        CreateError::Storage(error.into())
    }
}

impl From<vitreon_storage::StorageError> for StorageError {
    fn from(error: vitreon_storage::StorageError) -> Self {
        use vitreon_storage::StorageError as Lower;
        match error {
            Lower::Io { source, .. } if source.kind() == io::ErrorKind::Unsupported => {
                Self::UnsupportedFilesystem
            }
            Lower::Io {
                operation,
                path,
                source,
            } if source.kind() == io::ErrorKind::PermissionDenied => Self::PermissionDenied {
                operation,
                path,
                detail: format!("{:?}", source.kind()),
            },
            Lower::Io {
                operation,
                path,
                source,
            } => Self::Io {
                operation,
                path,
                kind: source.kind(),
                detail: format!("{:?}", source.kind()),
            },
            Lower::Corruption { path, detail } => Self::Corruption { path, detail },
            Lower::UnsupportedFormat { path } => Self::UnsupportedFormat(path),
            Lower::UnsupportedPlatform => Self::UnsupportedPlatform,
            Lower::Busy => Self::InUse,
            Lower::ReadOnly => Self::ReadOnly,
            Lower::RecoveryRequired => Self::RecoveryRequired,
            Lower::Stopped => Self::Stopped,
            Lower::StaleSnapshot { expected, actual } => Self::StaleSnapshot { expected, actual },
            Lower::GenerationExhausted => Self::GenerationExhausted,
        }
    }
}

impl From<vitreon_storage::StorageError> for OpenError {
    fn from(error: vitreon_storage::StorageError) -> Self {
        match error {
            vitreon_storage::StorageError::Io { ref source, .. }
                if source.kind() == io::ErrorKind::NotFound =>
            {
                Self::NotFound
            }
            error => Self::Storage(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistent_layout_names_are_checked_before_using_a_catalog() {
        #[derive(crate::Table)]
        struct First {
            amount: i32,
        }
        #[derive(crate::Table)]
        struct Second {
            label: String,
        }
        #[derive(crate::Schema)]
        #[allow(dead_code)]
        struct Both {
            first: First,
            second: Second,
        }

        let mut definition =
            Layout::unbound::<Both>(&crate::membership::constraints::<Both>(), false)
                .unwrap()
                .definition;
        definition.tables[1].name = "r#first".to_owned();
        assert_eq!(
            definition.validate_names(),
            Err(SchemaError::DuplicateTableName("first".to_owned()))
        );

        definition.tables[1].name = "second".to_owned();
        let (_, scalar) = definition.tables[0].columns[0];
        definition.tables[0]
            .columns
            .push(("r#amount".to_owned(), scalar));
        assert_eq!(
            definition.validate_names(),
            Err(SchemaError::DuplicateColumnName {
                table: "first".to_owned(),
                column: "amount".to_owned()
            })
        );
    }
}
