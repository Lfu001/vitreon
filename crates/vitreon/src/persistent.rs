use std::{
    any::{TypeId, type_name},
    collections::{HashMap, HashSet},
    io,
    path::Path,
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use vitreon_storage::SnapshotReader;

mod pages;
pub(crate) use pages::{LookupPositions, RowIdentities, StoredRows};
use pages::{ReceiptIndex, TablePages};

use crate::{
    BeginError, CommitError, Constraints, CreateError, EncodedScalar, ExecutionError, ForkError,
    OpenError, RequestStatusError, Schema, SchemaError, StorageError, Table,
    database::{Data, Store, TableData},
    persistent_scalar::{self, ScalarType, Value},
};

const FORMAT: u32 = 1;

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
    name: &'static str,
    scalar: ScalarType,
    decode: fn(Value) -> Option<EncodedScalar>,
}

impl StoredColumn {
    #[doc(hidden)]
    pub fn __new<V: crate::ScalarValue>(name: &'static str) -> Self {
        Self {
            name,
            scalar: persistent_scalar::scalar_type::<V>(),
            decode: |value| persistent_scalar::decode::<V>(value).map(EncodedScalar::new),
        }
    }
}

#[doc(hidden)]
pub struct StoredTable {
    pub(crate) id: TypeId,
    pub(crate) definition: TableDefinition,
    columns: Arc<[StoredColumn]>,
}

impl StoredTable {
    #[doc(hidden)]
    pub fn __new<T: Table>(name: &'static str) -> Option<Self> {
        let columns = T::__persistent_columns()?;
        let definition = TableDefinition {
            name: name.to_owned(),
            row_type: type_name::<T>().to_owned(),
            columns: columns
                .iter()
                .map(|column| (column.name.to_owned(), column.scalar))
                .collect(),
            primary_key: T::__PRIMARY_KEY_POSITIONS.to_vec(),
        };
        Some(Self {
            id: TypeId::of::<T>(),
            definition,
            columns: columns.into(),
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TableDefinition {
    pub(crate) name: String,
    row_type: String,
    columns: Vec<(String, ScalarType)>,
    primary_key: Vec<usize>,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ConstraintDefinition {
    pub(crate) name: String,
    pub(crate) table: String,
    pub(crate) columns: Vec<String>,
    pub(crate) kind: ConstraintKind,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ConstraintKind {
    Unique,
    Foreign { table: String, columns: Vec<String> },
    Check { fingerprint: [u8; 32] },
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
struct SchemaDefinition {
    name: String,
    tables: Vec<TableDefinition>,
    constraints: Vec<ConstraintDefinition>,
}

struct Layout {
    tables: Vec<StoredTable>,
    definition: SchemaDefinition,
}

impl Layout {
    fn new<S: Schema>(constraints: &Constraints) -> Result<Self, SchemaError> {
        S::__validate_columns()?;
        constraints.validate_schema::<S>()?;
        let tables = S::__persistent_tables().ok_or(SchemaError::MissingPersistentLayout)?;
        let mut seen = HashSet::with_capacity(tables.len());
        if tables.iter().any(|table| !seen.insert(table.id)) {
            return Err(SchemaError::DuplicatePersistentTable);
        }
        let definition = SchemaDefinition {
            name: type_name::<S>().to_owned(),
            tables: tables
                .iter()
                .map(|table| table.definition.clone())
                .collect(),
            constraints: constraints.definitions(&tables)?,
        };
        Ok(Self { tables, definition })
    }
}

#[derive(Deserialize, Serialize)]
struct Catalog {
    format: u32,
    database: [u8; 16],
    schema: SchemaDefinition,
    tables: Vec<TableCatalog>,
    receipts: ReceiptIndex,
}

#[derive(Serialize)]
struct CatalogRef<'a> {
    format: u32,
    database: [u8; 16],
    schema: &'a SchemaDefinition,
    tables: Vec<TableCatalog>,
    receipts: ReceiptIndex,
}

#[derive(Serialize, Deserialize)]
struct TableCatalog {
    pages: TablePages,
    sequence: i64,
}

type Sequences = HashMap<TypeId, i64>;

impl Catalog {
    fn encode(
        database: [u8; 16],
        layout: &Layout,
        data: &Data,
        sequences: &Sequences,
        receipts: &[[u8; 16]],
    ) -> Result<(Vec<u8>, usize), ExecutionError> {
        let mut bytes = Vec::new();
        let mut tables = Vec::with_capacity(layout.tables.len());
        for table in &layout.tables {
            let rows = data.tables.get(&table.id).map_or_else(
                || Ok(std::borrow::Cow::Borrowed(&[][..])),
                |table| table.rows(),
            )?;
            tables.push(TableCatalog {
                pages: TablePages::write(&mut bytes, &rows, table.columns.len()),
                sequence: sequences.get(&table.id).copied().unwrap_or_default(),
            });
        }
        let receipts = ReceiptIndex::write(&mut bytes, receipts);
        let offset = bytes.len();
        serde_json::to_writer(
            &mut bytes,
            &CatalogRef {
                format: FORMAT,
                database,
                schema: &layout.definition,
                tables,
                receipts,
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
        path: &Path,
    ) -> Result<Self, OpenError> {
        let catalog: Self = serde_json::from_slice(bytes)
            .map_err(|_| StorageError::from(reader.corruption("invalid database catalog")))?;
        if catalog.format != FORMAT {
            return Err(StorageError::UnsupportedFormat(path.to_owned()).into());
        }
        if catalog.schema != layout.definition {
            return Err(OpenError::SchemaMismatch);
        }
        if !catalog.matches(layout) {
            return Err(StorageError::from(
                reader.corruption("invalid table layout in the catalog"),
            )
            .into());
        }
        Ok(catalog)
    }

    fn matches(&self, layout: &Layout) -> bool {
        self.tables.len() == layout.tables.len()
            && self
                .tables
                .iter()
                .zip(&layout.tables)
                .all(|(table, definition)| {
                    table.sequence >= 0 && table.pages.matches_columns(definition.columns.len())
                })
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
        }
    }
}

#[derive(Serialize, Deserialize)]
struct ReservationCatalog {
    database: [u8; 16],
    floors: Vec<i64>,
}

struct Reservations {
    state: ReservationCatalog,
    storage: vitreon_storage::Store,
}

impl Reservations {
    fn create(
        store: &vitreon_storage::Store,
        database: [u8; 16],
        floors: Vec<i64>,
    ) -> Result<Self, StorageError> {
        let state = ReservationCatalog { database, floors };
        let payload = serde_json::to_vec(&state).expect("reservation metadata is serializable");
        let storage = store.create_reservations(&payload)?;
        Ok(Self { state, storage })
    }

    fn open(
        store: &vitreon_storage::Store,
        mode: vitreon_storage::AccessMode,
        catalog: &Catalog,
        path: &Path,
    ) -> Result<Self, StorageError> {
        let corrupt = || StorageError::Corruption {
            path: path.join("identities"),
            detail: "identity reservations do not cover the published sequences",
        };
        let (storage, state) = store.open_reservations(mode, |bytes| {
            let state: ReservationCatalog = serde_json::from_slice(bytes).map_err(|_| corrupt())?;
            if state.database != catalog.database
                || state.floors.len() != catalog.tables.len()
                || state
                    .floors
                    .iter()
                    .zip(&catalog.tables)
                    .any(|(reserved, table)| reserved < &table.sequence)
            {
                return Err(corrupt());
            }
            Ok(state)
        })?;
        Ok(Self { state, storage })
    }

    fn reserve(&mut self, table: usize, value: i64) -> Result<(), StorageError> {
        self.state.floors[table] = value;
        let bytes = serde_json::to_vec(&self.state).expect("reservation metadata is serializable");
        self.storage.reserve(&bytes).map_err(|error| match error {
            vitreon_storage::CommitError::NotCommitted(cause)
            | vitreon_storage::CommitError::OutcomeUnknown(cause) => StorageError::from(cause),
        })
    }
}

pub(crate) struct Persistent {
    layout: Layout,
    database: [u8; 16],
    generation: u64,
    storage: vitreon_storage::Store,
    active: HashSet<RequestId>,
    reader: SnapshotReader,
    receipts: ReceiptIndex,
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
        let sequences = HashMap::new();
        let (bytes, catalog_len) = Catalog::encode(database, &layout, &data, &sequences, &[])
            .expect("an empty database has no unloaded rows");
        let storage = vitreon_storage::Store::create_paged(path, &bytes, catalog_len)
            .map_err(create_error)?;
        Self::finish_create(storage, database, layout, data, &sequences)
    }

    pub(crate) fn fork_to<S: Schema>(
        &mut self,
        seed_path: &Path,
        path: &Path,
        data: Data,
        sequences: &Sequences,
    ) -> Result<(Self, Data), ForkError> {
        let (bytes, reader) = self
            .storage
            .read_catalog()
            .map_err(StorageError::from)
            .map_err(ExecutionError::from)?;
        let mut catalog = Catalog::open(&bytes, &self.layout, &reader, seed_path)?;
        let prefix_len = catalog
            .tables
            .iter()
            .try_fold(0, |end, table| Some(end.max(table.pages.end()?)))
            .ok_or_else(|| StorageError::from(reader.corruption("fork table pages overflow")))
            .map_err(ExecutionError::from)?;
        let database = random_id().map_err(CreateError::from)?;
        catalog.database = database;
        catalog.receipts = ReceiptIndex::default();
        let bytes = serde_json::to_vec(&catalog).expect("catalog values are serializable");
        let data = Data {
            constraints: data.constraints,
            tables: HashMap::new(),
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
            storage, database, layout, data, sequences,
        )?)
    }

    fn finish_create(
        mut storage: vitreon_storage::Store,
        database: [u8; 16],
        layout: Layout,
        data: Data,
        sequences: &Sequences,
    ) -> Result<(Self, Data), CreateError> {
        let floors = layout
            .tables
            .iter()
            .map(|table| sequences.get(&table.id).copied().unwrap_or_default())
            .collect();
        let reservations = Reservations::create(&storage, database, floors)?;
        let (bytes, reader) = storage.read_catalog().map_err(StorageError::from)?;
        let catalog: Catalog =
            serde_json::from_slice(&bytes).expect("fresh catalog was encoded by this library");
        let receipts = catalog.receipts;
        let data = catalog.install(&layout, &reader, &data);
        Ok((
            Self::new(layout, database, storage, 0, reader, receipts, reservations),
            data,
        ))
    }

    pub(crate) fn open<S: Schema>(
        path: &Path,
        read_only: bool,
    ) -> Result<(Self, Data, Sequences), OpenError> {
        let constraints = S::__constraints();
        let layout = Layout::new::<S>(&constraints)?;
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
                    let catalog = Catalog::open(bytes, &layout, &reader, path)?;
                    let reservations = Reservations::open(store, mode, &catalog, path)?;
                    Ok((catalog, generation, reader, reservations))
                },
            )?;
        let database = catalog.database;
        let receipts = catalog.receipts;
        let data = catalog.install(&layout, &reader, &Data::new(constraints));
        let sequences = layout
            .tables
            .iter()
            .zip(&reservations.state.floors)
            .map(|(table, &floor)| (table.id, floor))
            .collect();
        let state = Self::new(
            layout,
            database,
            storage,
            generation,
            reader,
            receipts,
            reservations,
        );
        Ok((state, data, sequences))
    }

    fn new(
        layout: Layout,
        database: [u8; 16],
        storage: vitreon_storage::Store,
        generation: u64,
        reader: SnapshotReader,
        receipts: ReceiptIndex,
        reservations: Reservations,
    ) -> Self {
        Self {
            layout,
            database,
            storage,
            generation,
            reader,
            receipts,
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
        if id.database() != self.database {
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
            let id = RequestId::new(self.database)?;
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
        use vitreon_storage::{CommitError as Failure, Publication};

        let mut receipts = self.storage.receipt_ids().map_err(|error| {
            CommitError::NotCommitted(ExecutionError::Storage(error.into()).into())
        })?;
        receipts.push(id.storage_id().0.to_le_bytes());
        let (bytes, catalog_len) =
            Catalog::encode(self.database, &self.layout, data, sequences, &receipts)
                .map_err(|error| CommitError::NotCommitted(error.into()))?;
        #[cfg(feature = "fault-injection")]
        let result = if let Some(observer) = &mut self.observer {
            self.storage.commit_admitted_with_observer(
                self.generation,
                id.storage_id(),
                &bytes,
                catalog_len,
                observer,
            )
        } else {
            self.storage
                .commit_admitted(self.generation, id.storage_id(), &bytes, catalog_len)
        };
        #[cfg(not(feature = "fault-injection"))]
        let result =
            self.storage
                .commit_admitted(self.generation, id.storage_id(), &bytes, catalog_len);
        match result {
            Ok(Publication::Published { generation }) => {
                let (bytes, reader) = self.storage.read_catalog().map_err(|error| {
                    CommitError::OutcomeUnknown(Box::new(StorageError::from(error)))
                })?;
                let catalog: Catalog = serde_json::from_slice(&bytes).map_err(|_| {
                    CommitError::OutcomeUnknown(Box::new(StorageError::from(
                        reader.corruption("invalid newly published catalog"),
                    )))
                })?;
                self.generation = generation;
                self.receipts = catalog.receipts;
                let data = catalog.install(&self.layout, &reader, data);
                self.reader = reader;
                Ok(data)
            }
            Ok(Publication::AlreadyCommitted { .. }) => {
                // A reservation under the same state lock normally prevents this.
                // Never install the supplied candidate if storage had deduplicated it.
                Err(CommitError::OutcomeUnknown(Box::new(
                    BeginError::AlreadyCommitted,
                )))
            }
            Err(Failure::NotCommitted(error)) => Err(CommitError::NotCommitted(
                ExecutionError::Storage(error.into()).into(),
            )),
            Err(Failure::OutcomeUnknown(error)) => Err(CommitError::OutcomeUnknown(Box::new(
                StorageError::from(error),
            ))),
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
fn random_id() -> Result<[u8; 16], StorageError> {
    let mut id = [0; 16];
    getrandom::fill(&mut id).map_err(|error| StorageError::Identity(error.to_string()))?;
    Ok(id)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn random_id() -> Result<[u8; 16], StorageError> {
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
