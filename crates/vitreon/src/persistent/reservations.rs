use std::path::Path;

use serde::{Deserialize, Serialize};
use vitreon_storage::{AccessMode, Store};

use crate::StorageError;

use super::{Catalog, Layout, Sequences, pages::Page};

#[derive(Serialize, Deserialize)]
struct CatalogImage {
    database: [u8; 16],
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    floors: Vec<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    versioned: Option<Versioned>,
}

#[derive(Serialize, Deserialize)]
struct Versioned {
    revision: u64,
    floors: Page,
}

pub(super) struct Reservations {
    database: [u8; 16],
    revision: Option<u64>,
    floors: Vec<i64>,
    pub(super) storage: Store,
}

impl Reservations {
    pub(super) fn create(
        store: &Store,
        database: [u8; 16],
        layout: &Layout,
        sequences: &Sequences,
    ) -> Result<Self, StorageError> {
        let revision = layout.history.map(|_| 0);
        let floors = Self::sequence_floors(layout, sequences);
        let (bytes, catalog_len) = Self::encode(database, revision, &floors);
        let storage = store.create_paged_reservations(&bytes, catalog_len)?;
        Ok(Self {
            database,
            revision,
            floors,
            storage,
        })
    }

    pub(super) fn open(
        store: &Store,
        mode: AccessMode,
        catalog: &Catalog,
        path: &Path,
    ) -> Result<Self, StorageError> {
        let corrupt = || StorageError::Corruption {
            path: path.join("identities"),
            detail: "identity reservations do not cover the published sequences",
        };
        let revision = catalog.history.map(|image| image.revision);
        let (storage, floors) = store.open_paged_reservations(mode, |bytes, reader| {
            let image: CatalogImage = serde_json::from_slice(bytes).map_err(|_| corrupt())?;
            if image.database != catalog.database {
                return Err(corrupt());
            }
            let floors = match (revision, image.versioned) {
                (None, None) => image.floors,
                (Some(committed), Some(saved)) if image.floors.is_empty() => {
                    if saved.revision > committed {
                        return Err(corrupt());
                    }
                    if saved.revision == committed {
                        saved.floors.read(&reader)?
                    } else {
                        // Migration checkpoints every live reservation in the main
                        // catalog before it changes the order or set of tables.
                        catalog.tables.iter().map(|table| table.sequence).collect()
                    }
                }
                _ => return Err(corrupt()),
            };
            if floors.len() != catalog.tables.len()
                || floors
                    .iter()
                    .zip(&catalog.tables)
                    .any(|(&floor, table)| floor < table.sequence)
            {
                return Err(corrupt());
            }
            Ok(floors)
        })?;
        Ok(Self {
            database: catalog.database,
            revision,
            floors,
            storage,
        })
    }

    pub(super) fn floor(&self, index: usize) -> i64 {
        self.floors[index]
    }

    pub(super) fn rebase(&mut self, revision: u64, layout: &Layout, sequences: &Sequences) {
        self.revision = Some(revision);
        self.floors = Self::sequence_floors(layout, sequences);
    }

    pub(super) fn reserve(&mut self, index: usize, value: i64) -> Result<(), StorageError> {
        self.floors[index] = value;
        let (bytes, catalog_len) = Self::encode(self.database, self.revision, &self.floors);
        self.storage
            .reserve_paged(&bytes, catalog_len)
            .map_err(|error| match error {
                vitreon_storage::CommitError::NotCommitted(cause)
                | vitreon_storage::CommitError::OutcomeUnknown(cause) => StorageError::from(cause),
            })
    }

    fn sequence_floors(layout: &Layout, sequences: &Sequences) -> Vec<i64> {
        layout
            .tables
            .iter()
            .map(|table| sequences.get(&table.id).copied().unwrap_or_default())
            .collect()
    }

    fn encode(database: [u8; 16], revision: Option<u64>, floors: &[i64]) -> (Vec<u8>, usize) {
        let mut bytes = Vec::new();
        let mut image = CatalogImage {
            database,
            floors: Vec::new(),
            versioned: None,
        };
        if let Some(revision) = revision {
            let floors = Page::write(&mut bytes, &floors);
            image.versioned = Some(Versioned { revision, floors });
        } else {
            image.floors.extend_from_slice(floors);
        }
        let offset = bytes.len();
        serde_json::to_writer(&mut bytes, &image).expect("reservation catalog is serializable");
        let length = bytes.len() - offset;
        (bytes, length)
    }
}
