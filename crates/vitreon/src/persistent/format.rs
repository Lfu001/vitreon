use serde::{Deserialize, Serialize};
use vitreon_storage::AccessMode;

use crate::StorageError;

/// The persistent catalog encoding used by a database.
///
/// The file format and application schema have independent versions. Both
/// formats support read-write access. Creation uses `V2`. Ordinary writes,
/// schema migrations, backups, and restores preserve the established format.
/// Use [crate::Admin::upgrade_storage_format] to explicitly upgrade `V1`.
///
/// An unknown catalog generation returns [StorageError::UnsupportedCatalogFormat].
/// Unknown required features prevent all opens. Unknown optional features
/// permit read-only access, including backup. A writable open rejects either
/// kind with [StorageError::UnsupportedFeature].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[repr(u32)]
pub enum StorageFormat {
    /// The original catalog encoding with implicitly fixed features.
    V1 = 1,
    /// The encoding with explicit required and optional capability sets.
    V2 = 2,
}

impl StorageFormat {
    pub(super) fn decode(generation: u32) -> Result<Self, StorageError> {
        match generation {
            1 => Ok(Self::V1),
            2 => Ok(Self::V2),
            generation => Err(StorageError::UnsupportedCatalogFormat { generation }),
        }
    }

    pub(super) fn features(self) -> Option<Features> {
        match self {
            Self::V1 => None,
            Self::V2 => Some(Features {
                required: FEATURE_SETS,
                optional: 0,
            }),
        }
    }
}

const FEATURE_SETS: u64 = 1;

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Features {
    required: u64,
    // Optional bits can describe only advisory metadata. They cannot affect
    // interpretation of data, constraint checks, or recovery.
    optional: u64,
}

impl Features {
    pub(super) fn check_access(self, mode: AccessMode) -> Result<(), StorageError> {
        let unknown = self.required & !FEATURE_SETS;
        if unknown != 0 {
            return Err(StorageError::UnsupportedFeature {
                required: true,
                bits: unknown,
            });
        }
        if self.optional != 0 && mode == AccessMode::ReadWrite {
            return Err(StorageError::UnsupportedFeature {
                required: false,
                bits: self.optional,
            });
        }
        Ok(())
    }
}

/// Failure to explicitly upgrade the format of a persistent database.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FormatUpgradeError {
    /// The target is temporary.
    #[error("temporary databases have no storage format")]
    Temporary,
    /// The database could not be exclusively opened and validated.
    #[error(transparent)]
    Open(#[from] crate::OpenError),
    /// The new format did not become authoritative.
    #[error("format upgrade did not publish: {0}")]
    NotPublished(#[from] StorageError),
    /// The caller must reopen the database to determine the active format.
    #[error("format upgrade outcome is unknown: {0}")]
    OutcomeUnknown(StorageError),
}

impl Features {
    pub(super) fn is_versioned(self) -> bool {
        self.required & FEATURE_SETS != 0
    }
}

impl super::Persistent {
    pub(crate) fn open_for_format_upgrade(
        target: &crate::Target,
    ) -> Result<Self, FormatUpgradeError> {
        if matches!(target.0, crate::target::Location::Temporary(_)) {
            return Err(FormatUpgradeError::Temporary);
        }
        let path = target
            .0
            .persistent_path(false)
            .map_err(crate::OpenError::from)?;
        Ok(Self::open_admin(&path, None)?)
    }

    pub(crate) fn upgrade_storage_format(&mut self) -> Result<StorageFormat, FormatUpgradeError> {
        use super::{Catalog, ImageError, RequestId};

        if self.storage_format() == StorageFormat::V2 {
            return Ok(StorageFormat::V2);
        }

        let (catalog_bytes, reader) = self.storage.read_catalog().map_err(StorageError::from)?;
        let mut catalog = Catalog::decode(&catalog_bytes, &reader, AccessMode::ReadWrite)?;
        let mut snapshot = self
            .storage
            .read_snapshot()
            .map_err(StorageError::from)?
            .bytes;
        self.reservations
            .storage
            .verify()
            .map_err(StorageError::from)?;

        // The catalog comes last. Keeping its page prefix intact preserves
        // the schema history, data and receipt locations across the upgrade.
        catalog.format = StorageFormat::V2 as u32;
        catalog.features = StorageFormat::V2.features();
        let replacement = serde_json::to_vec(&catalog).expect("catalog values are serializable");
        snapshot.truncate(snapshot.len() - catalog_bytes.len());
        snapshot.extend(&replacement);

        let request = RequestId::new(self.encoding.database)?;
        self.publish_image(request, &snapshot, replacement.len())
            .map_err(|error| match error {
                ImageError::Before(error) => FormatUpgradeError::NotPublished(error),
                ImageError::Unknown(error) => FormatUpgradeError::OutcomeUnknown(error),
                ImageError::Duplicate => FormatUpgradeError::NotPublished(StorageError::Identity(
                    "duplicate format request".into(),
                )),
            })?;
        Ok(StorageFormat::V2)
    }
}
