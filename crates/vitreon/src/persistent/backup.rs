use std::{fmt::Write, ops::Range, path::Path};

use serde::Deserialize;
use serde_json::value::RawValue;
use vitreon_storage::{AccessMode, BackupCopy, CopyLimits, RestoreCatalogs};

use crate::{BackupError, BackupInfo, StorageError};

use super::{Catalog, HistoryImage, Persistent, Reservations, random_id};

impl Persistent {
    pub(crate) fn capture_backup(
        &mut self,
        limits: CopyLimits,
    ) -> Result<(BackupCopy, BackupInfo), BackupError> {
        let copy = BackupCopy::capture(&mut self.storage, &mut self.reservations.storage, limits)?;
        Ok((
            copy,
            BackupInfo {
                source_id: self.encoding.database,
                generation: self.generation,
                storage_format: self.encoding.format,
                schema_point: self.history_image.map(HistoryImage::point),
            },
        ))
    }

    pub(crate) fn restore_backup(
        source: &Path,
        destination: &Path,
        limits: CopyLimits,
    ) -> Result<BackupInfo, BackupError> {
        BackupCopy::restore(
            source,
            destination,
            limits,
            |main, identities| restore_catalogs(main, identities, source),
            |store, bytes, generation, reader, source_id| {
                let mode = AccessMode::ReadOnly;
                let catalog = Catalog::decode(bytes, &reader, mode)?;
                catalog.validate_tables(&reader)?;
                if let Some(history) = catalog.history {
                    history.points(&reader)?;
                }
                Reservations::open(store, mode, &catalog, destination)?;
                Ok(BackupInfo {
                    source_id,
                    generation,
                    storage_format: catalog.encoding().format,
                    schema_point: catalog.history.map(HistoryImage::point),
                })
            },
        )
    }
}

fn restore_catalogs(
    main: &[u8],
    identities: &[u8],
    archive: &Path,
) -> Result<RestoreCatalogs<[u8; 16]>, BackupError> {
    let corrupt = || StorageError::Corruption {
        path: archive.to_owned(),
        detail: "backup catalogs have an invalid database identity",
    };
    Catalog::check_format(main, AccessMode::ReadOnly, corrupt)?;
    let original = ArchivedIdentity::read(main).ok_or_else(&corrupt)?;
    let reservations = ArchivedIdentity::read(identities).ok_or_else(&corrupt)?;
    if original.id != reservations.id {
        return Err(corrupt().into());
    }
    let mut database = random_id()?;
    while database == original.id {
        database = random_id()?;
    }
    // JSON permits space padding. An identifier of fixed encoded width gives
    // every restore of the same archive the same required output capacity.
    let mut encoded = String::from("[");
    for (index, byte) in database.into_iter().enumerate() {
        if index != 0 {
            encoded.push(',');
        }
        write!(encoded, "{byte:>3}").expect("formatting into a string succeeds");
    }
    encoded.push(']');
    Ok(RestoreCatalogs {
        main: original.replace(main, encoded.as_bytes()),
        identities: reservations.replace(identities, encoded.as_bytes()),
        origin: original.id,
    })
}

struct ArchivedIdentity {
    id: [u8; 16],
    range: Range<usize>,
}

impl ArchivedIdentity {
    fn read(catalog: &[u8]) -> Option<Self> {
        #[derive(Deserialize)]
        struct Field<'a> {
            #[serde(borrow)]
            database: &'a RawValue,
        }

        // Preserve the format and every other byte, including any advisory fields
        // whose meaning this engine does not know.
        let field: Field<'_> = serde_json::from_slice(catalog).ok()?;
        let raw = field.database.get();
        let id = serde_json::from_str(raw).ok()?;
        let start = raw.as_ptr().addr().checked_sub(catalog.as_ptr().addr())?;
        let end = start.checked_add(raw.len())?;
        catalog.get(start..end)?;
        Some(Self {
            id,
            range: start..end,
        })
    }

    fn replace(&self, catalog: &[u8], identity: &[u8]) -> Vec<u8> {
        [
            &catalog[..self.range.start],
            identity,
            &catalog[self.range.end..],
        ]
        .concat()
    }
}
