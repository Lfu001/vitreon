use serde::{Deserialize, Serialize};
use vitreon_storage::SnapshotReader;

use crate::{OpenError, SchemaHistory, SchemaPoint, StorageError};

const HEADER_LEN: u64 = 80;
const MAGIC: [u8; 8] = *b"VTSCHEMA";

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) struct HistoryImage {
    point: SchemaPoint,
    body_len: u64,
    body_hash: [u8; 32],
    descriptor: [u8; 32],
    pub(super) revision: u64,
}

impl HistoryImage {
    pub(super) fn point(self) -> SchemaPoint {
        self.point
    }

    pub(super) fn points(self, reader: &SnapshotReader) -> Result<Vec<SchemaPoint>, StorageError> {
        reader.validate_page_extent(HEADER_LEN, self.body_len)?;
        reader.page(0, HEADER_LEN, *blake3::hash(&self.header()).as_bytes())?;
        let bytes = reader.page(HEADER_LEN, self.body_len, self.body_hash)?;
        if !bytes.ends_with(&self.descriptor) {
            return Err(reader
                .corruption("schema history lacks its descriptor commitment")
                .into());
        }
        SchemaHistory::read_points(&bytes, self.point).map_err(|_| {
            reader
                .corruption("invalid schema history record chain")
                .into()
        })
    }

    fn new(history: &SchemaHistory, revision: u64) -> Self {
        Self {
            point: history.point(),
            body_len: history.bytes().len() as u64,
            body_hash: history.body_hash(),
            descriptor: history.fingerprint(),
            revision,
        }
    }

    pub(super) fn write(
        history: &SchemaHistory,
        revision: u64,
        bytes: &mut Vec<u8>,
    ) -> Result<Self, StorageError> {
        let image = Self::new(history, revision);
        bytes.extend(image.header());
        if !history.copy_verified_body(bytes) {
            return Err(StorageError::InvalidSchemaHistory);
        }
        Ok(image)
    }

    pub(super) fn validate(
        self,
        expected: &SchemaHistory,
        reader: &SnapshotReader,
    ) -> Result<(), OpenError> {
        let expected = Self::new(expected, self.revision);
        if self.point.lineage() != expected.point.lineage() {
            return Err(StorageError::LineageMismatch.into());
        }
        if self.point != expected.point {
            return Err(OpenError::SchemaMismatch);
        }
        if self.body_len != expected.body_len
            || self.body_hash != expected.body_hash
            || self.descriptor != expected.descriptor
        {
            return Err(reader
                .corruption("schema history descriptor does not match its root")
                .into());
        }
        reader.validate_page_extent(HEADER_LEN, self.body_len)?;
        reader.page(0, HEADER_LEN, *blake3::hash(&self.header()).as_bytes())?;
        let footer = self
            .end()
            .checked_sub(32)
            .ok_or_else(|| reader.corruption("missing schema history descriptor commitment"))?;
        reader.page(footer, 32, *blake3::hash(&self.descriptor).as_bytes())?;
        Ok(())
    }

    pub(super) fn audit(
        self,
        expected: &SchemaHistory,
        reader: &SnapshotReader,
    ) -> Result<(), StorageError> {
        let bytes = reader.page(HEADER_LEN, self.body_len, self.body_hash)?;
        if bytes != expected.bytes() {
            return Err(reader
                .corruption("schema history records differ from the bound history")
                .into());
        }
        expected
            .validate_records()
            .map_err(|_| reader.corruption("invalid schema history record chain"))?;
        Ok(())
    }

    pub(super) fn end(self) -> u64 {
        // Validated by validate_page_extent before the catalog is used.
        HEADER_LEN + self.body_len
    }

    fn header(self) -> [u8; HEADER_LEN as usize] {
        let mut header = [0; HEADER_LEN as usize];
        header[..8].copy_from_slice(&MAGIC);
        header[8..16].copy_from_slice(&self.body_len.to_le_bytes());
        header[16..48].copy_from_slice(&self.point.history_id());
        header[48..].copy_from_slice(&self.body_hash);
        header
    }
}
