use std::{
    fs::File,
    io,
    os::unix::fs::FileExt,
    path::PathBuf,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use crate::{StorageError, format::REQUEST_SIZE};

/// Serializes the transition to stopped with directory entries becoming live.
#[derive(Debug, Default)]
pub(crate) struct Integrity {
    stopped: AtomicBool,
    publication: Mutex<()>,
}

impl Integrity {
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    pub(crate) fn stop(&self) {
        let _publication = self.publication.lock().unwrap();
        self.stopped.store(true, Ordering::Release);
    }

    pub(crate) fn allow_publication(&self) -> Result<MutexGuard<'_, ()>, StorageError> {
        let guard = self.publication.lock().unwrap();
        if self.is_stopped() {
            Err(StorageError::Stopped)
        } else {
            Ok(guard)
        }
    }
}

/// A pinned immutable snapshot and its shared integrity latch.
#[derive(Clone, Debug)]
pub struct SnapshotReader {
    pub(crate) file: Arc<File>,
    pub(crate) path: PathBuf,
    pub(crate) integrity: Arc<Integrity>,
    pub(crate) bytes_read: Arc<AtomicU64>,
    pub(crate) payload_len: u64,
    pub(crate) page_limit: u64,
    pub(crate) receipt_count: u64,
}

impl SnapshotReader {
    /// Read one independently authenticated page from this snapshot.
    pub fn page(
        &self,
        offset: u64,
        length: u64,
        expected: [u8; 32],
    ) -> Result<Vec<u8>, StorageError> {
        self.validate_page_extent(offset, length)?;
        let length = usize::try_from(length).map_err(|_| self.corruption("page is too large"))?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(length)
            .map_err(|error| self.io_error("allocate snapshot page", io::Error::other(error)))?;
        bytes.resize(length, 0);
        self.read_at(offset, &mut bytes)?;
        if blake3::hash(&bytes).as_bytes() != &expected {
            return Err(self.corruption("snapshot page digest mismatch"));
        }
        Ok(bytes)
    }

    /// Check a referenced extent without reading its contents.
    pub fn validate_page_extent(&self, offset: u64, length: u64) -> Result<(), StorageError> {
        if offset
            .checked_add(length)
            .is_some_and(|end| end <= self.page_limit)
        {
            Ok(())
        } else {
            Err(self.corruption("page falls outside the published payload"))
        }
    }

    /// Verify the targeted request receipt at the authenticated generation.
    pub fn verify_receipt(
        &self,
        generation: u64,
        expected: [u8; REQUEST_SIZE],
    ) -> Result<(), StorageError> {
        if generation == 0 || generation > self.receipt_count {
            return Err(self.corruption("request receipt falls outside the published history"));
        }
        let mut bytes = [0; REQUEST_SIZE];
        self.read_at(
            self.payload_len + (generation - 1) * REQUEST_SIZE as u64,
            &mut bytes,
        )?;
        if bytes != expected {
            return Err(self.corruption("request receipt differs from the published index"));
        }
        Ok(())
    }

    /// Stop all handles sharing this snapshot's integrity latch.
    pub fn corruption(&self, detail: &'static str) -> StorageError {
        self.integrity.stop();
        StorageError::Corruption {
            path: self.path.clone(),
            detail,
        }
    }

    fn read_at(&self, offset: u64, bytes: &mut [u8]) -> Result<(), StorageError> {
        if self.integrity.is_stopped() {
            return Err(StorageError::Stopped);
        }
        self.bytes_read
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        self.file.read_exact_at(bytes, offset).map_err(|error| {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                self.corruption("snapshot page or receipt ended prematurely")
            } else {
                self.io_error("read snapshot page or receipt", error)
            }
        })
    }

    fn io_error(&self, operation: &'static str, source: io::Error) -> StorageError {
        self.integrity.stop();
        StorageError::Io {
            operation,
            path: self.path.clone(),
            source,
        }
    }
}
