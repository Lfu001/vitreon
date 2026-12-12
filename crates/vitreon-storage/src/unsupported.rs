use std::path::Path;

use crate::{
    AccessMode, CommitError, CopyLimits, ForkError, Publication, RequestId, RestoreCatalogs,
    Snapshot, StorageError, TransferError,
};

#[derive(Debug)]
pub enum Store {}

#[derive(Clone, Debug)]
pub enum SnapshotReader {}

impl SnapshotReader {
    pub fn validate_page_extent(&self, _: u64, _: u64) -> Result<(), StorageError> {
        Err(StorageError::UnsupportedPlatform)
    }

    pub fn page(&self, _: u64, _: u64, _: [u8; 32]) -> Result<Vec<u8>, StorageError> {
        match *self {}
    }

    pub fn verify_receipt(&self, _: u64, _: [u8; 16]) -> Result<(), StorageError> {
        match *self {}
    }

    pub fn corruption(&self, _: &'static str) -> StorageError {
        match *self {}
    }
}

impl Store {
    pub fn create_paged(_: impl AsRef<Path>, _: &[u8], _: usize) -> Result<Self, StorageError> {
        Err(StorageError::UnsupportedPlatform)
    }

    pub fn fork_paged(&self, _: &Path, _: u64, _: &[u8]) -> Result<Self, ForkError> {
        match *self {}
    }

    pub fn create_reservations(&self, _: &[u8]) -> Result<Self, StorageError> {
        match *self {}
    }

    pub fn open_reservations<T, E: From<StorageError>>(
        &self,
        _: AccessMode,
        _: impl FnOnce(&[u8]) -> Result<T, E>,
    ) -> Result<(Self, T), E> {
        match *self {}
    }

    pub fn reserve(&mut self, _: &[u8]) -> Result<(), CommitError> {
        match *self {}
    }

    pub fn create_paged_reservations(&self, _: &[u8], _: usize) -> Result<Self, StorageError> {
        match *self {}
    }

    pub fn open_paged_reservations<T, E: From<StorageError>>(
        &self,
        _: AccessMode,
        _: impl FnOnce(&[u8], SnapshotReader) -> Result<T, E>,
    ) -> Result<(Self, T), E> {
        match *self {}
    }

    pub fn reserve_paged(&mut self, _: &[u8], _: usize) -> Result<(), CommitError> {
        match *self {}
    }

    pub fn verify(&mut self) -> Result<(), StorageError> {
        match *self {}
    }

    pub fn read_snapshot(&mut self) -> Result<Snapshot, StorageError> {
        match *self {}
    }

    pub fn open_paged<T, E: From<StorageError>>(
        _: impl AsRef<Path>,
        _: AccessMode,
        _: impl FnOnce(&Self, &[u8], u64, SnapshotReader) -> Result<T, E>,
    ) -> Result<(Self, T), E> {
        Err(StorageError::UnsupportedPlatform.into())
    }

    pub fn read_catalog(&mut self) -> Result<(Vec<u8>, SnapshotReader), StorageError> {
        match *self {}
    }

    pub fn receipt_ids(&mut self) -> Result<Vec<[u8; 16]>, StorageError> {
        match *self {}
    }

    pub fn check_running(&self) -> Result<(), StorageError> {
        match *self {}
    }

    pub fn commit_admitted(
        &mut self,
        _: u64,
        _: RequestId,
        _: &[u8],
        _: usize,
    ) -> Result<Publication, CommitError> {
        match *self {}
    }

    #[cfg(feature = "fault-injection")]
    pub fn commit_admitted_with_observer(
        &mut self,
        _: u64,
        _: RequestId,
        _: &[u8],
        _: usize,
        _: &mut dyn FnMut(crate::FaultPoint) -> std::io::Result<()>,
    ) -> Result<Publication, CommitError> {
        match *self {}
    }

    #[cfg(feature = "fault-injection")]
    pub fn bytes_read(&self) -> u64 {
        match *self {}
    }
}

pub enum BackupCopy {}

impl BackupCopy {
    pub fn capture(_: &mut Store, _: &mut Store, _: CopyLimits) -> Result<Self, TransferError> {
        Err(TransferError::Source(StorageError::UnsupportedPlatform))
    }

    pub fn write(self, _: &Path) -> Result<(), TransferError> {
        match self {}
    }

    pub fn restore<T, O, E>(
        _: &Path,
        _: &Path,
        _: CopyLimits,
        _: impl FnOnce(&[u8], &[u8]) -> Result<RestoreCatalogs<O>, E>,
        _: impl FnOnce(&Store, &[u8], u64, SnapshotReader, O) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<TransferError>,
    {
        Err(TransferError::Source(StorageError::UnsupportedPlatform).into())
    }
}
