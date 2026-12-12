//! File persistence for opaque database snapshots and their request completions.
//!
//! The owner supplies a private path on a supported local filesystem, encodes the database
//! image, and serializes transaction publication against the current generation. Each successful
//! commit replaces the whole image and adds its request completion in the same publication.
//! Issued request IDs must identify one logical operation for the lifetime of the store.
//!
//! This substrate retains two snapshot slots and writes a complete successor for each commit.
//! The successor and its intent are durable before replacing `CURRENT`. The replacement is
//! durable before updating the separate `SEALED` witness and removing the intent. Clean open
//! requires the two records to agree. Recovery checks the surviving intent and both records
//! before sealing the generation selected by `CURRENT`. Losing committed evidence is corruption.
//! Clean paged open verifies the publication metadata, extent and catalog. The catalog
//! authenticates page references for ordinary reads. Recovery verifies the complete
//! selected payload and receipts before sealing the image. The directory descriptor
//! remains the anchor for filesystem operations throughout ownership.
//!
//! The platform implementation targets local macOS and Linux filesystems with atomic
//! replacement and functioning storage barriers. Opening a path does not establish that its
//! filesystem and device meet those operating conditions.

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod unsupported;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub use unsupported::Store;

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod files;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use files::backup::BackupCopy;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub use unsupported::BackupCopy;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod format;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod local;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod reader;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use reader::Integrity;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use reader::SnapshotReader;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub use unsupported::SnapshotReader;

use std::fmt::{self, Display, Formatter};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::fs::File;
use std::io;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::path::Path;
use std::path::PathBuf;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::sync::Arc;

#[cfg(any(target_os = "linux", target_os = "macos"))]
use files::{Entry, Files};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use format::{Manifest, Requests};

/// The space and copy-rate bounds for one archive or restore.
#[derive(Clone, Copy, Debug)]
pub struct CopyLimits {
    pub max_bytes: u64,
    pub bytes_per_second: Option<std::num::NonZeroU64>,
}

/// The catalogs to install in the new database, and application provenance.
pub struct RestoreCatalogs<T> {
    pub main: Vec<u8>,
    pub identities: Vec<u8>,
    pub origin: T,
}

/// The failure stage of a physical transfer.
#[derive(Debug)]
pub enum TransferError {
    Source(StorageError),
    Destination(StorageError),
    SizeLimit { required: u64, maximum: u64 },
    PublicationUnknown(StorageError),
}

/// The storage identifier supplied for one logical request.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct RequestId(pub u128);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccessMode {
    ReadOnly,
    ReadWrite,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestStatus {
    /// The request is part of the recovered history.
    Committed { generation: u64 },
    /// The request does not appear in the recovered history of this store.
    NotCommitted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Publication {
    Published { generation: u64 },
    AlreadyCommitted { generation: u64 },
}

/// A complete, verified database image and the generation it represents.
#[derive(Debug, Eq, PartialEq)]
pub struct Snapshot {
    pub generation: u64,
    pub bytes: Vec<u8>,
}

pub enum StorageError {
    Io {
        operation: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    Corruption {
        path: PathBuf,
        detail: &'static str,
    },
    UnsupportedFormat {
        path: PathBuf,
    },
    UnsupportedPlatform,
    Busy,
    ReadOnly,
    RecoveryRequired,
    Stopped,
    StaleSnapshot {
        expected: u64,
        actual: u64,
    },
    GenerationExhausted,
}

impl Display for StorageError {
    fn fmt(&self, out: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io {
                operation, source, ..
            } => write!(out, "{operation} failed ({:?})", source.kind()),
            Self::Corruption { detail, .. } => write!(out, "corrupt storage: {detail}"),
            Self::UnsupportedFormat { .. } => out.write_str("unsupported storage format"),
            Self::UnsupportedPlatform => {
                out.write_str("persistent storage is unsupported on this platform")
            }
            Self::Busy => out.write_str("the store already has an owner"),
            Self::ReadOnly => out.write_str("the store is read-only"),
            Self::RecoveryRequired => out.write_str("the store requires read-write recovery"),
            Self::Stopped => out.write_str("the store stopped after a storage failure"),
            Self::StaleSnapshot { expected, actual } => write!(
                out,
                "snapshot generation {expected} has been replaced by generation {actual}"
            ),
            Self::GenerationExhausted => out.write_str("snapshot generation exhausted"),
        }
    }
}

impl fmt::Debug for StorageError {
    fn fmt(&self, output: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, output)
    }
}

impl std::error::Error for StorageError {}

#[derive(Debug)]
pub enum ForkError {
    Seed(StorageError),
    Destination(StorageError),
}

#[derive(Debug)]
pub enum CommitError {
    /// The invocation failed before it could change the authoritative generation.
    NotCommitted(StorageError),
    /// The authoritative generation may have changed. Reopen and query the request.
    OutcomeUnknown(StorageError),
}

impl Display for CommitError {
    fn fmt(&self, out: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotCommitted(error) => write!(out, "commit did not publish: {error}"),
            Self::OutcomeUnknown(error) => write!(out, "commit outcome is unknown: {error}"),
        }
    }
}

impl std::error::Error for CommitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::NotCommitted(error) | Self::OutcomeUnknown(error) => Some(error),
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Clone, Copy)]
enum Submission {
    Request(RequestId),
    Admitted(RequestId),
    Reservation,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Submission {
    fn id(self) -> Option<RequestId> {
        match self {
            Self::Request(id) | Self::Admitted(id) => Some(id),
            Self::Reservation => None,
        }
    }

    fn history_unavailable(self, error: StorageError) -> CommitError {
        match self {
            Self::Request(_) => CommitError::OutcomeUnknown(error),
            Self::Admitted(_) | Self::Reservation => CommitError::NotCommitted(error),
        }
    }
}

/// A store owns its directory until the handle is dropped. After a storage failure it must
/// remain stopped even if the same process can still access the directory.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Debug)]
pub struct Store {
    files: Files,
    mode: AccessMode,
    current: Manifest,
    stopped: bool,
    integrity: Arc<Integrity>,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Store {
    /// Create a store at a new path whose parent directory is already durable.
    ///
    /// An I/O failure may leave an incomplete directory for diagnosis. Existing paths
    /// are refused and left intact.
    pub fn create(path: impl AsRef<Path>, initial: &[u8]) -> Result<Self, StorageError> {
        Self::create_paged(path, initial, 0)
    }

    /// Create a store whose payload ends in an independently verified catalog.
    pub fn create_paged(
        path: impl AsRef<Path>,
        initial: &[u8],
        catalog_len: usize,
    ) -> Result<Self, StorageError> {
        Self::initialize(
            Files::create(path.as_ref())?,
            initial,
            catalog_len,
            Arc::default(),
        )
    }

    /// Create the small identity reservation store inside the owned directory.
    pub fn create_reservations(&self, initial: &[u8]) -> Result<Self, StorageError> {
        self.create_paged_reservations(initial, initial.len())
    }

    /// Create a reservation store with separately authenticated catalog and pages.
    pub fn create_paged_reservations(
        &self,
        initial: &[u8],
        catalog_len: usize,
    ) -> Result<Self, StorageError> {
        self.check_running()?;
        Self::initialize(
            self.files.create_reservations()?,
            initial,
            catalog_len,
            self.integrity.clone(),
        )
    }

    /// Validate the selected reservation catalog before normalizing recovery.
    pub fn open_reservations<T, E: From<StorageError>>(
        &self,
        mode: AccessMode,
        validate: impl FnOnce(&[u8]) -> Result<T, E>,
    ) -> Result<(Self, T), E> {
        self.open_paged_reservations(mode, |catalog, _| validate(catalog))
    }

    /// Validate the reservation catalog and any required pages before recovery.
    pub fn open_paged_reservations<T, E: From<StorageError>>(
        &self,
        mode: AccessMode,
        validate: impl FnOnce(&[u8], SnapshotReader) -> Result<T, E>,
    ) -> Result<(Self, T), E> {
        self.check_running()?;
        Self::open_paged_files(
            self.files.open_reservations()?,
            mode,
            self.integrity.clone(),
            |_, catalog, _, reader| validate(catalog, reader),
        )
    }

    fn initialize(
        files: Files,
        initial: &[u8],
        catalog_len: usize,
        integrity: Arc<Integrity>,
    ) -> Result<Self, StorageError> {
        let requests = Requests::default();
        let current = Manifest::new(0, initial, catalog_len, &requests);
        files.stage_snapshot(&current, initial, &requests, &integrity, &mut |_| Ok(()))?;
        Self::publish_initial(files, current, integrity)
    }

    /// Fork the active seed image into a new store with independent publication
    /// and a replacement catalog. Existing page offsets in the prefix are kept.
    pub fn fork_paged(
        &self,
        path: &Path,
        prefix_len: u64,
        catalog: &[u8],
    ) -> Result<Self, ForkError> {
        self.check_running().map_err(ForkError::Seed)?;
        let mut seed = self.active_snapshot().map_err(ForkError::Seed)?;
        let manifest = self
            .files
            .prepare_fork(&self.current, &mut seed, prefix_len, catalog)
            .map_err(ForkError::Seed)?;
        let files = Files::create(path).map_err(ForkError::Destination)?;
        files
            .stage_fork(&mut seed, &manifest, catalog)
            .map_err(ForkError::Destination)?;
        Self::publish_initial(files, manifest, Arc::default()).map_err(ForkError::Destination)
    }

    fn publish_initial(
        files: Files,
        current: Manifest,
        integrity: Arc<Integrity>,
    ) -> Result<Self, StorageError> {
        let publication = files.stage_manifest(&current, Entry::Current)?;
        files.stage_manifest(&current, Entry::Sealed)?;
        files.sync_directory()?;
        files.sync_parent_directory()?;
        files.sync_device(&publication, Entry::Current)?;
        Ok(Self::new(files, current, AccessMode::ReadWrite, integrity))
    }

    /// Open the authoritative image. Any recovery that needs a write requires read-write
    /// access. Validation failures leave all evidence intact.
    pub fn open(path: impl AsRef<Path>, mode: AccessMode) -> Result<Self, StorageError> {
        Self::open_files(Files::open(path.as_ref())?, mode, Arc::default())
    }

    fn open_files(
        files: Files,
        mode: AccessMode,
        integrity: Arc<Integrity>,
    ) -> Result<Self, StorageError> {
        let (current, mut snapshot, pending) = Self::inspect(&files)?;
        if pending {
            files.verify_snapshot(&current, &mut snapshot)?;
            Self::recover(&files, &current, mode)?;
        }
        Ok(Self::new(files, current, mode, integrity))
    }

    /// Open the authenticated catalog. Clean open touches only the catalog and
    /// publication metadata. Pending recovery verifies the selected image first.
    pub fn open_paged<T, E: From<StorageError>>(
        path: impl AsRef<Path>,
        mode: AccessMode,
        validate: impl FnOnce(&Self, &[u8], u64, SnapshotReader) -> Result<T, E>,
    ) -> Result<(Self, T), E> {
        Self::open_paged_files(Files::open(path.as_ref())?, mode, Arc::default(), validate)
    }

    fn open_paged_files<T, E: From<StorageError>>(
        files: Files,
        mode: AccessMode,
        integrity: Arc<Integrity>,
        validate: impl FnOnce(&Self, &[u8], u64, SnapshotReader) -> Result<T, E>,
    ) -> Result<(Self, T), E> {
        let (current, mut snapshot, pending) = Self::inspect(&files)?;
        if pending {
            files.verify_snapshot(&current, &mut snapshot)?;
        }
        let catalog = files.read_catalog(&current, &mut snapshot)?;
        let store = Self::new(files, current, mode, integrity);
        let decoded = validate(
            &store,
            &catalog,
            store.current.generation,
            store.reader(snapshot),
        )?;
        if pending {
            Self::recover(&store.files, &store.current, mode)?;
        }
        Ok((store, decoded))
    }

    /// Verify the published catalog and pin this snapshot for page reads.
    pub fn read_catalog(&mut self) -> Result<(Vec<u8>, SnapshotReader), StorageError> {
        self.check_running()?;
        let result = (|| {
            let mut file = self.active_snapshot()?;
            let bytes = self.files.read_catalog(&self.current, &mut file)?;
            Ok((bytes, self.reader(file)))
        })();
        self.record_result(result)
    }

    /// Read the receipt history when constructing a replacement snapshot.
    pub fn receipt_ids(&mut self) -> Result<Vec<[u8; 16]>, StorageError> {
        self.check_running()?;
        let result = (|| {
            let mut file = self.active_snapshot()?;
            let receipts = self.files.read_requests(&self.current, &mut file)?;
            Ok(receipts.bytes().as_chunks::<16>().0.to_vec())
        })();
        self.record_result(result)
    }

    fn reader(&self, file: File) -> SnapshotReader {
        SnapshotReader {
            file: Arc::new(file),
            path: self.files.path(Entry::Snapshot(self.current.slot())),
            integrity: self.integrity.clone(),
            bytes_read: self.files.bytes_read.clone(),
            payload_len: self.current.payload_len,
            page_limit: self.current.payload_len - self.current.catalog_len,
            receipt_count: self.current.receipt_count,
        }
    }

    #[cfg(feature = "fault-injection")]
    pub fn bytes_read(&self) -> u64 {
        self.files
            .bytes_read
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn inspect(files: &Files) -> Result<(Manifest, File, bool), StorageError> {
        let current = files.read_publication(Entry::Current)?;
        let sealed = files.read_publication(Entry::Sealed)?;
        let snapshot = files.snapshot(&current)?;
        let intent = files.intent()?;
        files.check_inactive_files(&current)?;
        if let Some(intent) = &intent {
            let unpublished = current == sealed && current.immediately_precedes(intent);
            let published =
                current == *intent && (current == sealed || sealed.immediately_precedes(&current));
            if !unpublished && !published {
                return Err(files.corruption(
                    Entry::Intent,
                    "intent, publication and sealed witness disagree",
                ));
            }
        } else if current != sealed {
            return Err(
                files.corruption(Entry::Sealed, "sealed witness does not match publication")
            );
        }
        Ok((current, snapshot, intent.is_some()))
    }

    fn recover(files: &Files, current: &Manifest, mode: AccessMode) -> Result<(), StorageError> {
        if mode == AccessMode::ReadOnly {
            return Err(StorageError::RecoveryRequired);
        }

        // A failed or terminated writer may leave the rename in the OS cache.
        // Reinstall the validated selection so earlier writeback errors cannot
        // leave the recovered generation unpublished.
        let publication = files.stage_manifest(current, Entry::Current)?;
        files.seal(&publication, Entry::Current)?;
        files.write_witness(current)?;
        files.finish(&publication)
    }

    fn new(files: Files, current: Manifest, mode: AccessMode, integrity: Arc<Integrity>) -> Self {
        Self {
            files,
            mode,
            current,
            stopped: false,
            integrity,
        }
    }

    /// Return the current payload after verifying the active image and its receipts.
    pub fn read_snapshot(&mut self) -> Result<Snapshot, StorageError> {
        self.check_running()?;
        let result = (|| {
            let mut file = self.active_snapshot()?;
            let bytes = self.files.read_payload(&self.current, &mut file)?;
            self.files.read_requests(&self.current, &mut file)?;
            Ok(Snapshot {
                generation: self.current.generation,
                bytes,
            })
        })();
        self.record_result(result)
    }

    /// Verify the complete active image without materializing its payload.
    pub fn verify(&mut self) -> Result<(), StorageError> {
        self.check_running()?;
        let result = self.active_snapshot().and_then(|mut file| {
            self.files
                .verify_snapshot(&self.current, &mut file)
                .map(|_| ())
        });
        self.record_result(result)
    }

    /// Check a request ID after verifying the active image and its receipts. After an unknown
    /// outcome, query a successfully reopened store to resolve the result.
    pub fn request_status(&mut self, request: RequestId) -> Result<RequestStatus, StorageError> {
        self.check_running()?;
        let result = (|| {
            let mut file = self.active_snapshot()?;
            let requests = self.files.verify_snapshot(&self.current, &mut file)?;
            Ok(match requests.generation_of(request) {
                Some(generation) => RequestStatus::Committed { generation },
                None => RequestStatus::NotCommitted,
            })
        })();
        self.record_result(result)
    }

    /// Replace the whole image based on `expected_generation`. The ID of a previously published
    /// request returns its original generation without publishing the supplied bytes again.
    ///
    /// The caller may abandon a response once publication starts, but must let the commit
    /// worker finish. Stopping a response waiter does not cancel this synchronous operation.
    pub fn commit(
        &mut self,
        expected_generation: u64,
        request: RequestId,
        bytes: &[u8],
    ) -> Result<Publication, CommitError> {
        self.commit_inner(
            expected_generation,
            Submission::Request(request),
            bytes,
            0,
            &mut |_| Ok(()),
        )
    }

    /// Publish a paged image for a request already admitted against verified history.
    ///
    /// The caller must have checked that the request has no durable receipt and
    /// must retain exclusive admission for that request through this call.
    pub fn commit_admitted(
        &mut self,
        expected_generation: u64,
        request: RequestId,
        bytes: &[u8],
        catalog_len: usize,
    ) -> Result<Publication, CommitError> {
        self.commit_admitted_inner(
            expected_generation,
            request,
            bytes,
            catalog_len,
            &mut |_| Ok(()),
        )
    }

    #[cfg(feature = "fault-injection")]
    /// Observe actual filesystem boundaries for fault and process restart testing.
    pub fn commit_with_observer(
        &mut self,
        expected_generation: u64,
        request: RequestId,
        bytes: &[u8],
        mut observer: impl FnMut(FaultPoint) -> io::Result<()>,
    ) -> Result<Publication, CommitError> {
        self.commit_inner(
            expected_generation,
            Submission::Request(request),
            bytes,
            0,
            &mut observer,
        )
    }

    #[cfg(feature = "fault-injection")]
    pub fn commit_admitted_with_observer(
        &mut self,
        expected_generation: u64,
        request: RequestId,
        bytes: &[u8],
        catalog_len: usize,
        observer: &mut Observer<'_>,
    ) -> Result<Publication, CommitError> {
        self.commit_admitted_inner(expected_generation, request, bytes, catalog_len, observer)
    }

    fn commit_admitted_inner(
        &mut self,
        expected_generation: u64,
        request: RequestId,
        bytes: &[u8],
        catalog_len: usize,
        observer: &mut Observer<'_>,
    ) -> Result<Publication, CommitError> {
        self.commit_inner(
            expected_generation,
            Submission::Admitted(request),
            bytes,
            catalog_len,
            observer,
        )
    }

    /// Publish a reservation state without adding a transaction receipt.
    pub fn reserve(&mut self, bytes: &[u8]) -> Result<(), CommitError> {
        self.reserve_paged(bytes, bytes.len())
    }

    /// Publish a paged reservation state without adding a transaction receipt.
    pub fn reserve_paged(&mut self, bytes: &[u8], catalog_len: usize) -> Result<(), CommitError> {
        self.commit_inner(
            self.current.generation,
            Submission::Reservation,
            bytes,
            catalog_len,
            &mut |_| Ok(()),
        )
        .map(|_| ())
    }

    fn commit_inner(
        &mut self,
        expected_generation: u64,
        submission: Submission,
        bytes: &[u8],
        catalog_len: usize,
        observer: &mut Observer<'_>,
    ) -> Result<Publication, CommitError> {
        let result = self.try_commit(
            expected_generation,
            submission,
            bytes,
            catalog_len,
            observer,
        );
        if self.stopped {
            self.integrity.stop();
        }
        result
    }

    fn try_commit(
        &mut self,
        expected_generation: u64,
        submission: Submission,
        bytes: &[u8],
        catalog_len: usize,
        observer: &mut Observer<'_>,
    ) -> Result<Publication, CommitError> {
        use CommitError::{NotCommitted, OutcomeUnknown};

        // An unadmitted ID can be a retry. Until its history is verified,
        // a stopped or unreadable store cannot rule out that earlier commit.
        let history_unavailable = |error| submission.history_unavailable(error);
        self.check_running().map_err(history_unavailable)?;
        let requests = (|| {
            let mut file = self.active_snapshot()?;
            self.files.verify_snapshot(&self.current, &mut file)
        })();
        let mut requests = self.record_result(requests).map_err(history_unavailable)?;
        let request = submission.id();
        if let Some(generation) = request.and_then(|id| requests.generation_of(id)) {
            return Ok(Publication::AlreadyCommitted { generation });
        }
        if self.mode == AccessMode::ReadOnly {
            return Err(NotCommitted(StorageError::ReadOnly));
        }
        if expected_generation != self.current.generation {
            return Err(NotCommitted(StorageError::StaleSnapshot {
                expected: expected_generation,
                actual: self.current.generation,
            }));
        }
        let generation = self
            .current
            .generation
            .checked_add(1)
            .ok_or(NotCommitted(StorageError::GenerationExhausted))?;
        if let Some(request) = request {
            requests.push(request);
        }
        let successor = Manifest::new(generation, bytes, catalog_len, &requests);

        self.stopped = true;
        self.files
            .stage_snapshot(&successor, bytes, &requests, &self.integrity, observer)
            .map_err(NotCommitted)?;
        let intent = self
            .files
            .stage_manifest(&successor, Entry::Intent)
            .map_err(NotCommitted)?;
        self.files
            .seal(&intent, Entry::Intent)
            .map_err(NotCommitted)?;
        let publication = self
            .files
            .write_manifest(&successor)
            .map_err(NotCommitted)?;
        self.files
            .observe(observer, FaultPoint::BeforePublish, Entry::Current)
            .map_err(NotCommitted)?;

        {
            let _publication = self.integrity.allow_publication().map_err(NotCommitted)?;
            self.files
                .install_manifest(Entry::Current)
                .map_err(OutcomeUnknown)?;
        }
        self.files
            .observe(observer, FaultPoint::AfterPublish, Entry::Current)
            .map_err(OutcomeUnknown)?;
        self.files.sync_directory().map_err(OutcomeUnknown)?;
        self.files
            .observe(observer, FaultPoint::AfterDirectorySync, Entry::Current)
            .map_err(OutcomeUnknown)?;
        self.files
            .sync_device(&publication, Entry::Current)
            .map_err(OutcomeUnknown)?;
        self.files
            .observe(observer, FaultPoint::AfterDurability, Entry::Current)
            .map_err(OutcomeUnknown)?;
        self.files
            .write_witness(&successor)
            .map_err(OutcomeUnknown)?;
        self.files
            .observe(observer, FaultPoint::AfterWitness, Entry::Sealed)
            .map_err(OutcomeUnknown)?;
        self.files.finish(&publication).map_err(OutcomeUnknown)?;

        // A response may still be lost even when the operation is fully durable.
        self.files
            .observe(observer, FaultPoint::BeforeResponse, Entry::Current)
            .map_err(OutcomeUnknown)?;
        let _publication = self.integrity.allow_publication().map_err(OutcomeUnknown)?;
        self.current = successor;
        self.stopped = false;
        Ok(Publication::Published { generation })
    }

    fn active_snapshot(&self) -> Result<File, StorageError> {
        if self.files.intent()?.is_some() {
            return Err(self
                .files
                .corruption(Entry::Intent, "unexpected recovery intent while open"));
        }
        for entry in [Entry::Current, Entry::Sealed] {
            if self.files.read_publication(entry)? != self.current {
                return Err(self
                    .files
                    .corruption(entry, "publication changed while open"));
            }
        }
        self.files.snapshot(&self.current)
    }

    pub fn check_running(&self) -> Result<(), StorageError> {
        if self.stopped || self.integrity.is_stopped() {
            return Err(StorageError::Stopped);
        }
        Ok(())
    }

    fn record_result<T>(&mut self, result: Result<T, StorageError>) -> Result<T, StorageError> {
        if result.is_err() {
            self.stopped = true;
            self.integrity.stop();
        }
        result
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
type Observer<'a> = dyn FnMut(FaultPoint) -> io::Result<()> + 'a;

#[cfg(feature = "fault-injection")]
pub use fault::FaultPoint;
#[cfg(all(
    not(feature = "fault-injection"),
    any(target_os = "linux", target_os = "macos")
))]
use fault::FaultPoint;

#[cfg(any(feature = "fault-injection", target_os = "linux", target_os = "macos"))]
mod fault {
    /// Boundaries on the normal commit path.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum FaultPoint {
        SnapshotPayloadWritten,
        BeforePublish,
        AfterPublish,
        AfterDirectorySync,
        AfterDurability,
        AfterWitness,
        BeforeResponse,
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;

    #[test]
    fn database_and_reservations_share_the_stop_transition() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("state");
        let store = Store::create(&path, b"rows").unwrap();
        let reservations = store.create_reservations(b"initial reservation").unwrap();
        reservations.integrity.stop();
        assert!(matches!(store.check_running(), Err(StorageError::Stopped)));
        drop(reservations);
        drop(store);

        let store = Store::open(&path, AccessMode::ReadWrite).unwrap();
        let (mut reservations, ()) = store
            .open_reservations(AccessMode::ReadWrite, |_| Ok::<_, StorageError>(()))
            .unwrap();
        store.integrity.stop();
        assert!(matches!(
            reservations.reserve(b"another reservation"),
            Err(CommitError::NotCommitted(StorageError::Stopped))
        ));
    }

    #[test]
    fn reservation_validation_precedes_recovery_writes() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("state");
        let store = Store::create(&path, b"rows").unwrap();
        let mut reservations = store.create_reservations(b"initial reservation").unwrap();
        let invalid = b"incompatible reservation";
        let error = reservations.commit_inner(
            0,
            Submission::Reservation,
            invalid,
            invalid.len(),
            &mut |point| {
                if point == FaultPoint::AfterPublish {
                    Err(io::Error::other("simulated interruption"))
                } else {
                    Ok(())
                }
            },
        );
        assert!(matches!(error, Err(CommitError::OutcomeUnknown(_))));
        drop(reservations);
        drop(store);

        let store = Store::open(&path, AccessMode::ReadWrite).unwrap();
        let reservation_path = path.join("identities");
        let entries = ["CURRENT", "SEALED", "INTENT", "snapshot-1"];
        let contents = || entries.map(|entry| std::fs::read(reservation_path.join(entry)).unwrap());
        let before = contents();
        for mode in [AccessMode::ReadOnly, AccessMode::ReadWrite] {
            let result = store.open_reservations(mode, |bytes| {
                assert_eq!(bytes, invalid);
                Err::<(), _>(StorageError::Corruption {
                    path: reservation_path.clone(),
                    detail: "incompatible reservation catalog",
                })
            });
            assert!(matches!(result, Err(StorageError::Corruption { .. })));
            assert_eq!(contents(), before);
        }
    }
}
