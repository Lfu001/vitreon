use std::{
    io,
    num::NonZeroU64,
    path::Path,
    sync::{Arc, atomic::Ordering},
    thread,
};

use vitreon_storage::{CopyLimits, TransferError};

use crate::{
    AccessMode, OpenError, Schema, SchemaPoint, StorageError, StorageFormat, Target, TargetError,
    persistent::Persistent,
};

use super::{Admin, Database, Store};

/// Resource bounds for creating or restoring a physical backup.
#[derive(Clone, Copy, Debug)]
pub struct BackupOptions(CopyLimits);

impl BackupOptions {
    /// Limit the total file bytes staged at the destination for this operation.
    ///
    /// For backup, this is the archive size. For restore, it is the size of
    /// the restored publication files and snapshots. Directory entries and
    /// filesystem block overhead are additional.
    pub fn new(max_bytes: u64) -> Self {
        Self(CopyLimits {
            max_bytes,
            bytes_per_second: None,
        })
    }

    /// Pace snapshot body copying to the given number of bytes per second.
    ///
    /// Bytes flow in chunks up to 32 KiB. This setting limits the sustained
    /// copy rate. Metadata lookups and durability barriers run independently.
    pub fn with_bytes_per_second(mut self, rate: NonZeroU64) -> Self {
        self.0.bytes_per_second = Some(rate);
        self
    }
}

/// The durable publication represented by a backup.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BackupInfo {
    pub(crate) source_id: [u8; 16],
    pub(crate) generation: u64,
    pub(crate) storage_format: StorageFormat,
    pub(crate) schema_point: Option<SchemaPoint>,
}

impl BackupInfo {
    /// Identifier of the source database recorded in the archive.
    ///
    /// Restoration gives each new database its own request namespace.
    pub fn source_id(self) -> [u8; 16] {
        self.source_id
    }

    /// The selected durable publication generation of the source database.
    pub fn generation(self) -> u64 {
        self.generation
    }

    /// The format stored in the archive and used by an ordinary restore.
    pub fn storage_format(self) -> StorageFormat {
        self.storage_format
    }

    /// The source's schema version and lineage, when it has a versioned schema.
    pub fn schema_point(self) -> Option<SchemaPoint> {
        self.schema_point
    }
}

/// Failure to create or restore a physical backup.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BackupError {
    /// A temporary source or destination was supplied.
    #[error("backups require a persistent database")]
    Temporary,
    /// This owner already has a backup copy in flight.
    #[error("a backup is already in progress for this database")]
    AlreadyRunning,
    /// Staging would exceed the configured byte limit.
    #[error("snapshot transfer requires {required} bytes, exceeding the {maximum}-byte limit")]
    SizeLimit {
        /// The minimum logical file bytes required by the transfer.
        required: u64,
        /// The configured maximum.
        maximum: u64,
    },
    /// The source database or archive did not validate.
    #[error("invalid backup source: {0}")]
    Source(#[from] OpenError),
    /// The restore target could not be resolved.
    #[error(transparent)]
    Target(#[from] TargetError),
    /// The final path already exists and was left intact.
    #[error("the backup or restore destination already exists")]
    DestinationExists,
    /// The private destination could not be staged or published.
    #[error("snapshot transfer destination failed: {0}")]
    Destination(StorageError),
    /// The final name was introduced but its durability could not be established.
    #[error("snapshot transfer publication is uncertain: {0}")]
    PublicationUnknown(StorageError),
    /// The system could not start the copy worker.
    #[error("could not start the snapshot copy worker ({0:?})")]
    WorkerStart(io::ErrorKind),
    /// The worker exited before reporting an outcome.
    #[error("the snapshot copy worker exited before reporting an outcome")]
    WorkerStopped,
}

impl From<StorageError> for BackupError {
    fn from(error: StorageError) -> Self {
        Self::Source(error.into())
    }
}

impl From<TransferError> for BackupError {
    fn from(error: TransferError) -> Self {
        match error {
            TransferError::Source(error) => StorageError::from(error).into(),
            TransferError::Destination(error) => {
                let error = StorageError::from(error);
                if matches!(
                    error,
                    StorageError::Io {
                        kind: io::ErrorKind::AlreadyExists,
                        ..
                    }
                ) {
                    Self::DestinationExists
                } else {
                    Self::Destination(error)
                }
            }
            TransferError::SizeLimit { required, maximum } => Self::SizeLimit { required, maximum },
            TransferError::PublicationUnknown(error) => Self::PublicationUnknown(error.into()),
        }
    }
}

impl<S: Schema, A: AccessMode> Database<S, A> {
    /// Back up the active persistent publication through this database's owner.
    ///
    /// See [Admin::backup] for the durability and resource guarantees.
    ///
    /// # Restore a backup and check its schema
    ///
    /// On macOS or Linux, use a fresh directory on [local storage](Target::path).
    /// Choose separate size limits for the archive and restored files. Open
    /// the copy with the expected schema and verify known rows before use.
    ///
    #[cfg_attr(any(target_os = "linux", target_os = "macos"), doc = "```")]
    #[cfg_attr(not(any(target_os = "linux", target_os = "macos")), doc = "```no_run")]
    /// use vitreon::{Admin, BackupOptions, Database, Schema, Table, Target};
    /// # #[derive(Table)]
    /// # struct Item { id: i64 }
    /// # #[derive(Schema)]
    /// # struct Shop { items: Item }
    /// # futures::executor::block_on(async {
    /// # let temp = tempfile::tempdir()?;
    /// # let root = temp.path().canonicalize()?;
    /// # let db = Database::<Shop>::create(&Target::path(root.join("source"))).await?;
    /// let archive = root.join("shop.backup");
    /// let copy = Target::path(root.join("restored"));
    /// let saved = db.backup(&archive, BackupOptions::new(1 << 20)).await?;
    /// let restored = Admin::restore(&archive, &copy, BackupOptions::new(2 << 20)).await?;
    /// assert_eq!(saved, restored);
    /// let db_copy = Database::<Shop>::open_read_only(&copy).await?;
    /// # Ok::<_, Box<dyn std::error::Error>>(())
    /// # })?;
    /// # Ok::<_, Box<dyn std::error::Error>>(())
    /// ```
    pub async fn backup(
        &self,
        destination: impl AsRef<Path>,
        options: BackupOptions,
    ) -> Result<BackupInfo, BackupError> {
        self.admin().backup(destination, options).await
    }
}

impl<A: AccessMode> Admin<A> {
    /// Create a private physical archive at an unused path.
    ///
    /// The owner pins the authoritative images for data, schema, request
    /// receipts, and identity reservations together. Copying and verification
    /// run on a worker while the owner continues processing transactions.
    /// At most one backup per database owner can retain pinned images. The
    /// byte limit bounds the space held by these images and by the staged
    /// archive, separately. A terminated process can leave a private staging
    /// file beside the destination. Dropping the response future after the
    /// worker starts leaves the worker to finish the operation.
    ///
    /// The destination requires an existing trusted parent outside any Vitreon
    /// database directory, on a supported local filesystem. Give the archive
    /// the same access protections as its source. A read-only owner may create
    /// a backup.
    pub async fn backup(
        &self,
        destination: impl AsRef<Path>,
        options: BackupOptions,
    ) -> Result<BackupInfo, BackupError> {
        let lease = BackupLease::acquire(&self.store)?;
        let (backup, info) = self.store.with_stop_notification(|state| {
            state
                .persistent
                .as_mut()
                .ok_or(BackupError::Temporary)?
                .capture_backup(options.0)
        })?;
        let path = destination.as_ref().to_owned();
        run_copy(move || {
            let result = backup
                .write(&path)
                .map(|()| info)
                .map_err(BackupError::from);
            let _ = lease.0.check_running();
            drop(lease);
            result
        })
        .await
    }
}

impl Admin {
    /// Restore a physical archive to a new private persistent database.
    ///
    /// This verifies the archive and publishes the original storage format,
    /// schema, lineage, transaction evidence, and identity reservations together.
    /// Each restore has a fresh database identity for transaction and migration
    /// requests. The archive remains available and can be restored again. Following a
    /// successful restore, open the target normally, explicitly
    /// [upgrade its format](Self::upgrade_storage_format), or use the
    /// [schema migration API](Self::migrate).
    ///
    /// The archive and destination must use trusted non-symlink paths on
    /// supported local filesystems. The destination must be unused and located
    /// outside existing Vitreon database directories.
    /// A reported publication uncertainty means the new path may exist.
    pub async fn restore(
        source: impl AsRef<Path>,
        destination: &Target,
        options: BackupOptions,
    ) -> Result<BackupInfo, BackupError> {
        let path = destination.0.restore_path()?;
        let source = source.as_ref().to_owned();
        run_copy(move || Persistent::restore_backup(&source, &path, options.0)).await
    }
}

struct BackupLease(Arc<Store>);

impl BackupLease {
    fn acquire(store: &Arc<Store>) -> Result<Self, BackupError> {
        store
            .backup_active
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .map_err(|_| BackupError::AlreadyRunning)?;
        Ok(Self(store.clone()))
    }
}

impl Drop for BackupLease {
    fn drop(&mut self) {
        self.0.backup_active.store(false, Ordering::Release);
    }
}

async fn run_copy<T: Send + 'static>(
    task: impl FnOnce() -> Result<T, BackupError> + Send + 'static,
) -> Result<T, BackupError> {
    let (sender, receiver) = futures::channel::oneshot::channel();
    thread::Builder::new()
        .name("vitreon-backup".into())
        .spawn(move || {
            let _ = sender.send(task());
        })
        .map_err(|error| BackupError::WorkerStart(error.kind()))?;
    receiver.await.map_err(|_| BackupError::WorkerStopped)?
}
