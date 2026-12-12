use std::ffi::{CStr, CString};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
#[cfg(target_os = "macos")]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use crate::format::{MANIFEST_SIZE, Manifest, ManifestError, Requests};
use crate::local::{
    self, Directory, check_local, check_private, mkdir_at, name_cstring, open_at, reject_symlink,
    retry_unix, unix_result,
};
use crate::{FaultPoint, Observer, StorageError, reader::Integrity};

pub(crate) mod backup;
pub(crate) mod placement;

const STORE_OWNER: &[u8] = b"VITREON-STORE-OWNER\x01";

#[derive(Clone, Copy)]
pub(crate) enum Entry {
    Owner,
    Current,
    Sealed,
    Intent,
    Snapshot(u8),
    StagedManifest,
    StagedSnapshot,
    Reservations,
}

impl Entry {
    fn name(self) -> &'static CStr {
        match self {
            Self::Owner => c"STORE-OWNER",
            Self::Current => c"CURRENT",
            Self::Sealed => c"SEALED",
            Self::Intent => c"INTENT",
            Self::Snapshot(0) => c"snapshot-0",
            Self::Snapshot(_) => c"snapshot-1",
            Self::StagedManifest => c"manifest.next",
            Self::StagedSnapshot => c"snapshot.next",
            Self::Reservations => c"identities",
        }
    }
}

#[derive(Debug)]
pub(crate) struct Files {
    path: PathBuf,
    directory: File,
    parent: Option<File>,
    pub bytes_read: Arc<AtomicU64>,
}

impl Drop for Files {
    fn drop(&mut self) {
        // SAFETY: the owned directory descriptor remains live until after Drop.
        // Explicit release also covers a process that inherited the open file
        // description during fork and has not yet closed it at exec.
        let _ = retry_unix(|| unsafe { libc::flock(self.directory.as_raw_fd(), libc::LOCK_UN) });
    }
}

impl Files {
    pub fn create(path: &Path) -> Result<Self, StorageError> {
        let path = absolute(path)?;
        let parent_path = path.parent().ok_or_else(|| {
            io_error(
                "resolve parent directory",
                path.clone(),
                io::ErrorKind::InvalidInput.into(),
            )
        })?;
        let name = path.file_name().ok_or_else(|| {
            io_error(
                "resolve store directory name",
                path.clone(),
                io::ErrorKind::InvalidInput.into(),
            )
        })?;
        let name = name_cstring(name).map_err(|source| {
            io_error("encode store directory name", path.clone(), source.into())
        })?;
        let parent = Directory::open(parent_path)
            .map(Directory::into_file)
            .map_err(|source| io_error("open parent directory", parent_path.into(), source))?;

        // Lock a private directory before introducing its final name. Openers
        // see either no directory or the creator holding its lease.
        let mut unique = [0; 16];
        getrandom::fill(&mut unique).map_err(|error| {
            io_error(
                "name new store staging directory",
                path.clone(),
                io::Error::other(error.to_string()),
            )
        })?;
        let stage = CString::new(format!(
            ".vitreon-create-{:032x}",
            u128::from_be_bytes(unique)
        ))
        .expect("the staging name is ASCII");
        let _claim = placement::StageClaim::acquire(&parent, &stage)
            .map_err(|source| io_error("claim store staging directory", path.clone(), source))?;
        mkdir_at(&parent, &stage)
            .map_err(|source| io_error("stage store directory", path.clone(), source))?;
        let created = (|| {
            let directory = open_at(&parent, &stage, libc::O_RDONLY | libc::O_DIRECTORY, 0)
                .map_err(|source| io_error("open staged store directory", path.clone(), source))?;
            let fd = parent.as_raw_fd();
            let parent = parent.try_clone().map_err(|source| {
                io_error("retain store parent directory", path.clone(), source)
            })?;
            let store = Self::lock(path.clone(), directory, Some(parent))?;
            let published = (|| {
                // The directory already identifies its ownership when its name becomes visible.
                let entry = Entry::Owner;
                let mut owner = store.create_stage(entry)?;
                owner
                    .write_all(STORE_OWNER)
                    .map_err(|source| store.io("write store ownership marker", entry, source))?;
                store.sync_file(&owner, entry)?;
                // SAFETY: both names are valid and relative to the same live descriptor.
                unix_result(unsafe { rename_new(fd, &stage, &name) })
                    .map_err(|source| io_error("publish store directory", path, source))
            })();
            if published.is_err() {
                let _ = store.remove(Entry::Owner);
            }
            published.map(|()| store)
        })();
        if created.is_err() {
            // SAFETY: the staging name was created in this live directory.
            let _ =
                unsafe { libc::unlinkat(parent.as_raw_fd(), stage.as_ptr(), libc::AT_REMOVEDIR) };
        }
        created
    }

    pub fn create_reservations(&self) -> Result<Self, StorageError> {
        let entry = Entry::Reservations;
        let parent = self
            .directory
            .try_clone()
            .map_err(|source| self.io("retain store directory", entry, source))?;
        Self::create_at(self.path(entry), entry.name(), parent)
    }

    pub fn open_reservations(&self) -> Result<Self, StorageError> {
        let entry = Entry::Reservations;
        let directory = open_at(
            &self.directory,
            entry.name(),
            libc::O_RDONLY | libc::O_DIRECTORY,
            0,
        )
        .map_err(reject_symlink)
        .map_err(|source| {
            if source.kind() == io::ErrorKind::NotFound {
                self.corruption(entry, "identity reservation store is missing")
            } else {
                self.io("open identity reservation store", entry, source)
            }
        })?;
        Self::lock(self.path(entry), directory, None)
    }

    fn create_at(path: PathBuf, name: &CStr, parent: File) -> Result<Self, StorageError> {
        mkdir_at(&parent, name)
            .map_err(|source| io_error("create store directory", path.clone(), source))?;
        let directory = open_at(&parent, name, libc::O_RDONLY | libc::O_DIRECTORY, 0)
            .map_err(|source| io_error("open store directory", path.clone(), source))?;
        Self::lock(path, directory, Some(parent))
    }

    pub fn open(path: &Path) -> Result<Self, StorageError> {
        let path = absolute(path)?;
        let parent = path.parent().ok_or_else(|| {
            io_error(
                "resolve store parent",
                path.clone(),
                io::ErrorKind::InvalidInput.into(),
            )
        })?;
        let name = path.file_name().expect("non-root absolute path has a name");
        let directory = Directory::open(parent)
            .and_then(|parent| parent.child(name, true))
            .map(Directory::into_file)
            .map_err(|source| io_error("open store directory", path.clone(), source))?;
        Self::lock(path, directory, None)
    }

    fn lock(path: PathBuf, directory: File, parent: Option<File>) -> Result<Self, StorageError> {
        check_private(&directory, true)
            .map_err(|source| io_error("validate private store directory", path.clone(), source))?;
        check_local(&directory)
            .map_err(|source| io_error("validate store filesystem", path.clone(), source))?;
        // SAFETY: directory owns the descriptor for the duration of flock.
        let result = retry_unix(|| unsafe {
            libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB)
        });
        if let Err(source) = result {
            if source.kind() == io::ErrorKind::WouldBlock {
                return Err(StorageError::Busy);
            }
            return Err(io_error("lock store directory", path, source));
        }
        Ok(Self {
            path,
            directory,
            parent,
            bytes_read: Arc::default(),
        })
    }

    pub fn check_inactive_files(&self, active: &Manifest) -> Result<(), StorageError> {
        let other = Entry::Snapshot(1 - active.slot());
        for entry in [other, Entry::StagedManifest, Entry::StagedSnapshot] {
            match self.open_file(entry) {
                Ok(_) => {}
                Err(source) if source.kind() == io::ErrorKind::NotFound => {}
                Err(source) => return Err(self.io("validate private evidence", entry, source)),
            }
        }
        Ok(())
    }

    pub fn read_publication(&self, entry: Entry) -> Result<Manifest, StorageError> {
        self.read_manifest(entry, self.open_evidence(entry)?)
    }

    pub fn intent(&self) -> Result<Option<Manifest>, StorageError> {
        match self.open_file(Entry::Intent) {
            Ok(file) => self.read_manifest(Entry::Intent, file).map(Some),
            Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(self.io("open intent", Entry::Intent, source)),
        }
    }

    fn open_evidence(&self, entry: Entry) -> Result<File, StorageError> {
        self.open_file(entry).map_err(|source| {
            if source.kind() == io::ErrorKind::NotFound {
                self.corruption(entry, "required publication file is missing")
            } else {
                self.io("open required file", entry, source)
            }
        })
    }

    pub fn snapshot(&self, manifest: &Manifest) -> Result<File, StorageError> {
        let entry = Entry::Snapshot(manifest.slot());
        let mut file = self.open_evidence(entry)?;
        let embedded = self.snapshot_footer(entry, &mut file)?;
        if manifest != &embedded {
            return Err(self.corruption(entry, "snapshot footer does not match publication"));
        }
        Ok(file)
    }

    fn snapshot_footer(&self, entry: Entry, file: &mut File) -> Result<Manifest, StorageError> {
        let len = self.file_len(entry, file)?;
        if len < MANIFEST_SIZE as u64 {
            return Err(self.corruption(entry, "snapshot footer is missing"));
        }
        file.seek(SeekFrom::End(-(MANIFEST_SIZE as i64)))
            .map_err(|source| self.io("seek to snapshot footer", entry, source))?;
        let mut bytes = [0; MANIFEST_SIZE];
        self.read_exact(entry, file, &mut bytes)?;
        let manifest = self.decode_manifest(entry, &bytes)?;
        if !manifest.matches_snapshot_len(len) {
            return Err(self.corruption(entry, "snapshot extent does not match its footer"));
        }
        file.seek(SeekFrom::Start(0))
            .map_err(|source| self.io("seek to snapshot start", entry, source))?;
        Ok(manifest)
    }

    fn verify_inactive(&self, slot: u8) -> Result<(), StorageError> {
        let entry = Entry::Snapshot(slot);
        let mut file = match self.open_file(entry) {
            Ok(file) => file,
            Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(source) => return Err(self.io("open inactive snapshot", entry, source)),
        };
        let manifest = self.snapshot_footer(entry, &mut file)?;
        if manifest.slot() != slot {
            return Err(self.corruption(entry, "snapshot footer belongs to a different slot"));
        }
        self.verify_snapshot(&manifest, &mut file).map(|_| ())
    }

    pub fn read_catalog(
        &self,
        manifest: &Manifest,
        file: &mut File,
    ) -> Result<Vec<u8>, StorageError> {
        let entry = Entry::Snapshot(manifest.slot());
        let mut bytes = self.allocate(manifest.catalog_len, entry)?;
        file.seek(SeekFrom::Start(manifest.payload_len - manifest.catalog_len))
            .map_err(|source| self.io("seek to catalog", entry, source))?;
        self.read_exact(entry, file, &mut bytes)?;
        if blake3::hash(&bytes) != manifest.catalog_hash {
            return Err(self.corruption(entry, "snapshot catalog digest mismatch"));
        }
        Ok(bytes)
    }

    pub fn read_payload(
        &self,
        manifest: &Manifest,
        file: &mut File,
    ) -> Result<Vec<u8>, StorageError> {
        let entry = Entry::Snapshot(manifest.slot());
        let mut bytes = self.allocate(manifest.payload_len, entry)?;
        self.read_exact(entry, file, &mut bytes)?;
        if blake3::hash(&bytes) != manifest.payload_hash {
            return Err(self.corruption(entry, "snapshot payload digest mismatch"));
        }
        Ok(bytes)
    }

    pub fn read_requests(
        &self,
        manifest: &Manifest,
        file: &mut File,
    ) -> Result<Requests, StorageError> {
        let entry = Entry::Snapshot(manifest.slot());
        file.seek(SeekFrom::Start(manifest.payload_len))
            .map_err(|source| self.io("seek to request receipts", entry, source))?;
        let mut bytes = self.allocate(manifest.requests_len(), entry)?;
        self.read_exact(entry, file, &mut bytes)?;
        if blake3::hash(&bytes) != manifest.requests_hash {
            return Err(self.corruption(entry, "request receipt digest mismatch"));
        }
        Ok(Requests::from_bytes(bytes))
    }

    pub fn verify_snapshot(
        &self,
        manifest: &Manifest,
        file: &mut File,
    ) -> Result<Requests, StorageError> {
        let entry = Entry::Snapshot(manifest.slot());
        let mut hash = blake3::Hasher::new();
        self.hash_extent(entry, file, &mut hash, manifest.payload_len)?;
        if hash.finalize() != manifest.payload_hash {
            return Err(self.corruption(entry, "snapshot payload digest mismatch"));
        }
        self.read_requests(manifest, file)
    }

    fn hash_extent(
        &self,
        entry: Entry,
        file: &mut File,
        hash: &mut blake3::Hasher,
        mut remaining: u64,
    ) -> Result<(), StorageError> {
        let mut buffer = [0; 16 * 1024];
        while remaining > 0 {
            let len = remaining.min(buffer.len() as u64) as usize;
            let chunk = &mut buffer[..len];
            self.read_exact(entry, file, chunk)?;
            hash.update(chunk);
            remaining -= len as u64;
        }
        Ok(())
    }

    pub fn prepare_fork(
        &self,
        seed: &Manifest,
        file: &mut File,
        prefix_len: u64,
        catalog: &[u8],
    ) -> Result<Manifest, StorageError> {
        let entry = Entry::Snapshot(seed.slot());
        if prefix_len > seed.payload_len - seed.catalog_len {
            return Err(self.corruption(entry, "fork table pages exceed the snapshot body"));
        }
        let mut prefix = blake3::Hasher::new();
        self.hash_extent(entry, file, &mut prefix, prefix_len)?;
        let mut original = prefix.clone();
        self.hash_extent(entry, file, &mut original, seed.payload_len - prefix_len)?;
        if original.finalize() != seed.payload_hash {
            return Err(self.corruption(entry, "snapshot payload digest mismatch"));
        }
        let mut receipts = blake3::Hasher::new();
        self.hash_extent(entry, file, &mut receipts, seed.requests_len())?;
        if receipts.finalize() != seed.requests_hash {
            return Err(self.corruption(entry, "request receipt digest mismatch"));
        }
        file.seek(SeekFrom::Start(0))
            .map_err(|source| self.io("rewind seed snapshot", entry, source))?;
        Manifest::forked(prefix_len, prefix, catalog)
            .ok_or_else(|| self.corruption(entry, "fork snapshot extent overflows"))
    }

    pub fn stage_fork(
        &self,
        source: &mut File,
        manifest: &Manifest,
        catalog: &[u8],
    ) -> Result<(), StorageError> {
        let stage = Entry::StagedSnapshot;
        let mut file = self.copy_fork_stage(source, manifest.payload_len - manifest.catalog_len)?;
        file.seek(SeekFrom::Start(manifest.payload_len - manifest.catalog_len))
            .and_then(|_| file.write_all(catalog))
            .and_then(|_| file.write_all(&manifest.encode()))
            .and_then(|_| file.set_len(manifest.payload_len + MANIFEST_SIZE as u64))
            .map_err(|source| self.io("write fork catalog and footer", stage, source))?;
        self.sync_file(&file, stage)?;
        self.rename(stage, Entry::Snapshot(manifest.slot()))
    }

    fn copy_fork_stage(&self, source: &mut File, prefix_len: u64) -> Result<File, StorageError> {
        let stage = Entry::StagedSnapshot;
        let flags = libc::O_WRONLY | libc::O_NONBLOCK;
        let open = |flags| {
            open_at(&self.directory, stage.name(), flags, 0o600)
                .and_then(|file| {
                    check_private(&file, false)?;
                    Ok(file)
                })
                .map_err(|source| self.io("open fork staging file", stage, source))
        };
        let require_fallback = |result: io::Result<()>| match result {
            Ok(()) => Ok(false),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::Unsupported | io::ErrorKind::CrossesDevices
                ) || matches!(
                    error.raw_os_error(),
                    Some(libc::ENOTTY | libc::EINVAL | libc::ENOSYS)
                ) =>
            {
                Ok(true)
            }
            Err(error) => Err(self.io("clone seed snapshot", stage, error)),
        };

        #[cfg(target_os = "macos")]
        {
            // SAFETY: the descriptors and name remain valid for the call.
            let result = unsafe {
                libc::fclonefileat(
                    source.as_raw_fd(),
                    self.directory.as_raw_fd(),
                    stage.name().as_ptr(),
                    0,
                )
            };
            if !require_fallback(unix_result(result))? {
                // clonefile inherits the seed mode. The independent copy
                // needs owner write access even for a read-only seed file.
                let cloned = open(libc::O_RDONLY | libc::O_NONBLOCK)?;
                cloned
                    .set_permissions(std::fs::Permissions::from_mode(0o600))
                    .map_err(|source| self.io("set fork staging permissions", stage, source))?;
                return open(flags);
            }
        }

        let mut output = open(flags | libc::O_CREAT | libc::O_EXCL)?;
        #[cfg(target_os = "linux")]
        if !require_fallback(rustix::fs::ioctl_ficlone(&output, &*source).map_err(io::Error::from))?
        {
            return Ok(output);
        }
        let copied = io::copy(&mut source.take(prefix_len), &mut output)
            .map_err(|source| self.io("copy seed snapshot", stage, source))?;
        if copied != prefix_len {
            return Err(self.corruption(stage, "seed snapshot ended during copy"));
        }
        Ok(output)
    }

    pub fn stage_snapshot(
        &self,
        manifest: &Manifest,
        payload: &[u8],
        requests: &Requests,
        integrity: &Integrity,
        observer: &mut Observer<'_>,
    ) -> Result<(), StorageError> {
        // Keep an inactive image intact if a historical reader diagnosed it
        // before the last reopen. A footer lets each slot be verified
        // without retaining all old publication records.
        self.verify_inactive(manifest.slot())?;
        let stage = Entry::StagedSnapshot;
        let mut file = self.create_stage(stage)?;
        file.write_all(payload)
            .map_err(|source| self.io("write snapshot", stage, source))?;
        self.observe(observer, FaultPoint::SnapshotPayloadWritten, stage)?;
        file.write_all(requests.bytes())
            .map_err(|source| self.io("write request receipts", stage, source))?;
        file.write_all(&manifest.encode())
            .map_err(|source| self.io("write snapshot footer", stage, source))?;
        self.sync_file(&file, stage)?;
        let _publication = integrity.allow_publication()?;
        self.rename(stage, Entry::Snapshot(manifest.slot()))
    }

    pub fn stage_manifest(&self, manifest: &Manifest, entry: Entry) -> Result<File, StorageError> {
        let file = self.write_manifest(manifest)?;
        self.install_manifest(entry)?;
        Ok(file)
    }

    pub fn write_manifest(&self, manifest: &Manifest) -> Result<File, StorageError> {
        let stage = Entry::StagedManifest;
        let mut file = self.create_stage(stage)?;
        file.write_all(&manifest.encode())
            .map_err(|source| self.io("write publication record", stage, source))?;
        self.sync_file(&file, stage)?;
        Ok(file)
    }

    pub fn install_manifest(&self, entry: Entry) -> Result<(), StorageError> {
        self.rename(Entry::StagedManifest, entry)
    }

    pub fn write_witness(&self, manifest: &Manifest) -> Result<(), StorageError> {
        let witness = self.stage_manifest(manifest, Entry::Sealed)?;
        self.seal(&witness, Entry::Sealed)
    }

    pub fn finish(&self, publication: &File) -> Result<(), StorageError> {
        self.remove(Entry::Intent)
            .map_err(|source| self.io("clear intent", Entry::Intent, source))?;
        self.seal(publication, Entry::Current)
    }

    pub fn seal(&self, file: &File, entry: Entry) -> Result<(), StorageError> {
        self.sync_directory()?;
        self.sync_device(file, entry)
    }

    pub fn sync_parent_directory(&self) -> Result<(), StorageError> {
        let parent = self.path.parent().expect("new store has a parent");
        let directory = self.parent.as_ref().expect("create retains its parent");
        sync_directory(directory)
            .map_err(|source| io_error("sync parent directory", parent.into(), source))
    }

    pub fn sync_directory(&self) -> Result<(), StorageError> {
        sync_directory(&self.directory)
            .map_err(|source| io_error("sync store directory", self.path.clone(), source))
    }

    #[cfg(target_os = "macos")]
    pub fn sync_device(&self, file: &File, entry: Entry) -> Result<(), StorageError> {
        // Flush the volume after fsync pushes directory changes to the device cache.
        // SAFETY: file owns a live regular-file descriptor. F_FULLFSYNC ignores its argument.
        retry_unix(|| unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC, 0) })
            .map_err(|source| self.io("flush storage device", entry, source))
    }

    #[cfg(target_os = "linux")]
    pub fn sync_device(&self, _file: &File, _entry: Entry) -> Result<(), StorageError> {
        // Linux fsync already includes the device cache flush.
        Ok(())
    }

    pub fn observe(
        &self,
        observer: &mut Observer<'_>,
        point: FaultPoint,
        entry: Entry,
    ) -> Result<(), StorageError> {
        observer(point).map_err(|source| self.io("observe persistence boundary", entry, source))
    }

    pub fn corruption(&self, entry: Entry, detail: &'static str) -> StorageError {
        StorageError::Corruption {
            path: self.path(entry),
            detail,
        }
    }

    fn open_file(&self, entry: Entry) -> io::Result<File> {
        open_at(
            &self.directory,
            entry.name(),
            libc::O_RDONLY | libc::O_NONBLOCK,
            0,
        )
        .map_err(reject_symlink)
        .and_then(|file| {
            if file.metadata()?.nlink() != 1 {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            check_private(&file, false)?;
            Ok(file)
        })
    }

    fn read_manifest(&self, entry: Entry, mut file: File) -> Result<Manifest, StorageError> {
        if self.file_len(entry, &file)? != MANIFEST_SIZE as u64 {
            return Err(self.corruption(entry, "incorrect publication record extent"));
        }
        let mut bytes = [0; MANIFEST_SIZE];
        self.read_exact(entry, &mut file, &mut bytes)?;

        self.decode_manifest(entry, &bytes)
    }

    fn decode_manifest(
        &self,
        entry: Entry,
        bytes: &[u8; MANIFEST_SIZE],
    ) -> Result<Manifest, StorageError> {
        Manifest::decode(bytes).map_err(|error| match error {
            ManifestError::Digest => self.corruption(entry, "publication record digest mismatch"),
            ManifestError::Extent => {
                self.corruption(entry, "publication snapshot extent overflows")
            }
            ManifestError::Unsupported => StorageError::UnsupportedFormat {
                path: self.path(entry),
            },
        })
    }

    fn file_len(&self, entry: Entry, file: &File) -> Result<u64, StorageError> {
        let metadata = file
            .metadata()
            .map_err(|source| self.io("inspect evidence", entry, source))?;
        if !metadata.is_file() {
            return Err(self.corruption(entry, "publication evidence is not a regular file"));
        }
        Ok(metadata.len())
    }

    fn allocate(&self, len: u64, entry: Entry) -> Result<Vec<u8>, StorageError> {
        let len = usize::try_from(len)
            .map_err(|source| self.io("allocate snapshot read", entry, io::Error::other(source)))?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(len)
            .map_err(|source| self.io("allocate snapshot read", entry, io::Error::other(source)))?;
        bytes.resize(len, 0);
        Ok(bytes)
    }

    fn read_exact(
        &self,
        entry: Entry,
        file: &mut File,
        bytes: &mut [u8],
    ) -> Result<(), StorageError> {
        self.bytes_read
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        file.read_exact(bytes).map_err(|source| {
            if source.kind() == io::ErrorKind::UnexpectedEof {
                self.corruption(entry, "publication evidence ended prematurely")
            } else {
                self.io("read publication evidence", entry, source)
            }
        })
    }

    fn create_stage(&self, entry: Entry) -> Result<File, StorageError> {
        match self.remove(entry) {
            Ok(()) => {}
            Err(source) if source.kind() == io::ErrorKind::NotFound => {}
            Err(source) => return Err(self.io("remove unpublished file", entry, source)),
        }
        open_at(
            &self.directory,
            entry.name(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
            0o600,
        )
        .and_then(|file| {
            check_private(&file, false)?;
            Ok(file)
        })
        .map_err(|source| self.io("create staging file", entry, source))
    }

    fn sync_file(&self, file: &File, entry: Entry) -> Result<(), StorageError> {
        #[cfg(target_os = "macos")]
        return self.sync_device(file, entry);

        #[cfg(target_os = "linux")]
        file.sync_all()
            .map_err(|source| self.io("sync file", entry, source))
    }

    fn rename(&self, from: Entry, to: Entry) -> Result<(), StorageError> {
        let directory = self.directory.as_raw_fd();
        // SAFETY: the descriptor and entry names remain valid for the call.
        let result = unsafe {
            libc::renameat(
                directory,
                from.name().as_ptr(),
                directory,
                to.name().as_ptr(),
            )
        };
        unix_result(result).map_err(|source| self.io("publish file", to, source))
    }

    fn remove(&self, entry: Entry) -> io::Result<()> {
        // SAFETY: the descriptor and entry name remain valid for the call.
        let result =
            unsafe { libc::unlinkat(self.directory.as_raw_fd(), entry.name().as_ptr(), 0) };
        unix_result(result)
    }

    pub fn path(&self, entry: Entry) -> PathBuf {
        self.path
            .join(entry.name().to_str().expect("ASCII entry name"))
    }

    fn io(&self, operation: &'static str, entry: Entry, source: io::Error) -> StorageError {
        io_error(operation, self.path(entry), source)
    }
}

unsafe fn rename_new(directory: libc::c_int, from: &CStr, to: &CStr) -> libc::c_int {
    // SAFETY: the caller owns the directory and provides valid names relative to it.
    unsafe {
        #[cfg(target_os = "macos")]
        return libc::renameatx_np(
            directory,
            from.as_ptr(),
            directory,
            to.as_ptr(),
            libc::RENAME_EXCL,
        );
        #[cfg(target_os = "linux")]
        return libc::renameat2(
            directory,
            from.as_ptr(),
            directory,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        );
    }
}

fn absolute(path: &Path) -> Result<PathBuf, StorageError> {
    local::absolute(path).map_err(|source| io_error("resolve store path", path.into(), source))
}

fn io_error(operation: &'static str, path: PathBuf, source: io::Error) -> StorageError {
    StorageError::Io {
        operation,
        path,
        source,
    }
}

fn sync_directory(directory: &File) -> io::Result<()> {
    // SAFETY: directory owns a live directory descriptor.
    retry_unix(|| unsafe { libc::fsync(directory.as_raw_fd()) })
}
