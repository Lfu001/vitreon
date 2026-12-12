use std::{
    thread,
    time::{Duration, Instant},
};

use crate::{
    AccessMode, CopyLimits, RestoreCatalogs, SnapshotReader, StorageError, Store, TransferError,
};

use super::placement::{DirectoryIdentity, StageClaim, ensure_outside_stores};
use super::{
    Arc, CStr, CString, Directory, Entry, File, Files, Integrity, MANIFEST_SIZE, Manifest,
    ManifestError, Path, PathBuf, absolute, check_private, io, io_error, mkdir_at, name_cstring,
    open_at, reject_symlink, rename_new, sync_directory, unix_result,
};
use std::{
    io::{Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, MetadataExt},
    },
};

const MAGIC: [u8; 8] = *b"VITRBK01";
const HEADER_LEN: usize = MAGIC.len() + 2 * MANIFEST_SIZE;
const ARCHIVE_HEADER: u64 = (HEADER_LEN + blake3::OUT_LEN) as u64;
const RESTORED_OVERHEAD: u64 = (6 * MANIFEST_SIZE) as u64;
const CHUNK_SIZE: usize = 32 * 1024;

/// Two immutable images captured together while the caller serialized publication.
pub struct BackupCopy {
    main: PinnedImage,
    identities: PinnedImage,
    limits: CopyLimits,
}

struct PinnedImage {
    file: File,
    manifest: Manifest,
    path: PathBuf,
    integrity: Arc<Integrity>,
    directory: DirectoryIdentity,
}

impl PinnedImage {
    fn capture(store: &mut Store) -> Result<Self, StorageError> {
        store.check_running()?;
        let capture = (|| {
            let file = store.active_snapshot()?;
            let directory = DirectoryIdentity::read(&store.files.directory).map_err(|error| {
                io_error(
                    "inspect backup source directory",
                    store.files.path.clone(),
                    error,
                )
            })?;
            Ok((file, directory))
        })();
        let (file, directory) = store.record_result(capture)?;
        Ok(Self {
            file,
            directory,
            manifest: store.current.clone(),
            path: store.files.path(Entry::Snapshot(store.current.slot())),
            integrity: store.integrity.clone(),
        })
    }

    fn write(
        &mut self,
        output: &mut File,
        destination: &Path,
        limits: CopyLimits,
    ) -> Result<(), TransferError> {
        let result = copy_image(
            &self.manifest,
            &mut self.file,
            &self.path,
            output,
            destination,
            limits,
        );
        if matches!(result, Err(TransferError::Source(_))) {
            self.integrity.stop();
        }
        result
    }
}

impl BackupCopy {
    /// Capture the two selected images without reading their bodies.
    pub fn capture(
        main: &mut Store,
        identities: &mut Store,
        limits: CopyLimits,
    ) -> Result<Self, TransferError> {
        check_limit([&main.current, &identities.current], ARCHIVE_HEADER, limits)?;
        Ok(Self {
            main: PinnedImage::capture(main).map_err(TransferError::Source)?,
            identities: PinnedImage::capture(identities).map_err(TransferError::Source)?,
            limits,
        })
    }

    /// Copy authenticated bodies and publish a private archive at a new name.
    pub fn write(mut self, path: &Path) -> Result<(), TransferError> {
        use TransferError::Destination;

        let target = SafePath::open(path).map_err(Destination)?;
        let source = [self.main.directory, self.identities.directory];
        let mut staging = Staging::new(target, false, &source).map_err(Destination)?;
        let mut archive = staging
            .open(libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL)
            .map_err(Destination)?;
        let mut header = [0; HEADER_LEN];
        header[..MAGIC.len()].copy_from_slice(&MAGIC);
        header[MAGIC.len()..MAGIC.len() + MANIFEST_SIZE]
            .copy_from_slice(&self.main.manifest.encode());
        header[MAGIC.len() + MANIFEST_SIZE..].copy_from_slice(&self.identities.manifest.encode());
        archive
            .write_all(&header)
            .and_then(|_| archive.write_all(blake3::hash(&header).as_bytes()))
            .map_err(|source| Destination(io_error("write backup header", path.into(), source)))?;
        self.main.write(&mut archive, path, self.limits)?;
        self.identities.write(&mut archive, path, self.limits)?;
        archive
            .sync_all()
            .map_err(|source| Destination(io_error("sync backup", path.into(), source)))?;
        staging.publish(&archive)
    }

    /// Validate an archive and stage a private database before exposing the target.
    pub fn restore<T, O, E>(
        source: &Path,
        path: &Path,
        limits: CopyLimits,
        prepare: impl FnOnce(&[u8], &[u8]) -> Result<RestoreCatalogs<O>, E>,
        validate: impl FnOnce(&Store, &[u8], u64, SnapshotReader, O) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<TransferError>,
    {
        use TransferError::{Destination, Source};

        let mut archive = open_archive(source).map_err(Source)?;
        let (manifest, identities) = read_header(source, &mut archive).map_err(Source)?;
        // The archived catalogs are read-only inputs. Only the retained bytes
        // and the replacement catalogs count toward the staging allocation.
        let retained = total_size([&manifest, &identities], RESTORED_OVERHEAD)
            .map(|size| size - manifest.catalog_len - identities.catalog_len);
        check_size(retained, limits)?;
        let image_end = ARCHIVE_HEADER + manifest.payload_len + manifest.requests_len();
        let catalogs = prepare(
            &read_catalog(source, &archive, &manifest, ARCHIVE_HEADER).map_err(Source)?,
            &read_catalog(source, &archive, &identities, image_end).map_err(Source)?,
        )?;
        check_size(
            retained
                .and_then(|size| size.checked_add(catalogs.main.len() as u64))
                .and_then(|size| size.checked_add(catalogs.identities.len() as u64)),
            limits,
        )?;

        let target = SafePath::open(path).map_err(Destination)?;
        let mut staging = Staging::new(target, true, &[]).map_err(Destination)?;
        mkdir_at(&staging.target.parent, &staging.name)
            .map_err(|error| Destination(staging.target.error("stage restore directory", error)))?;
        staging.created = true;
        let directory = staging
            .open(libc::O_RDONLY | libc::O_DIRECTORY)
            .map_err(Destination)?;
        staging.directory = Some(directory.try_clone().map_err(|error| {
            Destination(staging.target.error("retain restore directory", error))
        })?);
        let files =
            Files::lock(staging.target.path.clone(), directory, None).map_err(Destination)?;
        let publication = restore_image(
            &files,
            &manifest,
            source,
            &mut archive,
            &catalogs.main,
            limits,
        )?;
        let reservations = files.create_reservations().map_err(Destination)?;
        restore_image(
            &reservations,
            &identities,
            source,
            &mut archive,
            &catalogs.identities,
            limits,
        )?;
        drop(reservations);
        // The child seal syncs identities/ itself. Persist its entry in the
        // staged database root before publishing that root under its final name.
        files.sync_directory().map_err(Destination)?;

        let (_store, result) = Store::open_paged_files(
            files,
            AccessMode::ReadOnly,
            Arc::default(),
            |store, bytes, generation, reader| {
                Ok::<_, StorageError>(validate(store, bytes, generation, reader, catalogs.origin))
            },
        )
        .map_err(Destination)?;
        let result = result?;
        staging.publish(&publication)?;
        Ok(result)
    }
}

fn open_archive(path: &Path) -> Result<File, StorageError> {
    let input = SafePath::open(path)?;
    open_at(
        &input.parent,
        &input.name,
        libc::O_RDONLY | libc::O_NONBLOCK,
        0,
    )
    .map_err(reject_symlink)
    .and_then(|file| {
        check_private(&file, false)?;
        if file.metadata()?.nlink() != 1 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(file)
    })
    .map_err(|error| input.error("open private backup", error))
}

fn read_header(path: &Path, archive: &mut File) -> Result<(Manifest, Manifest), StorageError> {
    let mut header = [0; HEADER_LEN];
    let mut digest = [0; blake3::OUT_LEN];
    read_from(archive, &mut header, path)?;
    read_from(archive, &mut digest, path)?;
    if blake3::hash(&header).as_bytes() != &digest {
        return Err(corrupt(path, "backup header digest mismatch"));
    }
    if header[..MAGIC.len()] != MAGIC {
        return Err(StorageError::UnsupportedFormat { path: path.into() });
    }
    let decode = |bytes: &[u8]| {
        let bytes = bytes
            .try_into()
            .expect("the archive header has two manifests");
        Manifest::decode(bytes).map_err(|error| match error {
            ManifestError::Unsupported => StorageError::UnsupportedFormat { path: path.into() },
            ManifestError::Digest | ManifestError::Extent => {
                corrupt(path, "invalid backup publication record")
            }
        })
    };
    let (main, reservations) = header[MAGIC.len()..].split_at(MANIFEST_SIZE);
    let manifest = decode(main)?;
    let identities = decode(reservations)?;
    let actual = archive
        .metadata()
        .map_err(|error| io_error("inspect backup extent", path.into(), error))?
        .len();
    if total_size([&manifest, &identities], ARCHIVE_HEADER) != Some(actual) {
        return Err(corrupt(
            path,
            "backup extent does not match its publication records",
        ));
    }
    Ok((manifest, identities))
}

fn read_catalog(
    path: &Path,
    archive: &File,
    manifest: &Manifest,
    image_offset: u64,
) -> Result<Vec<u8>, StorageError> {
    let allocate_error = |error| io_error("allocate backup catalog read", path.into(), error);
    let size = usize::try_from(manifest.catalog_len)
        .map_err(io::Error::other)
        .map_err(allocate_error)?;
    let mut catalog = Vec::new();
    catalog
        .try_reserve_exact(size)
        .map_err(io::Error::other)
        .map_err(allocate_error)?;
    catalog.resize(size, 0);
    let offset = image_offset + manifest.payload_len - manifest.catalog_len;
    archive
        .read_exact_at(&mut catalog, offset)
        .map_err(|error| read_error(path, error))?;
    if blake3::hash(&catalog) != manifest.catalog_hash {
        return Err(corrupt(path, "backup catalog digest mismatch"));
    }
    Ok(catalog)
}

fn check_limit(
    manifests: [&Manifest; 2],
    overhead: u64,
    limits: CopyLimits,
) -> Result<(), TransferError> {
    check_size(total_size(manifests, overhead), limits)
}

fn check_size(size: Option<u64>, limits: CopyLimits) -> Result<(), TransferError> {
    let required = size.ok_or(TransferError::SizeLimit {
        required: u64::MAX,
        maximum: limits.max_bytes,
    })?;
    if required > limits.max_bytes {
        return Err(TransferError::SizeLimit {
            required,
            maximum: limits.max_bytes,
        });
    }
    Ok(())
}

fn total_size(manifests: [&Manifest; 2], overhead: u64) -> Option<u64> {
    manifests.into_iter().try_fold(overhead, |total, manifest| {
        total
            .checked_add(manifest.payload_len)?
            .checked_add(manifest.requests_len())
    })
}

fn restore_image(
    files: &Files,
    manifest: &Manifest,
    source: &Path,
    archive: &mut File,
    replacement: &[u8],
    limits: CopyLimits,
) -> Result<File, TransferError> {
    use TransferError::Destination;

    let entry = Entry::Snapshot(manifest.slot());
    let mut output = files.create_stage(entry).map_err(Destination)?;
    let mut transfer = ImageCopy {
        input: archive,
        output: &mut output,
        source,
        destination: &files.path(entry),
        limits,
    };
    let prefix = manifest.payload_len - manifest.catalog_len;
    let mut payload = blake3::Hasher::new();
    transfer.extent(prefix, true, &mut payload)?;
    let mut original = payload.clone();
    transfer.extent(manifest.catalog_len, false, &mut original)?;
    if original.finalize() != manifest.payload_hash {
        return Err(TransferError::Source(corrupt(
            source,
            "snapshot payload digest mismatch",
        )));
    }
    for chunk in replacement.chunks(CHUNK_SIZE) {
        let started = Instant::now();
        transfer.write(chunk)?;
        transfer.pace(started, chunk.len());
    }
    payload.update(replacement);
    transfer.receipts(manifest)?;

    let installed = Manifest {
        payload_len: prefix + replacement.len() as u64,
        payload_hash: payload.finalize(),
        catalog_len: replacement.len() as u64,
        catalog_hash: blake3::hash(replacement),
        ..manifest.clone()
    };
    output
        .write_all(&installed.encode())
        .map_err(|source| Destination(files.io("write restored snapshot footer", entry, source)))?;
    files.sync_file(&output, entry).map_err(Destination)?;
    let publication = files
        .stage_manifest(&installed, Entry::Current)
        .map_err(Destination)?;
    files
        .stage_manifest(&installed, Entry::Sealed)
        .map_err(Destination)?;
    files
        .seal(&publication, Entry::Current)
        .map_err(Destination)?;
    Ok(publication)
}

fn copy_image(
    manifest: &Manifest,
    input: &mut File,
    source: &Path,
    output: &mut File,
    destination: &Path,
    limits: CopyLimits,
) -> Result<(), TransferError> {
    let mut copy = ImageCopy {
        input,
        source,
        output,
        destination,
        limits,
    };
    let mut hash = blake3::Hasher::new();
    copy.extent(manifest.payload_len, true, &mut hash)?;
    if hash.finalize() != manifest.payload_hash {
        return Err(TransferError::Source(corrupt(
            source,
            "snapshot payload digest mismatch",
        )));
    }
    copy.receipts(manifest)
}

struct ImageCopy<'a> {
    input: &'a mut File,
    source: &'a Path,
    output: &'a mut File,
    destination: &'a Path,
    limits: CopyLimits,
}

impl ImageCopy<'_> {
    fn receipts(&mut self, manifest: &Manifest) -> Result<(), TransferError> {
        let mut hash = blake3::Hasher::new();
        self.extent(manifest.requests_len(), true, &mut hash)?;
        if hash.finalize() != manifest.requests_hash {
            return Err(TransferError::Source(corrupt(
                self.source,
                "request receipt digest mismatch",
            )));
        }
        Ok(())
    }

    fn extent(
        &mut self,
        mut remaining: u64,
        copy: bool,
        hash: &mut blake3::Hasher,
    ) -> Result<(), TransferError> {
        let mut buffer = [0; CHUNK_SIZE];
        while remaining > 0 {
            let started = Instant::now();
            let size = remaining.min(CHUNK_SIZE as u64) as usize;
            let chunk = &mut buffer[..size];
            read_from(self.input, chunk, self.source).map_err(TransferError::Source)?;
            hash.update(chunk);
            if copy {
                self.write(chunk)?;
            }
            remaining -= size as u64;
            self.pace(started, size);
        }
        Ok(())
    }

    fn write(&mut self, chunk: &[u8]) -> Result<(), TransferError> {
        self.output.write_all(chunk).map_err(|source| {
            TransferError::Destination(io_error(
                "write snapshot copy",
                self.destination.into(),
                source,
            ))
        })
    }

    fn pace(&self, started: Instant, size: usize) {
        if let Some(rate) = self.limits.bytes_per_second {
            let time = Duration::from_nanos((size as u64 * 1_000_000_000).div_ceil(rate.get()));
            thread::sleep(time.saturating_sub(started.elapsed()));
        }
    }
}

fn read_from(file: &mut File, bytes: &mut [u8], path: &Path) -> Result<(), StorageError> {
    file.read_exact(bytes)
        .map_err(|error| read_error(path, error))
}

fn read_error(path: &Path, error: io::Error) -> StorageError {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        corrupt(path, "snapshot copy ended prematurely")
    } else {
        io_error("read snapshot copy", path.into(), error)
    }
}

fn corrupt(path: &Path, detail: &'static str) -> StorageError {
    StorageError::Corruption {
        path: path.into(),
        detail,
    }
}

struct SafePath {
    path: PathBuf,
    parent: File,
    name: CString,
}

impl SafePath {
    fn open(path: &Path) -> Result<Self, StorageError> {
        let path = absolute(path)?;
        let error = |source| io_error("resolve snapshot copy path", path.clone(), source);
        let parent = path
            .parent()
            .ok_or_else(|| error(io::ErrorKind::InvalidInput.into()))?;
        let name = path
            .file_name()
            .ok_or_else(|| error(io::ErrorKind::InvalidInput.into()))?;
        let name = name_cstring(name).map_err(error)?;
        let parent = Directory::open(parent)
            .map(Directory::into_file)
            .map_err(error)?;
        Ok(Self { path, parent, name })
    }

    fn ensure_outside(&self, source: &[DirectoryIdentity]) -> Result<(), StorageError> {
        let parent_path = self.path.parent().expect("validated destination parent");
        ensure_outside_stores(&self.parent, parent_path, source)
            .map_err(|error| self.error("check snapshot copy destination directory", error))
    }

    fn error(&self, operation: &'static str, source: io::Error) -> StorageError {
        io_error(operation, self.path.clone(), source)
    }
}

struct Staging<'a> {
    target: SafePath,
    source: &'a [DirectoryIdentity],
    name: CString,
    is_directory: bool,
    directory: Option<File>,
    created: bool,
    _claim: Option<StageClaim>,
}

impl<'a> Staging<'a> {
    fn new(
        target: SafePath,
        is_directory: bool,
        source: &'a [DirectoryIdentity],
    ) -> Result<Self, StorageError> {
        target.ensure_outside(source)?;
        match rustix::fs::statat(
            &target.parent,
            target.name.as_c_str(),
            rustix::fs::AtFlags::SYMLINK_NOFOLLOW,
        ) {
            Ok(_) => {
                return Err(
                    target.error("publish snapshot copy", io::ErrorKind::AlreadyExists.into())
                );
            }
            Err(rustix::io::Errno::NOENT) => {}
            Err(error) => {
                return Err(target.error("inspect snapshot copy destination", error.into()));
            }
        }
        let mut unique = [0; 16];
        getrandom::fill(&mut unique).map_err(|error| {
            target.error(
                "name snapshot staging entry",
                io::Error::other(error.to_string()),
            )
        })?;
        let name = CString::new(format!(
            ".vitreon-copy-{:032x}",
            u128::from_be_bytes(unique)
        ))
        .expect("the staging name is ASCII");
        let claim = if is_directory {
            Some(
                StageClaim::acquire(&target.parent, &name)
                    .map_err(|error| target.error("claim restore staging directory", error))?,
            )
        } else {
            None
        };
        Ok(Self {
            target,
            source,
            name,
            is_directory,
            directory: None,
            created: false,
            _claim: claim,
        })
    }

    fn open(&mut self, flags: libc::c_int) -> Result<File, StorageError> {
        let file = open_at(&self.target.parent, &self.name, flags, 0o600)
            .map_err(|source| self.target.error("open snapshot staging entry", source))?;
        self.created = true;
        check_private(&file, self.is_directory)
            .map_err(|source| self.target.error("validate snapshot staging entry", source))?;
        Ok(file)
    }

    fn publish(mut self, durable_file: &File) -> Result<(), TransferError> {
        let error = |source| self.target.error("publish snapshot copy", source);
        self.target
            .ensure_outside(self.source)
            .map_err(TransferError::Destination)?;
        // SAFETY: the directory descriptor and both names remain live.
        unix_result(unsafe {
            rename_new(
                self.target.parent.as_raw_fd(),
                &self.name,
                &self.target.name,
            )
        })
        .map_err(|source| TransferError::Destination(error(source)))?;
        self.created = false;
        sync_directory(&self.target.parent)
            .map_err(|source| TransferError::PublicationUnknown(error(source)))?;
        #[cfg(target_os = "macos")]
        // SAFETY: the descriptor is a live file on the published volume.
        super::retry_unix(|| unsafe {
            libc::fcntl(durable_file.as_raw_fd(), libc::F_FULLFSYNC, 0)
        })
        .map_err(|source| TransferError::PublicationUnknown(error(source)))?;
        #[cfg(target_os = "linux")]
        let _ = durable_file;
        Ok(())
    }
}

impl Drop for Staging<'_> {
    fn drop(&mut self) {
        if !self.created {
            return;
        }
        if let Some(directory) = &self.directory {
            if let Ok(identities) = open_at(
                directory,
                Entry::Reservations.name(),
                libc::O_RDONLY | libc::O_DIRECTORY,
                0,
            ) {
                remove_images(&identities);
                remove_at(directory, Entry::Reservations.name(), libc::AT_REMOVEDIR);
            }
            remove_images(directory);
        }
        let flags = if self.is_directory {
            libc::AT_REMOVEDIR
        } else {
            0
        };
        remove_at(&self.target.parent, &self.name, flags);
    }
}

fn remove_images(directory: &File) {
    for entry in [
        Entry::Current,
        Entry::Sealed,
        Entry::StagedManifest,
        Entry::Snapshot(0),
        Entry::Snapshot(1),
    ] {
        remove_at(directory, entry.name(), 0);
    }
}

fn remove_at(directory: &File, name: &CStr, flags: libc::c_int) {
    // SAFETY: all staging names and directory descriptors remain live.
    let _ = unsafe { libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), flags) };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_directory_is_recognizable_before_snapshot_initialization() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join("store");
        let _owner = Files::create(&target).unwrap();
        assert!(!target.join("CURRENT").exists());
        let directory = Directory::open(&target).unwrap();
        assert_eq!(
            directory.require_outside_stores().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}
