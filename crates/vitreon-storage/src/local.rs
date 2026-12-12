//! Descriptor-relative filesystem operations shared by storage and managed placement.

use std::ffi::{CStr, CString, OsStr, OsString};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::{
    ffi::{OsStrExt, OsStringExt},
    fs::{MetadataExt, OpenOptionsExt},
};
use std::path::{Component, Path, PathBuf};

/// An open local directory with trusted ancestry.
pub struct Directory {
    path: PathBuf,
    file: File,
}

impl Directory {
    /// Resolve every component through the already opened parent directory.
    pub fn open(path: &Path) -> io::Result<Self> {
        Self::walk(path, false, false)
    }

    /// Resolve a user data directory, creating missing components privately.
    pub fn ensure(path: &Path) -> io::Result<Self> {
        Self::walk(path, true, false)
    }

    /// Create a data hierarchy after checking each anchored parent for an existing store.
    pub fn ensure_outside_stores(path: &Path) -> io::Result<Self> {
        Self::walk(path, true, true)
    }

    /// Validate the existing ancestry without creating absent components.
    pub fn check_outside_stores(path: &Path) -> io::Result<()> {
        let path = absolute(path)?;
        for ancestor in path.ancestors() {
            match Self::open(ancestor) {
                Ok(directory) => return directory.require_outside_stores(),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Err(io::ErrorKind::NotFound.into())
    }

    /// Check the current ancestry of this anchored directory.
    pub fn require_outside_stores(&self) -> io::Result<()> {
        crate::files::placement::ensure_outside_stores(&self.file, &self.path, &[])
    }

    fn walk(path: &Path, create: bool, outside_stores: bool) -> io::Result<Self> {
        let absolute = absolute(path)?;
        let path = system_location(&absolute);
        let mut directory = Self {
            path: PathBuf::from("/"),
            file: OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
                .open("/")?,
        };
        for component in path.components().skip(1) {
            if outside_stores {
                directory.require_outside_stores()?;
            }
            match component {
                Component::Normal(name) => {
                    directory = if create {
                        directory.child_or_create(name, false)?
                    } else {
                        directory.child(name, false)?
                    };
                }
                _ => return Err(io::ErrorKind::InvalidInput.into()),
            }
        }
        if outside_stores {
            directory.require_outside_stores()?;
        }
        Ok(directory)
    }

    /// Access a single named child directory.
    pub fn child(&self, name: &OsStr, private: bool) -> io::Result<Self> {
        let raw_name = name_cstring(name)?;
        let file = open_at(&self.file, &raw_name, libc::O_RDONLY | libc::O_DIRECTORY, 0)
            .map_err(reject_symlink)?;
        if private {
            check_private(&file, true)?;
        } else {
            let metadata = file.metadata()?;
            let mode = metadata.mode();
            // A root-owned sticky directory protects user-owned descendants from replacement.
            if (metadata.uid() != effective_uid() && metadata.uid() != 0)
                || (mode & 0o022 != 0 && !(mode & 0o1000 != 0 && metadata.uid() == 0))
            {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            check_acl(&file)?;
        }
        check_local(&file)?;
        Ok(Self {
            path: self.path.join(name),
            file,
        })
    }

    /// Create a child directory and synchronize its directory entry.
    pub fn child_or_create(&self, name: &OsStr, private: bool) -> io::Result<Self> {
        let child = match self.child(name, private) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let raw_name = name_cstring(name)?;
                match mkdir_at(&self.file, &raw_name) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(error),
                }
                self.child(name, private)
            }
            result => result,
        }?;
        self.file.sync_all()?;
        Ok(child)
    }

    /// Read a small plain configuration or private locator file.
    pub fn read(&self, name: &OsStr, private: bool, maximum: u64) -> io::Result<Vec<u8>> {
        let name = name_cstring(name)?;
        let file = open_at(&self.file, &name, libc::O_RDONLY | libc::O_NONBLOCK, 0)
            .map_err(reject_symlink)?;
        if private {
            check_private(&file, false)?;
        } else {
            let metadata = file.metadata()?;
            if !metadata.is_file()
                || metadata.uid() != effective_uid()
                || metadata.mode() & 0o022 != 0
            {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            check_acl(&file)?;
        }
        let mut bytes = Vec::new();
        file.take(maximum + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > maximum {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(bytes)
    }

    /// Publish a private small file atomically. An existing name wins.
    pub fn publish(&self, name: &OsStr, stage: &OsStr, bytes: &[u8]) -> io::Result<()> {
        let name = name_cstring(name)?;
        let stage = name_cstring(stage)?;
        let mut file = open_at(
            &self.file,
            &stage,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
            0o600,
        )?;
        let fd = self.file.as_raw_fd();
        let result = (|| {
            check_private(&file, false)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            // SAFETY: the directory and entry names remain live for the call.
            unix_result(unsafe { libc::linkat(fd, stage.as_ptr(), fd, name.as_ptr(), 0) })
        })();
        // SAFETY: the directory and entry name remain live for the call.
        let remove = unix_result(unsafe { libc::unlinkat(fd, stage.as_ptr(), 0) });
        result?;
        remove
    }

    /// Make a published file's directory entry durable.
    pub fn sync_entry(&self, name: &OsStr) -> io::Result<()> {
        let name = name_cstring(name)?;
        let file = open_at(&self.file, &name, libc::O_RDONLY | libc::O_NONBLOCK, 0)
            .map_err(reject_symlink)?;
        check_private(&file, false)?;
        self.file.sync_all()?;
        #[cfg(target_os = "macos")]
        // SAFETY: the descriptor is live. F_FULLFSYNC ignores the extra argument.
        return retry_unix(|| unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC, 0) });
        #[cfg(target_os = "linux")]
        Ok(())
    }

    /// Read entry names from the open directory rather than its pathname.
    pub fn names(&self) -> io::Result<Vec<OsString>> {
        rustix::fs::Dir::read_from(&self.file)?
            .map(|entry| Ok(OsString::from_vec(entry?.file_name().to_bytes().to_vec())))
            .collect()
    }

    /// Identify the directory itself across same-filesystem renames.
    pub fn identity(&self) -> io::Result<blake3::Hash> {
        let metadata = self.file.metadata()?;
        let mut identity = blake3::Hasher::new();
        identity.update(&metadata.ino().to_le_bytes());
        identify_volume(&self.file, &mut identity)?;
        // Creation time, where available, distinguishes reused inode numbers.
        if let Ok(birth) = metadata.created()
            && let Ok(age) = birth.duration_since(std::time::UNIX_EPOCH)
        {
            identity.update(&age.as_nanos().to_le_bytes());
        }
        Ok(identity.finalize())
    }

    /// The resolved physical location, for discovery and explicit reconnection.
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn into_file(self) -> File {
        self.file
    }
}

/// Make a path absolute without allowing it to cross an unchecked parent component.
pub fn absolute(path: &Path) -> io::Result<PathBuf> {
    if path.as_os_str().is_empty() || path.components().any(|part| part == Component::ParentDir) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    std::path::absolute(path)
}

fn system_location(path: &Path) -> PathBuf {
    // macOS provides these fixed aliases as part of the system volume layout.
    #[cfg(target_os = "macos")]
    for name in ["/tmp", "/var", "/etc"] {
        if path.starts_with(name) {
            return Path::new("/private").join(path.strip_prefix("/").unwrap());
        }
    }
    path.to_owned()
}

pub(crate) fn name_cstring(name: &OsStr) -> io::Result<CString> {
    if !matches!(Path::new(name).components().next(), Some(Component::Normal(part)) if part == name)
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(CString::new(name.as_bytes())?)
}

pub(crate) fn check_private(file: &File, directory: bool) -> io::Result<()> {
    let metadata = file.metadata()?;
    if metadata.uid() != effective_uid()
        || metadata.mode() & 0o7077 != 0
        || (directory && !metadata.is_dir())
        || (!directory && !metadata.is_file())
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    check_acl(file)
}

fn effective_uid() -> u32 {
    // SAFETY: this function takes no arguments and has no side effects.
    unsafe { libc::geteuid() }
}

#[cfg(target_os = "linux")]
fn check_acl(_: &File) -> io::Result<()> {
    // The Linux POSIX ACL mask is represented by the group permission bits.
    Ok(())
}

#[cfg(target_os = "macos")]
fn check_acl(file: &File) -> io::Result<()> {
    // Darwin ACL grants can apply independently of the Unix permission bits.
    use std::ffi::c_void;
    use std::ptr::null_mut;

    unsafe extern "C" {
        fn acl_get_fd_np(fd: libc::c_int, kind: libc::c_int) -> *mut c_void;
        fn acl_get_entry(
            acl: *mut c_void,
            which: libc::c_int,
            entry: *mut *mut c_void,
        ) -> libc::c_int;
        fn acl_get_tag_type(entry: *mut c_void, tag: *mut libc::c_int) -> libc::c_int;
        fn acl_free(acl: *mut c_void) -> libc::c_int;
    }

    // SAFETY: the ACL returned for a live descriptor is owned until acl_free.
    unsafe {
        let acl = acl_get_fd_np(file.as_raw_fd(), 0x100); // ACL_TYPE_EXTENDED
        if acl.is_null() {
            let error = io::Error::last_os_error();
            return match error.raw_os_error() {
                Some(libc::ENOENT | libc::ENOTSUP) => Ok(()),
                _ => Err(error),
            };
        }
        let result = (|| {
            let mut entry = null_mut();
            let mut which = 0; // ACL_FIRST_ENTRY
            loop {
                if acl_get_entry(acl, which, &mut entry) == -1 {
                    let error = io::Error::last_os_error();
                    return if error.raw_os_error() == Some(libc::EINVAL) {
                        Ok(())
                    } else {
                        Err(error)
                    };
                }
                let mut tag = 0;
                unix_result(acl_get_tag_type(entry, &mut tag))?;
                if tag != 2 {
                    // ACL_EXTENDED_DENY
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                which = -1; // ACL_NEXT_ENTRY
            }
        })();
        acl_free(acl);
        result
    }
}

fn identify_volume(file: &File, identity: &mut blake3::Hasher) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    if let Some(uuid) = volume_uuid(file)? {
        identity.update(&uuid);
        return Ok(());
    }

    let volume = fs_stats(file)?.f_fsid;
    // SAFETY: on Linux and macOS fsid_t is two initialized 32-bit integers.
    let volume: [i32; 2] = unsafe { std::mem::transmute(volume) };
    identity.update(&volume[0].to_le_bytes());
    identity.update(&volume[1].to_le_bytes());
    Ok(())
}

#[cfg(target_os = "macos")]
fn volume_uuid(file: &File) -> io::Result<Option<[u8; 16]>> {
    #[repr(C)]
    struct Attribute {
        length: u32,
        uuid: [u8; 16],
    }
    let mut requested = libc::attrlist {
        bitmapcount: libc::ATTR_BIT_MAP_COUNT,
        reserved: 0,
        commonattr: 0,
        volattr: libc::ATTR_VOL_INFO | libc::ATTR_VOL_UUID,
        dirattr: 0,
        fileattr: 0,
        forkattr: 0,
    };
    let mut attribute = Attribute {
        length: 0,
        uuid: [0; 16],
    };
    // SAFETY: the descriptor is live and the request and output buffer have Apple's ABI.
    let result = unsafe {
        libc::fgetattrlist(
            file.as_raw_fd(),
            std::ptr::from_mut(&mut requested).cast(),
            std::ptr::from_mut(&mut attribute).cast(),
            size_of::<Attribute>(),
            0,
        )
    };
    match unix_result(result) {
        Ok(())
            if attribute.length as usize == size_of::<Attribute>() && attribute.uuid != [0; 16] =>
        {
            Ok(Some(attribute.uuid))
        }
        Ok(()) => Ok(None),
        Err(error)
            if matches!(
                error.raw_os_error(),
                Some(libc::ENOTSUP | libc::EINVAL | libc::ENOSYS)
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn fs_stats(file: &File) -> io::Result<libc::statfs> {
    let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: the descriptor is live and fstatfs initializes stats on success.
    unsafe {
        unix_result(libc::fstatfs(file.as_raw_fd(), stats.as_mut_ptr()))?;
        Ok(stats.assume_init())
    }
}

pub(crate) fn check_local(file: &File) -> io::Result<()> {
    let stats = fs_stats(file)?;
    #[cfg(target_os = "macos")]
    let unsupported = stats.f_flags & libc::MNT_LOCAL as u32 == 0;
    #[cfg(target_os = "linux")]
    let unsupported = matches!(
        stats.f_type as u32,
        0x0000_6969 | 0x0000_517b | 0xff53_4d42 | 0xfe53_4d42 | 0x0102_1997 | 0x6573_5546
    ); // NFS, SMB, CIFS, SMB2, 9P, FUSE
    if unsupported {
        Err(io::ErrorKind::Unsupported.into())
    } else {
        Ok(())
    }
}

pub(crate) fn reject_symlink(error: io::Error) -> io::Error {
    if matches!(error.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)) {
        io::ErrorKind::PermissionDenied.into()
    } else {
        error
    }
}

pub(crate) fn mkdir_at(directory: &File, name: &CStr) -> io::Result<()> {
    // SAFETY: the descriptor and entry name remain valid for the call.
    retry_unix(|| unsafe { libc::mkdirat(directory.as_raw_fd(), name.as_ptr(), 0o700) })
}

pub(crate) fn open_at(
    directory: &File,
    name: &CStr,
    flags: libc::c_int,
    mode: libc::c_uint,
) -> io::Result<File> {
    // SAFETY: the descriptor and entry name remain valid for the call.
    let descriptor = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            mode,
        )
    };
    if descriptor < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a new descriptor and ownership passes to File.
    Ok(unsafe { File::from_raw_fd(descriptor) })
}

pub(crate) fn unix_result(result: libc::c_int) -> io::Result<()> {
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub(crate) fn retry_unix(mut call: impl FnMut() -> libc::c_int) -> io::Result<()> {
    loop {
        match unix_result(call()) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            result => return result,
        }
    }
}
