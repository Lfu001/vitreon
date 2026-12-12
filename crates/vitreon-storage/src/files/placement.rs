use std::{
    ffi::{CStr, CString, OsStr},
    fs::File,
    io::{self, Read},
    os::{
        fd::AsRawFd,
        unix::{ffi::OsStrExt, fs::MetadataExt},
    },
    path::Path,
};

use rustix::{
    fs::{AtFlags, FileType, statat},
    io::Errno,
};

use super::{Entry, MANIFEST_SIZE, Manifest, ManifestError, STORE_OWNER, check_private, open_at};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct DirectoryIdentity {
    device: u64,
    inode: u64,
}

impl DirectoryIdentity {
    pub(crate) fn read(directory: &File) -> io::Result<Self> {
        let metadata = directory.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
}

pub(crate) fn ensure_outside_stores(
    directory: &File,
    mut path: &Path,
    source: &[DirectoryIdentity],
) -> io::Result<()> {
    let mut directory = directory.try_clone()?;
    let mut identity = DirectoryIdentity::read(&directory)?;
    loop {
        if source.contains(&identity) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        // Walk the anchored destination ancestry. The companion claim is
        // checked before store metadata, which remains after publication.
        let parent = open_at(&directory, c"..", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        if is_claimed_stage(&parent, path.file_name())? || has_store_metadata(&directory)? {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let parent_identity = DirectoryIdentity::read(&parent)?;
        if parent_identity == identity {
            return Ok(());
        }
        directory = parent;
        identity = parent_identity;
        path = path.parent().unwrap_or(path);
    }
}

// Claim a staging directory name before the directory can be opened by
// another operation. The marker stays next to the stage through publication.
pub(crate) struct StageClaim {
    parent: File,
    name: CString,
}

impl StageClaim {
    pub(crate) fn acquire(parent: &File, stage: &CStr) -> io::Result<Self> {
        let parent = parent.try_clone()?;
        let name = claim_name(stage.to_bytes());
        let file = open_at(
            &parent,
            &name,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
            0o600,
        )?;
        let claim = Self { parent, name };
        check_private(&file, false)?;
        Ok(claim)
    }
}

impl Drop for StageClaim {
    fn drop(&mut self) {
        // SAFETY: the descriptor and staging claim name remain live.
        let _ = unsafe { libc::unlinkat(self.parent.as_raw_fd(), self.name.as_ptr(), 0) };
    }
}

fn claim_name(stage: &[u8]) -> CString {
    CString::new([stage, b".claim"].concat()).expect("a directory name has no nul")
}

fn is_claimed_stage(parent: &File, name: Option<&OsStr>) -> io::Result<bool> {
    let Some(name) = name else {
        return Ok(false);
    };
    let name = name.as_bytes();
    let stage = [b".vitreon-copy-".as_slice(), b".vitreon-create-".as_slice()]
        .into_iter()
        .any(|prefix| {
            name.split_at_checked(prefix.len())
                .is_some_and(|(head, nonce)| {
                    head.eq_ignore_ascii_case(prefix)
                        && nonce.len() == 32
                        && nonce.iter().all(u8::is_ascii_hexdigit)
                })
        });
    if !stage {
        return Ok(false);
    }
    // Use the caller's spelling so lookup follows the filesystem's own case rules.
    let Some(file) = open_regular(parent, &claim_name(name), 0)? else {
        return Ok(false);
    };
    match check_private(&file, false) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => Ok(false),
        Err(error) => Err(error),
    }
}

fn has_store_metadata(directory: &File) -> io::Result<bool> {
    use crate::format::STORE_MAGIC_PREFIX;

    match check_private(directory, true) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => return Ok(false),
        Err(error) => return Err(error),
    }
    for entry in [Entry::Owner, Entry::Current, Entry::Sealed] {
        let length = match entry {
            Entry::Owner => STORE_OWNER.len(),
            _ => MANIFEST_SIZE,
        };
        let Some(mut file) = open_regular(directory, entry.name(), length)? else {
            continue;
        };
        match check_private(&file, false) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::PermissionDenied => continue,
            Err(error) => return Err(error),
        }
        let mut bytes = [0; MANIFEST_SIZE];
        match file.read_exact(&mut bytes[..length]) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => continue,
            Err(error) => return Err(error),
        }
        let identified = match entry {
            Entry::Owner => &bytes[..length] == STORE_OWNER,
            _ => {
                bytes.starts_with(STORE_MAGIC_PREFIX)
                    && matches!(
                        Manifest::decode(&bytes),
                        Ok(_) | Err(ManifestError::Unsupported)
                    )
            }
        };
        if identified {
            return Ok(true);
        }
    }
    Ok(false)
}

fn open_regular(directory: &File, name: &CStr, length: usize) -> io::Result<Option<File>> {
    let metadata = match statat(directory, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(metadata) => metadata,
        Err(Errno::NOENT | Errno::ACCESS) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if FileType::from_raw_mode(metadata.st_mode) != FileType::RegularFile
        || metadata.st_nlink != 1
        || metadata.st_size != length as i64
    {
        return Ok(None);
    }
    let file = match open_at(directory, name, libc::O_RDONLY | libc::O_NONBLOCK, 0) {
        Ok(file) => file,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
            ) || matches!(error.raw_os_error(), Some(libc::ELOOP | libc::EOPNOTSUPP)) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let metadata = file.metadata()?;
    if metadata.is_file() && metadata.nlink() == 1 && metadata.len() == length as u64 {
        Ok(Some(file))
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local::Directory;

    #[test]
    fn unpublished_directory_claim_protects_the_stage_until_publication() {
        let parent = tempfile::tempdir().unwrap();
        let name = c".vitreon-copy-0123456789abcdef0123456789abcdef";
        let staged = parent.path().join(name.to_str().unwrap());
        let directory = Directory::open(parent.path()).unwrap().into_file();
        let claim = StageClaim::acquire(&directory, name).unwrap();
        crate::local::mkdir_at(&directory, name).unwrap();

        let staged = Directory::open(&staged).unwrap();
        assert_eq!(
            staged.require_outside_stores().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let alternate = parent
            .path()
            .join(name.to_str().unwrap().to_ascii_uppercase());
        match Directory::open(&alternate) {
            Ok(alias) => {
                assert_eq!(
                    alias.require_outside_stores().unwrap_err().kind(),
                    io::ErrorKind::PermissionDenied
                );
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // On a case-sensitive volume this is a distinct ordinary directory.
                std::fs::create_dir(&alternate).unwrap();
                Directory::open(&alternate)
                    .unwrap()
                    .require_outside_stores()
                    .unwrap();
            }
            Err(error) => panic!("open alternate directory spelling: {error}"),
        }
        drop(claim);
        staged.require_outside_stores().unwrap();
    }
}
