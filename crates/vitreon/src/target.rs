use std::{
    marker::PhantomData,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use crate::{PersistentStorage, StorageError, TargetError, TemporaryStorage, database::Store};

/// The location and lifetime of an embedded database.
///
/// Selecting a target does not create a database. Pass it to
/// [crate::Database::create] or [crate::Database::open]. Managed database
/// names and project IDs accept 1 to 64 lowercase ASCII letters, digits,
/// hyphens or underscores, starting with a letter or digit.
#[derive(Clone)]
pub struct Target<P = PersistentStorage>(pub(crate) Location, PhantomData<P>);

#[derive(Clone)]
pub(crate) enum Location {
    Temporary(Arc<Mutex<Option<Arc<Store>>>>),
    Path(PathBuf),
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    Managed(managed::Target),
}

impl Target<TemporaryStorage> {
    /// Create a fresh, independent target for a temporary database.
    ///
    /// The target and its clones refer to the same database once created. The
    /// data lives in this process while a target or database handle owns it.
    pub fn temporary() -> Self {
        Self(Location::Temporary(Arc::new(Mutex::new(None))), PhantomData)
    }
}

impl Target {
    /// The default name in a project or user namespace.
    pub const DEFAULT_NAME: &str = "main";

    /// Use a persistent database directory at an explicit path.
    ///
    /// Creation requires an existing, durable parent directory and refuses an
    /// existing target. Use a supported local filesystem with atomic replacement
    /// and effective persistence barriers. Persistent storage is implemented on
    /// macOS and Linux. Use a path without symbolic links or parent components.
    ///
    /// The device must honor cache flushes. Successfully opening a path
    /// does not verify that the filesystem and device provide these guarantees.
    /// Use a trusted parent and keep database directories and files private
    /// to the owning user (created with modes `0700` and `0600` respectively).
    /// Broader group or other access can cause [StorageError::PermissionDenied].
    /// Standard [StorageError] formatting omits paths and OS error details.
    pub fn path(path: impl Into<PathBuf>) -> Self {
        Self(Location::Path(path.into()), PhantomData)
    }

    /// Select a named database in the nearest project above the working directory.
    pub fn project(name: &str) -> Result<Self, TargetError> {
        let current = std::env::current_dir()
            .map_err(|error| TargetError::filesystem("read working directory", error))?;
        Self::project_from(current, name)
    }

    /// Select a named database using the nearest ancestor with a `vitreon.toml`.
    ///
    /// The file contains a top-level string `project_id` shared by the project's
    /// checkouts. Creation records a random checkout ID in
    /// `.vitreon/instance-id`. Keep that directory local to its checkout and
    /// exclude it from version control. An ordinary rename on the same filesystem
    /// retains the connection. A copied checkout has a new identity even if it
    /// includes the locator. Use [Self::discover_project] to reconnect explicitly
    /// to existing data after a move to a different filesystem. Opening a missing
    /// checkout database leaves the filesystem unchanged.
    pub fn project_from(directory: impl AsRef<Path>, name: &str) -> Result<Self, TargetError> {
        validate_name(name)?;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        return managed::Target::project(directory.as_ref(), name)
            .map(|target| Self(Location::Managed(target), PhantomData));
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = directory;
            Err(StorageError::UnsupportedPlatform.into())
        }
    }

    /// Select a named database shared by the current OS user across projects.
    ///
    /// Managed data is stored under `$XDG_DATA_HOME/vitreon` on Linux, with
    /// `~/.local/share/vitreon` as the default, and under
    /// `~/Library/Application Support/vitreon` on macOS.
    pub fn global(name: &str) -> Result<Self, TargetError> {
        validate_name(name)?;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        return managed::Target::global(name)
            .map(|target| Self(Location::Managed(target), PhantomData));
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        Err(StorageError::UnsupportedPlatform.into())
    }

    /// Find named databases for a project, including databases from removed checkouts.
    ///
    /// The list describes stored locations. Use the returned target with
    /// [`crate::Database::open`] to check and reconnect to a database explicitly.
    pub fn discover_project(project_id: &str) -> Result<Vec<ProjectDatabase>, TargetError> {
        validate_name(project_id)?;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        return managed::discover(project_id);
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        Err(StorageError::UnsupportedPlatform.into())
    }
}

/// A discovered database in the managed project namespace.
pub struct ProjectDatabase {
    instance: String,
    name: String,
    target: Target,
}

impl ProjectDatabase {
    /// The independent checkout instance that owns this database name.
    pub fn instance_id(&self) -> &str {
        &self.instance
    }

    /// The logical database name within the instance.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Select the database independently of its checkout.
    pub fn target(&self) -> &Target {
        &self.target
    }
}

impl Location {
    pub(crate) fn persistent_path(&self, create: bool) -> Result<PathBuf, TargetError> {
        match self {
            Self::Temporary(_) => unreachable!("temporary databases use their in-process store"),
            Self::Path(path) => Ok(path.clone()),
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            Self::Managed(target) => target.resolve(create),
        }
    }

    pub(crate) fn restore_path(&self) -> Result<PathBuf, TargetError> {
        match self {
            Self::Temporary(_) => unreachable!("restore requires a persistent target"),
            Self::Path(path) => Ok(path.clone()),
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            Self::Managed(target) => target.resolve_restore(),
        }
    }
}

fn validate_name(name: &str) -> Result<(), TargetError> {
    let valid = (1..=64).contains(&name.len())
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        });
    if valid {
        Ok(())
    } else {
        Err(TargetError::InvalidName)
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod managed {
    use std::{env, ffi::OsStr, io};

    use serde::Deserialize;
    use vitreon_storage::local::Directory;

    use super::*;

    const MARKER: &str = "vitreon.toml";
    const LOCATOR: &str = "instance-id";

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Resolve {
        Open,
        Create,
        Restore,
    }

    impl Resolve {
        fn create(self) -> bool {
            self != Self::Open
        }
    }

    fn check_outside_stores(path: &Path) -> Result<(), TargetError> {
        Directory::check_outside_stores(path)
            .map_err(|error| placement_io("validate restore placement", error))
    }

    #[derive(Clone)]
    pub(crate) struct Target {
        data: PathBuf,
        name: String,
        project: Option<Project>,
    }

    #[derive(Clone)]
    struct Project {
        directory: PathBuf,
        id: String,
    }

    #[derive(Deserialize)]
    struct Marker {
        project_id: String,
    }

    impl Target {
        pub(super) fn global(name: &str) -> Result<Self, TargetError> {
            Ok(Self {
                data: data_directory()?,
                name: name.into(),
                project: None,
            })
        }

        pub(super) fn project(directory: &Path, name: &str) -> Result<Self, TargetError> {
            let directory = Directory::open(directory).map_err(|error| {
                TargetError::filesystem("resolve project starting directory", error)
            })?;
            for ancestor in directory.path().ancestors() {
                let directory = Directory::open(ancestor)
                    .map_err(|error| TargetError::filesystem("open project ancestor", error))?;
                match read_project(&directory)? {
                    Some(id) => {
                        return Ok(Self {
                            data: data_directory()?,
                            name: name.into(),
                            project: Some(Project {
                                directory: directory.path().into(),
                                id,
                            }),
                        });
                    }
                    None => continue,
                }
            }
            Err(TargetError::ProjectNotFound)
        }

        pub(super) fn resolve(&self, create: bool) -> Result<PathBuf, TargetError> {
            self.resolve_path(if create {
                Resolve::Create
            } else {
                Resolve::Open
            })
        }

        pub(super) fn resolve_restore(&self) -> Result<PathBuf, TargetError> {
            let root = self.data.join("vitreon");
            if let Some(project) = &self.project {
                check_outside_stores(&project.directory.join(".vitreon"))?;
                let instances = root.join("projects").join(&project.id).join("instances");
                let data = match project.resolve(Resolve::Open) {
                    Ok(instance) => instances.join(instance).join("databases"),
                    Err(TargetError::DatabaseNotFound) => instances,
                    Err(error) => return Err(error),
                };
                check_outside_stores(&data)?;
            } else {
                check_outside_stores(&root.join("global"))?;
            }
            self.resolve_path(Resolve::Restore)
        }

        fn resolve_path(&self, mode: Resolve) -> Result<PathBuf, TargetError> {
            let instance = self
                .project
                .as_ref()
                .map(|project| project.resolve(mode))
                .transpose()?;
            let mut directory = root(&self.data, mode)?;
            if let (Some(project), Some(instance)) = (&self.project, instance) {
                for name in ["projects", &project.id, "instances", &instance, "databases"] {
                    directory = descend(&directory, name, mode)?;
                }
            } else {
                directory = descend(&directory, "global", mode)?;
            }
            Ok(directory.path().join(&self.name))
        }
    }

    impl Project {
        fn resolve(&self, mode: Resolve) -> Result<String, TargetError> {
            let project = Directory::open(&self.directory)
                .map_err(|error| placement_io("open project directory", error))?;
            if read_project(&project)?.as_deref() != Some(self.id.as_str()) {
                return Err(TargetError::InvalidProject);
            }
            let local = descend(&project, ".vitreon", mode)?;
            let read = || local.read(OsStr::new(LOCATOR), true, 32);
            let bytes = match read() {
                Err(error) if mode.create() && error.kind() == io::ErrorKind::NotFound => {
                    let mut random = [0; 16];
                    getrandom::fill(&mut random)
                        .map_err(|error| StorageError::Identity(error.to_string()))?;
                    let id = format!("{:032x}", u128::from_be_bytes(random));
                    let stage = format!(".instance-{id}");
                    check_directory(&local, mode)?;
                    match local.publish(OsStr::new(LOCATOR), OsStr::new(&stage), id.as_bytes()) {
                        Ok(()) => Ok(id.into_bytes()),
                        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => read(),
                        Err(error) => return Err(placement_io("publish project locator", error)),
                    }
                }
                result => result,
            }
            .map_err(|error| placement_io("read project locator", error))?;
            let id = std::str::from_utf8(&bytes).map_err(|_| TargetError::InvalidLocator)?;
            if !valid_instance(id) {
                return Err(TargetError::InvalidLocator);
            }
            if mode.create() {
                check_directory(&local, mode)?;
                local
                    .sync_entry(OsStr::new(LOCATOR))
                    .map_err(|error| placement_io("sync project locator", error))?;
            }
            let identity = project
                .identity()
                .map_err(|error| placement_io("identify project directory", error))?;
            let id = blake3::Hasher::new()
                .update(id.as_bytes())
                .update(identity.as_bytes())
                .finalize();
            Ok(id.to_hex()[..32].to_owned())
        }
    }

    fn read_project(directory: &Directory) -> Result<Option<String>, TargetError> {
        let bytes = match directory.read(OsStr::new(MARKER), false, 64 * 1024) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(placement_io("read project marker", error)),
        };
        let contents = std::str::from_utf8(&bytes).map_err(|_| TargetError::InvalidProject)?;
        let marker: Marker = toml::from_str(contents).map_err(|_| TargetError::InvalidProject)?;
        validate_name(&marker.project_id).map_err(|_| TargetError::InvalidProject)?;
        Ok(Some(marker.project_id))
    }

    fn valid_instance(id: &str) -> bool {
        id.len() == 32
            && id
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    }

    fn data_directory() -> Result<PathBuf, TargetError> {
        #[cfg(target_os = "linux")]
        if let Some(data) = env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
        {
            return Ok(data);
        }
        let home = env::var_os("HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .ok_or(TargetError::DataDirectoryUnavailable)?;
        #[cfg(target_os = "linux")]
        return Ok(home.join(".local/share"));
        #[cfg(target_os = "macos")]
        return Ok(home.join("Library/Application Support"));
    }

    fn root(data: &Path, mode: Resolve) -> Result<Directory, TargetError> {
        let directory = match mode {
            Resolve::Open => Directory::open(data),
            Resolve::Create => Directory::ensure(data),
            Resolve::Restore => Directory::ensure_outside_stores(data),
        }
        .map_err(|error| placement_io("resolve user data directory", error))?;
        descend(&directory, "vitreon", mode)
    }

    fn descend(directory: &Directory, name: &str, mode: Resolve) -> Result<Directory, TargetError> {
        check_directory(directory, mode)?;
        let name = OsStr::new(name);
        let child = if mode.create() {
            directory.child_or_create(name, true)
        } else {
            directory.child(name, true)
        }
        .map_err(|error| placement_io("resolve private managed directory", error))?;
        check_directory(&child, mode)?;
        Ok(child)
    }

    fn check_directory(directory: &Directory, mode: Resolve) -> Result<(), TargetError> {
        if mode == Resolve::Restore {
            directory
                .require_outside_stores()
                .map_err(|error| placement_io("validate restore placement", error))?;
        }
        Ok(())
    }

    fn placement_io(operation: &'static str, error: io::Error) -> TargetError {
        if error.kind() == io::ErrorKind::NotFound {
            TargetError::DatabaseNotFound
        } else {
            TargetError::filesystem(operation, error)
        }
    }

    pub(super) fn discover(id: &str) -> Result<Vec<ProjectDatabase>, TargetError> {
        let instances = (|| {
            let root = root(&data_directory()?, Resolve::Open)?;
            let projects = descend(&root, "projects", Resolve::Open)?;
            let project = descend(&projects, id, Resolve::Open)?;
            descend(&project, "instances", Resolve::Open)
        })();
        let instances = match instances {
            Err(TargetError::DatabaseNotFound) => return Ok(Vec::new()),
            result => result?,
        };
        let mut found = Vec::new();
        for instance in names(&instances, valid_instance)? {
            let directory = descend(&instances, &instance, Resolve::Open)?;
            let databases = match descend(&directory, "databases", Resolve::Open) {
                Err(TargetError::DatabaseNotFound) => continue,
                result => result?,
            };
            for name in names(&databases, |name| validate_name(name).is_ok())? {
                let path = descend(&databases, &name, Resolve::Open)?.path().to_owned();
                found.push(ProjectDatabase {
                    instance: instance.clone(),
                    name,
                    target: super::Target::path(path),
                });
            }
        }
        found.sort_unstable_by(|a, b| {
            a.instance
                .cmp(&b.instance)
                .then_with(|| a.name.cmp(&b.name))
        });
        Ok(found)
    }

    fn names(
        directory: &Directory,
        valid: impl Fn(&str) -> bool,
    ) -> Result<Vec<String>, TargetError> {
        let io = |error| placement_io("list managed databases", error);
        Ok(directory
            .names()
            .map_err(io)?
            .into_iter()
            .filter_map(|name| name.into_string().ok())
            .filter(|name| valid(name))
            .collect())
    }
}
