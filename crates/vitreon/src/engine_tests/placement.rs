//! VT-07 acceptance through the typed database and target API.

#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::{
    env, fs, io,
    io::{BufRead, BufReader, Write},
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

use db::{
    CreateError, Database, ForkError, OpenError, ParamLayout, Params, Pipeline, PipelineDescriptor,
    RequestStatus, RequestStatusError, Schema, StorageError, Table, Target, TargetError,
};
use futures::executor::block_on;
use tempfile::tempdir;

#[derive(Table)]
struct Item {
    #[vitreon(primary_key)]
    id: i64,
    name: String,
}

#[derive(Schema)]
#[allow(dead_code)]
struct Shop {
    items: Item,
}

#[derive(Params)]
struct Name {
    name: String,
}

async fn rows(
    database: &Database<Shop, impl db::AccessMode, impl db::StorageMode>,
) -> Vec<(i64, String)> {
    let read = database
        .prepare(&Pipeline::new(PipelineDescriptor {
            operation: Item::select((Item::id, Item::name)).order_by(Item::id.asc()),
            params: ParamLayout::<()>::new(),
        }))
        .await
        .unwrap();
    let mut transaction = database.begin().await.unwrap();
    let mut encoder = transaction.encoder();
    let ticket = encoder.read(read.bind(()).unwrap()).unwrap();
    transaction.submit(encoder.finish()).await.unwrap();
    let mut stream = transaction.readback(ticket).await.unwrap();
    let mut collected = Vec::new();
    while let Some(row) = stream.try_next().await.unwrap() {
        collected.push(row);
    }
    collected
}

async fn insert(
    database: &Database<Shop, db::ReadWrite, impl db::StorageMode>,
    name: &str,
    commit: bool,
) -> Option<(i64, Option<db::RequestId>)> {
    let params = Name::layout();
    let write = database
        .prepare(&Pipeline::new(PipelineDescriptor {
            operation: Item::insert().generated_identity(ItemIdentityValues {
                name: params.slots().name,
            }),
            params,
        }))
        .await
        .unwrap();
    let mut transaction = database.begin().await.unwrap();
    let request = transaction.request_id();
    let mut encoder = transaction.encoder();
    let ticket = encoder
        .write(write.bind(Name { name: name.into() }).unwrap())
        .unwrap();
    transaction.submit(encoder.finish()).await.unwrap();
    if commit {
        Some((
            transaction.commit().await.unwrap().output(ticket).unwrap(),
            request,
        ))
    } else {
        None
    }
}

#[test]
fn project_worktrees_use_the_nearest_marker_and_discover_deleted_checkouts() {
    let sandbox = tempdir().unwrap();
    let first = sandbox.path().join("first");
    let second = sandbox.path().join("second");
    let data = sandbox.path().join("data");
    let home = sandbox.path().join("home");
    fs::create_dir(&first).unwrap();
    git(&first, &["init", "--quiet"]);
    fs::write(first.join("vitreon.toml"), "project_id = \"inventory\"\n").unwrap();
    fs::write(first.join(".gitignore"), ".vitreon/\n").unwrap();
    git(&first, &["add", "vitreon.toml", ".gitignore"]);
    git(
        &first,
        &[
            "-c",
            "user.name=Vitreon Test",
            "-c",
            "user.email=vitreon@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--quiet",
            "-m",
            "add project marker",
        ],
    );
    git(
        &first,
        &[
            "worktree",
            "add",
            "--quiet",
            "--detach",
            second.to_str().unwrap(),
        ],
    );
    let output = child("managed_workflows_child", sandbox.path())
        .current_dir(&first)
        .env("HOME", &home)
        .env("XDG_DATA_HOME", &data)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn git(directory: &Path, arguments: &[&str]) {
    let output = Command::new("git")
        .current_dir(directory)
        .args(arguments)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{:?}: {}",
        arguments,
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
#[ignore = "child process invoked by the managed placement acceptance test"]
fn managed_workflows_child() {
    let sandbox = PathBuf::from(env::var_os("VITREON_PLACEMENT_TEST_ROOT").unwrap());
    let first = sandbox.join("first");
    let second = sandbox.join("second");
    #[cfg(target_os = "linux")]
    let data = sandbox.join("data");
    #[cfg(target_os = "macos")]
    let data = sandbox.join("home/Library/Application Support");
    block_on(async {
        let name = Target::DEFAULT_NAME;
        assert!(matches!(
            Target::project_from(&sandbox, name),
            Err(TargetError::ProjectNotFound)
        ));
        assert!(matches!(
            Target::global("../main"),
            Err(TargetError::InvalidName)
        ));
        let global = Target::global(name).unwrap();
        assert!(matches!(
            Database::<Shop>::open(&global).await,
            Err(OpenError::NotFound)
        ));
        let first_target = Target::project(name).unwrap();
        assert!(matches!(
            Database::<Shop>::open(&first_target).await,
            Err(OpenError::NotFound)
        ));
        assert!(!first.join(".vitreon").exists());
        assert!(!data.exists());
        let first_db = Database::create(&first_target).await.unwrap();
        insert(&first_db, "first checkout", true).await;
        drop(first_db);
        assert!(matches!(
            Database::<Shop>::create(&first_target).await,
            Err(CreateError::AlreadyExists)
        ));
        assert!(first.join(".vitreon/instance-id").is_file());
        let other_name = Target::project_from(&first, "archive").unwrap();
        drop(Database::<Shop>::create(&other_name).await.unwrap());

        let copied = sandbox.join("copied-checkout");
        fs::create_dir(&copied).unwrap();
        fs::create_dir(copied.join(".vitreon")).unwrap();
        fs::set_permissions(copied.join(".vitreon"), fs::Permissions::from_mode(0o700)).unwrap();
        fs::copy(first.join("vitreon.toml"), copied.join("vitreon.toml")).unwrap();
        fs::copy(
            first.join(".vitreon/instance-id"),
            copied.join(".vitreon/instance-id"),
        )
        .unwrap();
        let copy_target = Target::project_from(&copied, name).unwrap();
        assert!(matches!(
            Database::<Shop>::open(&copy_target).await,
            Err(OpenError::NotFound)
        ));
        let copy_db = Database::create(&copy_target).await.unwrap();
        assert!(rows(&copy_db).await.is_empty());
        insert(&copy_db, "copied checkout", true).await;
        drop(copy_db);

        let nested = first.join("nested");
        fs::create_dir(&nested).unwrap();
        assert_eq!(
            rows(
                &Database::open(&Target::project_from(&nested, name).unwrap())
                    .await
                    .unwrap()
            )
            .await,
            [(1, "first checkout".into())]
        );
        fs::write(nested.join("vitreon.toml"), "project_id = \"nested\"").unwrap();
        let nested_db = Database::create(&Target::project_from(&nested, name).unwrap())
            .await
            .unwrap();
        assert!(rows(&nested_db).await.is_empty());

        let second_target = Target::project_from(&second, name).unwrap();
        let second_db = Database::create(&second_target).await.unwrap();
        insert(&second_db, "second checkout", true).await;
        drop(second_db);
        let global_db = Database::create(&global).await.unwrap();
        insert(&global_db, "global", true).await;
        drop(global_db);
        assert_eq!(
            rows(
                &Database::open(&Target::global(name).unwrap())
                    .await
                    .unwrap()
            )
            .await,
            [(1, "global".into())]
        );

        let moved = sandbox.join("moved");
        git(
            &first,
            &[
                "worktree",
                "move",
                second.to_str().unwrap(),
                moved.to_str().unwrap(),
            ],
        );
        let moved_target = Target::project_from(&moved, name).unwrap();
        assert_eq!(
            rows(&Database::open(&moved_target).await.unwrap()).await,
            [(1, "second checkout".into())]
        );

        git(
            &first,
            &["worktree", "remove", "--force", moved.to_str().unwrap()],
        );
        let discovered = Target::discover_project("inventory").unwrap();
        assert_eq!(discovered.len(), 4);
        let mut named_rows = Vec::new();
        for entry in discovered.iter().filter(|entry| entry.name() == name) {
            named_rows.extend(rows(&Database::open(entry.target()).await.unwrap()).await);
        }
        named_rows.sort_unstable();
        assert_eq!(
            named_rows,
            [
                (1, "copied checkout".into()),
                (1, "first checkout".into()),
                (1, "second checkout".into())
            ]
        );
        assert!(data.join("vitreon/projects/inventory").is_dir());
        assert!(data.join("vitreon/global/main").is_dir());
    });
}

fn child(test: &str, sandbox: &Path) -> Command {
    let mut child = Command::new(env::current_exe().unwrap());
    child
        .args([
            "--ignored",
            "--exact",
            &format!("engine_tests::placement::{test}"),
            "--nocapture",
        ])
        .env("VITREON_PLACEMENT_TEST_ROOT", sandbox);
    child
}

#[test]
fn one_process_owns_the_database_until_the_last_handle_or_transaction_closes() {
    block_on(async {
        let sandbox = tempdir().unwrap();
        let target = Target::path(sandbox.path().join("database"));
        let base = Database::create(&target).await.unwrap();
        insert(&base, "owner", true).await;
        drop(base);

        let mut owner = child("ownership_child", sandbox.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = BufReader::new(owner.stdout.take().unwrap());
        let mut line = String::new();
        loop {
            assert_ne!(stdout.read_line(&mut line).unwrap(), 0, "{line}");
            if line.trim() == "lease-held" {
                break;
            }
            line.clear();
        }
        for error in [
            Database::<Shop>::open(&target).await.err(),
            Database::<Shop>::open_read_only(&target).await.err(),
        ] {
            let error = error.unwrap();
            assert!(matches!(error, OpenError::Storage(StorageError::InUse)));
            assert!(error.to_string().contains("Close its current owner"));
        }
        owner.stdin.take().unwrap().write_all(&[1]).unwrap();
        assert!(owner.wait().unwrap().success());

        let db = Database::<Shop>::open_read_only(&target).await.unwrap();
        let transaction = db.begin().await.unwrap();
        drop(db);
        assert!(matches!(
            Database::<Shop>::open(&target).await,
            Err(OpenError::Storage(StorageError::InUse))
        ));
        drop(transaction);
        assert_eq!(
            rows(&Database::open(&target).await.unwrap()).await,
            [(1, "owner".into())]
        );
    });
}

#[test]
#[ignore = "child process invoked by the exclusive ownership acceptance test"]
fn ownership_child() {
    let sandbox = PathBuf::from(env::var_os("VITREON_PLACEMENT_TEST_ROOT").unwrap());
    let target = Target::path(sandbox.join("database"));
    let database = block_on(Database::<Shop>::open_read_only(&target)).unwrap();
    println!("lease-held");
    io::stdout().flush().unwrap();
    io::Read::read_exact(&mut io::stdin(), &mut [0]).unwrap();
    drop(database);
}

#[test]
fn connecting_during_first_create_leaves_a_complete_database() {
    let sandbox = tempdir().unwrap();
    let target = Target::path(sandbox.path().join("database"));
    let start = Barrier::new(2);
    let (seen, contended) = std::sync::mpsc::channel();
    thread::scope(|scope| {
        let target = &target;
        let start = &start;
        let creator = scope.spawn(move || {
            start.wait();
            let database = block_on(Database::<Shop>::create(target)).unwrap();
            contended.recv_timeout(Duration::from_secs(5)).unwrap();
            drop(database);
        });
        start.wait();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match block_on(Database::<Shop>::open_read_only(target)) {
                Err(OpenError::Storage(StorageError::InUse)) => break,
                Err(OpenError::NotFound) if Instant::now() < deadline => thread::yield_now(),
                Err(error) => panic!("unexpected open result: {error:?}"),
                Ok(_) => panic!("opened the target while the creator owned it"),
            }
        }
        seen.send(()).unwrap();
        creator.join().unwrap();
    });
    assert!(block_on(Database::<Shop>::open_read_only(&target)).is_ok());
}

#[test]
fn explicit_paths_use_private_files_and_redact_diagnostics() {
    block_on(async {
        let sandbox = tempdir().unwrap();
        let directory = sandbox.path().join("fixture-db");
        let target = Target::path(&directory);
        assert!(matches!(
            Database::<Shop>::open(&target).await,
            Err(OpenError::NotFound)
        ));
        assert!(!directory.exists());
        drop(Database::<Shop>::create(&target).await.unwrap());
        for component in ["", "identities"] {
            let root = directory.join(component);
            assert_eq!(
                fs::metadata(&root).unwrap().permissions().mode() & 0o777,
                0o700
            );
            for file in fs::read_dir(&root)
                .unwrap()
                .map(Result::unwrap)
                .filter(|entry| entry.file_type().unwrap().is_file())
            {
                assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
            }
        }

        let snapshot = directory.join("snapshot-0");
        for (path, wide, original) in [(&directory, 0o755, 0o700), (&snapshot, 0o644, 0o600)] {
            fs::set_permissions(path, fs::Permissions::from_mode(wide)).unwrap();
            let error = Database::<Shop>::open(&target).await.err().unwrap();
            assert!(matches!(
                error,
                OpenError::Storage(StorageError::PermissionDenied { .. })
            ));
            assert!(!error.to_string().contains("fixture-db"));
            assert!(!format!("{error:?}").contains("fixture-db"));
            fs::set_permissions(path, fs::Permissions::from_mode(original)).unwrap();
        }

        let linked = sandbox.path().join("alias");
        symlink(sandbox.path(), &linked).unwrap();
        let missing = Target::path(linked.join("another-db"));
        assert!(matches!(
            Database::<Shop>::create(&missing).await,
            Err(CreateError::Storage(StorageError::PermissionDenied { .. }))
        ));
        assert!(!sandbox.path().join("another-db").exists());
        assert!(matches!(
            Database::<Shop>::open_read_only(&Target::path(linked.join("fixture-db"))).await,
            Err(OpenError::Storage(StorageError::PermissionDenied { .. }))
        ));
        let unchecked = Target::path(sandbox.path().join("relative/../fixture-db"));
        assert!(matches!(
            Database::<Shop>::open(&unchecked).await,
            Err(OpenError::Storage(StorageError::Io {
                kind: io::ErrorKind::InvalidInput,
                ..
            }))
        ));
        assert!(Database::<Shop>::open(&target).await.is_ok());
    });
}

#[test]
fn a_closed_seed_forks_into_independent_persistent_and_scoped_temporary_databases() {
    block_on(async {
        let sandbox = tempdir().unwrap();
        let seed_path = sandbox.path().join("seed");
        let seed = Target::path(&seed_path);
        let persistent = Target::path(sandbox.path().join("copy"));
        let temporary = Target::temporary();
        let seed_db = Database::create(&seed).await.unwrap();
        let (_, request) = insert(&seed_db, "seed", true).await.unwrap();
        let request = request.unwrap();
        insert(&seed_db, "abandoned", false).await;
        assert!(matches!(
            Database::<Shop>::fork(&seed, &persistent).await,
            Err(ForkError::Seed(OpenError::Storage(StorageError::InUse)))
        ));
        drop(seed_db);
        for entry in fs::read_dir(&seed_path).unwrap().map(Result::unwrap) {
            if entry.file_name().to_string_lossy().starts_with("snapshot-") {
                fs::set_permissions(entry.path(), fs::Permissions::from_mode(0o400)).unwrap();
            }
        }

        let persistent_db = Database::<Shop>::fork(&seed, &persistent).await.unwrap();
        let temporary_db = Database::<Shop>::fork(&seed, &temporary).await.unwrap();
        assert_eq!(rows(&persistent_db).await, [(1, "seed".into())]);
        assert_eq!(rows(&temporary_db).await, [(1, "seed".into())]);
        assert_eq!(
            persistent_db.request_status(request).await,
            Err(RequestStatusError::WrongDatabase)
        );
        assert_eq!(
            insert(&persistent_db, "persistent", true).await.unwrap().0,
            3
        );
        assert_eq!(insert(&temporary_db, "temporary", true).await.unwrap().0, 3);
        assert!(matches!(
            Database::<Shop>::fork(&seed, &persistent).await,
            Err(ForkError::Destination(CreateError::AlreadyExists))
        ));
        drop(persistent_db);

        let temporary_alias = temporary.clone();
        drop(temporary);
        drop(temporary_db);
        let temporary_db = Database::open(&temporary_alias).await.unwrap();
        drop(temporary_alias);
        assert_eq!(
            rows(&temporary_db).await,
            [(1, "seed".into()), (3, "temporary".into())]
        );
        assert!(matches!(
            Database::<Shop>::open(&Target::temporary()).await,
            Err(OpenError::NotFound)
        ));

        let persisted = Database::open(&persistent).await.unwrap();
        assert_eq!(
            rows(&persisted).await,
            [(1, "seed".into()), (3, "persistent".into())]
        );
        let original = Database::open_read_only(&seed).await.unwrap();
        assert_eq!(rows(&original).await, [(1, "seed".into())]);
        assert_eq!(
            original.request_status(request).await,
            Ok(RequestStatus::Committed)
        );
    });
}
