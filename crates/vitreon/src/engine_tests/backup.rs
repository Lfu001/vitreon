//! Storage compatibility and backup acceptance through the public API.

#![cfg(any(target_os = "linux", target_os = "macos"))]
#![allow(dead_code)]

use std::{
    collections::BTreeMap,
    env, fs,
    num::NonZeroU64,
    os::unix::{
        fs::{PermissionsExt, symlink},
        net::UnixListener,
    },
    path::{Path, PathBuf},
    process::Command,
    sync::OnceLock,
    task::Poll,
};

use db::{
    Admin, BackupError, BackupOptions, Database, Migration, MigrationError, MigrationPlan,
    MigrationStatus, OpenError, ParamLayout, Params, Pipeline, PipelineDescriptor, RequestId,
    RequestStatus, RequestStatusError, Schema, SchemaHistory, StorageError, StorageFormat, Table,
    Target, Uuid,
};
use futures::executor::block_on;
use tempfile::tempdir;

const LINEAGE: Uuid = Uuid::from_bytes([
    0x88, 0x88, 0x88, 0x88, 0x88, 0x88, 0x48, 0x88, 0x88, 0x88, 0x88, 0x88, 0x88, 0x88, 0x88, 0x88,
]);

#[derive(Table, Params)]
struct ItemV1 {
    #[vitreon(primary_key)]
    id: i64,
    amount: i64,
}

#[derive(Schema)]
#[vitreon(history = initial)]
struct InventoryV1 {
    items: ItemV1,
}

fn initial() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| SchemaHistory::initial::<InventoryV1>(LINEAGE, 1).unwrap())
}

#[derive(Schema)]
#[vitreon(history = foreign)]
struct ForeignInventory {
    items: ItemV1,
}

fn foreign() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    let mut lineage = LINEAGE.to_bytes();
    lineage[0] ^= 1;
    HISTORY.get_or_init(|| {
        SchemaHistory::initial::<ForeignInventory>(Uuid::from_bytes(lineage), 1).unwrap()
    })
}

#[derive(Table)]
struct ItemV2 {
    #[vitreon(primary_key)]
    id: i64,
    stock: i64,
}

#[derive(Schema)]
#[vitreon(history = successor)]
struct InventoryV2 {
    items: ItemV2,
}

fn successor() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| {
        Migration::after(initial().clone(), 2)
            .rename_column(ItemV1::amount, "stock")
            .finish::<InventoryV2>()
            .unwrap()
    })
}

async fn insert(database: &Database<InventoryV1>, id: i64, amount: i64) -> db::RequestId {
    let params = ItemV1::layout();
    let operation = ItemV1::insert().values(params.slots());
    let prepared = database
        .prepare(&Pipeline::new(PipelineDescriptor { operation, params }))
        .await
        .unwrap();
    let mut transaction = database.begin().await.unwrap();
    let request = transaction.request_id().unwrap();
    let mut commands = transaction.encoder();
    commands
        .write(prepared.bind(ItemV1 { id, amount }).unwrap())
        .unwrap();
    transaction.submit(commands.finish()).await.unwrap();
    transaction.commit().await.unwrap();
    request
}

async fn amounts(database: &Database<InventoryV1, impl db::AccessMode>) -> Vec<i64> {
    let prepared = database
        .prepare(&Pipeline::new(PipelineDescriptor {
            operation: ItemV1::select(ItemV1::amount).order_by(ItemV1::id.asc()),
            params: ParamLayout::<()>::new(),
        }))
        .await
        .unwrap();
    let mut transaction = database.begin().await.unwrap();
    let mut commands = transaction.encoder();
    let ticket = commands.read(prepared.bind(()).unwrap()).unwrap();
    transaction.submit(commands.finish()).await.unwrap();
    let mut rows = transaction.readback(ticket).await.unwrap();
    let mut results = Vec::new();
    while let Some(value) = rows.try_next().await.unwrap() {
        results.push(value);
    }
    drop(rows);
    transaction.commit().await.unwrap();
    results
}

fn private_file(path: &Path, contents: &[u8]) {
    fs::write(path, contents).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn private_directory(path: &Path) {
    fs::create_dir(path).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

fn fixture(path: &Path, alternate: Option<&[u8]>) -> RequestId {
    let current = include_bytes!("fixtures/catalog-v1/CURRENT");
    let active = include_bytes!("fixtures/catalog-v1/snapshot-1");
    let active = alternate.unwrap_or(active);
    let current = alternate.map_or(current.as_slice(), |image| {
        &image[image.len() - current.len()..]
    });
    private_directory(path);
    private_file(&path.join("CURRENT"), current);
    private_file(&path.join("SEALED"), current);
    private_file(
        &path.join("snapshot-0"),
        include_bytes!("fixtures/catalog-v1/snapshot-0"),
    );
    private_file(&path.join("snapshot-1"), active);
    let identities = path.join("identities");
    private_directory(&identities);
    private_file(
        &identities.join("CURRENT"),
        include_bytes!("fixtures/catalog-v1/identities/CURRENT"),
    );
    private_file(
        &identities.join("SEALED"),
        include_bytes!("fixtures/catalog-v1/identities/SEALED"),
    );
    private_file(
        &identities.join("snapshot-0"),
        include_bytes!("fixtures/catalog-v1/identities/snapshot-0"),
    );
    RequestId::from_bytes(*include_bytes!("fixtures/catalog-v1/REQUEST_ID"))
}

fn files(path: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut output = BTreeMap::new();
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if entry.file_type().unwrap().is_dir() {
            output.extend(
                files(&entry.path())
                    .into_iter()
                    .map(|(file, bytes)| (format!("{name}/{file}"), bytes)),
            );
        } else {
            output.insert(name, fs::read(entry.path()).unwrap());
        }
    }
    output
}

#[test]
fn older_catalog_remains_writable_until_explicit_upgrade() {
    block_on(async {
        let directory = tempdir().unwrap();
        let path = directory.path().join("legacy");
        let request = fixture(&path, None);
        let target = Target::path(&path);
        let original = files(&path);
        assert_eq!(
            Database::<ForeignInventory>::open(&target).await.err(),
            Some(OpenError::Storage(StorageError::LineageMismatch))
        );

        let database = Database::<InventoryV1>::open(&target).await.unwrap();
        assert_eq!(database.storage_format(), Some(StorageFormat::V1));
        assert_eq!(database.schema_point(), Some(initial().point()));
        assert_eq!(amounts(&database).await, [17]);
        assert_eq!(files(&path), original);
        assert!(matches!(
            Admin::upgrade_storage_format(&target).await,
            Err(db::FormatUpgradeError::Open(OpenError::Storage(
                StorageError::InUse
            )))
        ));
        let second = insert(&database, 2, 25).await;
        drop(database);

        let database = Database::<InventoryV1>::open(&target).await.unwrap();
        assert_eq!(database.storage_format(), Some(StorageFormat::V1));
        assert_eq!(amounts(&database).await, [17, 25]);
        drop(database);

        assert_eq!(
            Admin::upgrade_storage_format(&target).await.unwrap(),
            StorageFormat::V2
        );
        let database = Database::<InventoryV1>::open(&target).await.unwrap();
        assert_eq!(database.storage_format(), Some(StorageFormat::V2));
        assert_eq!(database.schema_point(), Some(initial().point()));
        assert_eq!(amounts(&database).await, [17, 25]);
        for receipt in [request, second] {
            assert_eq!(
                database.request_status(receipt).await.unwrap(),
                RequestStatus::Committed
            );
        }
        insert(&database, 3, 32).await;
        drop(database);
        let upgraded = files(&path);
        assert_eq!(
            Admin::upgrade_storage_format(&target).await.unwrap(),
            StorageFormat::V2
        );
        assert_eq!(files(&path), upgraded);
    });
}

#[test]
fn schema_migration_preserves_the_legacy_storage_format() {
    block_on(async {
        let directory = tempdir().unwrap();
        let path = directory.path().join("legacy");
        fixture(&path, None);
        let database = Database::<InventoryV2>::migrate_from::<InventoryV1>(&Target::path(&path))
            .await
            .unwrap();
        assert_eq!(database.storage_format(), Some(StorageFormat::V1));
        assert_eq!(database.schema_point(), Some(successor().point()));
    });
}

#[test]
fn unknown_features_and_future_formats_refuse_incompatible_access_without_changes() {
    block_on(async {
        let directory = tempdir().unwrap();
        let path = directory.path().join("newer");
        let target = Target::path(&path);
        let unknown = 1 << 42;
        for (fixture_bytes, error) in [
            (
                include_bytes!("fixtures/catalog-v2-required").as_slice(),
                StorageError::UnsupportedFeature {
                    required: true,
                    bits: unknown,
                },
            ),
            (
                include_bytes!("fixtures/catalog-v2-optional").as_slice(),
                StorageError::UnsupportedFeature {
                    required: false,
                    bits: unknown,
                },
            ),
            (
                include_bytes!("fixtures/catalog-future").as_slice(),
                StorageError::UnsupportedCatalogFormat { generation: 9000 },
            ),
        ] {
            fixture(&path, Some(fixture_bytes));
            if matches!(
                error,
                StorageError::UnsupportedFeature { required: true, .. }
            ) {
                private_file(
                    &path.join("INTENT"),
                    &fs::read(path.join("CURRENT")).unwrap(),
                );
            }
            let original = files(&path);
            assert_eq!(
                Database::<InventoryV1>::open(&target).await.err(),
                Some(OpenError::Storage(error.clone()))
            );
            if matches!(
                error,
                StorageError::UnsupportedFeature {
                    required: false,
                    ..
                }
            ) {
                let database = Database::<InventoryV1>::open_read_only(&target)
                    .await
                    .unwrap();
                assert_eq!(database.storage_format(), Some(StorageFormat::V2));
                assert_eq!(amounts(&database).await, [17]);
            } else {
                assert_eq!(
                    Database::<InventoryV1>::open_read_only(&target).await.err(),
                    Some(OpenError::Storage(error))
                );
            }
            assert_eq!(files(&path), original);
            fs::remove_dir_all(&path).unwrap();
        }
    });
}

const MAX_BACKUP_BYTES: u64 = 1024 * 1024;

async fn generate(
    database: &Database<InventoryV1>,
    amount: i64,
    commit: bool,
) -> Option<(i64, RequestId)> {
    let params = ParamLayout::<i64>::new();
    let prepared = database
        .prepare(&Pipeline::new(PipelineDescriptor {
            operation: ItemV1::insert().generated_identity(ItemV1IdentityValues {
                amount: params.slots(),
            }),
            params,
        }))
        .await
        .unwrap();
    let mut transaction = database.begin().await.unwrap();
    let request = transaction.request_id().unwrap();
    let mut commands = transaction.encoder();
    let identity = commands.write(prepared.bind(amount).unwrap()).unwrap();
    transaction.submit(commands.finish()).await.unwrap();
    if commit {
        let result = transaction.commit().await.unwrap();
        Some((result.output(identity).unwrap(), request))
    } else {
        None
    }
}

#[test]
fn online_backup_pins_data_receipts_and_reservations_while_writes_continue() {
    block_on(async {
        let directory = tempdir().unwrap();
        let source = Target::path(directory.path().join("source"));
        let archive = directory.path().join("online.backup");
        let database = Database::<InventoryV1>::create(&source).await.unwrap();
        let (id, first) = generate(&database, 17, true).await.unwrap();
        assert_eq!(id, 1);
        generate(&database, 21, false).await;

        let options = BackupOptions::new(MAX_BACKUP_BYTES)
            .with_bytes_per_second(NonZeroU64::new(1024).unwrap());
        let mut backup = std::pin::pin!(database.backup(&archive, options));
        let first_poll = std::future::poll_fn(|context| {
            Poll::Ready(std::future::Future::poll(backup.as_mut(), context))
        })
        .await;
        assert!(first_poll.is_pending());
        assert!(matches!(
            database
                .backup(directory.path().join("other.backup"), options)
                .await,
            Err(BackupError::AlreadyRunning)
        ));

        let (id, later) = generate(&database, 25, true).await.unwrap();
        assert_eq!(id, 3);
        assert_eq!(generate(&database, 32, true).await.unwrap().0, 4);
        assert_eq!(generate(&database, 44, true).await.unwrap().0, 5);
        assert!(
            !archive.exists(),
            "writes should complete while the archive is being copied"
        );
        let info = backup.await.unwrap();
        assert_eq!(info.generation(), 1);
        assert_eq!(info.schema_point(), Some(initial().point()));
        assert_eq!(info.storage_format(), StorageFormat::V2);
        assert_eq!(info.source_id(), first.to_bytes()[..16]);
        assert_eq!(
            fs::metadata(&archive).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let restore_path = directory.path().join("restored");
        let restore = Target::path(&restore_path);
        let options = BackupOptions::new(MAX_BACKUP_BYTES);
        assert_eq!(
            Admin::restore(&archive, &restore, options).await.unwrap(),
            info
        );
        assert_eq!(
            fs::metadata(&restore_path).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(restore_path.join("identities"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        for file in files(&restore_path).keys() {
            assert_eq!(
                fs::metadata(restore_path.join(file))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }

        let restored = Database::<InventoryV1>::open(&restore).await.unwrap();
        assert_eq!(amounts(&restored).await, [17]);
        for source_request in [first, later] {
            assert!(matches!(
                restored.request_status(source_request).await,
                Err(RequestStatusError::WrongDatabase)
            ));
        }
        let (id, restored_request) = generate(&restored, 53, true).await.unwrap();
        assert_eq!(id, 3);
        assert!(matches!(
            database.request_status(restored_request).await,
            Err(RequestStatusError::WrongDatabase)
        ));
        assert_eq!(
            restored.request_status(restored_request).await.unwrap(),
            RequestStatus::Committed
        );
        assert_eq!(amounts(&restored).await, [17, 53]);
        assert_eq!(amounts(&database).await, [17, 25, 32, 44]);
    });
}

#[test]
fn legacy_backup_restores_original_format_and_can_be_upgraded_then_migrated() {
    block_on(async {
        let directory = tempdir().unwrap();
        let source_path = directory.path().join("source");
        let request = fixture(&source_path, None);
        let before = files(&source_path);
        let source = Target::path(&source_path);
        let archive = directory.path().join("legacy.backup");
        let options = BackupOptions::new(MAX_BACKUP_BYTES);
        let database = Database::<InventoryV1>::open_read_only(&source)
            .await
            .unwrap();
        assert_eq!(
            database.request_status(request).await.unwrap(),
            RequestStatus::Committed
        );
        let initial_column = database.column_id(ItemV1::amount);
        let info = database.admin().backup(&archive, options).await.unwrap();
        assert_eq!(info.storage_format(), StorageFormat::V1);
        assert_eq!(info.schema_point(), Some(initial().point()));
        let archive_bytes = fs::read(&archive).unwrap();

        let target = Target::path(directory.path().join("restored"));
        assert_eq!(
            Admin::restore(&archive, &target, options).await.unwrap(),
            info
        );
        let restored = Database::<InventoryV1>::open(&target).await.unwrap();
        assert_eq!(restored.storage_format(), Some(StorageFormat::V1));
        assert_eq!(amounts(&restored).await, [17]);
        assert_eq!(restored.column_id(ItemV1::amount), initial_column);
        assert!(matches!(
            restored.request_status(request).await,
            Err(RequestStatusError::WrongDatabase)
        ));
        drop(restored);

        Admin::upgrade_storage_format(&target).await.unwrap();
        let newer = Database::<InventoryV2>::migrate_from::<InventoryV1>(&target)
            .await
            .unwrap();
        assert_eq!(newer.storage_format(), Some(StorageFormat::V2));
        assert_eq!(newer.column_id(ItemV2::stock), initial_column);
        assert_eq!(newer.schema_point(), Some(successor().point()));
        assert!(matches!(
            newer.request_status(request).await,
            Err(RequestStatusError::WrongDatabase)
        ));
        assert!(newer.audit_schema_history().await.unwrap());
        assert_eq!(fs::read(&archive).unwrap(), archive_bytes);
        assert_eq!(files(&source_path), before);
        assert_eq!(amounts(&database).await, [17]);
    });
}

#[test]
fn backup_and_restore_reject_limits_unsafe_paths_existing_targets_and_corruption() {
    block_on(async {
        let directory = tempdir().unwrap();
        let source_path = directory.path().join("source");
        fixture(&source_path, None);
        let before = files(&source_path);
        let source = Target::path(&source_path);
        let archive = directory.path().join("archive");
        let options = BackupOptions::new(MAX_BACKUP_BYTES);
        let small = BackupOptions::new(1);
        let database = Database::<InventoryV1>::open(&source).await.unwrap();
        let mut oversized = std::pin::pin!(database.backup(&archive, small));
        let first_poll = std::future::poll_fn(|context| {
            Poll::Ready(std::future::Future::poll(oversized.as_mut(), context))
        })
        .await;
        assert!(matches!(
            first_poll,
            Poll::Ready(Err(BackupError::SizeLimit { maximum: 1, .. }))
        ));
        assert!(!archive.exists());
        let unsafe_path = directory.path().join("shortcut");
        symlink(directory.path(), &unsafe_path).unwrap();
        assert!(matches!(
            database.backup(unsafe_path.join("archive"), options).await,
            Err(BackupError::Destination(
                StorageError::PermissionDenied { .. }
            ))
        ));
        let nested = source_path.join("exports");
        private_directory(&nested);
        let unrelated = directory.path().join("unrelated");
        let unrelated_db = Database::<InventoryV1>::create(&Target::path(&unrelated))
            .await
            .unwrap();
        let unrelated_before = files(&unrelated);
        for parent in [&source_path, &nested, &unrelated] {
            let misplaced = parent.join("archive");
            assert!(matches!(
                database.backup(&misplaced, options).await,
                Err(BackupError::Destination(
                    StorageError::PermissionDenied { .. }
                ))
            ));
            assert!(!misplaced.exists());
        }
        database.backup(&archive, options).await.unwrap();
        let original = fs::read(&archive).unwrap();
        assert!(matches!(
            database.backup(&archive, options).await,
            Err(BackupError::DestinationExists)
        ));

        for parent in [&source_path, &nested, &unrelated] {
            let target = parent.join("restored");
            assert!(matches!(
                Admin::restore(&archive, &Target::path(&target), options).await,
                Err(BackupError::Destination(
                    StorageError::PermissionDenied { .. }
                ))
            ));
            assert!(!target.exists());
        }

        let restore_path = directory.path().join("restore");
        let restored = Target::path(&restore_path);
        assert!(matches!(
            Admin::restore(&archive, &restored, small).await,
            Err(BackupError::SizeLimit { maximum: 1, .. })
        ));
        assert!(!restore_path.exists());
        private_file(&restore_path, b"keep");
        assert!(matches!(
            Admin::restore(&archive, &restored, options).await,
            Err(BackupError::DestinationExists)
        ));
        assert_eq!(fs::read(&restore_path).unwrap(), b"keep");
        fs::remove_file(&restore_path).unwrap();

        let link = directory.path().join("linked-backup");
        symlink(&archive, &link).unwrap();
        assert!(matches!(
            Admin::restore(&link, &restored, options).await,
            Err(BackupError::Source(OpenError::Storage(
                StorageError::PermissionDenied { .. }
            )))
        ));
        let public = directory.path().join("public-backup");
        private_file(&public, &original);
        fs::set_permissions(&public, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(
            Admin::restore(&public, &restored, options).await,
            Err(BackupError::Source(OpenError::Storage(
                StorageError::PermissionDenied { .. }
            )))
        ));
        let bad_path = directory.path().join("invalid-backup");
        let mut damaged = original.clone();
        damaged[original.len() - 1] ^= 1;
        private_file(&bad_path, &damaged);
        assert!(matches!(
            Admin::restore(&bad_path, &restored, options).await,
            Err(BackupError::Source(OpenError::Storage(
                StorageError::Corruption { .. }
            )))
        ));
        assert!(!restore_path.exists());
        assert!(fs::read_dir(directory.path()).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".vitreon-copy-")
        }));
        assert_eq!(fs::read(&archive).unwrap(), original);
        assert_eq!(fs::read(&bad_path).unwrap(), damaged);
        assert_eq!(files(&unrelated), unrelated_before);
        assert!(amounts(&unrelated_db).await.is_empty());
        assert_eq!(files(&source_path), before);
        assert_eq!(amounts(&database).await, [17]);
    });
}

#[cfg(feature = "fault-injection")]
#[test]
fn interrupted_format_upgrade_recovers_one_format_and_can_be_retried() {
    use db::{
        FormatUpgradeError,
        persistence_testing::{FaultPoint, upgrade_with_observer},
    };

    block_on(async {
        for (point, expected) in [
            (FaultPoint::SnapshotPayloadWritten, StorageFormat::V1),
            (FaultPoint::BeforePublish, StorageFormat::V1),
            (FaultPoint::AfterPublish, StorageFormat::V2),
            (FaultPoint::AfterDirectorySync, StorageFormat::V2),
            (FaultPoint::AfterDurability, StorageFormat::V2),
            (FaultPoint::AfterWitness, StorageFormat::V2),
            (FaultPoint::BeforeResponse, StorageFormat::V2),
        ] {
            let directory = tempdir().unwrap();
            let path = directory.path().join("legacy");
            let target = Target::path(&path);
            let receipt = fixture(&path, None);
            let result = upgrade_with_observer(&target, move |at| {
                if at == point {
                    Err(std::io::ErrorKind::StorageFull.into())
                } else {
                    Ok(())
                }
            });
            match expected {
                StorageFormat::V1 => {
                    assert!(matches!(result, Err(FormatUpgradeError::NotPublished(_))))
                }
                StorageFormat::V2 => {
                    assert!(matches!(result, Err(FormatUpgradeError::OutcomeUnknown(_))))
                }
            }
            let database = Database::<InventoryV1>::open(&target).await.unwrap();
            assert_eq!(database.storage_format(), Some(expected));
            assert_eq!(database.schema_point(), Some(initial().point()));
            assert_eq!(
                database.request_status(receipt).await.unwrap(),
                RequestStatus::Committed
            );
            assert_eq!(amounts(&database).await, [17]);
            let next = insert(&database, 2, 25).await;
            drop(database);

            assert_eq!(
                Admin::upgrade_storage_format(&target).await.unwrap(),
                StorageFormat::V2
            );
            let database = Database::<InventoryV1>::open(&target).await.unwrap();
            assert_eq!(database.storage_format(), Some(StorageFormat::V2));
            assert_eq!(amounts(&database).await, [17, 25]);
            assert_eq!(
                database.request_status(next).await.unwrap(),
                RequestStatus::Committed
            );
        }
    });
}

#[test]
fn backup_and_restore_preserve_unknown_advisory_features() {
    block_on(async {
        let directory = tempdir().unwrap();
        let path = directory.path().join("optional");
        fixture(&path, Some(include_bytes!("fixtures/catalog-v2-optional")));
        let options = BackupOptions::new(MAX_BACKUP_BYTES);
        let original = Target::path(&path);
        let database = Database::<InventoryV1>::open_read_only(&original)
            .await
            .unwrap();
        let archive = directory.path().join("archive");
        database.backup(&archive, options).await.unwrap();

        let target = Target::path(directory.path().join("restored"));
        Admin::restore(&archive, &target, options).await.unwrap();
        assert!(matches!(
            Database::<InventoryV1>::open(&target).await,
            Err(OpenError::Storage(StorageError::UnsupportedFeature {
                required: false,
                ..
            }))
        ));
        let restored = Database::<InventoryV1>::open_read_only(&target)
            .await
            .unwrap();
        assert_eq!(amounts(&restored).await, [17]);
    });
}

#[test]
fn migration_requests_are_isolated_between_source_and_restores() {
    block_on(async {
        let directory = tempdir().unwrap();
        let source_path = directory.path().join("source");
        fixture(&source_path, None);
        let source = Database::<InventoryV1>::open(&Target::path(&source_path))
            .await
            .unwrap();
        let archive = directory.path().join("archive");
        let options = BackupOptions::new(MAX_BACKUP_BYTES);
        source.backup(&archive, options).await.unwrap();
        let restored_path = directory.path().join("restored");
        let other_path = directory.path().join("other");
        let restored_target = Target::path(&restored_path);
        let other_target = Target::path(&other_path);
        Admin::restore(&archive, &restored_target, options)
            .await
            .unwrap();
        Admin::restore(&archive, &other_target, options)
            .await
            .unwrap();
        let restored = Database::<InventoryV1>::open(&restored_target)
            .await
            .unwrap();
        let other = Database::<InventoryV1>::open(&other_target).await.unwrap();

        let plan = MigrationPlan::from(initial())
            .then::<InventoryV2>()
            .unwrap();
        let source_admin = source.admin();
        let restored_admin = restored.admin();
        let other_admin = other.admin();
        let original = source_admin.request(&plan).await.unwrap();
        let local = restored_admin.request(&plan).await.unwrap();
        for (destination, path, request) in [
            (&restored_admin, &restored_path, &original),
            (&source_admin, &source_path, &local),
            (&other_admin, &other_path, &local),
        ] {
            let before = files(path);
            assert!(matches!(
                destination.migrate(&plan, request).await,
                Err(MigrationError::RequestMismatch)
            ));
            assert_eq!(
                destination.status(request).await.unwrap(),
                MigrationStatus::Mismatch
            );
            assert_eq!(files(path), before);
        }

        restored_admin.migrate(&plan, &local).await.unwrap();
        assert_eq!(
            restored_admin.status(&local).await.unwrap(),
            MigrationStatus::Reached { recorded: true }
        );
        assert_eq!(
            restored_admin.status(&original).await.unwrap(),
            MigrationStatus::Mismatch
        );
        assert_eq!(
            source_admin.status(&original).await.unwrap(),
            MigrationStatus::NotApplied
        );
        assert_eq!(source.schema_point(), Some(initial().point()));
        assert_eq!(other.schema_point(), Some(initial().point()));
    });
}

#[test]
fn restore_uses_the_exact_capacity_of_the_new_database() {
    block_on(async {
        let directory = tempdir().unwrap();
        let path = directory.path().join("source");
        fixture(&path, None);
        let source = Database::<InventoryV1>::open(&Target::path(&path))
            .await
            .unwrap();
        let archive = directory.path().join("archive");
        let options = BackupOptions::new(MAX_BACKUP_BYTES);
        source.backup(&archive, options).await.unwrap();
        let measured = directory.path().join("measured");
        Admin::restore(&archive, &Target::path(&measured), options)
            .await
            .unwrap();
        let size: u64 = files(&measured)
            .values()
            .map(|file| file.len() as u64)
            .sum();

        let exact = directory.path().join("exact");
        let target = Target::path(&exact);
        Admin::restore(&archive, &target, BackupOptions::new(size))
            .await
            .unwrap();
        assert_eq!(
            files(&exact)
                .values()
                .map(|file| file.len() as u64)
                .sum::<u64>(),
            size
        );
        let undersized = directory.path().join("undersized");
        assert!(matches!(
            Admin::restore(&archive, &Target::path(&undersized), BackupOptions::new(size - 1)).await,
            Err(BackupError::SizeLimit { required, maximum })
                if required == size && maximum == size - 1
        ));
        assert!(!undersized.exists());
    });
}

#[test]
fn ordinary_parent_configuration_does_not_count_as_store_evidence() {
    block_on(async {
        let directory = tempdir().unwrap();
        let source =
            Database::<InventoryV1>::create(&Target::path(directory.path().join("source")))
                .await
                .unwrap();
        let output = directory.path().join("output");
        fs::create_dir(&output).unwrap();
        fs::set_permissions(&output, fs::Permissions::from_mode(0o755)).unwrap();
        fs::write(output.join("CURRENT"), b"VITRDB").unwrap();

        let archive = output.join("archive");
        let options = BackupOptions::new(MAX_BACKUP_BYTES);
        source.backup(&archive, options).await.unwrap();
        Admin::restore(&archive, &Target::path(output.join("restored")), options)
            .await
            .unwrap();

        let local = directory.path().join("socket");
        private_directory(&local);
        let _listener = UnixListener::bind(local.join("CURRENT")).unwrap();
        let archive = local.join("archive");
        source.backup(&archive, options).await.unwrap();
        Admin::restore(&archive, &Target::path(local.join("restored")), options)
            .await
            .unwrap();
    });
}

#[test]
fn managed_restore_checks_placement_before_creating_directories() {
    for case in [
        "global-inside",
        "project-inside",
        "global-outside",
        "project-outside",
    ] {
        let root = tempdir().unwrap();
        let data_base = if case == "global-inside" {
            root.path().join("source")
        } else {
            root.path().join("user-data")
        };
        let child = Command::new(env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "engine_tests::backup::managed_restore_child",
            ])
            .env("VITREON_RESTORE_TEST_ROOT", root.path())
            .env("VITREON_RESTORE_TEST_CASE", case)
            .env("HOME", &data_base)
            .env("XDG_DATA_HOME", data_base.join("data"))
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stdout)
        );
    }
}

#[test]
#[ignore = "child process with its own managed placement environment"]
fn managed_restore_child() {
    block_on(async {
        let root = PathBuf::from(env::var_os("VITREON_RESTORE_TEST_ROOT").unwrap());
        let case = env::var("VITREON_RESTORE_TEST_CASE").unwrap();
        let path = root.join("source");
        fixture(&path, None);
        let source = Database::<InventoryV1>::open(&Target::path(&path))
            .await
            .unwrap();
        let archive = root.join("archive");
        let options = BackupOptions::new(MAX_BACKUP_BYTES);
        source.backup(&archive, options).await.unwrap();

        let project = if case == "project-inside" {
            path.join("project")
        } else {
            root.join("project")
        };
        let target = if case.starts_with("project") {
            private_directory(&project);
            private_file(
                &project.join("vitreon.toml"),
                b"project_id = \"inventory\"\n",
            );
            Target::project_from(&project, "restored").unwrap()
        } else {
            Target::global("restored").unwrap()
        };
        if case.ends_with("inside") {
            let names = || {
                let mut names: Vec<_> = fs::read_dir(&path)
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name())
                    .collect();
                names.sort();
                names
            };
            let before = names();
            assert!(matches!(
                Admin::restore(&archive, &target, options).await,
                Err(BackupError::Target(db::TargetError::Storage(
                    StorageError::PermissionDenied { .. }
                )))
            ));
            assert_eq!(names(), before);
            assert!(!project.join(".vitreon").exists());
        } else {
            Admin::restore(&archive, &target, options).await.unwrap();
            let restored = Database::<InventoryV1>::open(&target).await.unwrap();
            assert_eq!(amounts(&restored).await, [17]);
        }
    });
}
