//! VT-06 acceptance through typed persistent databases.

#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::{
    collections::BTreeMap,
    env, fs,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
    process::Command,
};

use db::{
    BeginError, CreateError, Database, Date, Decimal, F64, OpenError, ParamLayout, Params,
    Pipeline, PipelineDescriptor, Prepared, Query, RecordError, RequestId, RequestStatus,
    RequestStatusError, Schema, StorageError, Table, Target, Timestamp, Transaction, Uuid,
};
use futures::executor::block_on;
use tempfile::tempdir;

#[derive(Table, Params)]
struct Item {
    #[vitreon(primary_key)]
    id: i64,
    #[vitreon(unique)]
    code: Option<String>,
    #[vitreon(check(gt(0)))]
    count: i32,
}

#[derive(Table, Params)]
struct Payload {
    #[vitreon(primary_key)]
    id: i64,
    enabled: bool,
    content: Vec<u8>,
    price: Decimal<38, 5>,
    weight: F64,
    tag: Uuid,
    date: Date,
    timestamp: Timestamp,
}

#[derive(Params)]
struct NewItem {
    code: Option<String>,
    count: i32,
}

#[derive(Schema)]
#[allow(dead_code)]
struct Catalog {
    items: Item,
    payloads: Payload,
}

#[derive(Schema)]
#[allow(dead_code)]
struct OtherCatalog {
    items: Item,
}

async fn prepare<P: Params, O: db::OperationFor<Catalog, P, I>, I>(
    db: &Database<Catalog, impl db::AccessMode>,
    operation: O,
) -> Prepared<Catalog, P, O> {
    db.prepare(&Pipeline::new(PipelineDescriptor {
        operation,
        params: ParamLayout::new(),
    }))
    .await
    .unwrap()
}

async fn add_item(
    db: &Database<Catalog>,
    tx: &mut Transaction<Catalog>,
    code: &str,
    count: i32,
) -> db::WriteTicket<i64> {
    let slots = NewItem::layout().slots();
    let insert = prepare(
        db,
        Item::insert().generated_identity(ItemIdentityValues {
            code: slots.code,
            count: slots.count,
        }),
    )
    .await;
    let mut encoder = tx.encoder();
    let id = encoder
        .write(
            insert
                .bind(NewItem {
                    code: Some(code.to_owned()),
                    count,
                })
                .unwrap(),
        )
        .unwrap();
    tx.submit(encoder.finish()).await.unwrap();
    id
}

async fn add_payload(db: &Database<Catalog>, tx: &mut Transaction<Catalog>) {
    let insert = prepare(db, Payload::insert().values(Payload::layout().slots())).await;
    let mut encoder = tx.encoder();
    encoder
        .write(
            insert
                .bind(Payload {
                    id: 4,
                    enabled: true,
                    content: vec![0, 255, 43],
                    price: Decimal::from_coefficient(-99_999_999_999_999_999_998_i128).unwrap(),
                    weight: F64::new(f64::MIN_POSITIVE).unwrap(),
                    tag: Uuid::from_bytes([2; 16]),
                    date: Date::from_days_since_epoch(-12),
                    timestamp: Timestamp::from_micros_since_epoch(i64::MAX),
                })
                .unwrap(),
        )
        .unwrap();
    tx.submit(encoder.finish()).await.unwrap();
}

async fn items(db: &Database<Catalog, impl db::AccessMode>, code: &str) -> Vec<(i64, i32)> {
    let slots = ParamLayout::<Option<String>>::new().slots();
    let select = prepare(
        db,
        Query::lookup(Item::code, slots).select((Item::id, Item::count)),
    )
    .await;
    let mut tx = db.begin().await.unwrap();
    let mut encoder = tx.encoder();
    let ticket = encoder
        .read(select.bind(Some(code.to_owned())).unwrap())
        .unwrap();
    tx.submit(encoder.finish()).await.unwrap();
    let mut rows = tx.readback(ticket).await.unwrap();
    let mut results = Vec::new();
    while let Some(row) = rows.try_next().await.unwrap() {
        results.push(row);
    }
    drop(rows);
    tx.commit().await.unwrap();
    results
}

async fn assert_payload(db: &Database<Catalog, impl db::AccessMode>, present: bool) {
    let select = prepare(
        db,
        Payload::select((
            Payload::enabled,
            Payload::content,
            Payload::price,
            Payload::weight,
            (Payload::tag, Payload::date, Payload::timestamp),
        )),
    )
    .await;
    let mut tx = db.begin().await.unwrap();
    let mut encoder = tx.encoder();
    let ticket = encoder.read(select.bind(()).unwrap()).unwrap();
    tx.submit(encoder.finish()).await.unwrap();
    let mut rows = tx.readback(ticket).await.unwrap();
    if present {
        assert_eq!(
            rows.try_next().await.unwrap(),
            Some((
                true,
                vec![0, 255, 43],
                Decimal::from_coefficient(-99_999_999_999_999_999_998_i128).unwrap(),
                F64::new(f64::MIN_POSITIVE).unwrap(),
                (
                    Uuid::from_bytes([2; 16]),
                    Date::from_days_since_epoch(-12),
                    Timestamp::from_micros_since_epoch(i64::MAX)
                ),
            ))
        );
    }
    assert_eq!(rows.try_next().await.unwrap(), None);
}

async fn seed(target: &Target) -> RequestId {
    let db = Database::create(target).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    let request = tx.request_id().unwrap();
    let first = add_item(&db, &mut tx, "old", 2).await;
    assert_eq!(tx.commit().await.unwrap().output(first).unwrap(), 1);
    request
}

fn evidence(path: &Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    fn visit(path: &Path, relative: &Path, files: &mut BTreeMap<std::path::PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(path.join(relative)).unwrap() {
            let entry = entry.unwrap();
            let name = relative.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                visit(path, &name, files);
            } else {
                files.insert(name, fs::read(entry.path()).unwrap());
            }
        }
    }
    let mut files = BTreeMap::new();
    visit(path, Path::new(""), &mut files);
    files
}

fn child(root: &Path, fault: Option<&str>) -> RequestId {
    let mut command = Command::new(env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "engine_tests::durability::persistent_child",
            "--ignored",
        ])
        .env("VITREON_TEST_ROOT", root)
        .env_remove("VITREON_TEST_FAULT");
    if let Some(fault) = fault {
        command.env("VITREON_TEST_FAULT", fault);
    }
    let result = command.output().unwrap();
    assert_eq!(
        result.status.code(),
        Some(if fault.is_some() { 72 } else { 0 }),
        "child stdout: {}\nchild stderr: {}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr),
    );
    RequestId::from_bytes(fs::read(root.join("request")).unwrap().try_into().unwrap())
}

#[test]
#[ignore = "child process invoked by the durability acceptance tests"]
fn persistent_child() {
    let root = env::var_os("VITREON_TEST_ROOT").unwrap();
    let root = Path::new(&root);
    block_on(async {
        let db = Database::open(&Target::path(root.join("catalog")))
            .await
            .unwrap();
        let mut tx = db.begin().await.unwrap();
        let request = tx.request_id().unwrap();
        fs::write(root.join("request"), request.to_bytes()).unwrap();
        let ticket = add_item(&db, &mut tx, "new", 3).await;
        add_payload(&db, &mut tx).await;
        #[cfg(feature = "fault-injection")]
        if let Ok(fault) = env::var("VITREON_TEST_FAULT") {
            db::persistence_testing::observe(&db, move |point| {
                if format!("{point:?}") == fault {
                    std::process::exit(72);
                }
                Ok(())
            });
        }
        assert_eq!(tx.commit().await.unwrap().output(ticket).unwrap(), 2);
    });
}

#[test]
fn acknowledged_commit_recovers_typed_rows_indexes_schema_and_status_after_restart() {
    let root = tempdir().unwrap();
    let path = root.path().join("catalog");
    let target = Target::path(&path);
    block_on(async {
        assert!(matches!(
            Database::<Catalog>::open(&target).await,
            Err(OpenError::NotFound)
        ));
        let first = seed(&target).await;
        let request = child(root.path(), None);
        let before = evidence(&path);
        assert!(matches!(
            Database::<OtherCatalog>::open(&target).await,
            Err(OpenError::SchemaMismatch)
        ));
        let db = Database::<Catalog>::open_read_only(&target).await.unwrap();
        assert_eq!(
            db.request_status(first).await.unwrap(),
            RequestStatus::Committed
        );
        assert_eq!(
            db.request_status(request).await.unwrap(),
            RequestStatus::Committed
        );
        assert_eq!(items(&db, "old").await, [(1, 2)]);
        assert_eq!(items(&db, "new").await, [(2, 3)]);
        assert_payload(&db, true).await;
        let insert = prepare(&db, Item::insert().values(Item::layout().slots())).await;
        let tx = db.begin().await.unwrap();
        assert_eq!(tx.request_id(), None);
        assert!(matches!(
            tx.encoder().write(
                insert
                    .bind(Item {
                        id: 3,
                        code: None,
                        count: 1,
                    })
                    .unwrap()
            ),
            Err(RecordError::ReadOnly)
        ));
        tx.commit().await.unwrap();
        assert_eq!(evidence(&path), before);
        drop(db);

        let db = Database::<Catalog>::open(&target).await.unwrap();
        assert!(matches!(
            db.begin_with_request(request).await,
            Err(BeginError::AlreadyCommitted)
        ));
        assert!(matches!(
            Database::<Catalog>::create(&target).await,
            Err(CreateError::AlreadyExists)
        ));
        assert!(matches!(
            Database::<Catalog>::open(&target).await,
            Err(OpenError::Storage(StorageError::InUse))
        ));
        let mut tx = db.begin().await.unwrap();
        let duplicate = insert_for(&db, "old", 1).await;
        let mut encoder = tx.encoder();
        encoder.write(duplicate).unwrap();
        assert!(matches!(
            tx.submit(encoder.finish()).await,
            Err(db::SubmitError::Aborted(
                db::ExecutionError::UniqueViolation("Item(code)")
            ))
        ));
        let mut tx = db.begin().await.unwrap();
        let invalid = insert_for(&db, "check", -1).await;
        let mut encoder = tx.encoder();
        encoder.write(invalid).unwrap();
        assert!(matches!(
            tx.submit(encoder.finish()).await,
            Err(db::SubmitError::Aborted(
                db::ExecutionError::CheckViolation("Item(count) gt(0)")
            ))
        ));
        let mut tx = db.begin().await.unwrap();
        let ticket = add_item(&db, &mut tx, "later", 5).await;
        assert_eq!(tx.commit().await.unwrap().output(ticket).unwrap(), 3);
    });
}

async fn insert_for(
    db: &Database<Catalog>,
    code: &str,
    count: i32,
) -> db::Bound<Catalog, Item, db::Insert<Item>> {
    prepare(db, Item::insert().values(Item::layout().slots()))
        .await
        .bind(Item {
            id: 10,
            code: Some(code.into()),
            count,
        })
        .unwrap()
}

#[test]
fn request_ids_are_database_scoped_and_can_only_have_one_live_attempt() {
    block_on(async {
        let root = tempdir().unwrap();
        let db = Database::<Catalog>::create(&Target::path(root.path().join("one")))
            .await
            .unwrap();
        let other = Database::<Catalog>::create(&Target::path(root.path().join("two")))
            .await
            .unwrap();
        let initial = db.begin().await.unwrap();
        let request = initial.request_id().unwrap();
        assert_eq!(
            db.request_status(request).await.unwrap(),
            RequestStatus::Pending
        );
        assert!(matches!(
            db.begin_with_request(request).await,
            Err(BeginError::RequestPending)
        ));
        assert_eq!(
            other.request_status(request).await,
            Err(RequestStatusError::WrongDatabase)
        );
        drop(initial);
        assert_eq!(
            db.request_status(request).await.unwrap(),
            RequestStatus::NotCommitted
        );
        let mut retry = db.begin_with_request(request).await.unwrap();
        let ticket = add_item(&db, &mut retry, "once", 7).await;
        assert_eq!(retry.commit().await.unwrap().output(ticket).unwrap(), 1);
        assert_eq!(
            db.request_status(request).await.unwrap(),
            RequestStatus::Committed
        );
        assert!(matches!(
            db.begin_with_request(request).await,
            Err(BeginError::AlreadyCommitted)
        ));
        assert_eq!(items(&db, "once").await, [(1, 7)]);
    });
}

fn flip(path: &Path, offset: u64) {
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    let mut byte = [0];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 1;
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&byte).unwrap();
}

#[test]
fn a_damaged_equality_index_key_cannot_turn_a_match_into_an_empty_result() {
    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("catalog");
        let target = Target::path(&path);
        let request = seed(&target).await;
        let db = Database::<Catalog>::open_read_only(&target).await.unwrap();
        assert_eq!(items(&db, "old").await, [(1, 2)]);
        drop(db);

        // Change one decimal digit of the persisted lookup key. The leaf
        // remains valid JSON and the original row stays intact.
        let snapshot = path.join("snapshot-1");
        let bytes = fs::read(&snapshot).unwrap();
        let hash = blake3::hash(br#"{"Text":"old"}"#);
        let key = serde_json::to_vec(hash.as_bytes()).unwrap();
        let mut matches = bytes
            .windows(key.len())
            .enumerate()
            .filter(|(_, part)| *part == key);
        let (start, _) = matches.next().unwrap();
        assert!(matches.next().is_none());
        let last_digit = start + key.len() - 2;
        flip(&snapshot, last_digit as u64);
        let before = evidence(&path);

        let db = Database::<Catalog>::open_read_only(&target).await.unwrap();
        assert_corruption(&db, request, false).await;
        assert!(matches!(
            db.begin().await,
            Err(BeginError::Storage(StorageError::Stopped))
        ));
        drop(db);
        assert_eq!(evidence(&path), before);
    });
}

#[test]
fn changes_to_published_rows_or_receipts_stop_existing_handles_and_preserve_evidence() {
    for receipt in [false, true] {
        block_on(async {
            let root = tempdir().unwrap();
            let path = root.path().join("catalog");
            let target = Target::path(&path);
            let request = seed(&target).await;
            let db = Database::<Catalog>::open_read_only(&target).await.unwrap();
            let clone = db.clone();
            let get = prepare(&db, Item::select(Item::id)).await;
            let mut tx = db.begin().await.unwrap();
            let mut encoder = tx.encoder();
            let ticket = encoder.read(get.bind(()).unwrap()).unwrap();
            tx.submit(encoder.finish()).await.unwrap();
            let mut rows = tx.readback(ticket).await.unwrap();
            let file = path.join("snapshot-1");
            let offset = if receipt {
                fs::metadata(&file).unwrap().len()
                    - fs::metadata(path.join("CURRENT")).unwrap().len()
                    - 1
            } else {
                1
            };
            flip(&file, offset);
            let before = evidence(&path);
            assert_corruption(&db, request, receipt).await;
            assert!(matches!(
                clone.begin().await,
                Err(BeginError::Storage(StorageError::Stopped))
            ));
            assert!(matches!(
                rows.try_next().await,
                Err(db::ReadError::Aborted(db::ExecutionError::Storage(
                    StorageError::Stopped
                )))
            ));
            drop(rows);
            drop(tx);
            drop(clone);
            drop(db);
            let db = Database::<Catalog>::open(&target).await.unwrap();
            assert_corruption(&db, request, receipt).await;
            drop(db);
            let db = Database::<Catalog>::open_read_only(&target).await.unwrap();
            assert_corruption(&db, request, receipt).await;
            assert_eq!(evidence(&path), before);
        });
    }
}

async fn assert_corruption(
    db: &Database<Catalog, impl db::AccessMode>,
    request: RequestId,
    receipt: bool,
) {
    if receipt {
        assert!(matches!(
            db.request_status(request).await,
            Err(RequestStatusError::Storage(StorageError::Corruption { .. }))
        ));
    } else {
        let select = prepare(
            db,
            Query::lookup(Item::code, ParamLayout::<Option<String>>::new().slots())
                .select(Item::id),
        )
        .await;
        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        encoder
            .read(select.bind(Some(String::from("old"))).unwrap())
            .unwrap();
        assert!(matches!(
            tx.submit(encoder.finish()).await,
            Err(db::SubmitError::Aborted(db::ExecutionError::Storage(
                StorageError::Corruption { .. }
            )))
        ));
    }
}

#[test]
fn a_stream_keeps_its_authenticated_snapshot_across_two_slot_reuses() {
    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("catalog");
        let target = Target::path(&path);
        seed(&target).await;
        let db = Database::<Catalog>::open(&target).await.unwrap();
        let select = prepare::<(), _, _>(&db, Item::select(Item::count)).await;
        let update = prepare::<i32, _, _>(
            &db,
            Item::update().set(Item::count, ParamLayout::<i32>::new().slots()),
        )
        .await;

        let mut read = db.begin().await.unwrap();
        let mut encoder = read.encoder();
        let ticket = encoder
            .read_batched(
                select.bind(()).unwrap(),
                db::StreamOptions::new(std::num::NonZeroUsize::new(1).unwrap(), 10),
            )
            .unwrap();
        read.submit(encoder.finish()).await.unwrap();
        let rows = read.readback_batched(ticket).await.unwrap();
        for count in [3, 4] {
            let mut tx = db.begin().await.unwrap();
            let mut encoder = tx.encoder();
            encoder.write(update.bind(count).unwrap()).unwrap();
            tx.submit(encoder.finish()).await.unwrap();
            tx.commit().await.unwrap();
        }

        assert_eq!(rows.try_collect().await.unwrap(), [2]);
        read.commit().await.unwrap();
        assert_eq!(items(&db, "old").await, [(1, 4)]);
    });
}

#[test]
fn a_batch_that_discovers_a_storage_failure_returns_the_original_error() {
    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("catalog");
        let target = Target::path(&path);
        seed(&target).await;
        let db = Database::<Catalog>::open(&target).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        add_item(&db, &mut tx, "damaged-item", 3).await;
        tx.commit().await.unwrap();

        let select = prepare::<(), _, _>(&db, Item::select(Item::count)).await;
        let mut read = db.begin().await.unwrap();
        let mut encoder = read.encoder();
        let options = db::StreamOptions::new(std::num::NonZeroUsize::new(2).unwrap(), 5);
        let ticket = encoder
            .read_batched(select.bind(()).unwrap(), options)
            .unwrap();
        read.submit(encoder.finish()).await.unwrap();
        let mut rows = read.readback_batched(ticket).await.unwrap();

        let snapshot = path.join("snapshot-0");
        let bytes = fs::read(&snapshot).unwrap();
        let code = b"damaged-item";
        let offset = bytes
            .windows(code.len())
            .position(|part| part == code)
            .unwrap();
        flip(&snapshot, offset as u64);
        let first = rows.try_next_batch().await.unwrap_err();
        assert!(matches!(
            first,
            db::StreamError::Execution(db::ExecutionError::Storage(
                StorageError::Corruption { .. }
            ))
        ));
        assert_eq!(rows.try_next().await.unwrap_err(), first);
    });
}

#[test]
fn the_locking_transaction_reports_the_corruption_it_discovered() {
    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("catalog");
        let target = Target::path(&path);
        seed(&target).await;
        let db = Database::<Catalog>::open(&target).await.unwrap();
        let lock = prepare::<(), _, _>(&db, Item::select(Item::id).for_update()).await;
        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        encoder.read(lock.bind(()).unwrap()).unwrap();
        tx.submit(encoder.finish()).await.unwrap();

        flip(&path.join("snapshot-1"), 1);
        let mut encoder = tx.encoder();
        encoder.read(lock.bind(()).unwrap()).unwrap();
        assert!(matches!(
            tx.submit(encoder.finish()).await,
            Err(db::SubmitError::Aborted(db::ExecutionError::Storage(
                StorageError::Corruption { .. }
            )))
        ));
        assert!(matches!(
            db.begin().await,
            Err(BeginError::Request(RequestStatusError::Storage(
                StorageError::Stopped
            )))
        ));
    });
}

#[test]
fn a_damaged_prior_snapshot_survives_reopen_and_the_next_write() {
    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("catalog");
        let target = Target::path(&path);
        seed(&target).await;
        let db = Database::<Catalog>::open(&target).await.unwrap();
        let select = prepare::<(), _, _>(&db, Item::select(Item::count)).await;
        let mut read = db.begin().await.unwrap();
        let mut encoder = read.encoder();
        let ticket = encoder
            .read_batched(
                select.bind(()).unwrap(),
                db::StreamOptions::new(std::num::NonZeroUsize::new(1).unwrap(), 10),
            )
            .unwrap();
        read.submit(encoder.finish()).await.unwrap();
        let rows = read.readback_batched(ticket).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        add_item(&db, &mut tx, "second", 3).await;
        tx.commit().await.unwrap();

        let damaged = path.join("snapshot-1");
        flip(&damaged, 1);
        let original = fs::read(&damaged).unwrap();
        assert!(matches!(
            rows.try_collect().await,
            Err(db::StreamError::Execution(db::ExecutionError::Storage(
                StorageError::Corruption { .. }
            )))
        ));
        drop(read);
        drop(db);

        let db = Database::<Catalog>::open(&target).await.unwrap();
        assert_eq!(items(&db, "second").await, [(2, 3)]);
        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        encoder.write(insert_for(&db, "third", 4).await).unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        let before = evidence(&path);
        assert!(
            matches!(tx.commit().await, Err(db::CommitError::NotCommitted(db::AbortCause::Execution(
            db::ExecutionError::Storage(StorageError::Corruption { path, .. })
        ))) if path == damaged)
        );
        assert_eq!(evidence(&path), before);
        assert_eq!(fs::read(damaged).unwrap(), original);
    });
}

#[test]
fn disjoint_first_writes_do_not_conflict_in_a_new_persistent_database() {
    block_on(async {
        let root = tempdir().unwrap();
        let target = Target::path(root.path().join("catalog"));
        let db = Database::<Catalog>::create(&target).await.unwrap();
        let policy = db::RetryPolicy::new(0);
        let mut first = db.begin_with_retry_policy(policy).await.unwrap();
        let mut second = db.begin_with_retry_policy(policy).await.unwrap();
        add_item(&db, &mut first, "first", 3).await;
        add_payload(&db, &mut second).await;
        first.commit().await.unwrap();
        second.commit().await.unwrap();
        assert_eq!(items(&db, "first").await, [(1, 3)]);
        assert_payload(&db, true).await;
    });
}

#[test]
fn an_abandoned_generated_identity_remains_consumed_after_reopen() {
    block_on(async {
        let root = tempdir().unwrap();
        let target = Target::path(root.path().join("catalog"));
        seed(&target).await;
        let db = Database::<Catalog>::open(&target).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        let request = tx.request_id().unwrap();
        add_item(&db, &mut tx, "abandoned", 3).await;
        let select = prepare::<(), _, _>(
            &db,
            Item::select(Item::id).filter(Item::code.eq(Some(String::from("abandoned")))),
        )
        .await;
        let mut encoder = tx.encoder();
        let ticket = encoder.read(select.bind(()).unwrap()).unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        let mut rows = tx.readback(ticket).await.unwrap();
        assert_eq!(rows.try_next().await.unwrap(), Some(2));
        drop(rows);
        drop(tx);
        drop(db);

        let db = Database::<Catalog>::open(&target).await.unwrap();
        assert!(items(&db, "abandoned").await.is_empty());
        assert_eq!(
            db.request_status(request).await.unwrap(),
            RequestStatus::NotCommitted
        );
        let mut tx = db.begin_with_request(request).await.unwrap();
        let ticket = add_item(&db, &mut tx, "abandoned", 3).await;
        assert_eq!(tx.commit().await.unwrap().output(ticket).unwrap(), 3);
    });
}

#[test]
fn an_admitted_commit_that_fails_active_image_verification_has_not_committed() {
    assert_known_prepublication_failure(|_| {});
    #[cfg(feature = "fault-injection")]
    assert_known_prepublication_failure(|db| db::persistence_testing::observe(db, |_| Ok(())));
}

fn assert_known_prepublication_failure(observe: impl FnOnce(&Database<Catalog>)) {
    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("catalog");
        let target = Target::path(&path);
        seed(&target).await;
        let db = Database::<Catalog>::open(&target).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        add_payload(&db, &mut tx).await;
        observe(&db);

        // The receipt index is written after the table pages and has one
        // leaf in this fixture. Raw receipts and typed rows stay intact.
        let snapshot = path.join("snapshot-1");
        let bytes = fs::read(&snapshot).unwrap();
        let leaf = b"\"Leaf\"";
        let offset = bytes
            .windows(leaf.len())
            .rposition(|part| part == leaf)
            .unwrap();
        flip(&snapshot, offset as u64);
        let before = evidence(&path);

        assert!(matches!(
            tx.commit().await,
            Err(db::CommitError::NotCommitted(db::AbortCause::Execution(
                db::ExecutionError::Storage(StorageError::Corruption { .. })
            )))
        ));
        assert_eq!(evidence(&path), before);
    });
}

#[test]
fn catalog_damage_is_detected_during_open_without_changing_evidence() {
    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("catalog");
        let target = Target::path(&path);
        seed(&target).await;
        let file = path.join("snapshot-1");
        // This fixture has one 16-byte receipt immediately after the catalog.
        flip(
            &file,
            fs::metadata(&file).unwrap().len()
                - fs::metadata(path.join("CURRENT")).unwrap().len()
                - 17,
        );
        let before = evidence(&path);
        assert!(matches!(
            Database::<Catalog>::open_read_only(&target).await,
            Err(OpenError::Storage(StorageError::Corruption { .. }))
        ));
        assert!(matches!(
            Database::<Catalog>::open(&target).await,
            Err(OpenError::Storage(StorageError::Corruption { .. }))
        ));
        assert_eq!(evidence(&path), before);
    });
}

#[test]
fn losing_the_active_image_does_not_fall_back_to_an_older_valid_generation() {
    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("catalog");
        let target = Target::path(&path);
        seed(&target).await;
        assert!(path.join("snapshot-0").exists());
        fs::remove_file(path.join("snapshot-1")).unwrap();
        let before = evidence(&path);
        assert!(matches!(
            Database::<Catalog>::open(&target).await,
            Err(OpenError::Storage(StorageError::Corruption { .. }))
        ));
        assert_eq!(evidence(&path), before);
    });
}

#[test]
fn a_storage_stop_wakes_pending_row_lock_waiters() {
    use std::{
        future::Future,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        task::{Context, Poll, Wake, Waker},
    };

    struct Signal(AtomicBool);

    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("catalog");
        let target = Target::path(&path);
        let request = seed(&target).await;
        let db = Database::<Catalog>::open(&target).await.unwrap();
        let lock = prepare::<(), _, _>(&db, Item::select(Item::id).for_update()).await;
        let update = prepare::<(), _, _>(&db, Item::update().set(Item::count, 5)).await;
        let mut holder = db.begin().await.unwrap();
        let mut encoder = holder.encoder();
        encoder.read(lock.bind(()).unwrap()).unwrap();
        holder.submit(encoder.finish()).await.unwrap();

        let mut waiter = db.begin().await.unwrap();
        let mut encoder = waiter.encoder();
        encoder.write(update.bind(()).unwrap()).unwrap();
        let signal = Arc::new(Signal(AtomicBool::new(false)));
        let waker = Waker::from(signal.clone());
        let mut cx = Context::from_waker(&waker);
        let mut submission = std::pin::pin!(waiter.submit(encoder.finish()));
        assert!(submission.as_mut().poll(&mut cx).is_pending());

        let snapshot = path.join("snapshot-1");
        let footer = fs::metadata(path.join("CURRENT")).unwrap().len();
        let offset = fs::metadata(&snapshot).unwrap().len() - footer - 1;
        flip(&snapshot, offset);
        assert!(matches!(
            db.request_status(request).await,
            Err(RequestStatusError::Storage(StorageError::Corruption { .. }))
        ));
        assert!(signal.0.load(Ordering::Relaxed));
        assert!(matches!(
            submission.as_mut().poll(&mut cx),
            Poll::Ready(Err(db::SubmitError::Aborted(db::ExecutionError::Storage(
                StorageError::Stopped
            ))))
        ));
        drop(holder);
    });
}

#[cfg(feature = "fault-injection")]
mod injected {
    use super::*;
    use db::CommitError;
    use db::persistence_testing::{self, FaultPoint};
    use std::io;

    const POINTS: [(FaultPoint, bool, bool); 7] = [
        (FaultPoint::SnapshotPayloadWritten, false, false),
        (FaultPoint::BeforePublish, false, true),
        (FaultPoint::AfterPublish, true, true),
        (FaultPoint::AfterDirectorySync, true, true),
        (FaultPoint::AfterDurability, true, true),
        (FaultPoint::AfterWitness, true, true),
        (FaultPoint::BeforeResponse, true, false),
    ];

    async fn verify_recovery(path: &Path, id: RequestId, committed: bool, pending: bool) {
        let target = Target::path(path);
        let before = evidence(path);
        if pending {
            assert!(matches!(
                Database::<Catalog>::open_read_only(&target).await,
                Err(OpenError::Storage(StorageError::RecoveryRequired))
            ));
        } else {
            let db = Database::<Catalog>::open_read_only(&target).await.unwrap();
            assert_eq!(
                items(&db, "new").await,
                if committed { vec![(2, 3)] } else { Vec::new() }
            );
        }
        assert_eq!(evidence(path), before);
        let db = Database::<Catalog>::open(&target).await.unwrap();
        assert_eq!(
            db.request_status(id).await.unwrap(),
            if committed {
                RequestStatus::Committed
            } else {
                RequestStatus::NotCommitted
            }
        );
        assert_eq!(items(&db, "old").await, [(1, 2)]);
        assert_payload(&db, committed).await;
        if committed {
            assert!(matches!(
                db.begin_with_request(id).await,
                Err(BeginError::AlreadyCommitted)
            ));
        } else {
            assert!(items(&db, "new").await.is_empty());
            let mut retry = db.begin_with_request(id).await.unwrap();
            let ticket = add_item(&db, &mut retry, "new", 3).await;
            add_payload(&db, &mut retry).await;
            assert_eq!(retry.commit().await.unwrap().output(ticket).unwrap(), 3);
        }
        assert_eq!(
            items(&db, "new").await,
            [(if committed { 2 } else { 3 }, 3)]
        );
        assert_payload(&db, true).await;
        assert_eq!(
            db.request_status(id).await.unwrap(),
            RequestStatus::Committed
        );
    }

    #[test]
    fn normal_open_and_point_lookup_read_only_a_small_part_of_the_active_image() {
        block_on(async {
            let root = tempdir().unwrap();
            let path = root.path().join("catalog");
            let target = Target::path(&path);
            let db = Database::<Catalog>::create(&target).await.unwrap();
            let mut tx = db.begin().await.unwrap();
            let request = tx.request_id().unwrap();
            let insert = prepare(&db, Item::insert().batch()).await;
            let mut encoder = tx.encoder();
            let batch = db::Batch::new(
                (1..=2048)
                    .map(|id| Item {
                        id,
                        code: Some(format!("item-{id}")),
                        count: 3,
                    })
                    .collect(),
            );
            encoder.write(insert.bind(batch).unwrap()).unwrap();
            let payloads = prepare(&db, Payload::insert().batch()).await;
            let large = db::Batch::new(vec![Payload {
                id: 1,
                enabled: true,
                content: vec![255; 1_000_000],
                price: Decimal::from_coefficient(0).unwrap(),
                weight: F64::new(0.0).unwrap(),
                tag: Uuid::from_bytes([0; 16]),
                date: Date::from_days_since_epoch(0),
                timestamp: Timestamp::from_micros_since_epoch(0),
            }]);
            encoder.write(payloads.bind(large).unwrap()).unwrap();
            tx.submit(encoder.finish()).await.unwrap();
            tx.commit().await.unwrap();
            drop(db);
            let image_size = fs::metadata(path.join("snapshot-1")).unwrap().len();
            assert!(image_size > 4_000_000);
            let db = Database::<Catalog>::open(&target).await.unwrap();
            let open_bytes = persistence_testing::bytes_read(&db);
            assert!(open_bytes < 8_192, "open requested {open_bytes} bytes");
            assert_eq!(items(&db, "item-1000").await, [(1000, 3)]);
            let lookup_bytes = persistence_testing::bytes_read(&db) - open_bytes;
            assert!(
                lookup_bytes < 65_536,
                "point lookup requested {lookup_bytes} bytes"
            );
            assert_eq!(
                db.request_status(request).await.unwrap(),
                RequestStatus::Committed
            );
            let status_bytes = persistence_testing::bytes_read(&db) - open_bytes - lookup_bytes;
            assert!(
                status_bytes < 8_192,
                "request lookup requested {status_bytes} bytes"
            );
        });
    }

    #[test]
    fn interrupted_process_resolves_publication_and_atomic_receipt() {
        for (point, committed, pending) in POINTS {
            block_on(async {
                let root = tempdir().unwrap();
                let path = root.path().join("catalog");
                seed(&Target::path(&path)).await;
                let request = child(root.path(), Some(&format!("{point:?}")));
                verify_recovery(&path, request, committed, pending).await;
            });
        }
    }

    #[test]
    fn storage_errors_classify_the_outcome_and_block_resubmission_until_recovery() {
        for (point, committed, pending) in POINTS {
            block_on(async {
                let root = tempdir().unwrap();
                let path = root.path().join("catalog");
                let target = Target::path(&path);
                seed(&target).await;
                let db = Database::<Catalog>::open(&target).await.unwrap();
                let mut tx = db.begin().await.unwrap();
                let request = tx.request_id().unwrap();
                add_item(&db, &mut tx, "new", 3).await;
                add_payload(&db, &mut tx).await;
                persistence_testing::observe(&db, move |actual| {
                    if actual == point {
                        Err(io::Error::other("injected persistence failure"))
                    } else {
                        Ok(())
                    }
                });
                match (tx.commit().await, committed) {
                    (
                        Err(CommitError::NotCommitted(db::AbortCause::Execution(
                            db::ExecutionError::Storage(StorageError::Io { .. }),
                        ))),
                        false,
                    ) => {}
                    (Err(CommitError::OutcomeUnknown(cause)), true) => {
                        assert!(matches!(
                            cause.downcast_ref::<StorageError>(),
                            Some(StorageError::Io { .. })
                        ));
                    }
                    _ => panic!("{point:?} returned the wrong commit classification"),
                }
                assert!(matches!(
                    db.request_status(request).await,
                    Err(RequestStatusError::Storage(StorageError::Stopped))
                ));
                assert!(matches!(
                    db.begin_with_request(request).await,
                    Err(BeginError::Request(RequestStatusError::Storage(
                        StorageError::Stopped
                    )))
                ));
                drop(db);
                verify_recovery(&path, request, committed, pending).await;
            });
        }
    }
}
