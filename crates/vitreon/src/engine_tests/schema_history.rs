//! VT-08 acceptance through real typed database and migration entry points.

#![cfg(any(target_os = "linux", target_os = "macos"))]
#![allow(dead_code)]

use std::{collections::BTreeMap, env, fs, path::Path, process::Command, sync::OnceLock};

use db::{
    Database, ExecutionError, HistoryError, Migration, MigrationError, OpenError, ParamLayout,
    Params, Pipeline, PipelineDescriptor, Prepared, Query, ReadOperation, RequestId, RequestStatus,
    Schema, SchemaHistory, StorageError, Table, Target, Uuid,
};
use futures::executor::block_on;
use tempfile::tempdir;

const LINEAGE: Uuid = Uuid::from_bytes([
    0x5c, 0x46, 0x18, 0x5d, 0x5c, 0x7e, 0x40, 0xfa, 0xa3, 0xf0, 0x44, 0xf4, 0xc2, 0x75, 0x24, 0x58,
]);

#[derive(Table, Params)]
struct StockV1 {
    #[vitreon(primary_key)]
    sku: i64,
    #[vitreon(check(ge(0)))]
    available: i64,
}

#[derive(Table)]
struct Facility {
    #[vitreon(primary_key)]
    id: i32,
}

#[derive(Schema)]
#[vitreon(history = history_v1)]
struct ShopV1 {
    stock: StockV1,
    facilities: Facility,
}

fn history_v1() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| SchemaHistory::initial::<ShopV1>(LINEAGE, 1).unwrap())
}

#[derive(Table, Params)]
struct ReorderedStock {
    #[vitreon(check(ge(0)))]
    available: i64,
    #[vitreon(primary_key)]
    sku: i64,
}

#[derive(Schema)]
#[vitreon(history = history_v1)]
struct EquivalentShop {
    facilities: Facility,
    stock: ReorderedStock,
}

#[derive(Table)]
struct RawStock {
    #[vitreon(primary_key)]
    sku: i64,
    #[vitreon(check(ge(0)))]
    r#available: i64,
}

#[derive(Schema)]
#[vitreon(history = history_v1)]
struct RawShop {
    r#stock: RawStock,
    facilities: Facility,
}

#[derive(Table)]
struct WeakenedStock {
    #[vitreon(check(ge(-1)))]
    available: i64,
    #[vitreon(primary_key)]
    sku: i64,
}

#[derive(Schema)]
#[vitreon(history = weakened_history)]
struct WeakenedShop {
    facilities: Facility,
    stock: WeakenedStock,
}

fn weakened_history() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| SchemaHistory::initial::<WeakenedShop>(LINEAGE, 1).unwrap())
}

#[derive(Schema)]
#[vitreon(history = partial_history)]
struct PartialShop {
    stock: StockV1,
}

fn partial_history() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| SchemaHistory::initial::<PartialShop>(LINEAGE, 1).unwrap())
}

#[derive(Table)]
struct StockV2 {
    #[vitreon(primary_key)]
    sku: i64,
    #[vitreon(check(ge(0)))]
    on_hand: i64,
}

#[derive(Schema)]
#[vitreon(history = history_v2)]
struct ShopV2 {
    facilities: Facility,
    inventory: StockV2,
}

fn history_v2() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| {
        Migration::after(history_v1().clone(), 2)
            .rename_table::<StockV1>("inventory")
            .rename_column(StockV1::available, "on_hand")
            .finish::<ShopV2>()
            .unwrap()
    })
}

#[derive(Schema)]
#[vitreon(history = reordered_history_v2)]
struct RewrittenShopV2 {
    facilities: Facility,
    inventory: StockV2,
}

fn reordered_history_v2() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| {
        Migration::after(history_v1().clone(), 2)
            .rename_column(StockV1::available, "on_hand")
            .rename_table::<StockV1>("inventory")
            .finish::<RewrittenShopV2>()
            .unwrap()
    })
}

#[derive(Table)]
struct Listing {
    #[vitreon(check(ge(0)))]
    on_hand: i64,
    #[vitreon(primary_key)]
    sku: i64,
}

#[derive(Schema)]
#[vitreon(history = locked_v3)]
struct ShopV3 {
    inventory: Listing,
    locations: Facility,
}

fn readd_stock_column(parent: &SchemaHistory, fill: i64) -> Migration {
    Migration::after(parent.clone(), 3)
        .drop_check("inventory", Migration::check_column::<i64>("on_hand").ge(0))
        .drop_column(StockV2::on_hand)
        .add_column(Listing::on_hand, fill)
        .rename_table::<Facility>("locations")
        .add_check("inventory", Migration::check_column::<i64>("on_hand").ge(0))
}

fn history_v3() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| {
        readd_stock_column(history_v2(), 7)
            .finish::<ShopV3>()
            .unwrap()
    })
}

fn mount<S: Schema>(history: &SchemaHistory) -> SchemaHistory {
    let bytes = Box::leak(history.initialize_lock::<S>().unwrap().into_boxed_slice());
    SchemaHistory::from_lock(bytes).unwrap()
}

fn locked_v3() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| mount::<ShopV3>(history_v3()))
}

#[derive(Schema)]
#[vitreon(history = invalid_fill_history)]
struct InvalidFillShop {
    inventory: Listing,
    locations: Facility,
}

fn invalid_fill_history() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| {
        readd_stock_column(history_v2(), -1)
            .finish::<InvalidFillShop>()
            .unwrap()
    })
}

#[derive(Schema)]
#[vitreon(history = replacement_table_history)]
struct ReplacementTableShop {
    inventory: Listing,
    locations: Facility,
}

fn replacement_table_history() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| {
        Migration::after(history_v3().clone(), 4)
            .drop_table::<Listing>()
            .add_table::<Listing>()
            .finish::<ReplacementTableShop>()
            .unwrap()
    })
}

async fn prepare<S: Schema, P: Params, O: db::OperationFor<S, P, I>, I>(
    db: &Database<S, impl db::AccessMode>,
    operation: O,
) -> Prepared<S, P, O> {
    db.prepare(&Pipeline::new(PipelineDescriptor {
        operation,
        params: ParamLayout::new(),
    }))
    .await
    .unwrap()
}

async fn read<S: Schema, P: Params, O: ReadOperation + db::OperationFor<S, P, I>, I>(
    db: &Database<S, impl db::AccessMode>,
    operation: O,
    params: P,
) -> Vec<O::Row> {
    let prepared = prepare(db, operation).await;
    let mut transaction = db.begin().await.unwrap();
    let mut encoder = transaction.encoder();
    let ticket = encoder.read(prepared.bind(params).unwrap()).unwrap();
    transaction.submit(encoder.finish()).await.unwrap();
    let mut rows = transaction.readback(ticket).await.unwrap();
    let mut results = Vec::new();
    while let Some(row) = rows.try_next().await.unwrap() {
        results.push(row);
    }
    drop(rows);
    transaction.commit().await.unwrap();
    results
}

async fn insert_stock(db: &Database<ShopV1>) -> RequestId {
    let prepared = prepare(
        db,
        StockV1::insert().generated_identity(StockV1IdentityValues {
            available: ParamLayout::<i64>::new().slots(),
        }),
    )
    .await;
    let mut transaction = db.begin().await.unwrap();
    let request = transaction.request_id().unwrap();
    let mut encoder = transaction.encoder();
    let generated = encoder.write(prepared.bind(41_i64).unwrap()).unwrap();
    transaction.submit(encoder.finish()).await.unwrap();
    let committed = transaction.commit().await.unwrap();
    assert_eq!(committed.output(generated).unwrap(), 1);
    request
}

async fn abandon_generated_stock_id(db: &Database<ShopV1>) {
    let prepared = prepare(
        db,
        StockV1::insert().generated_identity(StockV1IdentityValues {
            available: ParamLayout::<i64>::new().slots(),
        }),
    )
    .await;
    let mut transaction = db.begin().await.unwrap();
    let mut encoder = transaction.encoder();
    encoder.write(prepared.bind(12_i64).unwrap()).unwrap();
    transaction.submit(encoder.finish()).await.unwrap();
}

async fn v3_rows(db: &Database<ShopV3, impl db::AccessMode>) -> Vec<(i64, i64)> {
    read(
        db,
        Query::lookup(Listing::sku, ParamLayout::<i64>::new().slots())
            .select((Listing::sku, Listing::on_hand)),
        1_i64,
    )
    .await
}

fn files(path: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            let path = entry.path();
            if path.is_dir() {
                (
                    name,
                    files(&path)
                        .into_iter()
                        .flat_map(|(name, bytes)| name.into_bytes().into_iter().chain(bytes))
                        .collect(),
                )
            } else {
                (name, fs::read(path).unwrap())
            }
        })
        .collect()
}

#[test]
fn typed_open_matches_the_entire_logical_schema_and_refuses_other_points() {
    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("shop");
        let target = Target::path(&path);
        let db = Database::<ShopV1>::create(&target).await.unwrap();
        insert_stock(&db).await;
        drop(db);

        let before = files(&path);
        assert!(matches!(
            Database::<PartialShop>::open(&target).await,
            Err(OpenError::SchemaMismatch)
        ));
        assert!(matches!(
            Database::<WeakenedShop>::open_read_only(&target).await,
            Err(OpenError::SchemaMismatch)
        ));
        assert!(matches!(
            Database::<ShopV2>::open(&target).await,
            Err(OpenError::SchemaMismatch)
        ));
        assert_eq!(files(&path), before);

        let open = Database::<EquivalentShop>::open(&target).await.unwrap();
        let actual = read(
            &open,
            Query::lookup(ReorderedStock::available, ParamLayout::<i64>::new().slots())
                .select((ReorderedStock::sku, ReorderedStock::available)),
            41_i64,
        )
        .await;
        assert_eq!(actual, [(1, 41)]);
        let prepared = prepare(
            &open,
            ReorderedStock::update().set(ReorderedStock::available, 53),
        )
        .await;
        let mut transaction = open.begin().await.unwrap();
        let mut encoder = transaction.encoder();
        encoder.write(prepared.bind(()).unwrap()).unwrap();
        transaction.submit(encoder.finish()).await.unwrap();
        transaction.commit().await.unwrap();
        drop(open);

        let original = Database::<ShopV1>::open_read_only(&target).await.unwrap();
        assert_eq!(
            read(
                &original,
                StockV1::select((StockV1::sku, StockV1::available)),
                ()
            )
            .await,
            [(1, 53)],
        );
    });
}

#[test]
fn raw_rust_identifier_spelling_preserves_logical_schema_and_ids() {
    block_on(async {
        let root = tempdir().unwrap();
        let target = Target::path(root.path().join("shop"));
        assert_eq!(
            SchemaHistory::initial::<RawShop>(LINEAGE, 1)
                .unwrap()
                .point(),
            history_v1().point(),
        );
        let db = Database::<ShopV1>::create(&target).await.unwrap();
        let stock = db.table_id::<StockV1>().unwrap();
        let available = db.column_id(StockV1::available).unwrap();
        insert_stock(&db).await;
        drop(db);
        let raw = Database::<RawShop>::open_read_only(&target).await.unwrap();
        assert_eq!(raw.table_id::<RawStock>(), Some(stock));
        assert_eq!(raw.column_id(RawStock::available), Some(available));
        assert_eq!(
            read(&raw, RawStock::select(RawStock::available), ()).await,
            [41]
        );
    });
}

#[test]
fn history_and_identities_survive_migration_and_process_restart() {
    block_on(async {
        let root = tempdir().unwrap();
        let path = root.path().join("shop");
        let target = Target::path(&path);
        let db = Database::<ShopV1>::create(&target).await.unwrap();
        let request = insert_stock(&db).await;
        abandon_generated_stock_id(&db).await;
        let stock_id = db.table_id::<StockV1>().unwrap();
        let stock_count_id = db.column_id(StockV1::available).unwrap();
        let stock_sku_id = db.column_id(StockV1::sku).unwrap();
        assert!(matches!(
            Database::<ShopV2>::migrate_from::<ShopV1>(&target).await,
            Err(MigrationError::Source(OpenError::Storage(
                StorageError::InUse
            )))
        ));
        drop(db);

        let db = Database::<ShopV2>::migrate_from::<ShopV1>(&target)
            .await
            .unwrap();
        assert_eq!(db.table_id::<StockV2>(), Some(stock_id));
        assert_eq!(db.column_id(StockV2::on_hand), Some(stock_count_id));
        assert_eq!(db.column_id(StockV2::sku), Some(stock_sku_id));
        assert_eq!(
            db.request_status(request).await.unwrap(),
            RequestStatus::Committed
        );
        assert_eq!(read(&db, StockV2::select(StockV2::on_hand), ()).await, [41]);
        drop(db);

        let before = files(&path);
        assert!(matches!(
            Database::<RewrittenShopV2>::open(&target).await,
            Err(OpenError::SchemaMismatch)
        ));
        assert!(matches!(
            Database::<ShopV3>::migrate_from::<RewrittenShopV2>(&target).await,
            Err(MigrationError::HistoryMismatch)
        ));
        assert!(matches!(
            Database::<InvalidFillShop>::migrate_from::<ShopV2>(&target).await,
            Err(MigrationError::Data(ExecutionError::CheckViolation(
                "Listing(on_hand) ge(0)"
            )))
        ));
        assert_eq!(files(&path), before);

        let previous_lock = history_v2().initialize_lock::<ShopV2>().unwrap();
        let previous =
            SchemaHistory::from_lock(Box::leak(previous_lock.into_boxed_slice())).unwrap();
        let db = Database::<ShopV3>::migrate(&target, &previous)
            .await
            .unwrap();
        assert_ne!(db.column_id(Listing::on_hand), Some(stock_count_id));
        assert_eq!(db.column_id(Listing::sku), Some(stock_sku_id));
        assert_eq!(db.table_id::<Listing>(), Some(stock_id));
        let recreated = db.column_id(Listing::on_hand).unwrap();
        assert_eq!(v3_rows(&db).await, [(1, 7)]);
        assert!(db.audit_schema_history().await.unwrap());
        drop(db);

        let lock_path = root.path().join("shop.lock");
        fs::write(
            &lock_path,
            history_v3().initialize_lock::<ShopV3>().unwrap(),
        )
        .unwrap();
        let child = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "engine_tests::schema_history::schema_history_restart_child",
                "--nocapture",
            ])
            .env("VITREON_SCHEMA_HISTORY_RESTART_TARGET", &path)
            .env("VITREON_SCHEMA_HISTORY_LOCK", lock_path)
            .env("TZ", "Asia/Tokyo")
            .env("LC_ALL", "C")
            .current_dir(root.path())
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stdout)
        );

        let db = Database::<ShopV3>::open(&target).await.unwrap();
        let prepared = prepare(
            &db,
            Listing::insert().generated_identity(ListingIdentityValues {
                on_hand: ParamLayout::<i64>::new().slots(),
            }),
        )
        .await;
        let mut transaction = db.begin().await.unwrap();
        let mut encoder = transaction.encoder();
        let ticket = encoder.write(prepared.bind(24_i64).unwrap()).unwrap();
        transaction.submit(encoder.finish()).await.unwrap();
        assert_eq!(
            transaction.commit().await.unwrap().output(ticket).unwrap(),
            3
        );
        drop(db);

        let fresh_target = Target::path(root.path().join("fresh"));
        let fresh = Database::<ShopV3>::create(&fresh_target).await.unwrap();
        assert_eq!(fresh.column_id(Listing::on_hand), Some(recreated));
        assert_eq!(fresh.column_id(Listing::sku), Some(stock_sku_id));
        assert_eq!(fresh.table_id::<Listing>(), Some(stock_id));
        assert_eq!(fresh.schema_point(), Some(history_v3().point()));

        let target_fork = Target::path(root.path().join("fork"));
        let fork = Database::<ShopV3>::fork(&target, &target_fork)
            .await
            .unwrap();
        assert_eq!(fork.column_id(Listing::on_hand), Some(recreated));
        assert!(fork.audit_schema_history().await.unwrap());
        assert_eq!(v3_rows(&fork).await, [(1, 7)]);
        drop(fork);

        let replacement = Database::<ReplacementTableShop>::migrate_from::<ShopV3>(&target)
            .await
            .unwrap();
        assert_ne!(replacement.table_id::<Listing>(), Some(stock_id));
        let prepared = prepare(
            &replacement,
            Listing::insert().generated_identity(ListingIdentityValues {
                on_hand: ParamLayout::<i64>::new().slots(),
            }),
        )
        .await;
        let mut transaction = replacement.begin().await.unwrap();
        let mut encoder = transaction.encoder();
        let ticket = encoder.write(prepared.bind(31_i64).unwrap()).unwrap();
        transaction.submit(encoder.finish()).await.unwrap();
        assert_eq!(
            transaction.commit().await.unwrap().output(ticket).unwrap(),
            1
        );
    });
}

#[test]
fn schema_history_restart_child() {
    let Some(path) = env::var_os("VITREON_SCHEMA_HISTORY_RESTART_TARGET") else {
        return;
    };
    let expected = fs::read(env::var_os("VITREON_SCHEMA_HISTORY_LOCK").unwrap()).unwrap();
    assert_eq!(history_v3().initialize_lock::<ShopV3>().unwrap(), expected);
    block_on(async {
        let db = Database::<ShopV3>::open_read_only(&Target::path(path))
            .await
            .unwrap();
        assert_eq!(db.schema_point(), Some(history_v3().point()));
        assert!(db.audit_schema_history().await.unwrap());
        assert_eq!(v3_rows(&db).await, [(1, 7)]);
    });
}

#[test]
fn equivalent_declarations_encode_identically() {
    let expected = history_v1().initialize_lock::<ShopV1>().unwrap();
    let reordered = SchemaHistory::initial::<EquivalentShop>(LINEAGE, 1).unwrap();
    assert_eq!(
        reordered.initialize_lock::<EquivalentShop>().unwrap(),
        expected
    );
    // Pin the product encoding across the root, renames and column replacement.
    assert_eq!(
        history_v3().point().history_id(),
        [
            163, 246, 249, 35, 21, 97, 73, 61, 201, 44, 18, 180, 178, 101, 89, 215, 173, 255, 48,
            12, 146, 53, 162, 222, 131, 70, 130, 1, 214, 71, 244, 36
        ]
    );
}

#[test]
fn anonymous_constraint_order_does_not_change_history() {
    #[derive(Table)]
    #[vitreon(unique(code, tenant))]
    struct Original {
        #[vitreon(check(ge(0)), check(le(100)))]
        code: i64,
        tenant: i32,
    }

    type Code = i64;

    #[derive(Table)]
    #[vitreon(unique(tenant, code))]
    struct Reordered {
        tenant: i32,
        #[vitreon(check(le(0x64_i64)), check(ge(0_i64)))]
        code: Code,
    }

    #[derive(Table)]
    #[vitreon(unique(tenant, code))]
    struct LowerBound {
        tenant: i32,
        #[vitreon(check(ge(0)))]
        code: i64,
    }

    #[derive(Schema)]
    struct First {
        rows: Original,
    }
    #[derive(Schema)]
    struct Equivalent {
        rows: Reordered,
    }
    #[derive(Schema)]
    struct After {
        rows: LowerBound,
    }

    let first = SchemaHistory::initial::<First>(LINEAGE, 1).unwrap();
    let reordered = SchemaHistory::initial::<Equivalent>(LINEAGE, 1).unwrap();
    assert_eq!(
        first.initialize_lock::<First>().unwrap(),
        reordered.initialize_lock::<Equivalent>().unwrap()
    );
    Migration::after(first, 2)
        .drop_check("rows", Migration::check_column::<i64>("code").le(100))
        .finish::<After>()
        .unwrap();
}

#[test]
fn identical_column_replacement_on_different_parents_creates_distinct_ids() {
    #[derive(Schema)]
    #[vitreon(history = alternate_history)]
    struct AlternateShop {
        inventory: Listing,
        locations: Facility,
    }

    fn alternate_history() -> &'static SchemaHistory {
        static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
        HISTORY.get_or_init(|| {
            readd_stock_column(reordered_history_v2(), 7)
                .finish::<AlternateShop>()
                .unwrap()
        })
    }

    assert_ne!(
        history_v3().point().history_id(),
        alternate_history().point().history_id()
    );
    assert_eq!(
        alternate_history().verify_append(history_v2()),
        Err(HistoryError::RewrittenHistory)
    );
    block_on(async {
        let root = tempdir().unwrap();
        let main = Database::<ShopV3>::create(&Target::path(root.path().join("main")))
            .await
            .unwrap();
        let alternate =
            Database::<AlternateShop>::create(&Target::path(root.path().join("alternate")))
                .await
                .unwrap();
        assert_eq!(
            main.table_id::<Listing>().unwrap(),
            alternate.table_id::<Listing>().unwrap()
        );
        assert_eq!(
            main.column_id(Listing::sku).unwrap(),
            alternate.column_id(Listing::sku).unwrap()
        );
        assert_ne!(
            main.column_id(Listing::on_hand).unwrap(),
            alternate.column_id(Listing::on_hand).unwrap()
        );
    });
}

#[test]
fn lock_mount_checks_framing_and_audit_detects_latent_record_damage() {
    let lock = history_v3().initialize_lock::<ShopV3>().unwrap();
    assert_eq!(&lock[..8], b"VTSLOCK2");
    let metadata_len = u64::from_le_bytes(lock[8..16].try_into().unwrap()) as usize;
    let body = 16 + metadata_len;
    let mut trailing = lock.clone();
    trailing.push(0);
    let mut version = lock.clone();
    version[7] = b'1';
    let mut oversized = lock.clone();
    oversized[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
    let mut invalid_utf8 = lock.clone();
    invalid_utf8[16] = 0xff;
    for malformed in [
        trailing,
        version,
        oversized,
        invalid_utf8,
        lock[..body - 1].to_vec(),
    ] {
        assert!(matches!(
            SchemaHistory::from_lock(malformed.leak()),
            Err(HistoryError::InvalidLock)
        ));
    }

    // Mount reads the descriptor only. Full validation must reject a changed root record.
    let mut damaged = lock;
    let domain = body + 16;
    assert!(damaged[domain..].starts_with(b"vitreon.schema.root.v1"));
    damaged[domain] ^= 1;
    let mounted = SchemaHistory::from_lock(damaged.leak()).unwrap();
    assert_eq!(
        mounted.initialize_lock::<ShopV3>(),
        Err(HistoryError::InvalidLock)
    );
    assert_eq!(
        mounted.verify_append(&mounted),
        Err(HistoryError::RewrittenHistory)
    );
}

#[test]
fn lock_generation_compares_existing_canonical_records() {
    let root = mount::<ShopV1>(history_v1());
    let previous = mount::<ShopV2>(history_v2());
    let current = mount::<ShopV3>(history_v3());
    current.verify_append(&previous).unwrap();
    current.verify_append(&root).unwrap();
    previous.verify_append(history_v2()).unwrap();
    assert!(matches!(
        reordered_history_v2().verify_append(&previous),
        Err(HistoryError::RewrittenHistory)
    ));
    let initial_lock = history_v1().initialize_lock::<ShopV1>().unwrap();
    let adopted_lock = history_v2().update_lock::<ShopV2>(&initial_lock).unwrap();
    assert!(matches!(
        reordered_history_v2().update_lock::<ShopV2>(&adopted_lock),
        Err(HistoryError::RewrittenHistory)
    ));
    assert!(history_v3().update_lock::<ShopV3>(&adopted_lock).is_ok());
    assert!(matches!(
        root.verify_append(&previous),
        Err(HistoryError::RewrittenHistory)
    ));
    let mut truncated = history_v2().initialize_lock::<ShopV2>().unwrap();
    truncated.pop();
    assert!(matches!(
        SchemaHistory::from_lock(Box::leak(truncated.into_boxed_slice())),
        Err(HistoryError::InvalidLock)
    ));
}

#[test]
fn checked_column_replacement_replays_to_identical_lock_bytes() {
    let previous = history_v2();
    let previous_lock = previous.initialize_lock::<ShopV2>().unwrap();
    let checked = previous.column::<i64>("inventory", "on_hand").unwrap();
    let inventory = previous.table("inventory").unwrap();
    let typed = Migration::after(previous.clone(), 3)
        .drop_column(StockV2::on_hand)
        .add_column(StockV2::on_hand, 7)
        .finish::<ShopV2>()
        .unwrap();
    let replayed = Migration::after(previous.clone(), 3)
        .drop_column(checked)
        .add_historical_column(inventory, "on_hand", 7_i64)
        .derive()
        .unwrap();
    assert_eq!(typed.point(), replayed.point());
    assert_eq!(
        typed.update_lock::<ShopV2>(&previous_lock).unwrap(),
        replayed.update_lock::<ShopV2>(&previous_lock).unwrap(),
    );
    let missing = previous.column::<i64>("inventory", "on_hand").unwrap();
    assert!(matches!(
        Migration::after(previous.clone(), 3)
            .drop_column(missing)
            .derive(),
        Err(HistoryError::DestinationMismatch)
    ));
}

#[test]
fn column_addition_to_a_new_table_replays_to_identical_lock_bytes() {
    #[derive(Schema)]
    struct Empty {}
    #[derive(Table)]
    struct InitialRow {
        id: i64,
    }
    #[derive(Table)]
    struct CurrentRow {
        id: i64,
        note: Option<i64>,
    }
    #[derive(Schema)]
    struct Current {
        inventory: CurrentRow,
    }

    let root = SchemaHistory::initial::<Empty>(LINEAGE, 1).unwrap();
    let lock = root.initialize_lock::<Empty>().unwrap();
    let typed = Migration::after(root.clone(), 2)
        .create_table::<InitialRow>("inventory")
        .add_column(CurrentRow::note, Some(7_i64))
        .finish::<Current>()
        .unwrap();
    let replayed = Migration::after(root, 2)
        .create_table::<InitialRow>("inventory")
        .add_column_to("inventory", "note", Some(7_i64))
        .derive()
        .unwrap();
    assert_eq!(
        typed.update_lock::<Current>(&lock).unwrap(),
        replayed.update_lock::<Current>(&lock).unwrap(),
    );
}

#[test]
fn history_derives_previous_typed_references_without_a_previous_rust_schema() {
    #[derive(Table)]
    struct Original {
        #[vitreon(check(ge(0)))]
        sku: i64,
        amount: i64,
        #[vitreon(check(lt(200)))]
        obsolete: i64,
    }
    #[derive(Schema)]
    struct FrozenRoot {
        stock: Original,
    }
    #[derive(Table)]
    struct Current {
        #[vitreon(check(ge(0)))]
        item_key: i64,
        quantity: Option<i64>,
    }
    #[derive(Schema)]
    struct CurrentSchema {
        stock: Current,
    }

    let root = SchemaHistory::initial::<FrozenRoot>(LINEAGE, 1).unwrap();
    let initial = root.initialize_lock::<FrozenRoot>().unwrap();
    let loaded = mount::<FrozenRoot>(&root);
    let old = loaded.column::<i64>("stock", "amount").unwrap();
    let obsolete = loaded.column::<i64>("stock", "obsolete").unwrap();
    let intermediate = Migration::after(loaded, 2)
        .rename_column(old, "on_hand")
        .add_check("stock", Migration::check_column::<i64>("on_hand").le(10))
        .add_unique("stock", ["on_hand"])
        .drop_check("stock", Migration::check_column::<i64>("obsolete").lt(200))
        .drop_column(obsolete)
        .derive()
        .unwrap();
    assert!(intermediate.column::<i64>("stock", "obsolete").is_err());
    assert!(
        intermediate
            .column::<Option<i64>>("stock", "on_hand")
            .is_err()
    );
    assert!(matches!(
        intermediate.update_lock::<FrozenRoot>(&initial),
        Err(HistoryError::DestinationMismatch)
    ));
    assert!(matches!(
        intermediate.rust_references::<FrozenRoot>(),
        Err(HistoryError::DestinationMismatch)
    ));
    let predecessor = intermediate.column::<i64>("stock", "on_hand").unwrap();
    let checked = intermediate.column::<i64>("stock", "sku").unwrap();
    let latest = Migration::after(intermediate.clone(), 3)
        .drop_check("stock", Migration::check_column::<i64>("on_hand").le(10))
        .drop_unique("stock", ["on_hand"])
        .drop_column(predecessor)
        .rename_column(checked, "item_key")
        .add_historical_column(
            intermediate.table("stock").unwrap(),
            "quantity",
            Some(12_i64),
        )
        .derive()
        .unwrap();
    latest.verify_schema::<CurrentSchema>().unwrap();
    latest.update_lock::<CurrentSchema>(&initial).unwrap();
    let code = latest
        .rust_references_for::<CurrentSchema>(&intermediate)
        .unwrap();
    assert!(code.contains("pub mod r#stock"));
    assert!(code.contains("pub const r#on_hand: ::vitreon::HistoricalColumn<i64>"));
}

#[test]
fn composite_foreign_key_history_is_canonical_by_column_pair() {
    #[derive(Table, Params)]
    struct Parent {
        #[vitreon(primary_key)]
        tenant: i64,
        #[vitreon(primary_key)]
        id: i64,
    }

    #[derive(Table, Params)]
    #[vitreon(foreign_key((tenant, parent), (Parent::tenant, Parent::id)))]
    struct Child {
        tenant: i64,
        parent: i64,
    }

    #[derive(Table, Params)]
    #[vitreon(foreign_key((parent, tenant), (Parent::id, Parent::tenant)))]
    struct Reordered {
        tenant: i64,
        parent: i64,
    }

    #[derive(Table)]
    #[vitreon(foreign_key((tenant, parent), (Parent::id, Parent::tenant)))]
    struct Swapped {
        tenant: i64,
        parent: i64,
    }

    #[derive(Table)]
    #[vitreon(foreign_key((tenant, parent), (Parent::tenant, Parent::id)))]
    #[vitreon(foreign_key((tenant, parent), (Parent::id, Parent::tenant)))]
    struct TwoMappings {
        tenant: i64,
        parent: i64,
    }

    #[derive(Schema)]
    #[vitreon(history = root_history)]
    struct Root {
        parent: Parent,
        child: Child,
    }

    #[derive(Schema)]
    #[vitreon(history = root_history)]
    struct Equivalent {
        parent: Parent,
        child: Reordered,
    }

    #[derive(Schema)]
    struct Different {
        parent: Parent,
        child: Swapped,
    }

    #[derive(Schema)]
    struct Both {
        parent: Parent,
        child: TwoMappings,
    }

    fn root_history() -> &'static SchemaHistory {
        static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
        HISTORY.get_or_init(|| SchemaHistory::initial::<Root>(LINEAGE, 1).unwrap())
    }

    let history = root_history();
    let root_lock = history.initialize_lock::<Root>().unwrap();
    let equivalent = SchemaHistory::initial::<Equivalent>(LINEAGE, 1).unwrap();
    assert_eq!(equivalent.point(), history.point());
    assert_eq!(
        equivalent.initialize_lock::<Equivalent>().unwrap(),
        root_lock
    );
    history.verify_schema::<Equivalent>().unwrap();
    assert_eq!(
        history.verify_schema::<Different>(),
        Err(HistoryError::DestinationMismatch)
    );

    let mounted = mount::<Root>(history);
    assert!(matches!(
        Migration::after(mounted.clone(), 2)
            .add_foreign_key("child", ["parent", "tenant"], "parent", ["id", "tenant"])
            .derive(),
        Err(HistoryError::InvalidOperation(0))
    ));
    let both = Migration::after(mounted.clone(), 2)
        .add_foreign_key("child", ["tenant", "parent"], "parent", ["id", "tenant"])
        .finish::<Both>()
        .unwrap();
    let both_reordered = Migration::after(mounted, 2)
        .add_foreign_key("child", ["parent", "tenant"], "parent", ["tenant", "id"])
        .derive()
        .unwrap();
    let both_lock = both.update_lock::<Both>(&root_lock).unwrap();
    assert_eq!(
        both_reordered.update_lock::<Both>(&root_lock).unwrap(),
        both_lock
    );
    let both = SchemaHistory::from_lock(Box::leak(both_lock.clone().into_boxed_slice())).unwrap();
    let different = Migration::after(both, 3)
        .drop_foreign_key("child", ["parent", "tenant"], "parent", ["id", "tenant"])
        .finish::<Different>()
        .unwrap();
    different.update_lock::<Different>(&both_lock).unwrap();

    assert!(
        Migration::after(different, 4)
            .add_foreign_key(
                "child",
                ["tenant", "parent", "tenant"],
                "parent",
                ["tenant", "id"]
            )
            .derive()
            .is_err()
    );

    // The legacy persistent layout retains written order. Versioned metadata
    // uses the canonical pairs, while execution still follows their mapping.
    let legacy =
        db::persistent::Layout::unbound::<Root>(&db::membership::constraints::<Root>(), false)
            .unwrap();
    assert_eq!(
        legacy.definition.constraints[0].columns,
        ["tenant", "parent"]
    );

    block_on(async {
        let root = tempdir().unwrap();
        let target = Target::path(root.path().join("shop"));
        let db = Database::<Root>::create(&target).await.unwrap();
        let parent = prepare(&db, Parent::insert().values(Parent::layout().slots())).await;
        let child = prepare(&db, Child::insert().values(Child::layout().slots())).await;
        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        encoder
            .write(parent.bind(Parent { tenant: 7, id: 42 }).unwrap())
            .unwrap();
        encoder
            .write(
                child
                    .bind(Child {
                        tenant: 7,
                        parent: 42,
                    })
                    .unwrap(),
            )
            .unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        tx.commit().await.unwrap();
        drop(db);

        let equivalent = Database::<Equivalent>::open(&target).await.unwrap();
        assert_eq!(
            read(
                &equivalent,
                Reordered::select((Reordered::tenant, Reordered::parent)),
                ()
            )
            .await,
            [(7, 42)]
        );
        let child = prepare(
            &equivalent,
            Reordered::insert().values(Reordered::layout().slots()),
        )
        .await;
        let mut tx = equivalent.begin().await.unwrap();
        let mut encoder = tx.encoder();
        encoder
            .write(
                child
                    .bind(Reordered {
                        tenant: 42,
                        parent: 7,
                    })
                    .unwrap(),
            )
            .unwrap();
        assert!(matches!(
            tx.submit(encoder.finish()).await,
            Err(db::SubmitError::Aborted(
                ExecutionError::ForeignKeyViolation(_)
            ))
        ));
    });
}

#[test]
fn foreign_key_pairs_follow_column_renames_on_both_sides() {
    #[derive(Table)]
    struct Parent {
        #[vitreon(primary_key)]
        tenant: i64,
        #[vitreon(primary_key)]
        id: i64,
    }

    #[derive(Table)]
    #[vitreon(foreign_key((tenant, parent), (Parent::tenant, Parent::id)))]
    struct Child {
        tenant: i64,
        parent: i64,
    }

    #[derive(Table)]
    struct NewParent {
        #[vitreon(primary_key)]
        tenant: i64,
        #[vitreon(primary_key)]
        z_id: i64,
    }

    #[derive(Table)]
    #[vitreon(foreign_key((parent, a_tenant), (NewParent::z_id, NewParent::tenant)))]
    struct NewChild {
        a_tenant: i64,
        parent: i64,
    }

    #[derive(Table)]
    struct PlainChild {
        a_tenant: i64,
        parent: i64,
    }

    #[derive(Schema)]
    struct Root {
        parent: Parent,
        child: Child,
    }
    #[derive(Schema)]
    struct Renamed {
        parent: NewParent,
        child: NewChild,
    }
    #[derive(Schema)]
    struct Plain {
        parent: NewParent,
        child: PlainChild,
    }

    let root = SchemaHistory::initial::<Root>(LINEAGE, 1).unwrap();
    let root_lock = root.initialize_lock::<Root>().unwrap();
    let renamed = Migration::after(root.clone(), 2)
        .rename_column(Child::tenant, "a_tenant")
        .rename_column(Parent::id, "z_id")
        .finish::<Renamed>()
        .unwrap();
    let renamed_lock = renamed.update_lock::<Renamed>(&root_lock).unwrap();
    let mounted =
        SchemaHistory::from_lock(Box::leak(renamed_lock.clone().into_boxed_slice())).unwrap();
    let plain = Migration::after(mounted, 3)
        .drop_foreign_key(
            "child",
            ["parent", "a_tenant"],
            "parent",
            ["z_id", "tenant"],
        )
        .finish::<Plain>()
        .unwrap();
    plain.update_lock::<Plain>(&renamed_lock).unwrap();

    // A self-reference can contain the renamed column on both sides of the
    // same mapping, so both names must be changed before sorting its pairs.
    #[derive(Table)]
    #[vitreon(foreign_key((a,b), (Self::b,Self::a)))]
    struct SelfRow {
        #[vitreon(primary_key)]
        a: i64,
        #[vitreon(primary_key)]
        b: i64,
    }
    #[derive(Table)]
    #[vitreon(foreign_key((b,z), (Self::z,Self::b)))]
    struct SelfRenamed {
        #[vitreon(primary_key)]
        z: i64,
        #[vitreon(primary_key)]
        b: i64,
    }
    #[derive(Schema)]
    struct SelfRoot {
        rows: SelfRow,
    }
    #[derive(Schema)]
    struct SelfNext {
        rows: SelfRenamed,
    }
    let self_root = SchemaHistory::initial::<SelfRoot>(LINEAGE, 1).unwrap();
    let next = Migration::after(self_root.clone(), 2)
        .rename_column(SelfRow::a, "z")
        .finish::<SelfNext>()
        .unwrap();
    next.update_lock::<SelfNext>(&self_root.initialize_lock::<SelfRoot>().unwrap())
        .unwrap();
}

#[test]
fn historical_version_rejects_a_foreign_key_without_a_unique_target() {
    #[derive(Table)]
    struct Parent {
        #[vitreon(primary_key)]
        id: i64,
    }
    #[derive(Table)]
    struct UnkeyedParent {
        id: i64,
    }
    #[derive(Table)]
    struct Child {
        #[vitreon(references(Parent::id))]
        parent_id: Option<i64>,
    }
    #[derive(Schema)]
    struct Root {
        parent: Parent,
        child: Child,
    }
    let history = SchemaHistory::initial::<Root>(LINEAGE, 1).unwrap();
    let parent = history.table("parent").unwrap();
    assert!(matches!(
        Migration::after(history.clone(), 2)
            .drop_historical_table(parent)
            .create_table::<UnkeyedParent>("parent")
            .derive(),
        Err(HistoryError::DestinationMismatch)
    ));
    assert!(
        Migration::after(history.clone(), 2)
            .drop_foreign_key("child", ["parent_id"], "parent", ["id"])
            .drop_historical_table(parent)
            .create_table::<UnkeyedParent>("parent")
            .derive()
            .is_ok()
    );
    assert!(
        Migration::after(history, 2)
            .drop_foreign_key("child", ["parent_id"], "parent", ["id"])
            .drop_historical_table(parent)
            .create_table::<UnkeyedParent>("parent")
            .add_unique("parent", ["id"])
            .add_foreign_key("child", ["parent_id"], "parent", ["id"])
            .derive()
            .is_ok()
    );
}

#[cfg(feature = "fault-injection")]
mod io_boundary {
    use super::*;
    use std::io::{Read, Seek, SeekFrom, Write};

    #[derive(Schema)]
    #[vitreon(history = long_history)]
    struct LongHistoryShop {
        stock: StockV1,
        facilities: Facility,
    }

    fn long_history() -> &'static SchemaHistory {
        static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
        HISTORY.get_or_init(|| {
            let history = (2..=2_000).fold(history_v1().clone(), |history, version| {
                Migration::after(history, version)
                    .finish::<LongHistoryShop>()
                    .unwrap()
            });
            mount::<LongHistoryShop>(&history)
        })
    }

    thread_local! {
        static SOURCE: std::cell::Cell<Option<&'static SchemaHistory>> = const { std::cell::Cell::new(None) };
        static DESTINATION: std::cell::Cell<Option<&'static SchemaHistory>> = const { std::cell::Cell::new(None) };
    }

    #[derive(Table)]
    struct Recreated {
        #[vitreon(primary_key)]
        id: i64,
    }

    #[derive(Schema)]
    #[vitreon(history = churn_source)]
    struct ChurnSource {
        item: Recreated,
    }

    #[derive(Schema)]
    #[vitreon(history = churn_destination)]
    struct ChurnDestination {
        item: Recreated,
    }

    fn churn_source() -> &'static SchemaHistory {
        SOURCE.with(|history| history.get().unwrap())
    }

    fn churn_destination() -> &'static SchemaHistory {
        DESTINATION.with(|history| history.get().unwrap())
    }

    #[derive(Table)]
    struct HistoricFill {
        #[vitreon(primary_key)]
        id: i64,
        label: String,
    }

    #[derive(Schema)]
    #[vitreon(history = churn_destination)]
    struct CurrentFill {
        item: HistoricFill,
    }

    #[test]
    fn mounted_descriptor_excludes_earlier_backfill_literals() {
        block_on(async {
            let directory = tempdir().unwrap();
            let root = SchemaHistory::initial::<ChurnSource>(LINEAGE, 1).unwrap();
            let old_table = root.table("item").unwrap();
            let v2 = Migration::after(root, 2)
                .add_historical_column(old_table, "old_label", "x".repeat(2_000_000))
                .derive()
                .unwrap();
            let old_column = v2.column::<String>("item", "old_label").unwrap();
            let v3 = Migration::after(v2, 3)
                .rename_column(old_column, "label")
                .finish::<CurrentFill>()
                .unwrap();
            let lock = v3.initialize_lock::<CurrentFill>().unwrap();
            let descriptor_len = u64::from_le_bytes(lock[8..16].try_into().unwrap());
            assert!(descriptor_len < 4_096);
            assert!(lock.len() > 2_000_000);
            let mounted = SchemaHistory::from_lock(Box::leak(lock.into_boxed_slice())).unwrap();
            DESTINATION.with(|slot| slot.set(Some(Box::leak(Box::new(mounted)))));
            let target = Target::path(directory.path().join("fill"));
            drop(Database::<CurrentFill>::create(&target).await.unwrap());
            let db = Database::<CurrentFill>::open_read_only(&target)
                .await
                .unwrap();
            assert!(db::persistence_testing::bytes_read(&db) < 8_192);
        });
    }

    async fn allocate<S: Schema, I>(db: &Database<S>)
    where
        db::IdentityInsert<Recreated>: db::OperationFor<S, (), I>,
    {
        let prepared = prepare(db, Recreated::insert().generated_identity::<(), _>(())).await;
        let mut transaction = db.begin().await.unwrap();
        let mut encoder = transaction.encoder();
        let result = encoder.write(prepared.bind(()).unwrap()).unwrap();
        transaction.submit(encoder.finish()).await.unwrap();
        assert_eq!(
            transaction.commit().await.unwrap().output(result).unwrap(),
            1
        );
    }

    #[test]
    fn ordinary_open_read_size_excludes_retired_identity_reservations() {
        block_on(async {
            let root = tempdir().unwrap();
            let target = Target::path(root.path().join("churn"));
            let history = SchemaHistory::initial::<ChurnSource>(LINEAGE, 1).unwrap();
            SOURCE.with(|slot| slot.set(Some(Box::leak(Box::new(history)))));
            let db = Database::<ChurnSource>::create(&target).await.unwrap();
            allocate(&db).await;
            drop(db);
            let db = Database::<ChurnSource>::open_read_only(&target)
                .await
                .unwrap();
            let initial_bytes = db::persistence_testing::bytes_read(&db);
            drop(db);
            for version in 2..=32 {
                let current = churn_source();
                let next = Migration::after(current.clone(), version)
                    .drop_historical_table(current.table("item").unwrap())
                    .create_table::<Recreated>("item")
                    .derive()
                    .unwrap();
                DESTINATION.with(|slot| slot.set(Some(Box::leak(Box::new(next)))));
                let db = Database::<ChurnDestination>::migrate_from::<ChurnSource>(&target)
                    .await
                    .unwrap();
                allocate(&db).await;
                drop(db);
                SOURCE.with(|slot| slot.set(Some(churn_destination())));
            }
            let db = Database::<ChurnSource>::open_read_only(&target)
                .await
                .unwrap();
            let current_bytes = db::persistence_testing::bytes_read(&db);
            assert!(
                current_bytes < initial_bytes + 512,
                "{initial_bytes} initial bytes, {current_bytes} after churn"
            );
        });
    }

    #[test]
    fn incompatible_open_leaves_pending_recovery_evidence_intact() {
        block_on(async {
            let root = tempdir().unwrap();
            let path = root.path().join("shop");
            let target = Target::path(&path);
            let db = Database::<ShopV1>::create(&target).await.unwrap();
            db::persistence_testing::observe(&db, |point| {
                if point == db::persistence_testing::FaultPoint::BeforePublish {
                    return Err(std::io::Error::other("injected interruption"));
                }
                Ok(())
            });
            let prepared = prepare(
                &db,
                StockV1::insert().generated_identity(StockV1IdentityValues {
                    available: ParamLayout::<i64>::new().slots(),
                }),
            )
            .await;
            let mut transaction = db.begin().await.unwrap();
            let mut encoder = transaction.encoder();
            encoder.write(prepared.bind(41_i64).unwrap()).unwrap();
            transaction.submit(encoder.finish()).await.unwrap();
            assert!(transaction.commit().await.is_err());
            drop(db);

            let before = files(&path);
            assert!(matches!(
                Database::<ShopV2>::open(&target).await,
                Err(OpenError::SchemaMismatch)
            ));
            assert_eq!(files(&path), before);
            assert!(matches!(
                Database::<ShopV1>::open_read_only(&target).await,
                Err(OpenError::Storage(StorageError::RecoveryRequired))
            ));
            let recovered = Database::<EquivalentShop>::open(&target).await.unwrap();
            assert!(
                read(&recovered, ReorderedStock::select(ReorderedStock::sku), ())
                    .await
                    .is_empty()
            );
        });
    }

    #[test]
    fn open_checks_the_history_header_without_reading_the_record_body() {
        block_on(async {
            let root = tempdir().unwrap();
            let path = root.path().join("shop");
            let target = Target::path(&path);
            drop(Database::<LongHistoryShop>::create(&target).await.unwrap());

            let db = Database::<LongHistoryShop>::open_read_only(&target)
                .await
                .unwrap();
            let ordinary_bytes = db::persistence_testing::bytes_read(&db);
            assert!(
                ordinary_bytes < 8_192,
                "{ordinary_bytes} bytes read at open"
            );
            assert!(db.audit_schema_history().await.unwrap());
            let audited_bytes = db::persistence_testing::bytes_read(&db) - ordinary_bytes;
            assert!(
                audited_bytes > 100_000,
                "{audited_bytes} bytes read during audit"
            );
            drop(db);

            let snapshot = path.join("snapshot-0");
            let mut file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(snapshot)
                .unwrap();
            file.seek(SeekFrom::Start(100)).unwrap();
            let mut original = [0];
            file.read_exact(&mut original).unwrap();
            file.seek(SeekFrom::Start(100)).unwrap();
            file.write_all(&[original[0] ^ 1]).unwrap();
            let db = Database::<LongHistoryShop>::open_read_only(&target)
                .await
                .unwrap();
            assert!(matches!(
                db.audit_schema_history().await,
                Err(StorageError::Corruption { .. })
            ));
            assert!(db.begin().await.is_err());
        });
    }
}
