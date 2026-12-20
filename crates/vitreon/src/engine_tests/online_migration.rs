use std::{num::NonZeroUsize, sync::OnceLock, time::Duration};

use db::{
    Admin, Batch, BeginError, Database, ExecutionError, Migration, MigrationError, MigrationPlan,
    MigrationStatus, ParamLayout, Params, Pipeline, PipelineDescriptor, Prepared, Schema,
    SchemaHistory, StreamOptions, SubmitError, Table, Target, Transaction, Uuid,
};
use futures::{FutureExt, executor::block_on};

#[derive(Table)]
struct StockV1 {
    #[vitreon(primary_key)]
    id: i64,
    quantity: i64,
}

#[derive(Table)]
struct StockV2 {
    #[vitreon(primary_key)]
    id: i64,
    on_hand: i64,
}

#[derive(Table)]
struct NoteV1 {
    #[vitreon(primary_key)]
    id: i64,
    text: String,
}

#[derive(Table)]
struct NoteV2 {
    text: String,
    #[vitreon(primary_key)]
    id: i64,
}

#[derive(Schema)]
#[vitreon(history = history_v1)]
#[allow(dead_code)]
struct V1 {
    stock: StockV1,
    notes: NoteV1,
}

#[derive(Schema)]
#[vitreon(history = history_v2)]
#[allow(dead_code)]
struct V2 {
    stock: StockV2,
    notes: NoteV2,
}

#[derive(Schema)]
#[vitreon(history = history_v1)]
#[allow(dead_code)]
struct V1Alias {
    stock: StockV1,
    notes: NoteV2,
}

fn history_v1() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| {
        SchemaHistory::initial::<V1>(
            Uuid::from_bytes([0, 0, 0, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 55]),
            1,
        )
        .unwrap()
    })
}

fn history_v2() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| {
        Migration::after(history_v1().clone(), 2)
            .rename_column(StockV1::quantity, "on_hand")
            .finish::<V2>()
            .unwrap()
    })
}

async fn prepare<S: Schema, P: Params, O: db::OperationFor<S, P, I>, I>(
    db: &Database<S>,
    operation: O,
) -> Prepared<S, P, O> {
    db.prepare(&Pipeline::new(PipelineDescriptor {
        operation,
        params: ParamLayout::new(),
    }))
    .await
    .unwrap()
}

async fn write<S: Schema, P: Params, O: db::WriteOperation>(
    tx: &mut Transaction<S>,
    command: &Prepared<S, P, O>,
    params: P,
) {
    let mut encoder = tx.encoder();
    encoder.write(command.bind(params).unwrap()).unwrap();
    tx.submit(encoder.finish()).await.unwrap();
}

async fn read<S: Schema, P: Params, O: db::ReadOperation>(
    tx: &mut Transaction<S>,
    command: &Prepared<S, P, O>,
    params: P,
) -> Vec<O::Row> {
    let mut encoder = tx.encoder();
    let ticket = encoder.read(command.bind(params).unwrap()).unwrap();
    tx.submit(encoder.finish()).await.unwrap();
    let mut rows = tx.readback(ticket).await.unwrap();
    let mut output = Vec::new();
    while let Some(row) = rows.try_next().await.unwrap() {
        output.push(row);
    }
    output
}

#[test]
fn schema_gate_drains_a_stream_and_rebinds_only_unchanged_tables() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let target = Target::path(dir.path().join("store"));
        let db = Database::<V1>::create(&target).await.unwrap();
        let insert_stock = prepare(&db, StockV1::insert().batch()).await;
        let select_stock = prepare(&db, StockV1::select(StockV1::quantity)).await;
        let insert_note = prepare(&db, NoteV1::insert().batch()).await;
        let mut seed = db.begin().await.unwrap();
        write(
            &mut seed,
            &insert_stock,
            Batch::new(vec![StockV1 {
                id: 1,
                quantity: 41,
            }]),
        )
        .await;
        seed.commit().await.unwrap();

        let mut affected = db.begin().await.unwrap();
        let mut encoder = affected.encoder();
        let ticket = encoder
            .read_batched(
                select_stock.bind(()).unwrap(),
                StreamOptions::new(NonZeroUsize::MIN, 10),
            )
            .unwrap();
        affected.submit(encoder.finish()).await.unwrap();
        let mut rows = affected.readback_batched(ticket).await.unwrap();
        assert_eq!(rows.try_next().await.unwrap(), Some(41));

        let admin = db.admin();
        let alias = admin.typed::<V1Alias>().await.unwrap();
        assert_eq!(alias.table_id::<NoteV2>(), db.table_id::<NoteV1>());
        assert_eq!(alias.column_id(NoteV2::text), db.column_id(NoteV1::text));
        drop(alias);
        let plan = MigrationPlan::from(history_v1()).then::<V2>().unwrap();
        let token = admin.request(&plan).await.unwrap();
        let equivalent = admin.request(&plan).await.unwrap();
        assert!(matches!(
            admin
                .migrate(&plan.clone().wait_timeout(Duration::ZERO), &token)
                .await,
            Err(MigrationError::WaitTimeout)
        ));
        assert_eq!(
            admin.status(&token).await.unwrap(),
            MigrationStatus::NotApplied
        );
        assert!(matches!(
            admin.typed::<V2>().await,
            Err(db::OpenError::SchemaMismatch)
        ));
        assert_eq!(rows.try_next().await.unwrap(), None);
        drop(rows);
        affected.commit().await.unwrap();

        let mut unrelated = db.begin().await.unwrap();
        let mut touches_changed_after_cutover = db.begin().await.unwrap();
        assert_eq!(
            admin.migrate(&plan, &token).await.unwrap(),
            MigrationStatus::Reached { recorded: true }
        );
        assert!(matches!(db.begin().await, Err(BeginError::SchemaChanged)));
        let mut encoder = touches_changed_after_cutover.encoder();
        encoder.read(select_stock.bind(()).unwrap()).unwrap();
        assert!(matches!(
            touches_changed_after_cutover.submit(encoder.finish()).await,
            Err(SubmitError::Aborted(ExecutionError::SchemaChanged))
        ));
        drop(touches_changed_after_cutover);

        write(
            &mut unrelated,
            &insert_note,
            Batch::new(vec![NoteV1 {
                id: 7,
                text: "kept".into(),
            }]),
        )
        .await;
        unrelated.commit().await.unwrap();
        assert_eq!(
            admin.status(&equivalent).await.unwrap(),
            MigrationStatus::Reached { recorded: false }
        );
        let next = admin.typed::<V2>().await.unwrap();
        let select_notes = prepare(&next, NoteV2::select((NoteV2::id, NoteV2::text))).await;
        let by_value = ParamLayout::<i64>::new();
        let lookup = prepare(
            &next,
            db::Query::lookup(StockV2::on_hand, by_value.slots()).select(StockV2::id),
        )
        .await;
        let mut inspect = next.begin().await.unwrap();
        assert_eq!(
            read(&mut inspect, &select_notes, ()).await,
            [(7, "kept".into())]
        );
        assert_eq!(read(&mut inspect, &lookup, 41_i64).await, [1]);
        drop((inspect, next, admin, db));

        let recovered = Admin::open(&target).await.unwrap();
        assert_eq!(
            recovered.status(&token).await.unwrap(),
            MigrationStatus::Reached { recorded: true }
        );
        assert_eq!(
            recovered.status(&equivalent).await.unwrap(),
            MigrationStatus::Reached { recorded: false }
        );
        assert_eq!(
            recovered.migrate(&plan, &token).await.unwrap(),
            MigrationStatus::Reached { recorded: true }
        );
    });
}

#[derive(Schema)]
#[vitreon(history = transform_history)]
#[allow(dead_code)]
struct Scaled {
    stock: StockV2,
    notes: NoteV2,
}

#[derive(Table)]
struct CheckedStock {
    #[vitreon(primary_key)]
    id: i64,
    #[vitreon(check(le(100)))]
    on_hand: i64,
}

#[derive(Schema)]
#[vitreon(history = checked_history)]
#[allow(dead_code)]
struct Checked {
    stock: CheckedStock,
    notes: NoteV2,
}

fn transform_history() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| {
        Migration::after(history_v1().clone(), 2)
            .rename_column(StockV1::quantity, "on_hand")
            .transform(&scale(false, || Ok(())))
            .finish::<Scaled>()
            .unwrap()
    })
}

fn checked_history() -> &'static SchemaHistory {
    static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
    HISTORY.get_or_init(|| {
        Migration::after(transform_history().clone(), 3)
            .add_check("stock", Migration::check_column::<i64>("on_hand").le(100))
            .finish::<Checked>()
            .unwrap()
    })
}

#[derive(Params)]
struct StockUpdate {
    id: i64,
    on_hand: i64,
}

fn scale(
    reversed: bool,
    after_writes: impl Fn() -> Result<(), db::TransformError>
    + std::panic::RefUnwindSafe
    + Send
    + Sync
    + 'static,
) -> db::Transform<Scaled> {
    use db::table::TableOperations;

    let mut declaration =
        db::TransformBuilder::<Scaled>::new("scale-stock", 1, db::TransformLimits::new(30, 10))
            .unwrap();
    let row_order = if reversed {
        StockV2::id.desc()
    } else {
        StockV2::id.asc()
    };
    let select = Pipeline::new(PipelineDescriptor {
        operation: StockV2::select((StockV2::id, StockV2::on_hand)).order_by(row_order),
        params: ParamLayout::<()>::new(),
    });
    let input = declaration.input(&select, ()).unwrap();
    let count = Pipeline::new(PipelineDescriptor {
        operation: StockV2::query().aggregate().select(db::Group::count_all()),
        params: ParamLayout::<()>::new(),
    });
    let count = declaration.input(&count, ()).unwrap();
    let params = ParamLayout::<StockUpdate>::new();
    let update = Pipeline::new(PipelineDescriptor {
        operation: StockV2::update()
            .set(StockV2::on_hand, params.slots().on_hand)
            .filter_key(db::PointKey::<StockV2>::primary((params.slots().id, ()))),
        params,
    });
    let output = declaration.output(&update).unwrap();
    declaration
        .finish(
            (count, input, output),
            move |context, (count, input, output)| {
                let mut counts = context.rows(count)?;
                let expected = counts.try_next()?.expect("one ungrouped aggregate");
                assert_eq!(counts.try_next()?, None);

                let mut rows = context.rows(input)?;
                let mut seen = 0;
                while let Some((id, on_hand)) = rows.try_next()? {
                    context.write(
                        &output,
                        StockUpdate {
                            id,
                            on_hand: on_hand * 2,
                        },
                    )?;
                    seen += 1;
                }
                assert_eq!(seen, expected);
                after_writes()
            },
        )
        .unwrap()
}

#[test]
fn transform_finish_rejects_declarations_from_a_different_builder() {
    let limits = db::TransformLimits::new(10, 10);
    let mut first = db::TransformBuilder::<Scaled>::new("first", 1, limits).unwrap();
    let second = db::TransformBuilder::<Scaled>::new("second", 1, limits).unwrap();
    let query = Pipeline::new(PipelineDescriptor {
        operation: StockV2::select(StockV2::on_hand),
        params: ParamLayout::<()>::new(),
    });
    let input = first.input(&query, ()).unwrap();
    assert!(matches!(
        second.finish(input, |_, _| Ok(())),
        Err(db::TransformError::WrongRegistration)
    ));
}

async fn seed_stock(db: &Database<V1>, quantity: i64) {
    let insert = prepare(db, StockV1::insert().batch()).await;
    let mut tx = db.begin().await.unwrap();
    write(
        &mut tx,
        &insert,
        Batch::new(vec![StockV1 { id: 1, quantity }]),
    )
    .await;
    tx.commit().await.unwrap();
}

#[test]
fn row_lock_and_migration_wait_cycle_aborts_only_the_migration() {
    block_on(row_lock_cycle(false));
}

#[test]
fn migration_cycle_follows_the_preceding_waiter_after_lock_handoff() {
    block_on(row_lock_cycle(true));
}

// Pending status alone does not imply that the worker has closed admission.
// A transaction already using stock keeps the gate closed once observed.
async fn wait_for_stock_gate(db: &Database<V1>) {
    let stock = prepare(db, StockV1::select(StockV1::quantity)).await;
    let start = std::time::Instant::now();
    loop {
        let mut probe = db.begin().await.unwrap();
        if read(&mut probe, &stock, ()).now_or_never().is_none() {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "stock gate never closed"
        );
        std::thread::yield_now();
    }
}

async fn row_lock_cycle(queued: bool) {
    let dir = tempfile::tempdir().unwrap();
    let target = Target::path(dir.path().join("store"));
    let db = Database::<V1>::create(&target).await.unwrap();
    seed_stock(&db, 20).await;
    let insert = prepare(&db, NoteV1::insert().batch()).await;
    let mut seed = db.begin().await.unwrap();
    write(
        &mut seed,
        &insert,
        Batch::new(vec![
            NoteV1 {
                id: 1,
                text: "first".into(),
            },
            NoteV1 {
                id: 2,
                text: "second".into(),
            },
        ]),
    )
    .await;
    seed.commit().await.unwrap();

    let stock = prepare(&db, StockV1::select(StockV1::quantity)).await;
    let lock = prepare(
        &db,
        NoteV1::select(NoteV1::id)
            .filter(NoteV1::id.eq(ParamLayout::<i64>::new().slots()))
            .for_update(),
    )
    .await;
    let mut existing = db.begin().await.unwrap();
    assert_eq!(read(&mut existing, &stock, ()).await, [20]);
    let mut holder = db.begin().await.unwrap();
    let mut waiting = Box::pin(read(&mut existing, &lock, 1_i64));
    let last_note = if queued { 2 } else { 1 };
    assert_eq!(read(&mut holder, &lock, last_note).await, [last_note]);
    let mut predecessor = if queued {
        let mut original = db.begin().await.unwrap();
        assert_eq!(read(&mut original, &lock, 1).await, [1]);
        let mut predecessor = db.begin().await.unwrap();
        let mut first = Box::pin(read(&mut predecessor, &lock, 1));
        assert!(first.as_mut().now_or_never().is_none());
        assert!(waiting.as_mut().now_or_never().is_none());
        original.commit().await.unwrap();
        // The product tracks actual holders and wakes both waiters. Schedule the
        // first one explicitly so that it owns note 1 while waiting on note 2.
        assert_eq!(first.now_or_never().unwrap(), [1]);
        Some(predecessor)
    } else {
        None
    };
    let mut next = predecessor.as_mut().map(|tx| Box::pin(read(tx, &lock, 2)));
    if let Some(next) = &mut next {
        assert!(next.as_mut().now_or_never().is_none());
    }

    let admin = db.admin();
    let plan = MigrationPlan::from(history_v1()).then::<V2>().unwrap();
    let token = admin.request(&plan).await.unwrap();
    let mut migration = Box::pin(admin.migrate(&plan, &token));
    assert!(migration.as_mut().now_or_never().is_none());
    wait_for_stock_gate(&db).await;

    // The cycle runs through existing, the optional predecessor, and holder.
    assert!(waiting.as_mut().now_or_never().is_none());
    let mut blocked = Box::pin(read(&mut holder, &stock, ()));
    assert!(blocked.as_mut().now_or_never().is_none());
    assert!(matches!(migration.await, Err(MigrationError::Deadlock)));
    assert_eq!(
        admin.status(&token).await.unwrap(),
        MigrationStatus::NotApplied
    );
    assert_eq!(blocked.now_or_never().unwrap(), [20]);
    holder.commit().await.unwrap();
    if let Some(rows) = next.map(|wait| wait.now_or_never().unwrap()) {
        assert_eq!(rows, [2]);
        assert!(waiting.as_mut().now_or_never().is_none());
    }
    if let Some(predecessor) = predecessor {
        predecessor.commit().await.unwrap();
    }
    assert_eq!(waiting.now_or_never().unwrap(), [1]);
    existing.commit().await.unwrap();
    assert_eq!(
        admin.migrate(&plan, &token).await.unwrap(),
        MigrationStatus::Reached { recorded: true }
    );
}

#[test]
fn existing_transaction_reuses_stock_but_a_second_target_closes_a_cycle() {
    #[derive(Schema)]
    #[vitreon(history = both_targets)]
    #[allow(dead_code)]
    struct BothTargets {
        stock: StockV2,
        memos: NoteV2,
    }

    fn both_targets() -> &'static SchemaHistory {
        static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
        HISTORY.get_or_init(|| {
            Migration::after(history_v1().clone(), 2)
                .rename_column(StockV1::quantity, "on_hand")
                .rename_table::<NoteV1>("memos")
                .finish::<BothTargets>()
                .unwrap()
        })
    }

    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let target = Target::path(dir.path().join("store"));
        let db = Database::<V1>::create(&target).await.unwrap();
        let insert = prepare(&db, StockV1::insert().batch()).await;
        let stock = prepare(&db, StockV1::select(StockV1::quantity)).await;
        let notes = prepare(&db, NoteV1::select(NoteV1::id)).await;
        let mut tx = db.begin().await.unwrap();
        write(
            &mut tx,
            &insert,
            Batch::new(vec![StockV1 {
                id: 1,
                quantity: 23,
            }]),
        )
        .await;
        let admin = db.admin();
        let plan = MigrationPlan::from(history_v1())
            .then::<BothTargets>()
            .unwrap();
        let token = admin.request(&plan).await.unwrap();
        let mut migration = Box::pin(admin.migrate(&plan, &token));
        assert!(migration.as_mut().now_or_never().is_none());
        wait_for_stock_gate(&db).await;
        assert_eq!(read(&mut tx, &stock, ()).now_or_never().unwrap(), [23]);
        let mut second = Box::pin(read(&mut tx, &notes, ()));
        assert!(second.as_mut().now_or_never().is_none());
        assert!(matches!(migration.await, Err(MigrationError::Deadlock)));
        assert_eq!(
            admin.status(&token).await.unwrap(),
            MigrationStatus::NotApplied
        );
        assert!(second.now_or_never().unwrap().is_empty());
        tx.commit().await.unwrap();

        assert_eq!(
            admin.migrate(&plan, &token).await.unwrap(),
            MigrationStatus::Reached { recorded: true }
        );
        let current = admin.typed::<BothTargets>().await.unwrap();
        let stock = prepare(&current, StockV2::select(StockV2::on_hand)).await;
        let mut inspect = current.begin().await.unwrap();
        assert_eq!(read(&mut inspect, &stock, ()).await, [23]);
    });
}

#[test]
fn blocked_transform_allows_unrelated_commits_and_publishes_all_versions_together() {
    use std::{
        future::Future,
        pin::pin,
        sync::{Mutex, mpsc},
        task::Context,
        thread,
    };

    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let target = Target::path(dir.path().join("store"));
        let db = Database::<V1>::create(&target).await.unwrap();
        seed_stock(&db, 20).await;
        let select_stock = prepare(&db, StockV1::select(StockV1::quantity)).await;
        let insert_note = prepare(&db, NoteV1::insert().batch()).await;
        let admin = db.admin();

        let (entered, started) = mpsc::channel();
        let (finish, released) = mpsc::channel();
        let released = Mutex::new(released);
        let callback = scale(false, move || {
            entered.send(()).unwrap();
            released
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
            Ok(())
        });
        let plan = MigrationPlan::from(history_v1())
            .then_with(&[callback])
            .unwrap()
            .then::<Checked>()
            .unwrap();
        let token = admin.request(&plan).await.unwrap();
        let migrate = {
            let admin = admin.clone();
            thread::spawn(move || block_on(admin.migrate(&plan, &token)))
        };

        started.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            admin.status(&token).await.unwrap(),
            MigrationStatus::Pending
        );
        assert!(matches!(
            admin.typed::<Scaled>().await,
            Err(db::OpenError::SchemaMismatch)
        ));
        assert!(matches!(
            admin.typed::<Checked>().await,
            Err(db::OpenError::SchemaMismatch)
        ));
        let mut blocked_tx = db.begin().await.unwrap();
        let mut encoder = blocked_tx.encoder();
        encoder.read(select_stock.bind(()).unwrap()).unwrap();
        let mut blocked = pin!(blocked_tx.submit(encoder.finish()));
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert!(blocked.as_mut().poll(&mut cx).is_pending());

        let mut unrelated = db.begin().await.unwrap();
        write(
            &mut unrelated,
            &insert_note,
            Batch::new(vec![NoteV1 {
                id: 3,
                text: "during migration".into(),
            }]),
        )
        .await;
        unrelated.commit().await.unwrap();

        finish.send(()).unwrap();
        assert_eq!(
            migrate.join().unwrap().unwrap(),
            MigrationStatus::Reached { recorded: true }
        );
        assert!(matches!(
            blocked.await,
            Err(SubmitError::Aborted(ExecutionError::SchemaChanged))
        ));
        let db = admin.typed::<Checked>().await.unwrap();
        let by_value = ParamLayout::<i64>::new();
        let lookup = prepare(
            &db,
            db::Query::lookup(CheckedStock::on_hand, by_value.slots()).select(CheckedStock::id),
        )
        .await;
        let notes = prepare(&db, NoteV2::select(NoteV2::text)).await;
        let mut inspect = db.begin().await.unwrap();
        assert_eq!(read(&mut inspect, &lookup, 40_i64).await, [1]);
        assert!(read(&mut inspect, &lookup, 20_i64).await.is_empty());
        assert_eq!(read(&mut inspect, &notes, ()).await, ["during migration"]);
        assert_eq!(db.schema_point().unwrap().version(), 3);
    });
}

#[test]
fn panic_after_transform_writes_rolls_back_and_allows_the_same_request_to_retry() {
    use std::sync::atomic::{AtomicBool, Ordering};

    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let target = Target::path(dir.path().join("store"));
        let db = Database::<V1>::create(&target).await.unwrap();
        seed_stock(&db, 20).await;
        let admin = db.admin();
        let first = AtomicBool::new(true);
        let callback = scale(false, move || {
            if first.swap(false, Ordering::Relaxed) {
                panic!("injected panic after staging the doubled stock");
            }
            Ok(())
        });
        let plan = MigrationPlan::from(history_v1())
            .then_with(&[callback])
            .unwrap()
            .then::<Checked>()
            .unwrap();
        let token = admin.request(&plan).await.unwrap();
        assert!(matches!(
            admin.migrate(&plan, &token).await,
            Err(MigrationError::Transform { name, error: db::TransformError::Panicked })
                if name == "scale-stock"
        ));
        assert_eq!(
            admin.status(&token).await.unwrap(),
            MigrationStatus::NotApplied
        );
        assert!(matches!(
            admin.typed::<Scaled>().await,
            Err(db::OpenError::SchemaMismatch)
        ));
        assert!(matches!(
            admin.typed::<Checked>().await,
            Err(db::OpenError::SchemaMismatch)
        ));
        let stock = prepare(&db, StockV1::select(StockV1::quantity)).await;
        let mut tx = db.begin().await.unwrap();
        assert_eq!(read(&mut tx, &stock, ()).now_or_never().unwrap(), [20]);
        tx.commit().await.unwrap();

        assert_eq!(
            admin.migrate(&plan, &token).await.unwrap(),
            MigrationStatus::Reached { recorded: true }
        );
        drop((admin, db));
        let current = Database::<Checked>::open(&target).await.unwrap();
        let stock = prepare(&current, CheckedStock::select(CheckedStock::on_hand)).await;
        let mut inspect = current.begin().await.unwrap();
        assert_eq!(read(&mut inspect, &stock, ()).await, [40]);
    });
}

#[test]
fn later_constraint_failure_discards_prior_transforms_and_keeps_source_usable() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let target = Target::path(dir.path().join("store"));
        let db = Database::<V1>::create(&target).await.unwrap();
        seed_stock(&db, 60).await;
        let admin = db.admin();
        assert!(matches!(
            MigrationPlan::from(history_v1()).then::<Scaled>(),
            Err(MigrationError::TransformRegistration)
        ));
        assert!(matches!(
            MigrationPlan::from(history_v1()).then_with(&[scale(true, || Ok(()))]),
            Err(MigrationError::TransformRegistration)
        ));
        let plan = MigrationPlan::from(history_v1())
            .then_with(&[scale(false, || Ok(()))])
            .unwrap()
            .then::<Checked>()
            .unwrap();
        let token = admin.request(&plan).await.unwrap();
        assert!(matches!(
            admin.migrate(&plan, &token).await,
            Err(MigrationError::Data(ExecutionError::CheckViolation(
                "CheckedStock(on_hand) le(100)"
            )))
        ));
        assert_eq!(
            admin.status(&token).await.unwrap(),
            MigrationStatus::NotApplied
        );
        let source = admin.typed::<V1>().await.unwrap();
        let read_quantity = prepare(&source, StockV1::select(StockV1::quantity)).await;
        let mut inspect = source.begin().await.unwrap();
        assert_eq!(read(&mut inspect, &read_quantity, ()).await, [60]);
        inspect.commit().await.unwrap();
        assert!(matches!(
            admin.typed::<Scaled>().await,
            Err(db::OpenError::SchemaMismatch)
        ));
        let mut usable = source.begin().await.unwrap();
        let insert = prepare(&source, StockV1::insert().batch()).await;
        write(
            &mut usable,
            &insert,
            Batch::new(vec![StockV1 {
                id: 2,
                quantity: 12,
            }]),
        )
        .await;
        usable.commit().await.unwrap();
    });
}

#[cfg(feature = "fault-injection")]
#[test]
fn lost_completion_response_recovers_its_receipt_without_reapplying_transform() {
    use db::persistence_testing::{self, FaultPoint};
    use std::{
        io,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let target = Target::path(dir.path().join("store"));
        let db = Database::<V1>::create(&target).await.unwrap();
        seed_stock(&db, 20).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let plan = MigrationPlan::from(history_v1())
            .then_with(&[scale(false, move || {
                seen.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })])
            .unwrap();
        let admin = db.admin();
        let token = admin.request(&plan).await.unwrap();
        persistence_testing::observe(&db, |point| {
            if point == FaultPoint::BeforeResponse {
                Err(io::Error::other("lost completion response"))
            } else {
                Ok(())
            }
        });
        assert!(matches!(
            admin.migrate(&plan, &token).await,
            Err(MigrationError::OutcomeUnknown(_))
        ));
        drop((admin, db));

        let admin = Admin::open(&target).await.unwrap();
        assert_eq!(
            admin.status(&token).await.unwrap(),
            MigrationStatus::Reached { recorded: true }
        );
        assert_eq!(
            admin.migrate(&plan, &token).await.unwrap(),
            MigrationStatus::Reached { recorded: true }
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let db = admin.typed::<Scaled>().await.unwrap();
        let read_stock = prepare(&db, StockV2::select(StockV2::on_hand)).await;
        let mut inspect = db.begin().await.unwrap();
        assert_eq!(read(&mut inspect, &read_stock, ()).await, [40]);
    });
}

#[test]
fn dropping_the_migration_future_keeps_its_gate_until_callback_exit() {
    use std::{
        future::Future,
        sync::{Mutex, mpsc},
        task::Context,
    };

    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let target = Target::path(dir.path().join("store"));
        let db = Database::<V1>::create(&target).await.unwrap();
        seed_stock(&db, 20).await;
        let select_stock = prepare(&db, StockV1::select(StockV1::quantity)).await;
        let admin = db.admin();
        let (entered, started) = mpsc::channel();
        let (finish, released) = mpsc::channel();
        let released = Mutex::new(released);
        let callback = scale(false, move || {
            entered.send(()).unwrap();
            released
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
            Ok(())
        });
        let plan = MigrationPlan::from(history_v1())
            .then_with(&[callback])
            .unwrap();
        let token = admin.request(&plan).await.unwrap();
        let mut migration = Box::pin(admin.migrate(&plan, &token));
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert!(migration.as_mut().poll(&mut cx).is_pending());
        started.recv_timeout(Duration::from_secs(10)).unwrap();
        drop(migration);

        assert_eq!(
            admin.status(&token).await.unwrap(),
            MigrationStatus::Pending
        );
        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        let ticket = encoder.read(select_stock.bind(()).unwrap()).unwrap();
        let mut waiting = Box::pin(tx.submit(encoder.finish()));
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        finish.send(()).unwrap();
        waiting.await.unwrap();
        assert_eq!(
            admin.status(&token).await.unwrap(),
            MigrationStatus::NotApplied
        );
        let mut rows = tx.readback(ticket).await.unwrap();
        assert_eq!(rows.try_next().await.unwrap(), Some(20));
    });
}

#[cfg(feature = "fault-injection")]
#[test]
fn closed_migration_checks_expected_source_before_recovery() {
    use db::persistence_testing::{self, FaultPoint};
    use std::{fs, io};

    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let target = Target::path(&path);
        let db = Database::<V1>::create(&target).await.unwrap();
        persistence_testing::observe(&db, |point| {
            if point == FaultPoint::BeforePublish {
                Err(io::Error::other("interrupted publication"))
            } else {
                Ok(())
            }
        });
        let insert = prepare(&db, StockV1::insert().batch()).await;
        let mut tx = db.begin().await.unwrap();
        write(
            &mut tx,
            &insert,
            Batch::new(vec![StockV1 {
                id: 1,
                quantity: 20,
            }]),
        )
        .await;
        assert!(tx.commit().await.is_err());
        drop(db);

        let intent = path.join("INTENT");
        let before = fs::read(&intent).unwrap();
        assert!(matches!(
            Database::<Checked>::migrate(&target, transform_history()).await,
            Err(MigrationError::Source(db::OpenError::SchemaMismatch))
        ));
        assert_eq!(fs::read(intent).unwrap(), before);
        let admin = Admin::open(&target).await.unwrap();
        assert!(admin.typed::<V1>().await.is_ok());
    });
}

#[test]
fn new_foreign_key_invalidates_writes_from_old_handles_on_both_ends() {
    use db::table::TableOperations;

    #[derive(Table)]
    struct Parent {
        #[vitreon(primary_key)]
        id: i64,
    }

    #[derive(Table)]
    struct Child {
        #[vitreon(primary_key)]
        id: i64,
        parent: i64,
    }

    #[derive(Table)]
    struct ConstrainedChild {
        #[vitreon(primary_key)]
        id: i64,
        #[vitreon(references(Parent::id))]
        parent: i64,
    }

    #[derive(Schema)]
    #[vitreon(history = before)]
    #[allow(dead_code)]
    struct Before {
        parents: Parent,
        children: Child,
    }

    #[derive(Schema)]
    #[vitreon(history = after)]
    #[allow(dead_code)]
    struct After {
        parents: Parent,
        children: ConstrainedChild,
    }

    fn before() -> &'static SchemaHistory {
        static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
        HISTORY.get_or_init(|| {
            SchemaHistory::initial::<Before>(
                Uuid::from_bytes([0, 0, 0, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 72]),
                1,
            )
            .unwrap()
        })
    }

    fn after() -> &'static SchemaHistory {
        static HISTORY: OnceLock<SchemaHistory> = OnceLock::new();
        HISTORY.get_or_init(|| {
            Migration::after(before().clone(), 2)
                .add_foreign_key("children", ["parent"], "parents", ["id"])
                .finish::<After>()
                .unwrap()
        })
    }

    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let target = Target::path(dir.path().join("store"));
        let db = Database::<Before>::create(&target).await.unwrap();
        let add_parent = prepare(&db, Parent::insert().batch()).await;
        let add_child = prepare(&db, Child::insert().batch()).await;
        let delete = prepare(&db, Parent::delete().filter(Parent::id.eq(3))).await;
        let mut seed = db.begin().await.unwrap();
        write(&mut seed, &add_parent, Batch::new(vec![Parent { id: 3 }])).await;
        write(
            &mut seed,
            &add_child,
            Batch::new(vec![Child { id: 9, parent: 3 }]),
        )
        .await;
        seed.commit().await.unwrap();

        let mut stale_parent = db.begin().await.unwrap();
        let mut stale_child = db.begin().await.unwrap();
        let admin = db.admin();
        let plan = MigrationPlan::from(before()).then::<After>().unwrap();
        let token = admin.request(&plan).await.unwrap();
        assert_eq!(
            admin.migrate(&plan, &token).await.unwrap(),
            MigrationStatus::Reached { recorded: true }
        );

        let mut encoder = stale_parent.encoder();
        encoder.write(delete.bind(()).unwrap()).unwrap();
        assert!(matches!(
            stale_parent.submit(encoder.finish()).await,
            Err(SubmitError::Aborted(ExecutionError::SchemaChanged))
        ));
        let mut encoder = stale_child.encoder();
        encoder
            .write(
                add_child
                    .bind(Batch::new(vec![Child {
                        id: 10,
                        parent: 999,
                    }]))
                    .unwrap(),
            )
            .unwrap();
        assert!(matches!(
            stale_child.submit(encoder.finish()).await,
            Err(SubmitError::Aborted(ExecutionError::SchemaChanged))
        ));

        let current = admin.typed::<After>().await.unwrap();
        let delete = prepare(&current, Parent::delete().filter(Parent::id.eq(3))).await;
        let mut tx = current.begin().await.unwrap();
        let mut encoder = tx.encoder();
        encoder.write(delete.bind(()).unwrap()).unwrap();
        assert!(matches!(
            tx.submit(encoder.finish()).await,
            Err(SubmitError::Aborted(ExecutionError::ForeignKeyViolation(
                "ConstrainedChild(parent) -> Parent(id)"
            )))
        ));
    });
}

#[cfg(feature = "fault-injection")]
#[test]
fn image_encoding_rebases_unrelated_commits_and_reservations_without_repeating_callbacks() {
    use db::persistence_testing;
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        thread,
    };

    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let target = Target::path(dir.path().join("store"));
        let db = Database::<V1>::create(&target).await.unwrap();
        seed_stock(&db, 20).await;

        let callbacks = Arc::new(AtomicUsize::new(0));
        let calls = callbacks.clone();
        let callback = scale(false, move || {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        });
        let mut plan = MigrationPlan::from(history_v1())
            .then_with(&[callback])
            .unwrap();
        let (started, attempts) = mpsc::channel();
        let (resume, go) = mpsc::channel();
        let go = Mutex::new(go);
        let encoding = AtomicUsize::new(0);
        persistence_testing::observe_migration_encoding(&mut plan, move || {
            let attempt = encoding.fetch_add(1, Ordering::Relaxed);
            started.send(attempt).unwrap();
            if attempt < 2 {
                go.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }
        });
        let admin = db.admin();
        let token = admin.request(&plan).await.unwrap();
        let migrate = {
            let admin = admin.clone();
            thread::spawn(move || block_on(admin.migrate(&plan, &token)))
        };

        assert_eq!(attempts.recv_timeout(Duration::from_secs(10)).unwrap(), 0);
        let put = prepare(&db, NoteV1::insert().batch()).await;
        let mut unrelated = db.begin().await.unwrap();
        write(
            &mut unrelated,
            &put,
            Batch::new(vec![NoteV1 {
                id: 27,
                text: "live".into(),
            }]),
        )
        .await;
        unrelated.commit().await.unwrap();
        resume.send(()).unwrap();

        assert_eq!(attempts.recv_timeout(Duration::from_secs(10)).unwrap(), 1);
        let generate = prepare(
            &db,
            NoteV1::insert().generated_identity(NoteV1IdentityValues {
                text: ParamLayout::<String>::new().slots(),
            }),
        )
        .await;
        let mut reservation = db.begin().await.unwrap();
        write(&mut reservation, &generate, "abandoned".to_owned()).await;
        drop(reservation);
        resume.send(()).unwrap();

        assert_eq!(attempts.recv_timeout(Duration::from_secs(10)).unwrap(), 2);
        assert_eq!(
            migrate.join().unwrap().unwrap(),
            MigrationStatus::Reached { recorded: true }
        );
        assert_eq!(callbacks.load(Ordering::Relaxed), 1);
        drop((admin, db));
        let db = Database::<Scaled>::open(&target).await.unwrap();
        let read_notes = prepare(&db, NoteV2::select((NoteV2::id, NoteV2::text))).await;
        let mut readback = db.begin().await.unwrap();
        assert_eq!(
            read(&mut readback, &read_notes, ()).await,
            [(27, "live".into())]
        );
        readback.commit().await.unwrap();

        let generate = prepare(
            &db,
            NoteV2::insert().generated_identity(NoteV2IdentityValues {
                text: ParamLayout::<String>::new().slots(),
            }),
        )
        .await;
        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        let ticket = encoder
            .write(generate.bind("after reopen".to_owned()).unwrap())
            .unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        assert_eq!(tx.commit().await.unwrap().output(ticket).unwrap(), 2);
    });
}
