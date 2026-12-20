//! VT-05 acceptance through the public prepared-operation API.

use std::{
    cell::Cell,
    future::Future,
    num::NonZeroUsize,
    pin::pin,
    task::{Context, Poll, Waker},
};

use db::{
    AbortCause, Batch, BatchLimitError, BatchedError, BatchedReadTicket, Bound, CommitError,
    Database, ExecutionError, Expr, Group, InnerJoin, ParamLayout, Params, Pipeline,
    PipelineDescriptor, Prepared, ReadOperation, Schema, StreamError, StreamOptions, SubmitError,
    Table, Target, Transaction, table::TableOperations,
};
use futures::executor::block_on;

#[derive(Table, Params)]
struct Item {
    #[vitreon(primary_key)]
    id: i64,
    divisor: i64,
}

#[derive(Table, Params)]
struct Audit {
    #[vitreon(primary_key)]
    id: i64,
}

#[derive(Schema)]
#[allow(dead_code)]
struct Catalog {
    items: Item,
    audit: Audit,
}

async fn prepare<P: Params, O: db::OperationFor<Catalog, P, I>, I>(
    db: &Database<Catalog, db::ReadWrite, db::TemporaryStorage>,
    operation: O,
) -> Prepared<Catalog, P, O> {
    db.prepare(&Pipeline::<Catalog>::new(PipelineDescriptor {
        operation,
        params: ParamLayout::new(),
    }))
    .await
    .unwrap()
}

async fn catalog(items: &[(i64, i64)]) -> Database<Catalog, db::ReadWrite, db::TemporaryStorage> {
    let db = Database::create(&Target::temporary()).await.unwrap();
    let insert = prepare(&db, Item::insert().batch()).await;
    let batch = Batch::try_from_iter(
        items.iter().map(|&(id, divisor)| Item { id, divisor }),
        items.len(),
    )
    .unwrap();

    let mut tx = db.begin().await.unwrap();
    let mut commands = tx.encoder();
    let inserted = commands.write(insert.bind(batch).unwrap()).unwrap();
    tx.submit(commands.finish()).await.unwrap();
    assert_eq!(
        tx.commit().await.unwrap().output(inserted),
        Ok(items.len() as u64)
    );
    db
}

fn options(batch_rows: usize, work_limit: usize) -> StreamOptions {
    StreamOptions::new(NonZeroUsize::new(batch_rows).unwrap(), work_limit)
}

async fn submit_read<O: ReadOperation>(
    tx: &mut Transaction<Catalog>,
    bound: Bound<Catalog, (), O>,
    options: StreamOptions,
) -> BatchedReadTicket<O::Row> {
    let mut commands = tx.encoder();
    let read = commands.read_batched(bound, options).unwrap();
    tx.submit_batched(commands.finish()).await.unwrap();
    read
}

async fn record_audit(
    tx: &mut Transaction<Catalog>,
    db: &Database<Catalog, db::ReadWrite, db::TemporaryStorage>,
) {
    let insert = prepare(db, Audit::insert().values(Audit::layout().slots())).await;
    let mut commands = tx.encoder();
    commands
        .write(insert.bind(Audit { id: 1 }).unwrap())
        .unwrap();
    tx.submit(commands.finish()).await.unwrap();
}

async fn audit_is_empty(db: &Database<Catalog, db::ReadWrite, db::TemporaryStorage>) {
    let list = prepare(db, Audit::select(Audit::id)).await;
    let mut tx = db.begin().await.unwrap();
    let ticket = submit_read(&mut tx, list.bind(()).unwrap(), options(1, 0)).await;
    assert_eq!(
        tx.readback_batched(ticket).await.unwrap().try_next().await,
        Ok(None)
    );
    tx.commit().await.unwrap();
}

async fn set_divisor(db: &Database<Catalog, db::ReadWrite, db::TemporaryStorage>, divisor: i64) {
    let update = prepare(
        db,
        Item::update()
            .filter(Item::id.eq(1))
            .set(Item::divisor, divisor),
    )
    .await;
    let mut tx = db.begin().await.unwrap();
    let mut commands = tx.encoder();
    commands.write(update.bind(()).unwrap()).unwrap();
    tx.submit(commands.finish()).await.unwrap();
    tx.commit().await.unwrap();
}

fn division() -> Expr<Item, i64> {
    Expr::literal(12) / Item::divisor
}

async fn rejects_commit(tx: Transaction<Catalog>, error: StreamError) {
    match (tx.commit_batched().await, error) {
        (
            Err(BatchedError::Commit(CommitError::NotCommitted(AbortCause::Execution(actual)))),
            StreamError::Execution(expected),
        ) => assert_eq!(actual, expected),
        (Err(BatchedError::Stream(actual)), expected) => assert_eq!(actual, expected),
        (_, expected) => panic!("expected a known abort from {expected}"),
    }
}

#[test]
fn empty_and_ordered_streams_report_normal_end_separately() {
    block_on(async {
        let db = catalog(&[(5, 4), (3, 4), (1, 2), (4, 4), (2, 2)]).await;
        let list = prepare(
            &db,
            Item::select((Item::id, Item::divisor)).order_by(Item::id.asc()),
        )
        .await;
        let empty = prepare(&db, Item::select(Item::id).filter(Item::id.lt(0))).await;
        let mut tx = db.begin().await.unwrap();
        let empty = submit_read(&mut tx, empty.bind(()).unwrap(), options(2, 5)).await;
        let list = submit_read(&mut tx, list.bind(()).unwrap(), options(2, 5)).await;

        {
            let mut rows = tx.readback_batched(empty).await.unwrap();
            assert_eq!(rows.try_next_batch().await, Ok(None));
            assert_eq!(rows.try_next().await, Ok(None));
        }
        {
            let mut rows = tx.readback_batched(list).await.unwrap();
            assert_eq!(rows.try_next_batch().await, Ok(Some(vec![(1, 2), (2, 2)])));
            assert_eq!(rows.try_next().await, Ok(Some((3, 4))));
            assert_eq!(rows.try_next_batch().await, Ok(Some(vec![(4, 4), (5, 4)])));
            assert_eq!(rows.try_next_batch().await, Ok(None));
            rows.cancel();
            assert_eq!(rows.try_next().await, Ok(None));
        }
        tx.commit().await.unwrap();
    });
}

#[test]
fn partial_batch_is_followed_by_a_sticky_error_and_collection_rejects_it() {
    block_on(async {
        let db = catalog(&[(1, 2), (2, 4), (3, 0), (4, 1)]).await;
        let list = prepare(&db, Item::select(division())).await;
        let failure = StreamError::Execution(ExecutionError::DivisionByZero);

        let mut tx = db.begin().await.unwrap();
        record_audit(&mut tx, &db).await;
        let ticket = submit_read(&mut tx, list.bind(()).unwrap(), options(3, 4)).await;
        {
            let mut rows = tx.readback_batched(ticket).await.unwrap();
            assert_eq!(rows.try_next_batch().await, Ok(Some(vec![6, 3])));
            assert_eq!(
                rows.try_next().await,
                Err(StreamError::Execution(ExecutionError::DivisionByZero))
            );
            rows.cancel();
            assert_eq!(rows.try_next_batch().await, Err(failure));
        }
        rejects_commit(tx, StreamError::Execution(ExecutionError::DivisionByZero)).await;
        audit_is_empty(&db).await;

        let mut tx = db.begin().await.unwrap();
        let ticket = submit_read(&mut tx, list.bind(()).unwrap(), options(1, 4)).await;
        assert_eq!(
            tx.readback_batched(ticket)
                .await
                .unwrap()
                .try_collect()
                .await,
            Err(StreamError::Execution(ExecutionError::DivisionByZero))
        );
        rejects_commit(tx, StreamError::Execution(ExecutionError::DivisionByZero)).await;
    });
}

#[test]
fn expression_and_budget_failures_can_precede_the_first_row() {
    block_on(async {
        let db = catalog(&[(1, 0), (2, 2)]).await;
        let list = prepare(&db, Item::select(division())).await;

        for (work_limit, error) in [
            (0, StreamError::BudgetExceeded { limit: 0 }),
            (2, StreamError::Execution(ExecutionError::DivisionByZero)),
        ] {
            let mut tx = db.begin().await.unwrap();
            let ticket = submit_read(&mut tx, list.bind(()).unwrap(), options(2, work_limit)).await;
            {
                let mut rows = tx.readback_batched(ticket).await.unwrap();
                assert_eq!(rows.try_next().await, Err(error.clone()));
                assert_eq!(rows.try_next_batch().await, Err(error.clone()));
            }
            rejects_commit(tx, error).await;
        }

        let empty = catalog(&[]).await;
        let list = prepare(&empty, Item::select(division())).await;
        let mut tx = empty.begin().await.unwrap();
        let ticket = submit_read(&mut tx, list.bind(()).unwrap(), options(2, 0)).await;
        assert_eq!(
            tx.readback_batched(ticket)
                .await
                .unwrap()
                .try_collect()
                .await,
            Ok(vec![])
        );
        tx.commit().await.unwrap();
    });
}

#[test]
fn budget_accounts_for_rejected_rows_blocking_work_and_join_pairs() {
    block_on(async {
        let db = catalog(&[(1, 2), (2, 4), (3, 8)]).await;
        let list = prepare(&db, Item::select(Item::id).filter(Item::id.eq(1))).await;
        let mut tx = db.begin().await.unwrap();
        let ticket = submit_read(&mut tx, list.bind(()).unwrap(), options(1, 2)).await;
        {
            let mut rows = tx.readback_batched(ticket).await.unwrap();
            assert_eq!(rows.try_next().await, Ok(Some(1)));
            assert_eq!(
                rows.try_next().await,
                Err(StreamError::BudgetExceeded { limit: 2 })
            );
        }
        rejects_commit(tx, StreamError::BudgetExceeded { limit: 2 }).await;

        let group = prepare(
            &db,
            Item::query()
                .aggregate()
                .select(Group::<Item, ()>::count_all()),
        )
        .await;
        let mut tx = db.begin().await.unwrap();
        let ticket = submit_read(&mut tx, group.bind(()).unwrap(), options(1, 2)).await;
        assert_eq!(
            tx.readback_batched(ticket)
                .await
                .unwrap()
                .try_collect()
                .await,
            Err(StreamError::BudgetExceeded { limit: 2 })
        );

        type Joined = InnerJoin<Item, Item>;
        let join = prepare(
            &db,
            Item::query()
                .inner_join(
                    Item::query(),
                    Joined::left(Item::id).eq(Joined::right(Item::id)),
                )
                .select(Joined::left(Item::id)),
        )
        .await;
        let mut tx = db.begin().await.unwrap();
        let ticket = submit_read(&mut tx, join.bind(()).unwrap(), options(1, 5)).await;
        let mut rows = tx.readback_batched(ticket).await.unwrap();
        assert_eq!(rows.try_next().await, Ok(Some(1)));
        assert_eq!(
            rows.try_next().await,
            Err(StreamError::BudgetExceeded { limit: 5 })
        );
    });
}

#[test]
fn explicit_cancel_and_early_drop_abort_and_release_locks() {
    block_on(async {
        let db = catalog(&[(1, 2)]).await;
        let list = prepare(&db, Item::select(Item::id).for_update()).await;
        let write = prepare(&db, Item::update().set(Item::divisor, 4)).await;

        for explicit in [true, false] {
            let mut owner = db.begin().await.unwrap();
            record_audit(&mut owner, &db).await;
            let ticket = submit_read(&mut owner, list.bind(()).unwrap(), options(1, 1)).await;

            let mut waiter = db.begin().await.unwrap();
            let mut commands = waiter.encoder();
            commands.write(write.bind(()).unwrap()).unwrap();
            let mut submission = pin!(waiter.submit(commands.finish()));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(submission.as_mut().poll(&mut cx).is_pending());

            {
                let mut rows = owner.readback_batched(ticket).await.unwrap();
                if explicit {
                    rows.cancel();
                    assert_eq!(rows.try_next().await, Err(StreamError::Canceled));
                } else {
                    assert_eq!(rows.try_next().await, Ok(Some(1)));
                }
            }
            assert_eq!(submission.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
            rejects_commit(owner, StreamError::Canceled).await;
            audit_is_empty(&db).await;
        }
    });
}

#[test]
fn dropping_an_empty_stream_without_observing_end_is_cancellation() {
    block_on(async {
        let db = catalog(&[]).await;
        let list = prepare(&db, Item::select(Item::id)).await;
        let mut tx = db.begin().await.unwrap();
        let ticket = submit_read(&mut tx, list.bind(()).unwrap(), options(1, 0)).await;
        drop(tx.readback_batched(ticket).await.unwrap());
        rejects_commit(tx, StreamError::Canceled).await;
    });
}

#[test]
fn forgetting_a_batched_stream_cannot_bypass_commit_validation() {
    block_on(async {
        let db = catalog(&[(1, 0)]).await;
        let list = prepare(&db, Item::select(division())).await;
        let mut tx = db.begin().await.unwrap();
        record_audit(&mut tx, &db).await;
        let ticket = submit_read(&mut tx, list.bind(()).unwrap(), options(1, 1)).await;
        std::mem::forget(tx.readback_batched(ticket).await.unwrap());
        rejects_commit(tx, StreamError::Canceled).await;
        audit_is_empty(&db).await;
    });
}

#[test]
fn replay_recreates_unopened_streams_before_readback() {
    block_on(async {
        let db = catalog(&[(1, 2), (2, 4)]).await;
        let list = prepare(&db, Item::select(division()).distinct()).await;
        let locking = prepare(
            &db,
            Item::select(Item::id).filter(Item::id.eq(1)).for_update(),
        )
        .await;
        let mut tx = db.begin().await.unwrap();
        let ticket = submit_read(&mut tx, list.bind(()).unwrap(), options(1, 2)).await;

        set_divisor(&db, 1).await;
        // Lock admission notices the stale attempt and replays before any
        // stream is exposed. Its readback must use the new snapshot.
        let locking = submit_read(&mut tx, locking.bind(()).unwrap(), options(1, 2)).await;
        assert_eq!(
            tx.readback_batched(ticket)
                .await
                .unwrap()
                .try_collect()
                .await,
            Ok(vec![12, 3])
        );
        assert_eq!(
            tx.readback_batched(locking)
                .await
                .unwrap()
                .try_collect()
                .await,
            Ok(vec![1])
        );
        tx.commit().await.unwrap();
    });
}

#[test]
fn readback_exposes_the_command_snapshot_and_disables_automatic_replay() {
    block_on(async {
        let db = catalog(&[(1, 2), (2, 4)]).await;
        let list = prepare(&db, Item::select(Item::divisor).order_by(Item::id.asc())).await;
        let write = prepare(
            &db,
            Item::update().filter(Item::id.eq(1)).set(Item::divisor, 1),
        )
        .await;

        let mut tx = db.begin().await.unwrap();
        let mut commands = tx.encoder();
        let before = commands
            .read_batched(list.bind(()).unwrap(), options(1, 2))
            .unwrap();
        commands.write(write.bind(()).unwrap()).unwrap();
        let after = commands
            .read_batched(list.bind(()).unwrap(), options(1, 2))
            .unwrap();
        tx.submit(commands.finish()).await.unwrap();
        set_divisor(&db, 4).await;

        assert_eq!(
            tx.readback_batched(before)
                .await
                .unwrap()
                .try_collect()
                .await,
            Ok(vec![2, 4])
        );
        assert_eq!(
            tx.readback_batched(after)
                .await
                .unwrap()
                .try_collect()
                .await,
            Ok(vec![1, 4])
        );
        assert!(matches!(
            tx.commit().await,
            Err(CommitError::NotCommitted(AbortCause::Conflict))
        ));
    });
}

#[test]
fn commit_checks_unopened_streams_after_replay() {
    block_on(async {
        let db = catalog(&[(1, 2)]).await;
        let list = prepare(&db, Item::select(division())).await;

        let mut tx = db.begin().await.unwrap();
        record_audit(&mut tx, &db).await;
        let _unopened = submit_read(&mut tx, list.bind(()).unwrap(), options(1, 1)).await;
        set_divisor(&db, 0).await;
        rejects_commit(tx, StreamError::Execution(ExecutionError::DivisionByZero)).await;
        audit_is_empty(&db).await;
    });
}

#[test]
fn bounded_batch_input_stops_at_the_first_excess_row() {
    let yielded = Cell::new(0);
    let rows = (0..).map(|id| {
        yielded.set(yielded.get() + 1);
        Item { id, divisor: 1 }
    });
    assert!(matches!(
        Batch::try_from_iter(rows, 2),
        Err(BatchLimitError { limit: 2 })
    ));
    assert_eq!(yielded.get(), 3);
    assert!(Batch::<Item>::try_from_iter([], 0).is_ok());
}

#[test]
fn reports_budget_exhaustion_during_lock_admission_and_unopened_commit() {
    block_on(async {
        let db = catalog(&[(1, 2)]).await;
        let locking = prepare(&db, Item::select(Item::id).for_update()).await;
        let mut tx = db.begin().await.unwrap();
        let mut commands = tx.encoder();
        let ticket = commands
            .read_batched(locking.bind(()).unwrap(), options(1, 0))
            .unwrap();
        assert!(matches!(
            tx.submit_batched(commands.finish()).await,
            Err(BatchedError::Stream(StreamError::BudgetExceeded {
                limit: 0
            }))
        ));
        assert!(matches!(
            tx.readback_batched(ticket).await,
            Err(BatchedError::Stream(StreamError::BudgetExceeded {
                limit: 0
            }))
        ));
        rejects_commit(tx, StreamError::BudgetExceeded { limit: 0 }).await;

        let list = prepare(&db, Item::select(Item::id)).await;
        let mut tx = db.begin().await.unwrap();
        let _unopened = submit_read(&mut tx, list.bind(()).unwrap(), options(1, 0)).await;
        rejects_commit(tx, StreamError::BudgetExceeded { limit: 0 }).await;
    });
}

#[test]
fn eager_readback_keeps_the_original_borrow_and_error_enum() {
    fn is_division_by_zero(error: ExecutionError) -> bool {
        use ExecutionError::*;
        match error {
            DivisionByZero => true,
            Canceled
            | Deadlock
            | IdentityExhausted
            | WriteSourceCardinality { .. }
            | DuplicatePrimaryKey
            | NullPrimaryKey
            | UniqueViolation(_)
            | ForeignKeyViolation(_)
            | CheckViolation(_)
            | IntegerOverflow
            | DecimalOverflow
            | NonFiniteFloat
            | InexactResult
            | InvalidConversion
            | SchemaChanged
            | Storage(_) => false,
        }
    }

    block_on(async {
        let db = catalog(&[(1, 0)]).await;
        let list = prepare(&db, Item::select(Item::id)).await;
        let mut tx = db.begin().await.unwrap();
        let mut commands = tx.encoder();
        let ticket = commands.read(list.bind(()).unwrap()).unwrap();
        tx.submit(commands.finish()).await.unwrap();
        let mut rows = tx.readback(ticket).await.unwrap();
        let mut count = 0;
        while rows.try_next().await.unwrap().is_some() {
            count += 1;
        }
        assert_eq!(count, 1);
        tx.commit().await.unwrap();

        let division = prepare(&db, Item::select(division())).await;
        let mut tx = db.begin().await.unwrap();
        let mut commands = tx.encoder();
        commands.read(division.bind(()).unwrap()).unwrap();
        let Err(SubmitError::Aborted(error)) = tx.submit(commands.finish()).await else {
            panic!("expected an eager execution error");
        };
        assert!(is_division_by_zero(error));
    });
}
