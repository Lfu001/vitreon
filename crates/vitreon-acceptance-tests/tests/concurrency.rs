//! VT-04 acceptance through the public prepared-operation API.

use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

use db::{
    AbortCause, Bound, CommitError, Constraints, Database, ExecutionError, Expr, Operation,
    ParamLayout, Params, Pipeline, PipelineDescriptor, PrepareError, Prepared, Query,
    ReadOperation, ReadTicket, RecordError, RetryPolicy, Schema, Select, SubmitError, Table,
    Target, Transaction, Update, WriteOperation, WriteTicket, table::TableOperations,
};
use futures::executor::block_on;

#[derive(Table, Params)]
struct Item {
    #[vitreon(primary_key)]
    id: i64,
    code: i64,
    amount: i64,
}

#[derive(Table, Params)]
struct Note {
    #[vitreon(primary_key)]
    id: i64,
    item: i64,
}

#[derive(Table, Params)]
struct Counter {
    #[vitreon(primary_key)]
    id: i64,
    value: i64,
}

#[derive(Table, Params)]
struct Label {
    #[vitreon(primary_key)]
    id: i64,
    code: Option<i64>,
}

#[derive(Schema)]
#[vitreon(constraints = constraints)]
#[allow(dead_code)]
struct Shop {
    items: Item,
    notes: Note,
    counters: Counter,
    labels: Label,
}

fn constraints() -> Constraints {
    Constraints::new()
        .unique("item_code", Item::code)
        .foreign_key("note_item", Note::item, Item::id)
}

async fn prepare<P: Params, O: Operation>(
    db: &Database<Shop>,
    operation: O,
) -> Prepared<Shop, P, O> {
    db.prepare(&Pipeline::<Shop>::new(PipelineDescriptor {
        operation,
        params: ParamLayout::new(),
    }))
    .await
    .unwrap()
}

async fn setup() -> (Target, Database<Shop>) {
    let target = Target::temporary();
    let db = Database::create(&target).await.unwrap();
    let insert = prepare(&db, Item::insert().values(Item::layout().slots())).await;
    let counter = prepare(&db, Counter::insert().values(Counter::layout().slots())).await;
    let mut tx = db.begin().await.unwrap();
    write(
        &mut tx,
        insert
            .bind(Item {
                id: 1,
                code: 101,
                amount: 5,
            })
            .unwrap(),
    )
    .await;
    write(
        &mut tx,
        insert
            .bind(Item {
                id: 2,
                code: 102,
                amount: 5,
            })
            .unwrap(),
    )
    .await;
    write(&mut tx, counter.bind(Counter { id: 1, value: 0 }).unwrap()).await;
    tx.commit().await.unwrap();
    (target, db)
}

async fn write<P: Params, O: WriteOperation>(
    tx: &mut Transaction<Shop>,
    bound: Bound<Shop, P, O>,
) -> WriteTicket<O::Output> {
    let mut enc = tx.encoder();
    let ticket = enc.write(bound).unwrap();
    tx.submit(enc.finish()).await.unwrap();
    ticket
}

async fn read<P: Params, O: ReadOperation>(
    tx: &mut Transaction<Shop>,
    bound: Bound<Shop, P, O>,
) -> Vec<O::Row> {
    let mut enc = tx.encoder();
    let ticket = enc.read(bound).unwrap();
    tx.submit(enc.finish()).await.unwrap();
    collect(tx, ticket).await
}

async fn collect<R: Send + Sync + 'static>(
    tx: &mut Transaction<Shop>,
    ticket: ReadTicket<R>,
) -> Vec<R> {
    let mut stream = tx.readback(ticket).await.unwrap();
    let mut rows = Vec::new();
    while let Some(row) = stream.try_next().await.unwrap() {
        rows.push(row);
    }
    rows
}

async fn item_amount(db: &Database<Shop>, id: i64) -> Vec<i64> {
    let get = prepare::<(), _>(db, Item::select(Item::amount).filter(Item::id.eq(id))).await;
    let mut tx = db.begin().await.unwrap();
    let result = read(&mut tx, get.bind(()).unwrap()).await;
    tx.commit().await.unwrap();
    result
}

async fn counter_value(db: &Database<Shop>) -> Vec<i64> {
    let get = prepare::<(), _>(db, Counter::select(Counter::value)).await;
    let mut tx = db.begin().await.unwrap();
    let result = read(&mut tx, get.bind(()).unwrap()).await;
    tx.commit().await.unwrap();
    result
}

async fn set_item(db: &Database<Shop>, id: i64, amount: i64) -> Prepared<Shop, (), Update<Item>> {
    prepare(
        db,
        Item::update()
            .filter(Item::id.eq(id))
            .set(Item::amount, amount),
    )
    .await
}

#[test]
fn point_reads_prevent_write_skew_on_distinct_rows() {
    block_on(async {
        let (_, db) = setup().await;
        let get_first =
            prepare::<(), _>(&db, Item::select(Item::amount).filter(Item::id.eq(1))).await;
        let get_second =
            prepare::<(), _>(&db, Item::select(Item::amount).filter(Item::id.eq(2))).await;
        let clear_first = set_item(&db, 1, 0).await;
        let clear_second = set_item(&db, 2, 0).await;

        let mut first = db.begin().await.unwrap();
        let mut second = db.begin().await.unwrap();
        assert_eq!(read(&mut first, get_second.bind(()).unwrap()).await, [5]);
        assert_eq!(read(&mut second, get_first.bind(()).unwrap()).await, [5]);
        write(&mut first, clear_first.bind(()).unwrap()).await;
        write(&mut second, clear_second.bind(()).unwrap()).await;
        first.commit().await.unwrap();
        assert!(matches!(
            second.commit().await,
            Err(CommitError::NotCommitted(AbortCause::Conflict))
        ));
        assert_eq!(item_amount(&db, 1).await, [0]);
        assert_eq!(item_amount(&db, 2).await, [5]);
    });
}

#[test]
fn independent_table_commits_preserve_both_transactions_without_retry() {
    block_on(async {
        let (_, db) = setup().await;
        let set = set_item(&db, 1, 7).await;
        let mark = prepare::<(), _>(&db, Counter::update().set(Counter::value, 1)).await;
        let mut first = db
            .begin_with_retry_policy(RetryPolicy::new(0))
            .await
            .unwrap();
        let mut second = db
            .begin_with_retry_policy(RetryPolicy::new(0))
            .await
            .unwrap();
        write(&mut first, set.bind(()).unwrap()).await;
        write(&mut second, mark.bind(()).unwrap()).await;
        first.commit().await.unwrap();
        second.commit().await.unwrap();
        assert_eq!(item_amount(&db, 1).await, [7]);
        assert_eq!(counter_value(&db).await, [1]);
    });
}

#[test]
fn absent_point_range_and_unique_key_queries_detect_phantoms() {
    block_on(async {
        let bound = ParamLayout::<i64>::new().slots();
        for (query, key) in [
            (Item::select(Item::id).filter(Item::id.eq(bound)), 3),
            (
                Item::select(Item::id).filter(Item::id.ge(bound).and(Item::id.lt(8))),
                3,
            ),
            (Query::lookup(Item::code, bound).select(Item::id), 103),
        ] {
            let (_, db) = setup().await;
            let find = prepare::<i64, _>(&db, query).await;
            let insert = prepare(&db, Item::insert().values(Item::layout().slots())).await;
            let count = prepare::<(), _>(&db, Counter::select(Counter::value)).await;
            let mark = prepare::<(), _>(&db, Counter::update().set(Counter::value, 1)).await;
            let mut reader = db.begin().await.unwrap();
            let mut writer = db.begin().await.unwrap();
            assert!(read(&mut reader, find.bind(key).unwrap()).await.is_empty());
            assert_eq!(read(&mut writer, count.bind(()).unwrap()).await, [0]);
            write(&mut reader, mark.bind(()).unwrap()).await;
            write(
                &mut writer,
                insert
                    .bind(Item {
                        id: 3,
                        code: 103,
                        amount: 5,
                    })
                    .unwrap(),
            )
            .await;
            writer.commit().await.unwrap();

            assert!(matches!(
                reader.commit().await,
                Err(CommitError::NotCommitted(AbortCause::Conflict))
            ));
            assert_eq!(item_amount(&db, 3).await, [5]);
            assert_eq!(counter_value(&db).await, [0]);
        }
    });
}

#[test]
fn secondary_index_read_detects_a_concurrent_key_change() {
    block_on(async {
        let (_, db) = setup().await;
        let bound = ParamLayout::<i64>::new().slots();
        let lookup =
            prepare::<i64, _>(&db, Query::lookup(Item::code, bound).select(Item::id)).await;
        let count = prepare::<(), _>(&db, Counter::select(Counter::value)).await;
        let mark = prepare::<(), _>(&db, Counter::update().set(Counter::value, 1)).await;
        let rename = prepare::<(), _>(
            &db,
            Item::update()
                .filter(Item::code.eq(101))
                .set(Item::code, 103),
        )
        .await;
        let mut by_index = db.begin().await.unwrap();
        let mut writer = db.begin().await.unwrap();
        assert_eq!(read(&mut by_index, lookup.bind(101).unwrap()).await, [1]);
        assert_eq!(read(&mut writer, count.bind(()).unwrap()).await, [0]);
        write(&mut by_index, mark.bind(()).unwrap()).await;
        write(&mut writer, rename.bind(()).unwrap()).await;
        writer.commit().await.unwrap();
        assert!(matches!(
            by_index.commit().await,
            Err(CommitError::NotCommitted(AbortCause::Conflict))
        ));
        let mut check = db.begin().await.unwrap();
        assert!(read(&mut check, lookup.bind(101).unwrap()).await.is_empty());
        assert_eq!(counter_value(&db).await, [0]);
    });
}

#[test]
fn secondary_index_sees_mutations_in_the_submitted_order() {
    block_on(async {
        let (_, db) = setup().await;
        let bound = ParamLayout::<i64>::new().slots();
        let lookup =
            prepare::<i64, _>(&db, Query::lookup(Item::code, bound).select(Item::id)).await;
        let rename = prepare::<(), _>(
            &db,
            Item::update().filter(Item::id.eq(1)).set(Item::code, 103),
        )
        .await;
        let delete = prepare::<(), _>(&db, Item::delete().filter(Item::id.eq(1))).await;
        let mut tx = db.begin().await.unwrap();
        let mut enc = tx.encoder();
        let before = enc.read(lookup.bind(101).unwrap()).unwrap();
        enc.write(rename.bind(()).unwrap()).unwrap();
        let old_key = enc.read(lookup.bind(101).unwrap()).unwrap();
        let new_key = enc.read(lookup.bind(103).unwrap()).unwrap();
        enc.write(delete.bind(()).unwrap()).unwrap();
        let deleted = enc.read(lookup.bind(103).unwrap()).unwrap();
        tx.submit(enc.finish()).await.unwrap();

        assert_eq!(collect(&mut tx, before).await, [1]);
        assert!(collect(&mut tx, old_key).await.is_empty());
        assert_eq!(collect(&mut tx, new_key).await, [1]);
        assert!(collect(&mut tx, deleted).await.is_empty());
        tx.commit().await.unwrap();
    });
}

#[test]
fn index_lookup_returns_all_equal_rows_and_excludes_nulls() {
    block_on(async {
        let (_, db) = setup().await;
        let insert = prepare(&db, Label::insert().values(Label::layout().slots())).await;
        let slot = ParamLayout::<Option<i64>>::new().slots();
        let find = prepare::<Option<i64>, _>(
            &db,
            Query::lookup(Label::code, slot)
                .select(Label::id)
                .order_by(Label::id.asc()),
        )
        .await;
        let mut tx = db.begin().await.unwrap();
        for (id, code) in [(1, Some(3)), (2, None), (3, Some(3))] {
            write(&mut tx, insert.bind(Label { id, code }).unwrap()).await;
        }
        assert_eq!(read(&mut tx, find.bind(Some(3)).unwrap()).await, [1, 3]);
        assert!(read(&mut tx, find.bind(None).unwrap()).await.is_empty());
        tx.commit().await.unwrap();
    });
}

#[test]
fn foreign_key_validation_tracks_both_sides() {
    block_on(async {
        for delete_first in [false, true] {
            let (_, db) = setup().await;
            let delete = prepare::<(), _>(&db, Item::delete().filter(Item::id.eq(1))).await;
            let note = prepare(&db, Note::insert().values(Note::layout().slots())).await;
            let mut deleting = db.begin().await.unwrap();
            let mut referencing = db.begin().await.unwrap();
            write(&mut deleting, delete.bind(()).unwrap()).await;
            write(
                &mut referencing,
                note.bind(Note { id: 1, item: 1 }).unwrap(),
            )
            .await;
            let failure = if delete_first {
                deleting.commit().await.unwrap();
                assert!(item_amount(&db, 1).await.is_empty());
                referencing.commit().await
            } else {
                referencing.commit().await.unwrap();
                deleting.commit().await
            };
            assert!(matches!(
                failure,
                Err(CommitError::NotCommitted(AbortCause::Execution(
                    ExecutionError::ForeignKeyViolation("note_item")
                )))
            ));
            let list = prepare::<(), _>(&db, Note::select(Note::item)).await;
            let mut check = db.begin().await.unwrap();
            let notes = read(&mut check, list.bind(()).unwrap()).await;
            if delete_first {
                assert!(notes.is_empty());
            } else {
                assert_eq!(notes, [1]);
                assert_eq!(item_amount(&db, 1).await, [5]);
            }
        }
    });
}

#[test]
fn unique_constraints_are_revalidated_on_replay() {
    block_on(async {
        let (_, db) = setup().await;
        let insert = prepare(&db, Item::insert().values(Item::layout().slots())).await;
        let mut first = db.begin().await.unwrap();
        let mut second = db.begin().await.unwrap();
        write(
            &mut first,
            insert
                .bind(Item {
                    id: 3,
                    code: 103,
                    amount: 5,
                })
                .unwrap(),
        )
        .await;
        write(
            &mut second,
            insert
                .bind(Item {
                    id: 4,
                    code: 103,
                    amount: 6,
                })
                .unwrap(),
        )
        .await;
        first.commit().await.unwrap();
        assert!(matches!(
            second.commit().await,
            Err(CommitError::NotCommitted(AbortCause::Execution(
                ExecutionError::UniqueViolation("item_code")
            )))
        ));
        assert!(item_amount(&db, 4).await.is_empty());
    });
}

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl Wakes {
    fn poll<F: Future>(self: &Arc<Self>, future: Pin<&mut F>) -> Poll<F::Output> {
        let waker = Waker::from(self.clone());
        future.poll(&mut Context::from_waker(&waker))
    }

    fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

fn immediately<F: Future>(future: F) -> F::Output {
    match Arc::new(Wakes::default()).poll(std::pin::pin!(future)) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("unrelated operation waited"),
    }
}

async fn lock_item(db: &Database<Shop>, id: i64) -> Prepared<Shop, (), Select<Item, i64>> {
    prepare(
        db,
        Item::select(Item::amount)
            .filter(Item::id.eq(id))
            .for_update(),
    )
    .await
}

#[test]
fn locking_selection_waits_then_reads_the_committed_row() {
    block_on(async {
        let (_, db) = setup().await;
        let lock = lock_item(&db, 1).await;
        let set = set_item(&db, 1, 7).await;
        let mut holder = db.begin().await.unwrap();
        let mut waiter = db.begin().await.unwrap();
        assert_eq!(read(&mut holder, lock.bind(()).unwrap()).await, [5]);

        let mut enc = waiter.encoder();
        let ticket = enc.read(lock.bind(()).unwrap()).unwrap();
        let mut submission = Box::pin(waiter.submit(enc.finish()));
        let wake = Arc::new(Wakes::default());
        assert!(wake.poll(submission.as_mut()).is_pending());
        assert_eq!(immediately(item_amount(&db, 1)), [5]);

        write(&mut holder, set.bind(()).unwrap()).await;
        holder.commit().await.unwrap();
        assert_eq!(wake.count(), 1);
        assert_eq!(wake.poll(submission.as_mut()), Poll::Ready(Ok(())));
        drop(submission);
        assert_eq!(collect(&mut waiter, ticket).await, [7]);
        waiter.commit().await.unwrap();
    });
}

#[test]
fn locking_selection_retries_failed_projection_and_filter_after_wait() {
    block_on(async {
        for query in [
            Item::select(Expr::literal(1_i64) / Item::amount).filter(Item::id.eq(1)),
            Item::select(Item::id).filter(
                Item::id
                    .eq(1)
                    .and((Expr::literal(1_i64) / Item::amount).eq(1)),
            ),
        ] {
            let (_, db) = setup().await;
            let zero = set_item(&db, 1, 0).await;
            let one = set_item(&db, 1, 1).await;
            let lock = lock_item(&db, 1).await;
            let query = prepare::<(), _>(&db, query.for_update()).await;
            let mut initialize = db.begin().await.unwrap();
            write(&mut initialize, zero.bind(()).unwrap()).await;
            initialize.commit().await.unwrap();

            let mut holder = db.begin().await.unwrap();
            assert_eq!(read(&mut holder, lock.bind(()).unwrap()).await, [0]);
            write(&mut holder, one.bind(()).unwrap()).await;
            let mut waiter = db.begin().await.unwrap();
            let mut enc = waiter.encoder();
            let ticket = enc.read(query.bind(()).unwrap()).unwrap();
            let mut waiting = Box::pin(waiter.submit(enc.finish()));
            let wake = Arc::new(Wakes::default());
            assert!(wake.poll(waiting.as_mut()).is_pending());

            holder.commit().await.unwrap();
            assert_eq!(wake.count(), 1);
            assert_eq!(wake.poll(waiting.as_mut()), Poll::Ready(Ok(())));
            drop(waiting);
            assert_eq!(collect(&mut waiter, ticket).await, [1]);
            waiter.commit().await.unwrap();
        }
    });
}

#[test]
fn a_waiting_mutation_retries_failed_evaluation_after_lock_release() {
    block_on(async {
        let (_, db) = setup().await;
        let zero = set_item(&db, 1, 0).await;
        let one = set_item(&db, 1, 1).await;
        let lock = lock_item(&db, 1).await;
        let divide = prepare::<(), _>(
            &db,
            Item::update()
                .filter(Item::id.eq(1))
                .set(Item::amount, Expr::literal(5_i64) / Item::amount),
        )
        .await;
        let mut initialize = db.begin().await.unwrap();
        write(&mut initialize, zero.bind(()).unwrap()).await;
        initialize.commit().await.unwrap();

        let mut holder = db.begin().await.unwrap();
        assert_eq!(read(&mut holder, lock.bind(()).unwrap()).await, [0]);
        write(&mut holder, one.bind(()).unwrap()).await;
        let mut waiter = db.begin().await.unwrap();
        let mut enc = waiter.encoder();
        let ticket = enc.write(divide.bind(()).unwrap()).unwrap();
        let mut waiting = Box::pin(waiter.submit(enc.finish()));
        let wake = Arc::new(Wakes::default());
        assert!(wake.poll(waiting.as_mut()).is_pending());

        holder.commit().await.unwrap();
        assert_eq!(wake.count(), 1);
        assert_eq!(wake.poll(waiting.as_mut()), Poll::Ready(Ok(())));
        drop(waiting);
        assert_eq!(waiter.commit().await.unwrap().output(ticket), Ok(1));
        assert_eq!(item_amount(&db, 1).await, [5]);
    });
}

#[test]
fn locking_selection_waits_for_overlapping_mutations_only() {
    block_on(async {
        let (_, db) = setup().await;
        let lock = lock_item(&db, 1).await;
        let overlap = set_item(&db, 1, 7).await;
        let separate = set_item(&db, 2, 8).await;
        let mut holder = db.begin().await.unwrap();
        let mut writer = db.begin().await.unwrap();
        assert_eq!(read(&mut holder, lock.bind(()).unwrap()).await, [5]);
        let mut enc = writer.encoder();
        let ticket = enc.write(overlap.bind(()).unwrap()).unwrap();
        let mut waiting = Box::pin(writer.submit(enc.finish()));
        let wake = Arc::new(Wakes::default());
        assert!(wake.poll(waiting.as_mut()).is_pending());

        let mut independent = db.begin().await.unwrap();
        immediately(write(&mut independent, separate.bind(()).unwrap()));
        immediately(independent.commit()).unwrap();
        assert_eq!(immediately(item_amount(&db, 2)), [8]);
        assert_eq!(wake.count(), 0);

        holder.commit().await.unwrap();
        assert_eq!(wake.count(), 1);
        assert_eq!(wake.poll(waiting.as_mut()), Poll::Ready(Ok(())));
        drop(waiting);
        assert_eq!(writer.commit().await.unwrap().output(ticket), Ok(1));
        assert_eq!(item_amount(&db, 1).await, [7]);
        assert_eq!(item_amount(&db, 2).await, [8]);
    });
}

#[test]
fn later_lock_blocks_publication_and_drop_wakes_commit() {
    block_on(async {
        let (_, db) = setup().await;
        let lock = lock_item(&db, 1).await;
        let update = set_item(&db, 1, 7).await;
        let mut writer = db.begin().await.unwrap();
        write(&mut writer, update.bind(()).unwrap()).await;
        let mut holder = db.begin().await.unwrap();
        assert_eq!(read(&mut holder, lock.bind(()).unwrap()).await, [5]);
        let mut commit = Box::pin(writer.commit());
        let wake = Arc::new(Wakes::default());
        assert!(wake.poll(commit.as_mut()).is_pending());
        drop(holder);
        assert_eq!(wake.count(), 1);
        assert!(matches!(wake.poll(commit.as_mut()), Poll::Ready(Ok(_))));
        assert_eq!(item_amount(&db, 1).await, [7]);
    });
}

#[test]
fn dropping_a_pending_submission_releases_previous_locks() {
    block_on(async {
        let (_, db) = setup().await;
        let lock_first = lock_item(&db, 1).await;
        let lock_second = lock_item(&db, 2).await;
        let mut holder = db.begin().await.unwrap();
        let mut canceled = db.begin().await.unwrap();
        let mut next = db.begin().await.unwrap();
        assert_eq!(read(&mut holder, lock_second.bind(()).unwrap()).await, [5]);
        assert_eq!(read(&mut canceled, lock_first.bind(()).unwrap()).await, [5]);

        let mut enc = canceled.encoder();
        enc.read(lock_second.bind(()).unwrap()).unwrap();
        let mut waiting = Box::pin(canceled.submit(enc.finish()));
        let canceled_wake = Arc::new(Wakes::default());
        assert!(canceled_wake.poll(waiting.as_mut()).is_pending());

        let mut enc = next.encoder();
        enc.read(lock_first.bind(()).unwrap()).unwrap();
        let mut following = Box::pin(next.submit(enc.finish()));
        let next_wake = Arc::new(Wakes::default());
        assert!(next_wake.poll(following.as_mut()).is_pending());

        drop(waiting);
        assert_eq!(next_wake.count(), 1);
        assert_eq!(next_wake.poll(following.as_mut()), Poll::Ready(Ok(())));
        drop(following);
        assert!(matches!(
            canceled.commit().await,
            Err(CommitError::NotCommitted(AbortCause::Execution(
                ExecutionError::Canceled
            )))
        ));
        drop(holder);
        assert_eq!(canceled_wake.count(), 0);
        next.commit().await.unwrap();
    });
}

#[test]
fn canceled_waiter_can_drop_another_transaction_through_its_waker() {
    struct ExecutorTask {
        _transaction: Transaction<Shop>,
        wakes: Arc<Wakes>,
    }

    impl Wake for ExecutorTask {
        fn wake(self: Arc<Self>) {
            self.wakes.clone().wake();
        }
    }

    let (done, check) = std::sync::mpsc::channel();
    let executor = std::thread::spawn(move || {
        block_on(async {
            let (_, db) = setup().await;
            let lock_first = lock_item(&db, 1).await;
            let lock_second = lock_item(&db, 2).await;
            let mut first = db.begin().await.unwrap();
            let mut second = db.begin().await.unwrap();
            assert_eq!(read(&mut first, lock_first.bind(()).unwrap()).await, [5]);
            assert_eq!(read(&mut second, lock_second.bind(()).unwrap()).await, [5]);

            let mut canceled = db.begin().await.unwrap();
            let mut enc = canceled.encoder();
            enc.read(lock_first.bind(()).unwrap()).unwrap();
            let mut waiting = Box::pin(canceled.submit(enc.finish()));
            let wakes = Arc::new(Wakes::default());
            {
                let waker = Waker::from(Arc::new(ExecutorTask {
                    _transaction: second,
                    wakes: wakes.clone(),
                }));
                let poll = waiting.as_mut().poll(&mut Context::from_waker(&waker));
                assert!(poll.is_pending());
            }
            // Only the wait registration retains the executor task now.
            drop(waiting);

            let mut next = db.begin().await.unwrap();
            assert_eq!(
                immediately(read(&mut next, lock_second.bind(()).unwrap())),
                [5]
            );
            next.commit().await.unwrap();
            first.commit().await.unwrap();
            assert_eq!(wakes.count(), 0);
        });
        done.send(()).unwrap();
    });
    check
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("canceling the waiter must allow reentrant transaction cleanup");
    executor.join().unwrap();
}

#[test]
fn execution_failure_and_deadlock_release_waiters() {
    block_on(async {
        for deadlock in [false, true] {
            let (_, db) = setup().await;
            let lock_first = lock_item(&db, 1).await;
            let lock_second = lock_item(&db, 2).await;
            let bad_insert = prepare(&db, Item::insert().values(Item::layout().slots())).await;
            let mut first = db.begin().await.unwrap();
            let mut second = db.begin().await.unwrap();
            assert_eq!(read(&mut first, lock_first.bind(()).unwrap()).await, [5]);
            assert_eq!(read(&mut second, lock_second.bind(()).unwrap()).await, [5]);

            let mut enc = first.encoder();
            enc.read(lock_second.bind(()).unwrap()).unwrap();
            let mut waiting = Box::pin(first.submit(enc.finish()));
            let wake = Arc::new(Wakes::default());
            assert!(wake.poll(waiting.as_mut()).is_pending());

            let mut enc = second.encoder();
            let expected = if deadlock {
                enc.read(lock_first.bind(()).unwrap()).unwrap();
                ExecutionError::Deadlock
            } else {
                enc.write(
                    bad_insert
                        .bind(Item {
                            id: 1,
                            code: 105,
                            amount: 5,
                        })
                        .unwrap(),
                )
                .unwrap();
                ExecutionError::DuplicatePrimaryKey
            };
            assert_eq!(
                immediately(second.submit(enc.finish())),
                Err(SubmitError::Aborted(expected))
            );
            assert_eq!(wake.count(), 1);
            assert_eq!(wake.poll(waiting.as_mut()), Poll::Ready(Ok(())));
            drop(waiting);
            first.commit().await.unwrap();
        }
    });
}

#[test]
fn dropping_a_pending_commit_releases_locks_and_discards_writes() {
    block_on(async {
        let (_, db) = setup().await;
        let lock_first = lock_item(&db, 1).await;
        let lock_second = lock_item(&db, 2).await;
        let update = set_item(&db, 2, 7).await;
        let mut canceled = db.begin().await.unwrap();
        assert_eq!(read(&mut canceled, lock_first.bind(()).unwrap()).await, [5]);
        write(&mut canceled, update.bind(()).unwrap()).await;

        let mut holder = db.begin().await.unwrap();
        assert_eq!(read(&mut holder, lock_second.bind(()).unwrap()).await, [5]);
        let mut commit = Box::pin(canceled.commit());
        let commit_wake = Arc::new(Wakes::default());
        assert!(commit_wake.poll(commit.as_mut()).is_pending());

        let mut next = db.begin().await.unwrap();
        let mut enc = next.encoder();
        enc.read(lock_first.bind(()).unwrap()).unwrap();
        let mut waiting = Box::pin(next.submit(enc.finish()));
        let wake = Arc::new(Wakes::default());
        assert!(wake.poll(waiting.as_mut()).is_pending());

        drop(commit);
        assert_eq!(wake.count(), 1);
        assert_eq!(wake.poll(waiting.as_mut()), Poll::Ready(Ok(())));
        drop(waiting);
        drop(holder);
        assert_eq!(commit_wake.count(), 0);
        next.commit().await.unwrap();
        assert_eq!(item_amount(&db, 2).await, [5]);
    });
}

#[test]
fn retry_exhaustion_at_commit_releases_locks() {
    block_on(async {
        let (_, db) = setup().await;
        let lock = lock_item(&db, 1).await;
        let overlap = set_item(&db, 1, 7).await;
        let separate = set_item(&db, 2, 8).await;
        let mut holder = db
            .begin_with_retry_policy(RetryPolicy::new(0))
            .await
            .unwrap();
        let mut enc = holder.encoder();
        enc.read(lock.bind(()).unwrap()).unwrap();
        enc.write(overlap.bind(()).unwrap()).unwrap();
        holder.submit(enc.finish()).await.unwrap();

        let mut waiter = db.begin().await.unwrap();
        let mut enc = waiter.encoder();
        let ticket = enc.read(lock.bind(()).unwrap()).unwrap();
        let mut waiting = Box::pin(waiter.submit(enc.finish()));
        let wake = Arc::new(Wakes::default());
        assert!(wake.poll(waiting.as_mut()).is_pending());

        let mut independent = db.begin().await.unwrap();
        immediately(write(&mut independent, separate.bind(()).unwrap()));
        immediately(independent.commit()).unwrap();
        assert!(matches!(
            holder.commit().await,
            Err(CommitError::NotCommitted(AbortCause::RetryLimitExceeded {
                max_retries: 0
            }))
        ));
        assert_eq!(wake.count(), 1);
        assert_eq!(wake.poll(waiting.as_mut()), Poll::Ready(Ok(())));
        drop(waiting);
        assert_eq!(collect(&mut waiter, ticket).await, [5]);
        waiter.commit().await.unwrap();
    });
}

#[test]
fn a_locking_selection_on_an_old_empty_snapshot_refreshes_before_readback() {
    block_on(async {
        let (_, db) = setup().await;
        let lock = lock_item(&db, 3).await;
        let insert = prepare(&db, Item::insert().values(Item::layout().slots())).await;
        let mut reader = db.begin().await.unwrap();
        let mut writer = db.begin().await.unwrap();
        write(
            &mut writer,
            insert
                .bind(Item {
                    id: 3,
                    code: 103,
                    amount: 5,
                })
                .unwrap(),
        )
        .await;
        writer.commit().await.unwrap();
        assert_eq!(read(&mut reader, lock.bind(()).unwrap()).await, [5]);
        reader.commit().await.unwrap();
    });
}

#[test]
fn read_only_handles_cannot_record_locking_selections() {
    block_on(async {
        let (target, _) = setup().await;
        let db = Database::open_read_only(&target).await.unwrap();
        let lock = lock_item(&db, 1).await;
        let tx = db.begin().await.unwrap();
        assert!(matches!(
            tx.encoder().read(lock.bind(()).unwrap()),
            Err(RecordError::ReadOnly)
        ));
    });
}

#[derive(Params)]
struct ItemValues {
    code: i64,
    amount: i64,
}

#[test]
fn identity_reservations_survive_replay_and_follow_reservation_order() {
    block_on(async {
        let target = Target::temporary();
        let db = Database::create(&target).await.unwrap();
        let slots = ItemValues::layout().slots();
        let insert = prepare(
            &db,
            Item::insert()
                .generated_identity(Item::id)
                .value(Item::code, slots.code)
                .value(Item::amount, slots.amount),
        )
        .await;
        let seed = prepare(&db, Counter::insert().values(Counter::layout().slots())).await;
        let mut initialize = db.begin().await.unwrap();
        write(
            &mut initialize,
            seed.bind(Counter { id: 1, value: 0 }).unwrap(),
        )
        .await;
        initialize.commit().await.unwrap();
        let by_code = prepare::<i64, _>(
            &db,
            Item::select(Item::id).filter(Item::code.eq(ParamLayout::<i64>::new().slots())),
        )
        .await;
        let store_generated = prepare::<i64, _>(
            &db,
            Counter::update().set(Counter::value, ParamLayout::<i64>::new().slots()),
        )
        .await;

        let mut first = db.begin().await.unwrap();
        let mut winner = db.begin().await.unwrap();
        let mut unsubmitted = first.encoder();
        unsubmitted
            .write(
                insert
                    .bind(ItemValues {
                        code: 900,
                        amount: 0,
                    })
                    .unwrap(),
            )
            .unwrap();
        drop(unsubmitted);
        let first_id = write(
            &mut first,
            insert
                .bind(ItemValues {
                    code: 101,
                    amount: 5,
                })
                .unwrap(),
        )
        .await;
        let second_id = write(
            &mut first,
            insert
                .bind(ItemValues {
                    code: 102,
                    amount: 6,
                })
                .unwrap(),
        )
        .await;
        let mut enc = first.encoder();
        enc.write_from(by_code.bind(101).unwrap(), &store_generated)
            .unwrap();
        first.submit(enc.finish()).await.unwrap();

        let third_id = write(
            &mut winner,
            insert
                .bind(ItemValues {
                    code: 103,
                    amount: 7,
                })
                .unwrap(),
        )
        .await;
        assert_eq!(winner.commit().await.unwrap().output(third_id), Ok(3));
        let done = first.commit().await.unwrap();
        assert_eq!(done.output(first_id), Ok(1));
        assert_eq!(done.output(second_id), Ok(2));
        assert_eq!(counter_value(&db).await, [1]);
        assert_eq!(item_amount(&db, 1).await, [5]);
        assert_eq!(item_amount(&db, 2).await, [6]);
        assert_eq!(item_amount(&db, 3).await, [7]);

        let mut aborted = db.begin().await.unwrap();
        let mut enc = aborted.encoder();
        enc.write(
            insert
                .bind(ItemValues {
                    code: 103,
                    amount: 21,
                })
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            aborted.submit(enc.finish()).await,
            Err(SubmitError::Aborted(ExecutionError::UniqueViolation(
                "item_code"
            )))
        );
        assert!(item_amount(&db, 4).await.is_empty());

        let mut after_abort = db.begin().await.unwrap();
        let id = write(
            &mut after_abort,
            insert
                .bind(ItemValues {
                    code: 105,
                    amount: 8,
                })
                .unwrap(),
        )
        .await;
        assert_eq!(after_abort.commit().await.unwrap().output(id), Ok(5));
        assert_eq!(item_amount(&db, 5).await, [8]);
    });
}

#[test]
fn generated_identity_requires_a_single_primary_key_and_complete_mapping() {
    block_on(async {
        let (_, db) = setup().await;
        let params = ItemValues::layout();
        let slots = params.slots();
        for (operation, error) in [
            (
                Item::insert()
                    .generated_identity(Item::code)
                    .value(Item::id, slots.code)
                    .value(Item::amount, slots.amount),
                PrepareError::InvalidIdentityColumn,
            ),
            (
                Item::insert()
                    .generated_identity(Item::id)
                    .value(Item::code, slots.code),
                PrepareError::InvalidIdentityMapping,
            ),
            (
                Item::insert()
                    .generated_identity(Item::id)
                    .value(Item::code, slots.code)
                    .value(Item::code, slots.amount),
                PrepareError::InvalidIdentityMapping,
            ),
        ] {
            let pipeline = Pipeline::<Shop>::new(PipelineDescriptor { operation, params });
            assert!(matches!(db.prepare(&pipeline).await, Err(cause) if cause == error));
        }
    });
}

#[test]
fn identity_reservation_waits_for_preceding_for_update() {
    block_on(async {
        let target = Target::temporary();
        let db = Database::create(&target).await.unwrap();
        let seed = prepare(&db, Counter::insert().values(Counter::layout().slots())).await;
        let mut initialize = db.begin().await.unwrap();
        write(
            &mut initialize,
            seed.bind(Counter { id: 1, value: 0 }).unwrap(),
        )
        .await;
        initialize.commit().await.unwrap();

        let lock = prepare::<(), _>(
            &db,
            Counter::select(Counter::value)
                .filter(Counter::id.eq(1))
                .for_update(),
        )
        .await;
        let slots = ItemValues::layout().slots();
        let insert = prepare(
            &db,
            Item::insert()
                .generated_identity(Item::id)
                .value(Item::code, slots.code)
                .value(Item::amount, slots.amount),
        )
        .await;
        let mut holder = db.begin().await.unwrap();
        assert_eq!(read(&mut holder, lock.bind(()).unwrap()).await, [0]);

        let mut waiter = db.begin().await.unwrap();
        let mut enc = waiter.encoder();
        enc.read(lock.bind(()).unwrap()).unwrap();
        enc.write(
            insert
                .bind(ItemValues {
                    code: 201,
                    amount: 1,
                })
                .unwrap(),
        )
        .unwrap();
        let mut submission = Box::pin(waiter.submit(enc.finish()));
        let wake = Arc::new(Wakes::default());
        assert!(wake.poll(submission.as_mut()).is_pending());

        let mut independent = db.begin().await.unwrap();
        let id = immediately(write(
            &mut independent,
            insert
                .bind(ItemValues {
                    code: 202,
                    amount: 2,
                })
                .unwrap(),
        ));
        let output = immediately(independent.commit()).unwrap().output(id);
        assert!(wake.poll(submission.as_mut()).is_pending());
        drop(submission);
        assert!(matches!(
            waiter.commit().await,
            Err(CommitError::NotCommitted(AbortCause::Execution(
                ExecutionError::Canceled
            )))
        ));
        holder.commit().await.unwrap();

        assert_eq!(output, Ok(1));
    });
}

#[test]
fn conditional_identity_reservation_waits_for_locking_predicate() {
    block_on(async {
        let target = Target::temporary();
        let db = Database::create(&target).await.unwrap();
        let seed = prepare(&db, Counter::insert().values(Counter::layout().slots())).await;
        let mut initialize = db.begin().await.unwrap();
        write(
            &mut initialize,
            seed.bind(Counter { id: 1, value: 0 }).unwrap(),
        )
        .await;
        initialize.commit().await.unwrap();

        let lock_and_check = prepare::<(), _>(
            &db,
            Counter::select(Counter::value.eq(0))
                .filter(Counter::id.eq(1))
                .for_update(),
        )
        .await;
        let update = prepare::<(), _>(
            &db,
            Counter::update()
                .filter(Counter::id.eq(1))
                .set(Counter::value, 1),
        )
        .await;
        let slots = ItemValues::layout().slots();
        let insert = prepare(
            &db,
            Item::insert()
                .generated_identity(Item::id)
                .value(Item::code, slots.code)
                .value(Item::amount, slots.amount),
        )
        .await;

        let mut holder = db.begin().await.unwrap();
        assert_eq!(
            read(&mut holder, lock_and_check.bind(()).unwrap()).await,
            [true]
        );
        write(&mut holder, update.bind(()).unwrap()).await;

        let mut waiter = db.begin().await.unwrap();
        let mut enc = waiter.encoder();
        let conditional = enc
            .write_if(
                lock_and_check.bind(()).unwrap(),
                insert
                    .bind(ItemValues {
                        code: 201,
                        amount: 1,
                    })
                    .unwrap(),
            )
            .unwrap();
        let mut submission = Box::pin(waiter.submit(enc.finish()));
        let wake = Arc::new(Wakes::default());
        assert!(wake.poll(submission.as_mut()).is_pending());
        holder.commit().await.unwrap();
        assert_eq!(wake.poll(submission.as_mut()), Poll::Ready(Ok(())));
        drop(submission);
        assert_eq!(waiter.commit().await.unwrap().output(conditional), Ok(None));

        let mut independent = db.begin().await.unwrap();
        let id = write(
            &mut independent,
            insert
                .bind(ItemValues {
                    code: 202,
                    amount: 2,
                })
                .unwrap(),
        )
        .await;
        assert_eq!(independent.commit().await.unwrap().output(id), Ok(1));
    });
}

#[test]
fn derived_identity_reservation_waits_for_its_locking_source() {
    block_on(async {
        let (_, db) = setup().await;
        let lock = prepare::<(), _>(
            &db,
            Counter::select(Counter::value)
                .filter(Counter::id.eq(1))
                .for_update(),
        )
        .await;
        let update = prepare::<(), _>(
            &db,
            Counter::update()
                .filter(Counter::id.eq(1))
                .set(Counter::value, 1),
        )
        .await;
        let insert = prepare::<i64, _>(
            &db,
            Note::insert()
                .generated_identity(Note::id)
                .value(Note::item, ParamLayout::<i64>::new().slots()),
        )
        .await;

        let mut holder = db.begin().await.unwrap();
        assert_eq!(read(&mut holder, lock.bind(()).unwrap()).await, [0]);
        write(&mut holder, update.bind(()).unwrap()).await;

        let mut derived = db.begin().await.unwrap();
        let mut enc = derived.encoder();
        let derived_id = enc.write_from(lock.bind(()).unwrap(), &insert).unwrap();
        let mut waiting = Box::pin(derived.submit(enc.finish()));
        let wake = Arc::new(Wakes::default());
        assert!(wake.poll(waiting.as_mut()).is_pending());

        let mut independent = db.begin().await.unwrap();
        let first_id = immediately(write(&mut independent, insert.bind(2).unwrap()));
        assert_eq!(
            immediately(independent.commit()).unwrap().output(first_id),
            Ok(1)
        );

        holder.commit().await.unwrap();
        assert_eq!(wake.poll(waiting.as_mut()), Poll::Ready(Ok(())));
        drop(waiting);
        assert_eq!(derived.commit().await.unwrap().output(derived_id), Ok(2));
        let list = prepare::<(), _>(&db, Note::select(Note::item).order_by(Note::id.asc())).await;
        let mut check = db.begin().await.unwrap();
        assert_eq!(read(&mut check, list.bind(()).unwrap()).await, [2, 1]);
    });
}
