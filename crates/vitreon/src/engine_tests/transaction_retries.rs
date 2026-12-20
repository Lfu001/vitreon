//! VT-03 acceptance through the public prepared-operation API.

use std::sync::atomic::{AtomicUsize, Ordering};

use db::{
    AbortCause, Batch, CommitError, Database, ExecutionError, Group, ParamLayout, Params, Pipeline,
    PipelineDescriptor, Prepared, ReadError, RetryPolicy, Schema, SubmitError, Table, Target,
    TicketError, Transaction, Update, table::TableOperations,
};
use futures::executor::block_on;

#[derive(Table, Params)]
struct Stock {
    #[vitreon(primary_key)]
    sku: i64,
    available: i64,
}

#[derive(Table, Params)]
struct Delivery {
    #[vitreon(primary_key)]
    id: i64,
    units: i64,
}

static ROW_DROPS: AtomicUsize = AtomicUsize::new(0);

#[derive(Table, Params)]
struct Tracked {
    #[vitreon(primary_key)]
    id: i64,
    quantity: i64,
    label: String,
}

impl Drop for Tracked {
    fn drop(&mut self) {
        ROW_DROPS.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Schema)]
#[allow(dead_code)]
struct Shop {
    stock: Stock,
    deliveries: Delivery,
    tracked: Tracked,
}

#[derive(Params)]
struct Change {
    sku: i64,
    quantity: i64,
}

async fn prepare<P: Params, O: db::OperationFor<Shop, P, I>, I>(
    db: &Database<Shop, db::ReadWrite, db::TemporaryStorage>,
    operation: O,
) -> Prepared<Shop, P, O> {
    db.prepare(&Pipeline::<Shop>::new(PipelineDescriptor {
        operation,
        params: ParamLayout::new(),
    }))
    .await
    .unwrap()
}

async fn shop(initial: &[(i64, i64)]) -> Database<Shop, db::ReadWrite, db::TemporaryStorage> {
    let db = Database::create(&Target::temporary()).await.unwrap();
    let put = prepare(&db, Stock::insert().batch()).await;
    let mut tx = db.begin().await.unwrap();
    let mut enc = tx.encoder();
    let insert = enc
        .write(
            put.bind(Batch::new(
                initial
                    .iter()
                    .map(|&(sku, available)| Stock { sku, available })
                    .collect(),
            ))
            .unwrap(),
        )
        .unwrap();
    tx.submit(enc.finish()).await.unwrap();
    assert_eq!(
        tx.commit().await.unwrap().output(insert),
        Ok(initial.len() as u64)
    );
    db
}

async fn submit_delivery(
    tx: &mut Transaction<Shop>,
    insert: &Prepared<Shop, Delivery, db::Insert<Delivery>>,
    id: i64,
    units: i64,
) {
    let mut enc = tx.encoder();
    let _ = enc
        .write(insert.bind(Delivery { id, units }).unwrap())
        .unwrap();
    tx.submit(enc.finish()).await.unwrap();
}

async fn stock(db: &Database<Shop, db::ReadWrite, db::TemporaryStorage>) -> Vec<(i64, i64)> {
    let list = prepare::<(), _, _>(
        db,
        Stock::select((Stock::sku, Stock::available)).order_by(Stock::sku.asc()),
    )
    .await;
    let mut tx = db.begin().await.unwrap();
    let mut enc = tx.encoder();
    let ticket = enc.read(list.bind(()).unwrap()).unwrap();
    tx.submit(enc.finish()).await.unwrap();
    let mut rows = tx.readback(ticket).await.unwrap();
    let mut values = Vec::new();
    while let Some(row) = rows.try_next().await.unwrap() {
        values.push(row);
    }
    drop(rows);
    tx.commit().await.unwrap();
    values
}

async fn reserve(
    db: &Database<Shop, db::ReadWrite, db::TemporaryStorage>,
) -> Prepared<Shop, Change, Update<Stock, db::Uses<Change>>> {
    let params = Change::layout().slots();
    prepare(
        db,
        Stock::update()
            .filter(
                Stock::sku
                    .eq(params.sku)
                    .and(Stock::available.ge(params.quantity)),
            )
            .set(Stock::available, Stock::available - params.quantity),
    )
    .await
}

async fn adjust(
    db: &Database<Shop, db::ReadWrite, db::TemporaryStorage>,
) -> Prepared<Shop, Change, Update<Stock, db::Uses<Change>>> {
    let params = Change::layout().slots();
    prepare(
        db,
        Stock::update()
            .filter(Stock::sku.eq(params.sku))
            .set(Stock::available, Stock::available + params.quantity),
    )
    .await
}

async fn submit_change(
    tx: &mut Transaction<Shop>,
    change: &Prepared<Shop, Change, Update<Stock, db::Uses<Change>>>,
    sku: i64,
    quantity: i64,
) -> db::WriteTicket<u64> {
    let mut enc = tx.encoder();
    let ticket = enc
        .write(change.bind(Change { sku, quantity }).unwrap())
        .unwrap();
    tx.submit(enc.finish()).await.unwrap();
    ticket
}

#[test]
fn competing_reservations_commit_counts_for_their_successful_attempts() {
    block_on(async {
        let db = shop(&[(42, 1), (51, 1)]).await;
        let reserve = reserve(&db).await;
        let mut first = db.begin().await.unwrap();
        let mut second = db.begin().await.unwrap();
        let first_count = submit_change(&mut first, &reserve, 42, 1).await;
        let second_count = submit_change(&mut second, &reserve, 42, 1).await;

        assert_eq!(stock(&db).await, [(42, 1), (51, 1)]);
        assert_eq!(first.commit().await.unwrap().output(first_count), Ok(1));
        assert_eq!(second.commit().await.unwrap().output(second_count), Ok(0));
        assert_eq!(stock(&db).await, [(42, 0), (51, 1)]);
    });
}

#[test]
fn readback_conflict_requires_repeating_application_decisions() {
    block_on(async {
        let db = shop(&[(42, 1), (51, 0)]).await;
        let reserve = reserve(&db).await;
        let adjust = adjust(&db).await;
        let remaining = prepare::<(), _, _>(
            &db,
            Stock::select(Stock::available).filter(Stock::sku.eq(42)),
        )
        .await;

        let mut stale = db.begin().await.unwrap();
        let mut enc = stale.encoder();
        let ticket = enc.read(remaining.bind(()).unwrap()).unwrap();
        stale.submit(enc.finish()).await.unwrap();
        let observed = stale
            .readback(ticket)
            .await
            .unwrap()
            .try_next()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed, 1);
        let _ = submit_change(&mut stale, &adjust, 51, observed).await;

        let mut winner = db.begin().await.unwrap();
        let count = submit_change(&mut winner, &reserve, 42, 1).await;
        assert_eq!(winner.commit().await.unwrap().output(count), Ok(1));
        assert!(matches!(
            stale.commit().await,
            Err(CommitError::NotCommitted(AbortCause::Conflict))
        ));
        assert_eq!(stock(&db).await, [(42, 0), (51, 0)]);

        let mut fresh = db.begin().await.unwrap();
        let mut enc = fresh.encoder();
        let ticket = enc.read(remaining.bind(()).unwrap()).unwrap();
        fresh.submit(enc.finish()).await.unwrap();
        let observed = fresh
            .readback(ticket)
            .await
            .unwrap()
            .try_next()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed, 0);
        let count = submit_change(&mut fresh, &adjust, 51, observed).await;
        assert_eq!(fresh.commit().await.unwrap().output(count), Ok(1));
        assert_eq!(stock(&db).await, [(42, 0), (51, 0)]);
    });
}

#[test]
fn replay_evaluates_a_new_branch_and_preserves_order_across_buffers() {
    block_on(async {
        let db = shop(&[(1, 1), (2, 3), (3, 0), (4, 7)]).await;
        let adjust = adjust(&db).await;
        let params = Change::layout().slots();
        let gate = prepare::<Change, _, _>(
            &db,
            Stock::select(Stock::available.ge(params.quantity)).filter(Stock::sku.eq(params.sku)),
        )
        .await;
        let discount = prepare::<Change, _, _>(
            &db,
            Stock::update()
                .filter(Stock::sku.ge(params.sku).and(Stock::available.ge(3)))
                .set(Stock::available, Stock::available - params.quantity),
        )
        .await;
        let follow_up = prepare::<Change, _, _>(
            &db,
            Stock::update()
                .filter(Stock::sku.eq(params.sku).and(Stock::available.eq(1)))
                .set(Stock::available, Stock::available + params.quantity),
        )
        .await;

        let mut tx = db
            .begin_with_retry_policy(RetryPolicy::new(1))
            .await
            .unwrap();
        let _ = submit_change(&mut tx, &adjust, 1, 2).await;
        let mut enc = tx.encoder();
        // The first attempt sees 3 after its own adjustment, so the write is skipped.
        let conditional = enc
            .write_if(
                gate.bind(Change {
                    sku: 1,
                    quantity: 5,
                })
                .unwrap(),
                discount
                    .bind(Change {
                        sku: 2,
                        quantity: 2,
                    })
                    .unwrap(),
            )
            .unwrap();
        tx.submit(enc.finish()).await.unwrap();
        let after_discount = submit_change(&mut tx, &follow_up, 2, 5).await;

        let mut restock = db.begin().await.unwrap();
        let _ = submit_change(&mut restock, &adjust, 1, 3).await;
        restock.commit().await.unwrap();

        // On replay the transaction sees 6, discounts both eligible rows, then
        // runs the follow-up against the new quantity of row 2.
        let committed = tx.commit().await.unwrap();
        assert_eq!(committed.output(conditional), Ok(Some(2)));
        assert_eq!(committed.output(after_discount), Ok(1));
        assert_eq!(stock(&db).await, [(1, 6), (2, 6), (3, 0), (4, 5)]);
    });
}

#[test]
fn retry_limit_and_replay_execution_failure_are_known_aborts() {
    block_on(async {
        let db = shop(&[(51, 1)]).await;
        let adjust = adjust(&db).await;
        let insert =
            prepare::<Stock, _, _>(&db, Stock::insert().values(Stock::layout().slots())).await;
        let mut disabled = db
            .begin_with_retry_policy(RetryPolicy::new(0))
            .await
            .unwrap();
        let _ = submit_change(&mut disabled, &adjust, 51, 10).await;

        let mut stale = db.begin().await.unwrap();
        let _ = submit_change(&mut stale, &adjust, 51, 10).await;
        let mut enc = stale.encoder();
        let _ = enc
            .write(
                insert
                    .bind(Stock {
                        sku: 42,
                        available: 1,
                    })
                    .unwrap(),
            )
            .unwrap();
        stale.submit(enc.finish()).await.unwrap();

        let mut winner = db.begin().await.unwrap();
        let mut enc = winner.encoder();
        let _ = enc
            .write(
                insert
                    .bind(Stock {
                        sku: 42,
                        available: 2,
                    })
                    .unwrap(),
            )
            .unwrap();
        winner.submit(enc.finish()).await.unwrap();
        winner.commit().await.unwrap();

        assert!(matches!(
            disabled.commit().await,
            Err(CommitError::NotCommitted(AbortCause::RetryLimitExceeded {
                max_retries: 0
            }))
        ));
        assert!(matches!(
            stale.commit().await,
            Err(CommitError::NotCommitted(AbortCause::Execution(
                ExecutionError::DuplicatePrimaryKey
            )))
        ));
        assert_eq!(stock(&db).await, [(42, 2), (51, 1)]);
    });
}

#[test]
fn a_replayed_aggregate_supplies_a_new_scalar_to_a_set_update() {
    block_on(async {
        let db = shop(&[(1, 1), (2, 2), (3, 4)]).await;
        let insert =
            prepare::<Delivery, _, _>(&db, Delivery::insert().values(Delivery::layout().slots()))
                .await;
        let mut initial = db.begin().await.unwrap();
        submit_delivery(&mut initial, &insert, 0, 2).await;
        submit_delivery(&mut initial, &insert, 1, 2).await;
        initial.commit().await.unwrap();

        let bound_input = ParamLayout::<i64>::new().slots();
        let total = prepare::<i64, _, _>(
            &db,
            Delivery::query()
                .filter(Delivery::id.ge(bound_input))
                .aggregate()
                .select(Group::count_all()),
        )
        .await;
        let derived_value = ParamLayout::<i64>::new().slots();
        let restock = prepare::<i64, _, _>(
            &db,
            Stock::update()
                .filter(Stock::available.lt(derived_value))
                .set(Stock::available, derived_value),
        )
        .await;

        let mut pending = db.begin().await.unwrap();
        let mut enc = pending.encoder();
        let count = enc.write_from(total.bind(1).unwrap(), &restock).unwrap();
        pending.submit(enc.finish()).await.unwrap();

        let mut concurrent = db.begin().await.unwrap();
        submit_delivery(&mut concurrent, &insert, 2, 2).await;
        submit_delivery(&mut concurrent, &insert, 3, 3).await;
        concurrent.commit().await.unwrap();

        assert_eq!(pending.commit().await.unwrap().output(count), Ok(2));
        assert_eq!(stock(&db).await, [(1, 3), (2, 3), (3, 4)]);
    });
}

#[test]
fn write_from_requires_one_row_and_preserves_atomicity() {
    block_on(async {
        let db = shop(&[(1, 2), (2, 3)]).await;
        let adjust = adjust(&db).await;
        let value = ParamLayout::<i64>::new().slots();
        let source = prepare::<i64, _, _>(
            &db,
            Stock::select(Stock::available).filter(Stock::sku.ge(value)),
        )
        .await;
        let destination =
            prepare::<i64, _, _>(&db, Stock::update().set(Stock::available, value)).await;

        for (minimum_sku, actual) in [(3, 0), (1, 2)] {
            let mut tx = db.begin().await.unwrap();
            let _ = submit_change(&mut tx, &adjust, 1, 10).await;
            let mut enc = tx.encoder();
            let _ = enc
                .write_from(source.bind(minimum_sku).unwrap(), &destination)
                .unwrap();
            let cause = ExecutionError::WriteSourceCardinality { actual };
            assert_eq!(
                tx.submit(enc.finish()).await,
                Err(SubmitError::Aborted(cause.clone()))
            );
            assert!(
                matches!(tx.commit().await, Err(CommitError::NotCommitted(AbortCause::Execution(error))) if error == cause)
            );
            assert_eq!(stock(&db).await, [(1, 2), (2, 3)]);
        }
    });
}

#[test]
fn replay_keeps_application_row_destructors_out_of_the_engine() {
    block_on(async {
        let db = shop(&[(1, 1)]).await;
        let list = prepare::<(), _, _>(
            &db,
            Tracked::select((Tracked::quantity, Tracked::label)).filter(Tracked::id.eq(1)),
        )
        .await;
        let insert =
            prepare::<Tracked, _, _>(&db, Tracked::insert().values(Tracked::layout().slots()))
                .await;
        let batch = prepare(&db, Tracked::insert().batch()).await;
        let mut seed = db.begin().await.unwrap();
        let mut enc = seed.encoder();
        let _ = enc
            .write(
                insert
                    .bind(Tracked {
                        id: 1,
                        quantity: 1,
                        label: "tracked".into(),
                    })
                    .unwrap(),
            )
            .unwrap();
        let _ = enc
            .write(
                batch
                    .bind(Batch::new(vec![Tracked {
                        id: 2,
                        quantity: 10,
                        label: "other".into(),
                    }]))
                    .unwrap(),
            )
            .unwrap();
        seed.submit(enc.finish()).await.unwrap();
        seed.commit().await.unwrap();
        assert_eq!(ROW_DROPS.load(Ordering::Relaxed), 2);

        let increment = prepare::<(), _, _>(
            &db,
            Tracked::update()
                .filter(Tracked::id.eq(1))
                .set(Tracked::quantity, Tracked::quantity + 1),
        )
        .await;
        let mut pending = db.begin().await.unwrap();
        let mut enc = pending.encoder();
        let first = enc.write(increment.bind(()).unwrap()).unwrap();
        let second = enc.write(increment.bind(()).unwrap()).unwrap();
        pending.submit(enc.finish()).await.unwrap();

        let mut competing = db.begin().await.unwrap();
        let _ = submit_change(&mut competing, &adjust(&db).await, 1, 1).await;
        competing.commit().await.unwrap();
        assert_eq!(ROW_DROPS.load(Ordering::Relaxed), 2);

        let committed = pending.commit().await.unwrap();
        assert_eq!(committed.output(first), Ok(1));
        assert_eq!(committed.output(second), Ok(1));
        let mut final_read = db.begin().await.unwrap();
        let mut enc = final_read.encoder();
        let ticket = enc.read(list.bind(()).unwrap()).unwrap();
        final_read.submit(enc.finish()).await.unwrap();
        assert_eq!(
            final_read.readback(ticket).await.unwrap().try_next().await,
            Ok(Some((3, "tracked".into())))
        );
        final_read.commit().await.unwrap();
        drop(db);
        assert_eq!(ROW_DROPS.load(Ordering::Relaxed), 2);
    });
}

#[test]
fn readback_keeps_command_local_values_and_bad_output_leaves_commit_intact() {
    block_on(async {
        let db = shop(&[(42, 3)]).await;
        let remaining = prepare::<(), _, _>(&db, Stock::select(Stock::available)).await;
        let reserve = reserve(&db).await;
        let mut foreign = db.begin().await.unwrap();
        let wrong_write = submit_change(&mut foreign, &reserve, 42, 1).await;

        let mut tx = db.begin().await.unwrap();
        let mut enc = tx.encoder();
        let before = enc.read(remaining.bind(()).unwrap()).unwrap();
        let write = enc
            .write(
                reserve
                    .bind(Change {
                        sku: 42,
                        quantity: 1,
                    })
                    .unwrap(),
            )
            .unwrap();
        let after = enc.read(remaining.bind(()).unwrap()).unwrap();
        tx.submit(enc.finish()).await.unwrap();

        for (ticket, expected) in [(before, 3), (after, 2)] {
            let mut rows = tx.readback(ticket).await.unwrap();
            assert_eq!(rows.try_next().await, Ok(Some(expected)));
            assert_eq!(rows.try_next().await, Ok(None));
        }

        let committed = tx.commit().await.unwrap();
        assert_eq!(
            committed.output(wrong_write),
            Err(TicketError::WrongTransaction)
        );
        assert_eq!(committed.output(write), Ok(1));
        assert_eq!(stock(&db).await, [(42, 2)]);
    });
}

#[test]
fn unsuccessful_readback_does_not_expose_an_attempt() {
    block_on(async {
        let db = shop(&[(42, 1)]).await;
        let remaining = prepare::<(), _, _>(&db, Stock::select(Stock::available)).await;
        let reserve = reserve(&db).await;
        let mut first = db.begin().await.unwrap();
        let mut second = db.begin().await.unwrap();
        let mut enc = second.encoder();
        let unsubmitted = enc.read(remaining.bind(()).unwrap()).unwrap();
        assert!(matches!(
            second.readback(unsubmitted).await,
            Err(ReadError::Ticket(TicketError::NotSubmitted))
        ));

        let _ = submit_change(&mut first, &reserve, 42, 1).await;
        let count = submit_change(&mut second, &reserve, 42, 1).await;
        first.commit().await.unwrap();
        assert_eq!(second.commit().await.unwrap().output(count), Ok(0));
    });
}
