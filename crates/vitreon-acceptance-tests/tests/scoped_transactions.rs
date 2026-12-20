//! Scoped transactions through the public API of a renamed dependency.

use std::sync::atomic::{AtomicUsize, Ordering};

use db::{
    AbortCause, BatchedError, CommandError, Commands, CommitError, Database, ExecutionError,
    Params, Pipeline, PipelineDescriptor, Prepared, ReadOperation, RecordError, Schema,
    StreamOptions, SubmitError, Table, Target, TransactionError, WriteOperation, commands,
};
use futures::executor::block_on;

type Failure = Box<dyn std::error::Error + Send + Sync>;

#[derive(Table, Params)]
struct Stock {
    #[vitreon(primary_key)]
    sku: i64,
    available: i64,
}

#[derive(Schema)]
#[allow(dead_code)]
struct Shop {
    stock: Stock,
}

#[derive(Params)]
struct LowStock {
    below: i64,
}

struct App<R, W, P> {
    db: Database<Shop, db::ReadWrite, P>,
    find: Prepared<Shop, LowStock, R>,
    add: Prepared<Shop, Stock, W>,
}

async fn initialize<P: db::StorageMode>(
    target: &Target<P>,
) -> App<
    impl ReadOperation<Row = (i64, i64), Access = db::ReadOnly>,
    impl WriteOperation<Output = u64>,
    P,
> {
    let db = Database::<Shop>::create(target).await.unwrap();
    let params = LowStock::layout();
    let find = db
        .prepare(&Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::select((Stock::sku, Stock::available))
                .filter(Stock::available.lt(params.slots().below))
                .order_by(Stock::sku.asc()),
            params,
        }))
        .await
        .unwrap();
    let params = Stock::layout();
    let add = db
        .prepare(&Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::insert().values(params.slots()),
            params,
        }))
        .await
        .unwrap();
    App { db, find, add }
}

async fn snapshot<R, W, P>(app: &App<R, W, P>) -> Vec<(i64, i64)>
where
    R: ReadOperation<Row = (i64, i64)>,
    P: db::StorageMode,
{
    app.db
        .transaction(async |tx| {
            let tickets = tx
                .submit(Commands::read(app.find.bind(LowStock { below: i64::MAX })?))
                .await?;
            let mut rows = tx.readback(tickets.reads).await?;
            let mut values = Vec::new();
            while let Some(row) = rows.try_next().await? {
                values.push(row);
            }
            drop(rows);
            Ok::<_, Failure>(tx.complete(values))
        })
        .await
        .unwrap()
        .value
}

fn assert_send<T: Send>(value: T) -> T {
    value
}

#[test]
fn owned_prepared_handles_support_mixed_named_and_basic_submissions() {
    block_on(async {
        let app = initialize(&Target::temporary()).await;
        let has_42 = app
            .db
            .prepare(&Pipeline::<Shop>::new(PipelineDescriptor {
                operation: Stock::select(Stock::sku.eq(42)),
                params: db::ParamLayout::<()>::new(),
            }))
            .await
            .unwrap();
        let evaluations = AtomicUsize::new(0);
        let committed = assert_send(app.db.transaction(async |tx| {
            let available = 2;
            let __vitreon_commands = 42;
            let mixed = commands! {
                before: read({
                    assert_eq!(evaluations.fetch_add(1, Ordering::SeqCst), 0);
                    app.find.bind(LowStock { below: 3 })?
                }),
                r#type: write({
                    assert_eq!(evaluations.fetch_add(1, Ordering::SeqCst), 1);
                    app.add.bind(Stock { sku: __vitreon_commands, available })?
                }),
                guarded: write_if(
                    has_42.bind(())?,
                    app.add.bind(Stock { sku: 44, available: 6 })?,
                ),
                after: read({
                    assert_eq!(evaluations.fetch_add(1, Ordering::SeqCst), 2);
                    app.find.bind(LowStock { below: 3 })?
                }),
            };
            let mixed = tx.submit(mixed).await?;
            let before = tx.readback(mixed.reads.before).await?.try_next().await?;
            let after = tx.readback(mixed.reads.after).await?.try_next().await?;

            let grouped = Commands::write_many(
                [51, 55].map(|sku| app.add.bind(Stock { sku, available: 5 }).unwrap()),
            );
            let grouped = tx.submit(grouped).await?;
            let visible = tx
                .submit(commands! {
                    restricted: read_batched(
                        app.find.bind(LowStock { below: 4 })?,
                        StreamOptions::new(1.try_into().unwrap(), 10),
                    ),
                })
                .await?;
            let restricted = tx
                .readback_batched(visible.reads.restricted)
                .await?
                .try_collect()
                .await?;
            Ok::<_, Failure>(
                mixed
                    .writes
                    .and(grouped.writes)
                    .return_with_value((before, after, restricted)),
            )
        }))
        .await
        .unwrap();

        assert_eq!(evaluations.load(Ordering::SeqCst), 3);
        let (named, grouped) = committed.outputs;
        let named = named.into_named();
        assert_eq!(named.guarded, Some(1));
        assert_eq!(named.r#type, 1);
        assert_eq!(grouped, vec![1, 1]);
        assert_eq!(committed.value, (None, Some((42, 2)), vec![(42, 2)]));
        assert_eq!(snapshot(&app).await, [(42, 2), (44, 6), (51, 5), (55, 5)]);
    });
}

#[test]
fn a_foreign_command_rejects_its_whole_list_and_prevents_commit() {
    block_on(async {
        let app = initialize(&Target::temporary()).await;
        let other = initialize(&Target::temporary()).await;
        let result = app
            .db
            .transaction(async |tx| {
                tx.submit(Commands::write(app.add.bind(Stock {
                    sku: 1,
                    available: 2,
                })?))
                .await?;
                let commands = commands! {
                    valid: write(app.add.bind(Stock { sku: 1, available: 3 })?),
                    foreign: read(other.find.bind(LowStock { below: 6 })?),
                };
                // Executing the first command would instead fail on a duplicate key.
                assert!(matches!(
                    tx.submit(commands).await,
                    Err(CommandError::Record(RecordError::WrongDatabase))
                ));
                Ok::<_, Failure>(tx.complete(()))
            })
            .await;
        assert!(matches!(
            result,
            Err(TransactionError::Record(RecordError::WrongDatabase))
        ));
        assert!(snapshot(&app).await.is_empty());
        assert!(snapshot(&other).await.is_empty());
    });
}

#[test]
fn callback_and_execution_failures_abort_previous_submissions() {
    block_on(async {
        let app = initialize(&Target::temporary()).await;
        let result = app
            .db
            .transaction(async |tx| {
                tx.submit(Commands::write(
                    app.add
                        .bind(Stock {
                            sku: 1,
                            available: 2,
                        })
                        .unwrap(),
                ))
                .await
                .unwrap();
                Err::<db::Completion<'_, ()>, _>("aborted by application")
            })
            .await;
        assert!(matches!(
            result,
            Err(TransactionError::Callback("aborted by application"))
        ));
        assert!(snapshot(&app).await.is_empty());

        let result = app
            .db
            .transaction(async |tx| {
                let bound = || {
                    app.add
                        .bind(Stock {
                            sku: 1,
                            available: 2,
                        })
                        .unwrap()
                };
                tx.submit(Commands::write(bound())).await.unwrap();
                assert!(matches!(
                    tx.submit(Commands::write(bound())).await,
                    Err(CommandError::Execution(BatchedError::Submit(
                        SubmitError::Aborted(ExecutionError::DuplicatePrimaryKey)
                    )))
                ));
                Ok::<_, Failure>(tx.complete(()))
            })
            .await;
        assert!(matches!(
            result,
            Err(TransactionError::Commit {
                source: CommitError::NotCommitted(AbortCause::Execution(
                    ExecutionError::DuplicatePrimaryKey
                )),
                request_id: None,
            })
        ));
        assert!(snapshot(&app).await.is_empty());
    });
}

#[test]
fn engine_replay_returns_final_named_outputs_without_reinvoking_the_callback() {
    block_on(async {
        let app = initialize(&Target::temporary()).await;
        let drop_stock = app
            .db
            .prepare(&Pipeline::<Shop>::new(PipelineDescriptor {
                operation: <Stock as db::table::TableOperations>::delete(),
                params: db::ParamLayout::<()>::new(),
            }))
            .await
            .unwrap();
        app.db
            .transaction(async |tx| {
                tx.submit(Commands::write(app.add.bind(Stock {
                    sku: 1,
                    available: 1,
                })?))
                .await?;
                Ok::<_, Failure>(tx.complete(()))
            })
            .await
            .unwrap();

        let callbacks = AtomicUsize::new(0);
        let result = app
            .db
            .transaction(async |tx| {
                callbacks.fetch_add(1, Ordering::SeqCst);
                let commands = commands! {
                    removed: write(drop_stock.bind(())?),
                };
                let tickets = tx.submit(commands).await?;
                let competing = app
                    .db
                    .transaction(async |other| {
                        let writes = other
                            .submit(Commands::write(drop_stock.bind(())?))
                            .await?
                            .writes;
                        Ok::<_, Failure>(writes.finish())
                    })
                    .await
                    .unwrap();
                assert_eq!(competing.outputs, 1);
                Ok::<_, Failure>(tickets.writes.finish())
            })
            .await
            .unwrap();

        assert_eq!(callbacks.load(Ordering::SeqCst), 1);
        assert_eq!(result.outputs.into_named().removed, 0);
        assert!(snapshot(&app).await.is_empty());
    });
}

#[test]
fn canceling_the_callback_discards_its_staged_writes() {
    block_on(async {
        let app = initialize(&Target::temporary()).await;
        {
            let future = app.db.transaction(async |tx| {
                tx.submit(Commands::write(app.add.bind(Stock {
                    sku: 1,
                    available: 2,
                })?))
                .await?;
                std::future::pending::<()>().await;
                Ok::<_, Failure>(tx.complete(()))
            });
            let mut future = std::pin::pin!(future);
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(std::future::Future::poll(future.as_mut(), &mut context).is_pending());
        }
        assert!(snapshot(&app).await.is_empty());
        app.db
            .transaction(async |tx| {
                let commands =
                    commands! { inserted: write(app.add.bind(Stock { sku: 1, available: 3 })?) };
                Ok::<_, Failure>(tx.submit(commands).await?.writes.finish())
            })
            .await
            .unwrap();
        assert_eq!(snapshot(&app).await, [(1, 3)]);
    });
}

#[cfg(feature = "fault-injection")]
#[test]
fn unknown_outcome_carries_the_request_id_for_recovery() {
    use std::{cell::Cell, io};

    use db::{
        BeginError, RequestStatus,
        persistence_testing::{self, FaultPoint},
    };

    block_on(async {
        let root = tempfile::tempdir().unwrap();
        let target = Target::path(root.path().join("catalog"));
        let app = initialize(&target).await;
        persistence_testing::observe(&app.db, |point| {
            if point == FaultPoint::AfterPublish {
                return Err(io::Error::other("injected publication error"));
            }
            Ok(())
        });
        let started = Cell::new(None);
        let result = app
            .db
            .transaction(async |tx| {
                started.set(Some(tx.request_id()));
                let commands =
                    commands! { inserted: write(app.add.bind(Stock { sku: 1, available: 2 })?) };
                Ok::<_, Failure>(tx.submit(commands).await?.writes.finish())
            })
            .await;
        let Err(TransactionError::Commit {
            source: CommitError::OutcomeUnknown(_),
            request_id: Some(request),
        }) = result
        else {
            panic!("expected an unknown outcome and its persistent request ID");
        };
        assert_eq!(Some(request), started.get());

        drop(app);
        let reopened = Database::<Shop>::open(&target).await.unwrap();
        assert_eq!(
            reopened.request_status(request).await.unwrap(),
            RequestStatus::Committed
        );
        let retried = Cell::new(false);
        let retry = reopened
            .transaction_with_request(request, async |tx| {
                retried.set(true);
                Ok::<_, Failure>(tx.complete(()))
            })
            .await;
        assert!(matches!(
            retry,
            Err(TransactionError::Begin(BeginError::AlreadyCommitted))
        ));
        assert!(!retried.get());
    });
}

#[test]
fn open_mode_controls_locking_reads_and_preserves_ordinary_reads() {
    block_on(async {
        let target = Target::temporary();
        let app = initialize(&target).await;
        let lock = app
            .db
            .prepare(&Pipeline::<Shop>::new(PipelineDescriptor {
                operation: Stock::select(Stock::sku).for_update(),
                params: db::ParamLayout::<()>::new(),
            }))
            .await
            .unwrap();
        let committed = app
            .db
            .transaction(async |tx| {
                let tickets = tx
                    .submit(commands! {
                        inserted: write(app.add.bind(Stock { sku: 42, available: 2 })?),
                        locked: read(lock.bind(())?),
                    })
                    .await?;
                let locked = tx.readback(tickets.reads.locked).await?.try_next().await?;
                Ok::<_, Failure>(tickets.writes.return_with_value(locked))
            })
            .await
            .unwrap();
        assert_eq!(committed.value, Some(42));
        assert_eq!(committed.outputs.into_named().inserted, 1);

        let read_only = Database::<Shop>::open_read_only(&target).await.unwrap();
        let result = read_only
            .transaction(async |tx| {
                let commands = commands! { visible: read(app.find.bind(LowStock { below: 3 })?) };
                let tickets = tx.submit(commands).await?;
                let row = tx.readback(tickets.reads.visible).await?.try_next().await?;
                Ok::<_, Failure>(tx.complete(row))
            })
            .await
            .unwrap();
        assert_eq!(result.value, Some((42, 2)));
    });
}

#[test]
fn a_reopened_persistent_handle_checks_requests_and_rejects_old_bindings() {
    block_on(async {
        let root = tempfile::tempdir().unwrap();
        let target = Target::path(root.path().join("catalog"));
        let app = initialize(&target).await;
        let request = app
            .db
            .transaction(async |tx| {
                let bound = app.add.bind(Stock {
                    sku: 1,
                    available: 2,
                })?;
                tx.submit(Commands::write(bound)).await?;
                Ok::<_, Failure>(tx.complete(tx.request_id()))
            })
            .await
            .unwrap()
            .value;

        let pipeline = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::select(Stock::sku),
            params: db::ParamLayout::<()>::new(),
        });
        let old = app.db.prepare(&pipeline).await.unwrap().bind(()).unwrap();
        drop(app);

        let read_only = Database::<Shop>::open_read_only(&target).await.unwrap();
        assert_eq!(
            read_only.request_status(request).await.unwrap(),
            db::RequestStatus::Committed
        );
        let rejected = read_only
            .transaction(async |tx| {
                assert!(matches!(
                    tx.submit(Commands::read(old)).await,
                    Err(CommandError::Record(RecordError::WrongDatabase))
                ));
                Ok::<_, Failure>(tx.complete(()))
            })
            .await;
        assert!(matches!(
            rejected,
            Err(TransactionError::Record(RecordError::WrongDatabase))
        ));

        let reopened = read_only.prepare(&pipeline).await.unwrap();
        let row = read_only
            .transaction(async |tx| {
                let ticket = tx.submit(Commands::read(reopened.bind(())?)).await?.reads;
                let row = tx.readback(ticket).await?.try_next().await?;
                Ok::<_, Failure>(tx.complete(row))
            })
            .await
            .unwrap()
            .value;
        assert_eq!(row, Some(1));
    });
}
