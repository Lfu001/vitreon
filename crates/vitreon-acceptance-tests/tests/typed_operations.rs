//! VT-01 acceptance from a consumer of the public Vitreon crate.

use db::{
    AbortCause, CommandBuffer, CommitError, Committed, CreateError, Database, ExecutionError,
    OpenError, ParamLayout, Pipeline, PipelineDescriptor, PrepareError, ReadError, ReadTicket,
    RecordError, Rows, SubmitError, Target, TicketError, WriteTicket,
};
use futures::executor::block_on;

#[derive(db::Table, db::Params)]
struct Stock {
    #[vitreon(primary_key)]
    sku: i64,
    available: i64,
}

#[derive(db::Schema)]
#[allow(dead_code)]
struct Shop {
    stock: Stock,
}

#[derive(db::Schema)]
struct Empty {}

#[derive(db::Params)]
struct LowStock {
    below: i64,
}

#[derive(db::Params)]
struct Item {
    sku: i64,
}

fn add_stock() -> Pipeline<Shop, Stock, db::Insert<Stock>> {
    let params = Stock::layout();
    Pipeline::<Shop>::new(PipelineDescriptor {
        operation: Stock::insert().values(params.slots()),
        params,
    })
}

fn reserve() -> Pipeline<Shop, Item, db::Update<Stock>> {
    let params = Item::layout();
    let p = params.slots();
    Pipeline::<Shop>::new(PipelineDescriptor {
        operation: Stock::update()
            .filter(Stock::sku.eq(p.sku).and(Stock::available.gt(0)))
            .set(Stock::available, Stock::available - 1),
        params,
    })
}

#[test]
fn typed_operations_observe_recorded_order_and_report_distinct_results() {
    block_on(async {
        let target = Target::temporary();
        let db = Database::<Shop>::create(&target).await.unwrap();
        let add = db.prepare(&add_stock()).await.unwrap();
        let update = db.prepare(&reserve()).await.unwrap();
        let params: ParamLayout<LowStock> = LowStock::layout();
        let p = params.slots();
        let low_stock = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::select((Stock::sku, Stock::available))
                .filter(Stock::available.lt(p.below))
                .order_by(Stock::sku.asc()),
            params,
        });
        let find = db.prepare(&low_stock).await.unwrap();

        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        let before: Result<ReadTicket<(i64, i64)>, RecordError> =
            encoder.read(find.bind(LowStock { below: 3 }).unwrap());
        let add_42: Result<WriteTicket<u64>, RecordError> = encoder.write(
            add.bind(Stock {
                sku: 42,
                available: 2,
            })
            .unwrap(),
        );
        let inserted: ReadTicket<(i64, i64)> = encoder
            .read(find.bind(LowStock { below: 3 }).unwrap())
            .unwrap();
        let hit: WriteTicket<u64> = encoder
            .write(update.bind(Item { sku: 42 }).unwrap())
            .unwrap();
        let miss: WriteTicket<u64> = encoder
            .write(update.bind(Item { sku: 51 }).unwrap())
            .unwrap();
        let after: ReadTicket<(i64, i64)> = encoder
            .read(find.bind(LowStock { below: 3 }).unwrap())
            .unwrap();
        let commands: CommandBuffer = encoder.finish();

        let submitted: Result<(), SubmitError> = tx.submit(commands).await;
        submitted.unwrap();
        let before_rows: Result<Rows<'_, (i64, i64)>, ReadError> =
            tx.readback(before.unwrap()).await;
        let mut before_rows = before_rows.unwrap();
        assert_eq!(before_rows.try_next().await, Ok(None));
        drop(before_rows);

        {
            let mut rows = tx.readback(inserted).await.unwrap();
            let first: Result<Option<(i64, i64)>, ReadError> = rows.try_next().await;
            assert_eq!(first, Ok(Some((42, 2))));
            assert_eq!(rows.try_next().await, Ok(None));
        }

        {
            let mut rows = tx.readback(after).await.unwrap();
            assert_eq!(rows.try_next().await, Ok(Some((42, 1))));
            assert_eq!(rows.try_next().await, Ok(None));
        }

        let mut encoder = tx.encoder();
        let no_matches = encoder
            .read(find.bind(LowStock { below: 1 }).unwrap())
            .unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        assert_eq!(
            tx.readback(no_matches).await.unwrap().try_next().await,
            Ok(None)
        );

        let committed: Result<Committed, CommitError> = tx.commit().await;
        let committed = committed.unwrap();
        let inserted: Result<u64, TicketError> = committed.output(add_42.unwrap());
        assert_eq!(inserted, Ok(1));
        assert_eq!(committed.output(hit), Ok(1));
        assert_eq!(committed.output(miss), Ok(0));

        let reopened = Database::<Shop>::open(&target).await.unwrap();
        let mut tx = reopened.begin().await.unwrap();
        let mut encoder = tx.encoder();
        let read = encoder
            .read(find.bind(LowStock { below: 2 }).unwrap())
            .unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        assert_eq!(
            tx.readback(read).await.unwrap().try_next().await,
            Ok(Some((42, 1)))
        );
        tx.commit().await.unwrap();
    });
}

#[test]
fn temporary_targets_are_independent_and_reject_wrong_operations() {
    block_on(async {
        let first = Target::temporary();
        let second = Target::temporary();
        assert!(matches!(
            Database::<Shop>::open(&first).await,
            Err(OpenError::NotFound)
        ));
        let db = Database::<Shop>::create(&first).await.unwrap();
        let other = Database::<Shop>::create(&second).await.unwrap();
        assert!(matches!(
            Database::<Shop>::create(&first).await,
            Err(CreateError::AlreadyExists)
        ));
        assert!(matches!(
            Database::<Empty>::open_read_only(&first).await,
            Err(OpenError::SchemaMismatch)
        ));

        let add_to_db = db.prepare(&add_stock()).await.unwrap();
        let add_to_other = other.prepare(&add_stock()).await.unwrap();
        let list = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::select(Stock::sku),
            params: ParamLayout::<()>::new(),
        });
        let list_db = db.prepare(&list).await.unwrap();
        let list_other = other.prepare(&list).await.unwrap();

        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        assert!(matches!(
            encoder.write(
                add_to_other
                    .bind(Stock {
                        sku: 99,
                        available: 1
                    })
                    .unwrap()
            ),
            Err(RecordError::WrongDatabase)
        ));
        assert!(matches!(
            encoder.read(list_other.bind(()).unwrap()),
            Err(RecordError::WrongDatabase)
        ));
        // Discarding the ticket does not discard the command.
        let _ = encoder
            .write(
                add_to_db
                    .bind(Stock {
                        sku: 42,
                        available: 2,
                    })
                    .unwrap(),
            )
            .unwrap();
        let read: ReadTicket<i64> = encoder.read(list_db.bind(()).unwrap()).unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        assert_eq!(
            tx.readback(read).await.unwrap().try_next().await,
            Ok(Some(42))
        );
        tx.commit().await.unwrap();

        let mut tx = other.begin().await.unwrap();
        let mut encoder = tx.encoder();
        let read: ReadTicket<i64> = encoder.read(list_other.bind(()).unwrap()).unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        assert_eq!(tx.readback(read).await.unwrap().try_next().await, Ok(None));

        let read_only = Database::<Shop>::open_read_only(&first).await.unwrap();
        let mut encoder = read_only.begin().await.unwrap().encoder();
        assert!(matches!(
            encoder.write(
                add_to_db
                    .bind(Stock {
                        sku: 51,
                        available: 1
                    })
                    .unwrap()
            ),
            Err(RecordError::ReadOnly)
        ));
    });
}

#[test]
fn prepare_rejects_tables_and_param_layouts_outside_the_pipeline_contract() {
    block_on(async {
        let db = Database::<Empty>::create(&Target::temporary())
            .await
            .unwrap();
        let missing = Pipeline::<Empty>::new(PipelineDescriptor {
            operation: Stock::select(Stock::sku),
            params: ParamLayout::<()>::new(),
        });
        assert!(matches!(
            db.prepare(&missing).await,
            Err(PrepareError::TableNotInSchema)
        ));

        let db = Database::<Shop>::create(&Target::temporary())
            .await
            .unwrap();
        let wrong_layout = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::select(Stock::sku)
                .filter(Stock::available.lt(LowStock::layout().slots().below)),
            params: Item::layout(),
        });
        assert!(matches!(
            db.prepare(&wrong_layout).await,
            Err(PrepareError::ParameterLayoutMismatch)
        ));
    });
}

#[test]
fn submission_failure_aborts_prior_writes_and_is_distinct_from_end_of_rows() {
    block_on(async {
        let db = Database::<Shop>::create(&Target::temporary())
            .await
            .unwrap();
        let add = db.prepare(&add_stock()).await.unwrap();
        let list = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::select(Stock::sku),
            params: ParamLayout::<()>::new(),
        });
        let list = db.prepare(&list).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        let _ = encoder
            .write(
                add.bind(Stock {
                    sku: 42,
                    available: 2,
                })
                .unwrap(),
            )
            .unwrap();
        let read = encoder.read(list.bind(()).unwrap()).unwrap();
        tx.submit(encoder.finish()).await.unwrap();

        let mut concurrent = db.begin().await.unwrap();
        let mut encoder = concurrent.encoder();
        let concurrent_read = encoder.read(list.bind(()).unwrap()).unwrap();
        concurrent.submit(encoder.finish()).await.unwrap();
        assert_eq!(
            concurrent
                .readback(concurrent_read)
                .await
                .unwrap()
                .try_next()
                .await,
            Ok(None)
        );
        concurrent.commit().await.unwrap();

        let mut encoder = tx.encoder();
        let _ = encoder
            .write(
                add.bind(Stock {
                    sku: 42,
                    available: 9,
                })
                .unwrap(),
            )
            .unwrap();
        assert_eq!(
            tx.submit(encoder.finish()).await,
            Err(SubmitError::Aborted(ExecutionError::DuplicatePrimaryKey))
        );
        assert!(matches!(
            tx.readback(read).await,
            Err(ReadError::Aborted(ExecutionError::DuplicatePrimaryKey))
        ));
        assert!(matches!(
            tx.commit().await,
            Err(CommitError::NotCommitted(AbortCause::Execution(
                ExecutionError::DuplicatePrimaryKey
            )))
        ));

        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        let read = encoder.read(list.bind(()).unwrap()).unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        assert_eq!(tx.readback(read).await.unwrap().try_next().await, Ok(None));
        tx.commit().await.unwrap();
    });
}

#[test]
fn tickets_and_buffers_only_resolve_on_their_recording_transaction() {
    block_on(async {
        let db = Database::<Shop>::create(&Target::temporary())
            .await
            .unwrap();
        let add = db.prepare(&add_stock()).await.unwrap();
        let list = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::select(Stock::sku),
            params: ParamLayout::<()>::new(),
        });
        let list = db.prepare(&list).await.unwrap();
        let mut first = db.begin().await.unwrap();
        let mut second = db.begin().await.unwrap();

        let mut first_encoder = first.encoder();
        let read = first_encoder.read(list.bind(()).unwrap()).unwrap();
        let write = first_encoder
            .write(
                add.bind(Stock {
                    sku: 42,
                    available: 2,
                })
                .unwrap(),
            )
            .unwrap();

        assert!(matches!(
            second.readback(read).await,
            Err(ReadError::Ticket(TicketError::WrongTransaction))
        ));
        assert_eq!(
            second.submit(first_encoder.finish()).await,
            Err(SubmitError::WrongTransaction)
        );

        let mut unsubmitted = first.encoder();
        let unread = unsubmitted.read(list.bind(()).unwrap()).unwrap();
        let unwritten = unsubmitted
            .write(
                add.bind(Stock {
                    sku: 51,
                    available: 4,
                })
                .unwrap(),
            )
            .unwrap();
        drop(unsubmitted);
        assert!(matches!(
            first.readback(unread).await,
            Err(ReadError::Ticket(TicketError::NotSubmitted))
        ));
        assert_eq!(
            second.commit().await.unwrap().output(write),
            Err(TicketError::WrongTransaction)
        );
        assert_eq!(
            first.commit().await.unwrap().output(unwritten),
            Err(TicketError::NotSubmitted)
        );
    });
}

#[test]
fn insert_maps_each_column_to_its_typed_slot() {
    block_on(async {
        mod input {
            #[allow(dead_code)]
            struct Ok;

            #[derive(db::Params)]
            pub(super) struct AddInput {
                pub(super) first: i64,
                pub(super) second: i64,
            }
        }
        use input::AddInput;

        let db = Database::<Shop>::create(&Target::temporary())
            .await
            .unwrap();
        let params = AddInput::layout();
        let input = params.slots();
        let add = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::insert().values(StockSlots {
                sku: input.second,
                available: input.first,
            }),
            params,
        });
        let wrong_input = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::insert().values(StockSlots {
                sku: input.second,
                available: Stock::layout().slots().available,
            }),
            params,
        });
        assert!(matches!(
            db.prepare(&wrong_input).await,
            Err(PrepareError::ParameterLayoutMismatch)
        ));

        let add = db.prepare(&add).await.unwrap();
        let all = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::select((Stock::sku, Stock::available)),
            params: ParamLayout::<()>::new(),
        });
        let all = db.prepare(&all).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        let insert = encoder
            .write(
                add.bind(AddInput {
                    first: 42,
                    second: 2,
                })
                .unwrap(),
            )
            .unwrap();
        let read = encoder.read(all.bind(()).unwrap()).unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        assert_eq!(
            tx.readback(read).await.unwrap().try_next().await,
            Ok(Some((2, 42)))
        );
        assert_eq!(tx.commit().await.unwrap().output(insert), Ok(1));
    });
}

#[test]
fn columns_can_share_names_with_generated_methods() {
    block_on(async {
        #[derive(db::Table, db::Params)]
        struct OperationNames {
            #[vitreon(primary_key)]
            select: i64,
            insert: i64,
            update: i64,
            layout: i64,
            columns: i64,
        }

        #[derive(db::Schema)]
        #[allow(dead_code)]
        struct Catalog {
            names: OperationNames,
        }

        let columns = OperationNames::columns();
        let params = OperationNames::layout();
        let add = Pipeline::<Catalog>::new(PipelineDescriptor {
            operation: OperationNames::insert().values(params.slots()),
            params,
        });
        let change = Pipeline::<Catalog>::new(PipelineDescriptor {
            operation: OperationNames::update().set(columns.update, 9),
            params: ParamLayout::<()>::new(),
        });
        let find = Pipeline::<Catalog>::new(PipelineDescriptor {
            operation: OperationNames::select((
                columns.select,
                columns.insert,
                columns.update,
                columns.layout,
            ))
            .filter(columns.columns.eq(5)),
            params: ParamLayout::<()>::new(),
        });
        let db = Database::<Catalog>::create(&Target::temporary())
            .await
            .unwrap();
        let add = db.prepare(&add).await.unwrap();
        let change = db.prepare(&change).await.unwrap();
        let find = db.prepare(&find).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        let _ = encoder
            .write(
                add.bind(OperationNames {
                    select: 1,
                    insert: 2,
                    update: 3,
                    layout: 4,
                    columns: 5,
                })
                .unwrap(),
            )
            .unwrap();
        let changed = encoder.write(change.bind(()).unwrap()).unwrap();
        let read = encoder.read(find.bind(()).unwrap()).unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        assert_eq!(
            tx.readback(read).await.unwrap().try_next().await,
            Ok(Some((1, 2, 9, 4)))
        );
        assert_eq!(tx.commit().await.unwrap().output(changed), Ok(1));
    });
}

#[allow(dead_code, non_upper_case_globals)]
mod consumer_names {
    const row: i64 = 0;
    const value: i64 = 0;
    const params: i64 = 0;
    const __vitreon_row: i64 = 0;
    const __vitreon_value: i64 = 0;
    const __vitreon_projection: i64 = 0;
    const __vitreon_id: i64 = 0;
    const __vitreon_layout: i64 = 0;
    const __vitreon_params: i64 = 0;

    type Number<const N: i64> = i64;
    type __VitreonEntryColumnTypes = i64;
    type __VitreonEntryParameterTypes = i64;
    type __VitreonEntryPrimaryKey = i64;
    type Relation<S, const N: i64> = <S as SchemaTable>::Table;

    pub(super) trait FieldType {
        type Count;
    }

    trait SchemaTable {
        type Table;
    }

    macro_rules! explicit_count {
        ($owner:ty) => {
            <$owner as FieldType>::Count
        };
    }

    macro_rules! implicit_count {
        () => {
            <Self as FieldType>::Count
        };
    }

    macro_rules! parameter_type {
        () => {
            __VitreonEntryParameterTypes
        };
    }

    impl FieldType for Entry {
        type Count = i64;
    }

    #[derive(db::Table, db::Params)]
    pub(super) struct Entry {
        #[vitreon(primary_key)]
        pub(super) id: Number<{ __vitreon_row + __vitreon_value }>,
        pub(super) quantity: explicit_count!(Self),
        pub(super) available: implicit_count!(),
        pub(super) recorded: Number<{ __vitreon_layout + __vitreon_params + __vitreon_projection }>,
        pub(super) column_metadata: __VitreonEntryColumnTypes,
        pub(super) parameter_metadata: parameter_type!(),
        #[vitreon(primary_key)]
        pub(super) key_metadata: __VitreonEntryPrimaryKey,
    }

    #[derive(db::Schema)]
    pub(super) struct Warehouse {
        entries: Relation<Self, __vitreon_id>,
    }

    impl SchemaTable for Warehouse {
        type Table = Entry;
    }
}

#[test]
fn derives_preserve_names_and_self_types_in_a_renamed_dependency() {
    use consumer_names::{Entry, Warehouse};

    block_on(async {
        let db = Database::<Warehouse>::create(&Target::temporary())
            .await
            .unwrap();
        let columns: consumer_names::EntryColumns = Entry::columns();
        let quantity: db::Column<Entry, i64> = columns.quantity;
        let params = Entry::layout();
        let slots: consumer_names::EntrySlots = params.slots();
        let _: db::Param<i64> = slots.quantity;
        let add = Pipeline::<Warehouse>::new(PipelineDescriptor {
            operation: Entry::insert().values(slots),
            params,
        });
        let find = Pipeline::<Warehouse>::new(PipelineDescriptor {
            operation: Entry::select((quantity, columns.available, columns.recorded)),
            params: ParamLayout::<()>::new(),
        });
        let add = db.prepare(&add).await.unwrap();
        let find = db.prepare(&find).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        let mut encoder = tx.encoder();
        let write = encoder
            .write(
                add.bind(Entry {
                    id: 42,
                    quantity: 3,
                    available: 4,
                    recorded: 5,
                    column_metadata: 6,
                    parameter_metadata: 7,
                    key_metadata: 8,
                })
                .unwrap(),
            )
            .unwrap();
        let read = encoder.read(find.bind(()).unwrap()).unwrap();
        tx.submit(encoder.finish()).await.unwrap();
        assert_eq!(
            tx.readback(read).await.unwrap().try_next().await,
            Ok(Some((3, 4, 5)))
        );
        assert_eq!(tx.commit().await.unwrap().output(write), Ok(1));
    });
}
