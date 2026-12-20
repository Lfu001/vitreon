//! VT-01 acceptance from a consumer of the public Vitreon crate.

use db::{
    AbortCause, BatchedError, CommandError, Commands, CommitError, CreateError, Database,
    ExecutionError, OpenError, ParamLayout, Pipeline, PipelineDescriptor, ReadError, RecordError,
    SubmitError, Target, TransactionError, commands,
};
use futures::executor::block_on;

type Failure = Box<dyn std::error::Error + Send + Sync>;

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

type FindLowStock = db::Prepared<
    Shop,
    LowStock,
    db::Select<Stock, (i64, i64), db::TableSource<Stock>, db::Uses<LowStock>>,
>;

struct Inventory {
    db: Database<Shop, db::ReadWrite, db::TemporaryStorage>,
    find_stock: FindLowStock,
}

async fn open_inventory(target: &Target<db::TemporaryStorage>) -> Inventory {
    let db = Database::<Shop>::create(target).await.unwrap();
    let pipeline = db::pipeline! {
        schema: Shop,
        params: LowStock as p,
        operation: Stock::select((Stock::sku, Stock::available))
            .filter(Stock::available.lt(p.below))
            .order_by(Stock::sku.asc()),
    };
    let find_stock = db.prepare(&pipeline).await.unwrap();
    Inventory { db, find_stock }
}

fn add_stock() -> Pipeline<Shop, Stock, db::Insert<Stock>> {
    let params = Stock::layout();
    Pipeline::<Shop>::new(PipelineDescriptor {
        operation: Stock::insert().values(params.slots()),
        params,
    })
}

fn reserve() -> Pipeline<Shop, Item, db::Update<Stock, db::Uses<Item>>> {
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
        let Inventory {
            db,
            find_stock: find,
        } = open_inventory(&target).await;
        let add = db.prepare(&add_stock()).await.unwrap();
        let update = db.prepare(&reserve()).await.unwrap();

        let committed = db
            .transaction(async |tx| {
                let tickets = tx
                    .submit(commands! {
                        before: read(find.bind(LowStock { below: 3 })?),
                        added: write(add.bind(Stock { sku: 42, available: 2 })?),
                        inserted: read(find.bind(LowStock { below: 3 })?),
                        hit: write(update.bind(Item { sku: 42 })?),
                        miss: write(update.bind(Item { sku: 51 })?),
                        after: read(find.bind(LowStock { below: 3 })?),
                    })
                    .await?;

                assert_eq!(
                    tx.readback(tickets.reads.before).await?.try_next().await?,
                    None
                );
                {
                    let mut rows = tx.readback(tickets.reads.inserted).await?;
                    assert_eq!(rows.try_next().await?, Some((42, 2)));
                    assert_eq!(rows.try_next().await?, None);
                }
                {
                    let mut rows = tx.readback(tickets.reads.after).await?;
                    assert_eq!(rows.try_next().await?, Some((42, 1)));
                    assert_eq!(rows.try_next().await?, None);
                }

                let no_matches = tx
                    .submit(Commands::read(find.bind(LowStock { below: 1 })?))
                    .await?;
                assert_eq!(tx.readback(no_matches.reads).await?.try_next().await?, None);
                Ok::<_, Failure>(tickets.writes.finish())
            })
            .await
            .unwrap();
        let outputs = committed.outputs.into_named();
        assert_eq!(outputs.added, 1);
        assert_eq!(outputs.hit, 1);
        assert_eq!(outputs.miss, 0);

        let reopened = Database::<Shop>::open(&target).await.unwrap();
        reopened
            .transaction(async |tx| {
                let tickets = tx
                    .submit(Commands::read(find.bind(LowStock { below: 2 })?))
                    .await?;
                assert_eq!(
                    tx.readback(tickets.reads).await?.try_next().await?,
                    Some((42, 1))
                );
                Ok::<_, Failure>(tx.complete(()))
            })
            .await
            .unwrap();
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

        let wrong_write = db
            .transaction(async |tx| {
                let bound = add_to_other.bind(Stock {
                    sku: 99,
                    available: 1,
                })?;
                assert!(matches!(
                    tx.submit(Commands::write(bound)).await,
                    Err(CommandError::Record(RecordError::WrongDatabase))
                ));
                Ok::<_, Failure>(tx.complete(()))
            })
            .await;
        let wrong_read = db
            .transaction(async |tx| {
                assert!(matches!(
                    tx.submit(Commands::read(list_other.bind(())?)).await,
                    Err(CommandError::Record(RecordError::WrongDatabase))
                ));
                Ok::<_, Failure>(tx.complete(()))
            })
            .await;
        for result in [wrong_write, wrong_read] {
            assert!(matches!(
                result,
                Err(TransactionError::Record(RecordError::WrongDatabase))
            ));
        }

        db.transaction(async |tx| {
            let tickets = tx
                .submit(commands! {
                    added: write(add_to_db.bind(Stock { sku: 42, available: 2 })?),
                    visible: read(list_db.bind(())?),
                })
                .await?;
            assert_eq!(
                tx.readback(tickets.reads.visible).await?.try_next().await?,
                Some(42)
            );
            // Dropping the write selection preserves the submitted write.
            Ok::<_, Failure>(tx.complete(()))
        })
        .await
        .unwrap();
        other
            .transaction(async |tx| {
                let tickets = tx.submit(Commands::read(list_other.bind(())?)).await?;
                assert_eq!(tx.readback(tickets.reads).await?.try_next().await?, None);
                Ok::<_, Failure>(tx.complete(()))
            })
            .await
            .unwrap();
        let read_only = Database::<Shop>::open_read_only(&first).await.unwrap();
        read_only
            .transaction(async |tx| {
                let tickets = tx.submit(Commands::read(list_db.bind(())?)).await?;
                assert_eq!(
                    tx.readback(tickets.reads).await?.try_next().await?,
                    Some(42)
                );
                Ok::<_, Failure>(tx.complete(()))
            })
            .await
            .unwrap();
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
        let failed = db
            .transaction(async |tx| {
                let tickets = tx
                    .submit(commands! {
                        added: write(add.bind(Stock { sku: 42, available: 2 })?),
                        read: read(list.bind(())?),
                    })
                    .await?;

                db.transaction(async |concurrent| {
                    let tickets = concurrent.submit(Commands::read(list.bind(())?)).await?;
                    assert_eq!(
                        concurrent.readback(tickets.reads).await?.try_next().await?,
                        None
                    );
                    Ok::<_, Failure>(concurrent.complete(()))
                })
                .await
                .unwrap();

                let duplicate = add.bind(Stock {
                    sku: 42,
                    available: 9,
                })?;
                assert!(matches!(
                    tx.submit(Commands::write(duplicate)).await,
                    Err(CommandError::Execution(BatchedError::Submit(
                        SubmitError::Aborted(ExecutionError::DuplicatePrimaryKey)
                    )))
                ));
                assert!(matches!(
                    tx.readback(tickets.reads.read).await,
                    Err(ReadError::Aborted(ExecutionError::DuplicatePrimaryKey))
                ));
                Ok::<_, Failure>(tx.complete(()))
            })
            .await;
        assert!(matches!(
            failed,
            Err(TransactionError::Commit {
                source: CommitError::NotCommitted(AbortCause::Execution(
                    ExecutionError::DuplicatePrimaryKey
                )),
                ..
            })
        ));

        db.transaction(async |tx| {
            let tickets = tx.submit(Commands::read(list.bind(())?)).await?;
            assert_eq!(tx.readback(tickets.reads).await?.try_next().await?, None);
            Ok::<_, Failure>(tx.complete(()))
        })
        .await
        .unwrap();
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
        let add = db.prepare(&add).await.unwrap();
        let all = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::select((Stock::sku, Stock::available)),
            params: ParamLayout::<()>::new(),
        });
        let all = db.prepare(&all).await.unwrap();
        let committed = db
            .transaction(async |tx| {
                let tickets = tx
                    .submit(commands! {
                        inserted: write(add.bind(AddInput { first: 42, second: 2 })?),
                        row: read(all.bind(())?),
                    })
                    .await?;
                assert_eq!(
                    tx.readback(tickets.reads.row).await?.try_next().await?,
                    Some((2, 42))
                );
                Ok::<_, Failure>(tickets.writes.finish())
            })
            .await
            .unwrap();
        assert_eq!(committed.outputs.into_named().inserted, 1);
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
        let committed = db
            .transaction(async |tx| {
                let tickets = tx
                    .submit(commands! {
                        added: write(add.bind(OperationNames {
                            select: 1,
                            insert: 2,
                            update: 3,
                            layout: 4,
                            columns: 5,
                        })?),
                        changed: write(change.bind(())?),
                        visible: read(find.bind(())?),
                    })
                    .await?;
                assert_eq!(
                    tx.readback(tickets.reads.visible).await?.try_next().await?,
                    Some((1, 2, 9, 4))
                );
                Ok::<_, Failure>(tickets.writes.finish())
            })
            .await
            .unwrap();
        assert_eq!(committed.outputs.into_named().changed, 1);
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

    pub(super) trait SchemaTable {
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
        let _: db::Param<i64, Entry> = slots.quantity;
        let add = Pipeline::<Warehouse>::new(PipelineDescriptor {
            operation: Entry::insert().values(slots),
            params,
        });
        let find = db::pipeline! {
            schema: Warehouse,
            operation: Entry::select((quantity, columns.available, columns.recorded)),
        };
        let add = db.prepare(&add).await.unwrap();
        let find = db.prepare(&find).await.unwrap();
        let committed = db
            .transaction(async |tx| {
                let tickets = tx
                    .submit(commands! {
                        added: write(add.bind(Entry {
                            id: 42,
                            quantity: 3,
                            available: 4,
                            recorded: 5,
                            column_metadata: 6,
                            parameter_metadata: 7,
                            key_metadata: 8,
                        })?),
                        visible: read(find.bind(())?),
                    })
                    .await?;
                assert_eq!(
                    tx.readback(tickets.reads.visible).await?.try_next().await?,
                    Some((3, 4, 5))
                );
                Ok::<_, Failure>(tickets.writes.finish())
            })
            .await
            .unwrap();
        assert_eq!(committed.outputs.into_named().added, 1);
    });
}

#[test]
fn conditional_update_uses_one_layout_and_skips_the_empty_case() {
    #[derive(db::Params)]
    struct Change {
        sku: i64,
        new_sku: i64,
        quantity: i64,
    }

    fn change(
        set_sku: bool,
        set_quantity: bool,
    ) -> Option<Pipeline<Shop, Change, db::Update<Stock, db::Uses<Change>>>> {
        let params = Change::layout();
        let slots = params.slots();
        let draft = Stock::update().filter(Stock::sku.eq(slots.sku));
        let operation = match (set_sku, set_quantity) {
            (true, true) => draft
                .set(Stock::sku, slots.new_sku)
                .set(Stock::available, slots.quantity),
            (true, false) => draft.set(Stock::sku, slots.new_sku),
            (false, true) => draft.set(Stock::available, slots.quantity),
            (false, false) => return None,
        };
        Some(Pipeline::new(PipelineDescriptor { operation, params }))
    }

    assert!(change(false, false).is_none());
    block_on(async {
        let db = Database::<Shop>::create(&Target::temporary())
            .await
            .unwrap();
        let add = db.prepare(&add_stock()).await.unwrap();
        let find = db::pipeline! {
            schema: Shop,
            operation: Stock::select((Stock::sku, Stock::available)),
        };
        let find = db.prepare(&find).await.unwrap();
        let mut seed = Some(
            add.bind(Stock {
                sku: 1,
                available: 10,
            })
            .unwrap(),
        );
        for (set_sku, set_quantity, input, expected) in [
            (
                true,
                false,
                Change {
                    sku: 1,
                    new_sku: 2,
                    quantity: 20,
                },
                (2, 10),
            ),
            (
                false,
                true,
                Change {
                    sku: 2,
                    new_sku: 3,
                    quantity: 30,
                },
                (2, 30),
            ),
            (
                true,
                true,
                Change {
                    sku: 2,
                    new_sku: 4,
                    quantity: 40,
                },
                (4, 40),
            ),
        ] {
            let pipeline = change(set_sku, set_quantity).unwrap();
            let update = db.prepare(&pipeline).await.unwrap();
            let committed = db
                .transaction(async |tx| {
                    let tickets = tx
                        .submit(commands! {
                            initial: write_many(seed.take()),
                            changed: write(update.bind(input)?),
                            after: read(find.bind(())?),
                        })
                        .await?;
                    assert_eq!(
                        tx.readback(tickets.reads.after).await?.try_next().await?,
                        Some(expected)
                    );
                    Ok::<_, Failure>(tickets.writes.finish())
                })
                .await
                .unwrap();
            assert_eq!(committed.outputs.into_named().changed, 1);
        }
    });
}

#[test]
fn generated_identity_maps_fields_on_both_sides_of_its_key() {
    type Id = i64;

    #[derive(db::Table)]
    struct Item {
        name: String,
        #[vitreon(primary_key)]
        id: Id,
        quantity: Option<i32>,
    }

    #[derive(db::Params)]
    struct NewItem {
        quantity: Option<i32>,
        name: String,
    }

    #[derive(db::Schema)]
    #[allow(dead_code)]
    struct Catalog {
        items: Item,
    }

    block_on(async {
        let db = Database::<Catalog>::create(&Target::temporary())
            .await
            .unwrap();
        let add = db::pipeline! {
            schema: Catalog,
            params: NewItem as p,
            operation: Item::insert().generated_identity(ItemIdentityValues {
                name: p.name,
                quantity: p.quantity,
            }),
        };
        let list = db::pipeline! {
            schema: Catalog,
            operation: Item::select((Item::name, Item::id, Item::quantity)).order_by(Item::id.asc()),
        };
        let add = db.prepare(&add).await.unwrap();
        let list = db.prepare(&list).await.unwrap();

        let committed = db
            .transaction(async |tx| {
                let tickets = tx.submit(commands! {
                first: write(add.bind(NewItem { name: "first".into(), quantity: None })?),
                second: write(add.bind(NewItem { name: "second".into(), quantity: Some(5) })?),
                items: read(list.bind(())?),
            }).await?;
                {
                    let mut rows = tx.readback(tickets.reads.items).await?;
                    assert_eq!(rows.try_next().await?, Some(("first".into(), 1, None)));
                    assert_eq!(rows.try_next().await?, Some(("second".into(), 2, Some(5))));
                    assert_eq!(rows.try_next().await?, None);
                }
                Ok::<_, Failure>(tickets.writes.finish())
            })
            .await
            .unwrap();
        let outputs = committed.outputs.into_named();
        assert_eq!(outputs.first, 1);
        assert_eq!(outputs.second, 2);
    });
}

#[test]
fn field_name_types_normalize_raw_identifiers_and_share_interned_names() {
    use db::field_names::FieldName;

    type Ordinary = db::field_name!(score);
    type Raw = db::field_name!(r#score);
    type Unicode = db::field_name!(数量);
    type Long = db::field_name!(field_abcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefgh);
    assert_eq!(
        std::any::TypeId::of::<Ordinary>(),
        std::any::TypeId::of::<Raw>()
    );
    assert_eq!(Ordinary::as_str(), "score");
    assert_eq!(Unicode::as_str(), "数量");
    assert_eq!(
        Long::as_str(),
        "field_abcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefgh"
    );
    assert!(std::ptr::eq(Ordinary::as_str(), Raw::as_str()));
    assert!(std::ptr::eq(Long::as_str(), Long::as_str()));
}

#[test]
fn a_handwritten_table_uses_the_same_primary_key_for_encoding_and_upsert() {
    use db::check_declaration::{
        CheckColumn, CheckDeclaration, CheckGe, CheckI64, CheckLiteral, CheckMember,
    };
    use db::{Batch, Column, Field, FieldToken, Here, Next, NoFields, PrimaryColumn, Record};

    struct Quantity;
    impl FieldToken for Quantity {
        type Value = i64;
        type Name = db::field_name!(quantity);
    }

    struct Sku;
    impl FieldToken for Sku {
        type Value = i64;
        type Name = db::field_name!(sku);
    }

    struct DistinctQuantity;
    impl db::ConstraintName for DistinctQuantity {
        const NAME: &'static str = "ManualStock(quantity)";
    }

    struct Nonnegative;
    impl db::ConstraintName for Nonnegative {
        const NAME: &'static str = "ManualStock(quantity) ge(0)";
    }

    type QuantityCheck = CheckGe<CheckColumn<Here>, CheckLiteral<CheckI64<0>>>;

    #[derive(Clone)]
    struct ManualStock {
        quantity: i64,
        sku: i64,
    }

    impl CheckMember<QuantityCheck> for ManualStock {
        type Index = Here;
    }

    impl db::field_names::FieldMember<db::field_name!(quantity)> for ManualStock {
        type Index = Here;
    }
    impl db::field_names::FieldMember<db::field_name!(sku)> for ManualStock {
        type Index = Next<Here>;
    }

    impl db::Table for ManualStock {
        type Columns = ();
        type __Fields = Field<Quantity, Field<Sku, NoFields, PrimaryColumn>>;
        type __IdentityValues<P: db::Params> = ();
        type __ForeignTargets = ();
        type __Checks = CheckDeclaration<QuantityCheck, Nonnegative, ()>;
        type __UniqueKeys = db::UniqueKey<(Here, ()), DistinctQuantity, ()>;

        fn __clone_row(&self) -> Self {
            self.clone()
        }

        fn __row(&self) -> <Self::__Fields as Record>::Refs<'_> {
            (&self.quantity, (&self.sku, ()))
        }
    }

    #[derive(db::Schema)]
    #[allow(dead_code)]
    struct ManualShop {
        items: ManualStock,
    }

    block_on(async {
        use db::table::TableOperations;

        let db = Database::<ManualShop>::create(&Target::temporary())
            .await
            .unwrap();
        let quantity = Column::<ManualStock, i64>::__field::<Here>(&Quantity);
        let sku = Column::<ManualStock, i64>::__field::<Next<Here>>(&Sku);
        let set = db::pipeline! {
            schema: ManualShop,
            params: Batch<ManualStock> as _rows,
            operation: ManualStock::upsert().batch(),
        };
        let list = db::pipeline! {
            schema: ManualShop,
            operation: ManualStock::query().select((sku, quantity)),
        };
        let set = db.prepare(&set).await.unwrap();
        let list = db.prepare(&list).await.unwrap();

        db.transaction(async |tx| {
            for quantity in [20, 30] {
                let row = ManualStock { sku: 6, quantity };
                tx.submit(Commands::write(set.bind(Batch::new(vec![row]))?))
                    .await?;
            }
            let ticket = tx.submit(Commands::read(list.bind(())?)).await?;
            {
                let mut rows = tx.readback(ticket.reads).await?;
                assert_eq!(rows.try_next().await?, Some((6, 30)));
                assert_eq!(rows.try_next().await?, None);
            }
            Ok::<_, Failure>(tx.complete(()))
        })
        .await
        .unwrap();

        let duplicate = db
            .transaction(async |tx| {
                let row = ManualStock {
                    sku: 7,
                    quantity: 30,
                };
                let tickets = tx
                    .submit(Commands::write(set.bind(Batch::new(vec![row])).unwrap()))
                    .await?;
                Ok::<_, CommandError>(tickets.writes.finish())
            })
            .await;
        assert!(matches!(
            duplicate,
            Err(TransactionError::Callback(CommandError::Execution(
                BatchedError::Submit(SubmitError::Aborted(ExecutionError::UniqueViolation(
                    "ManualStock(quantity)"
                )))
            )))
        ));
        let negative = db
            .transaction(async |tx| {
                let row = ManualStock {
                    sku: 7,
                    quantity: -1,
                };
                let tickets = tx
                    .submit(Commands::write(set.bind(Batch::new(vec![row])).unwrap()))
                    .await?;
                Ok::<_, CommandError>(tickets.writes.finish())
            })
            .await;
        assert!(matches!(
            negative,
            Err(TransactionError::Callback(CommandError::Execution(
                BatchedError::Submit(SubmitError::Aborted(ExecutionError::CheckViolation(
                    "ManualStock(quantity) ge(0)"
                )))
            )))
        ));
    });
}

#[test]
fn a_handwritten_schema_with_distinct_table_positions_can_be_created() {
    #[derive(db::Table)]
    struct Customer {
        id: i64,
    }

    struct Manual;
    impl db::SchemaMember<Stock> for Manual {
        type Index = db::Here;
    }
    impl db::SchemaMember<Customer> for Manual {
        type Index = db::Next<db::Here>;
    }
    impl db::Schema for Manual {
        type __Tables = db::TableList<Stock, db::TableList<Customer, db::NoTables>>;
    }

    block_on(async {
        let target = Target::temporary();
        Database::<Manual>::create(&target).await.unwrap();
        Database::<Manual>::open(&target).await.unwrap();
    });
}

#[test]
fn a_handwritten_named_schema_preserves_the_entire_history() {
    use db::field_names::FieldMember;
    use db::{
        Here, Next, NoTables, Schema, SchemaHistory, SchemaMember, SchemaNames, Table, TableList,
        Uuid,
    };

    #[derive(Table)]
    struct First {
        amount: i32,
    }
    #[derive(Table)]
    struct Second {
        label: String,
    }

    struct Manual;
    impl SchemaMember<First> for Manual {
        type Index = Here;
    }
    impl SchemaMember<Second> for Manual {
        type Index = Next<Here>;
    }
    impl FieldMember<db::field_name!(first), SchemaNames> for Manual {
        type Index = Here;
    }
    impl FieldMember<db::field_name!(r#second), SchemaNames> for Manual {
        type Index = Next<Here>;
    }
    impl Schema for Manual {
        type __Tables = TableList<
            First,
            TableList<Second, NoTables, db::field_name!(second)>,
            db::field_name!(r#first),
        >;
    }

    #[derive(Schema)]
    #[allow(dead_code)]
    struct Derived {
        r#first: First,
        second: Second,
    }

    #[derive(Schema)]
    #[allow(dead_code)]
    struct Incomplete {
        second: Second,
    }

    let lineage = Uuid::from_bytes([0, 0, 0, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 1]);
    let history = SchemaHistory::initial::<Manual>(lineage, 1).unwrap();
    assert!(history.verify_schema::<Derived>().is_ok());
    assert_eq!(
        history.verify_schema::<Incomplete>(),
        Err(db::HistoryError::DestinationMismatch)
    );
    assert!(history.column::<i32>("first", "amount").is_ok());
    assert!(history.column::<String>("second", "label").is_ok());

    let duplicate = db::Migration::after(history, 2)
        .create_table::<Second>("r#first")
        .derive();
    assert!(matches!(
        duplicate,
        Err(db::HistoryError::DestinationMismatch)
    ));
}

#[test]
#[allow(dead_code)]
fn a_wide_schema_can_reference_tables_at_the_end_of_its_declaration() {
    #[derive(db::Table)]
    struct First {
        #[vitreon(primary_key)]
        id: i64,
        #[vitreon(references(Last::id))]
        parent: Option<i64>,
    }

    #[derive(db::Table)]
    struct NearLast {
        #[vitreon(primary_key)]
        id: i64,
    }

    #[derive(db::Table)]
    struct Last {
        #[vitreon(primary_key)]
        id: i64,
        #[vitreon(references(NearLast::id))]
        parent: Option<i64>,
    }

    macro_rules! wide_schema {
        ($($table:ident: $field:ident),+ $(,)?) => {
            $(
                #[derive(db::Table)]
                #[allow(dead_code)]
                struct $table { value: i64 }
            )*

            #[derive(db::Schema)]
            #[allow(dead_code)]
            struct Wide {
                first: First,
                $($field: $table,)*
                near_last: NearLast,
                last: Last,
            }
        };
    }

    wide_schema!(
        Row00: r00, Row01: r01, Row02: r02, Row03: r03, Row04: r04, Row05: r05,
        Row06: r06, Row07: r07, Row08: r08, Row09: r09, Row10: r10, Row11: r11,
        Row12: r12, Row13: r13, Row14: r14, Row15: r15, Row16: r16, Row17: r17,
        Row18: r18, Row19: r19, Row20: r20, Row21: r21, Row22: r22, Row23: r23,
        Row24: r24, Row25: r25, Row26: r26, Row27: r27, Row28: r28, Row29: r29,
        Row30: r30, Row31: r31, Row32: r32, Row33: r33, Row34: r34, Row35: r35,
        Row36: r36, Row37: r37, Row38: r38, Row39: r39, Row40: r40, Row41: r41,
        Row42: r42, Row43: r43, Row44: r44, Row45: r45, Row46: r46, Row47: r47,
        Row48: r48, Row49: r49, Row50: r50, Row51: r51, Row52: r52, Row53: r53,
        Row54: r54, Row55: r55, Row56: r56, Row57: r57, Row58: r58, Row59: r59,
        Row60: r60,
    );

    block_on(async {
        let target = Target::temporary();
        Database::<Wide>::create(&target).await.unwrap();
    });
}

#[test]
fn point_mutations_use_complete_primary_and_nullable_unique_keys() {
    use db::table::TableOperations;
    use db::{Batch, Here, Params, PointKey, Schema, Table, TransformBuilder, TransformLimits};

    #[derive(Table)]
    #[vitreon(unique(code, tenant))]
    struct Entry {
        #[vitreon(primary_key)]
        tenant: i32,
        code: Option<i64>,
        quantity: i64,
        #[vitreon(primary_key)]
        id: i64,
    }

    #[derive(Schema)]
    #[allow(dead_code)]
    struct Entries {
        entries: Entry,
    }

    #[derive(Params)]
    struct Lookup {
        tenant: i32,
        code: i64,
    }

    let insert = db::pipeline! {
        schema: Entries,
        params: Batch<Entry> as _rows,
        operation: Entry::insert().batch(),
    };
    let primary = db::pipeline! {
        schema: Entries,
        operation: Entry::update().set(Entry::quantity, 7_i64)
            .filter_key(PointKey::<Entry>::primary((1_i32, (2_i64, ()))))
            .filter(Entry::quantity.eq(5)),
    };
    let unique = db::pipeline! {
        schema: Entries,
        params: Lookup as p,
        operation: Entry::update().set(Entry::quantity, 9_i64)
            .filter_key(PointKey::<Entry>::unique::<Here, _>((p.tenant, (p.code, ())))),
    };
    let null_key = db::pipeline! {
        schema: Entries,
        operation: Entry::delete()
            .filter_key(PointKey::<Entry>::unique::<Here, _>((1_i32, (None::<i64>, ())))),
    };
    let read = db::pipeline! {
        schema: Entries,
        operation: Entry::select((Entry::id, Entry::quantity)).order_by(Entry::id.asc()),
    };

    let mut transform =
        TransformBuilder::<Entries>::new("point-mutations", 1, TransformLimits::new(10, 10))
            .unwrap();
    let _insert = transform.output(&insert).unwrap();
    let _primary = transform.output(&primary).unwrap();
    let _unique = transform.output(&unique).unwrap();
    let _null_key = transform.output(&null_key).unwrap();

    block_on(async {
        let db = Database::<Entries>::create(&Target::temporary())
            .await
            .unwrap();
        let insert = db.prepare(&insert).await.unwrap();
        let primary = db.prepare(&primary).await.unwrap();
        let unique = db.prepare(&unique).await.unwrap();
        let null_key = db.prepare(&null_key).await.unwrap();
        let read = db.prepare(&read).await.unwrap();
        let seed = Batch::new(vec![
            Entry {
                tenant: 1,
                id: 2,
                code: Some(10),
                quantity: 5,
            },
            Entry {
                tenant: 1,
                id: 3,
                code: None,
                quantity: 3,
            },
            Entry {
                tenant: 1,
                id: 4,
                code: None,
                quantity: 4,
            },
        ]);
        let committed = db
            .transaction(async move |tx| {
                let tickets = tx
                    .submit(commands! {
                        inserted: write(insert.bind(seed)?),
                        primary: write(primary.bind(())?),
                        unique: write(unique.bind(Lookup { tenant: 1, code: 10 })?),
                        null_key: write(null_key.bind(())?),
                        rows: read(read.bind(())?),
                    })
                    .await?;
                {
                    let mut rows = tx.readback(tickets.reads.rows).await?;
                    assert_eq!(rows.try_next().await?, Some((2, 9)));
                    assert_eq!(rows.try_next().await?, Some((3, 3)));
                    assert_eq!(rows.try_next().await?, Some((4, 4)));
                    assert_eq!(rows.try_next().await?, None);
                }
                Ok::<_, Failure>(tickets.writes.finish())
            })
            .await
            .unwrap();
        let outputs = committed.outputs.into_named();
        assert_eq!(outputs.inserted, 3);
        assert_eq!(outputs.primary, 1);
        assert_eq!(outputs.unique, 1);
        assert_eq!(outputs.null_key, 0);
    });
}

#[test]
fn handwritten_foreign_key_uses_a_declared_unique_key_in_the_requested_order() {
    use db::{
        Batch, Field, FieldToken, ForeignDefinition, ForeignIdentity, ForeignKey, ForeignMember,
        Here, Next, NoFields, Params, PositionedColumn, Record, Table,
    };

    #[derive(Table)]
    #[vitreon(unique(code, tenant))]
    struct Parent {
        #[vitreon(primary_key)]
        id: i64,
        tenant: i32,
        code: Option<i64>,
        ordinary: i64,
    }

    struct Code;
    impl FieldToken for Code {
        type Value = Option<i64>;
        type Name = db::field_name!(code);
    }
    struct Tenant;
    impl FieldToken for Tenant {
        type Value = i32;
        type Name = db::field_name!(tenant);
    }

    #[derive(Clone)]
    struct Child {
        code: Option<i64>,
        tenant: i32,
    }

    impl db::field_names::FieldMember<db::field_name!(code)> for Child {
        type Index = Here;
    }
    impl db::field_names::FieldMember<db::field_name!(tenant)> for Child {
        type Index = Next<Here>;
    }

    impl Table for Child {
        type Columns = ();
        type __Fields = Field<Code, Field<Tenant, NoFields>>;
        type __IdentityValues<P: Params> = ();
        type __ForeignTargets = ForeignKey<ParentReference, ()>;
        type __Checks = ();
        type __UniqueKeys = ();

        fn __clone_row(&self) -> Self {
            self.clone()
        }

        fn __row(&self) -> <Self::__Fields as Record>::Refs<'_> {
            (&self.code, (&self.tenant, ()))
        }
    }

    struct ParentReference;
    impl ForeignDefinition<Child> for ParentReference {
        type Target = Parent;
        type Local = (
            PositionedColumn<Child, Option<i64>, Here>,
            PositionedColumn<Child, i32, Next<Here>>,
        );
        type Remote = (
            PositionedColumn<Parent, Option<i64>, Next<Next<Here>>>,
            PositionedColumn<Parent, i32, Next<Here>>,
        );
        const NAME: &'static str = "Child(code,tenant)";
        fn columns() -> (Self::Local, Self::Remote) {
            let parent = Parent::__positioned_columns();
            (
                (
                    PositionedColumn::<Child, Option<i64>>::__field::<Here>(&Code),
                    PositionedColumn::<Child, i32>::__field::<Next<Here>>(&Tenant),
                ),
                (parent.code, parent.tenant),
            )
        }
    }
    impl ForeignMember<Parent, <ParentReference as ForeignIdentity<Child>>::Pairs> for Child {
        type Index = Here;
    }

    #[derive(db::Schema)]
    #[allow(dead_code)]
    struct Catalog {
        parents: Parent,
        children: Child,
    }

    block_on(async {
        let db = Database::<Catalog>::create(&Target::temporary())
            .await
            .unwrap();
        let parent = db
            .prepare(&db::pipeline! {
                schema: Catalog,
                params: Batch<Parent> as _rows,
                operation: Parent::insert().batch(),
            })
            .await
            .unwrap();
        let child = db
            .prepare(&db::pipeline! {
                schema: Catalog,
                params: Batch<Child> as _rows,
                operation: db::InsertBuilder::<Child>::__new().batch(),
            })
            .await
            .unwrap();

        db.transaction(async |tx| {
            tx.submit(Commands::write(parent.bind(Batch::new(vec![Parent {
                id: 1,
                tenant: 7,
                code: Some(12),
                ordinary: 4,
            }]))?))
            .await?;
            tx.submit(Commands::write(child.bind(Batch::new(vec![
                Child {
                    code: Some(12),
                    tenant: 7,
                },
                Child {
                    code: None,
                    tenant: 8,
                },
            ]))?))
            .await?;
            Ok::<_, Failure>(tx.complete(()))
        })
        .await
        .unwrap();

        let missing = db
            .transaction(async |tx| {
                let tickets = tx
                    .submit(Commands::write(
                        child
                            .bind(Batch::new(vec![Child {
                                code: Some(12),
                                tenant: 8,
                            }]))
                            .unwrap(),
                    ))
                    .await?;
                Ok::<_, CommandError>(tickets.writes.finish())
            })
            .await;
        assert!(matches!(
            missing,
            Err(TransactionError::Callback(CommandError::Execution(
                BatchedError::Submit(SubmitError::Aborted(ExecutionError::ForeignKeyViolation(
                    "Child(code,tenant)"
                )))
            )))
        ));
    });
}
