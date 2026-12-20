//! External acceptance coverage for the public VT-02 execution path.

#![allow(dead_code)]

use db::{self as vitreon, table::TableOperations};
use futures::executor::block_on;
use vitreon::{
    AbortCause, Batch, BatchedError, CommandError, Commands, CommitError, Database, Date, Decimal,
    DecimalPrecision, ExecutionError, Expr, F64, FullJoin, Group, InnerJoin, LeftJoin, Nulls,
    ParamLayout, Params, Pipeline, PipelineDescriptor, ReadOperation, RightJoin, Schema,
    SubmitError, Table, Target, Timestamp, TransactionError, Uuid, ValidDecimalScale,
    WriteOperation,
};

async fn database<S: Schema>() -> Database<S, db::ReadWrite, db::TemporaryStorage> {
    Database::create(&Target::temporary()).await.unwrap()
}

async fn read<S: Schema, P: Params, O: ReadOperation + vitreon::OperationFor<S, P, I>, I>(
    db: &Database<S, db::ReadWrite, db::TemporaryStorage>,
    operation: O,
    params: P,
) -> Result<Vec<O::Row>, SubmitError> {
    let pipeline = Pipeline::<S>::new(PipelineDescriptor {
        operation,
        params: ParamLayout::new(),
    });
    let prepared = db.prepare(&pipeline).await.unwrap();
    let result = db
        .transaction(async |tx| {
            let tickets = tx
                .submit(Commands::read(prepared.bind(params).unwrap()))
                .await?;
            let mut result = tx.readback(tickets.reads).await.unwrap();
            let mut rows = Vec::new();
            while let Some(row) = result.try_next().await.unwrap() {
                rows.push(row);
            }
            drop(result);
            Ok::<_, CommandError>(tx.complete(rows))
        })
        .await;
    match result {
        Ok(committed) => Ok(committed.value),
        Err(TransactionError::Callback(CommandError::Execution(BatchedError::Submit(error)))) => {
            Err(error)
        }
        Err(error) => panic!("unexpected read failure: {error}"),
    }
}

async fn write<
    S: Schema,
    P: Params,
    O: WriteOperation<Output = u64> + vitreon::OperationFor<S, P, I>,
    I,
>(
    db: &Database<S, db::ReadWrite, db::TemporaryStorage>,
    operation: O,
    params: P,
) -> Result<u64, ExecutionError> {
    let pipeline = Pipeline::<S>::new(PipelineDescriptor {
        operation,
        params: ParamLayout::new(),
    });
    let prepared = db.prepare(&pipeline).await.unwrap();
    let result = db
        .transaction(async |tx| {
            let tickets = tx
                .submit(Commands::write(prepared.bind(params).unwrap()))
                .await?;
            Ok::<_, CommandError>(tickets.writes.finish())
        })
        .await;
    match result {
        Ok(committed) => Ok(committed.outputs),
        Err(TransactionError::Callback(CommandError::Execution(BatchedError::Submit(
            SubmitError::Aborted(cause),
        )))) => Err(cause),
        Err(error) => panic!("unexpected write failure: {error}"),
    }
}

#[derive(Table, Params)]
struct Item {
    #[vitreon(primary_key)]
    id: i64,
    bucket: Option<i32>,
    quantity: i64,
}

#[derive(Table, Params)]
struct Tag {
    #[vitreon(primary_key)]
    id: i64,
    bucket: Option<i32>,
    label: Option<String>,
}

#[derive(Schema)]
struct Catalog {
    items: Item,
    tags: Tag,
}

#[derive(Params)]
struct Threshold {
    value: i32,
}

async fn catalog() -> Database<Catalog, db::ReadWrite, db::TemporaryStorage> {
    let db = database().await;
    let items = [
        (10, Some(2), 2),
        (20, None, 3),
        (30, Some(1), 1),
        (40, Some(1), 1),
        (50, None, 5),
    ];
    let items = items
        .into_iter()
        .map(|(id, bucket, quantity)| Item {
            id,
            bucket,
            quantity,
        })
        .collect();
    assert_eq!(
        write(&db, Item::insert().batch(), Batch::new(items)).await,
        Ok(5)
    );
    let tags = [
        (100, Some(1), Some("first")),
        (101, Some(1), None),
        (102, None, Some("null")),
        (103, Some(3), Some("other")),
    ];
    let tags = tags
        .into_iter()
        .map(|(id, bucket, label)| Tag {
            id,
            bucket,
            label: label.map(String::from),
        })
        .collect();
    assert_eq!(
        write(&db, Tag::insert().batch(), Batch::new(tags)).await,
        Ok(4)
    );
    db
}

#[test]
fn point_range_and_ordered_pages() {
    block_on(async {
        let db = catalog().await;
        let params = Threshold::layout();
        let p = params.slots();
        let point = Pipeline::<Catalog>::new(PipelineDescriptor {
            operation: Item::select((Item::id, Item::quantity)).filter(Item::id.eq(p.value)),
            params,
        });
        let point = db.prepare(&point).await.unwrap();
        for (value, expected) in [(10, vec![(10, 2)]), (999, vec![])] {
            db.transaction(async |tx| {
                let ticket = tx
                    .submit(Commands::read(point.bind(Threshold { value }).unwrap()))
                    .await?
                    .reads;
                {
                    let mut rows = tx.readback(ticket).await.unwrap();
                    for row in expected {
                        assert_eq!(rows.try_next().await.unwrap(), Some(row));
                    }
                    assert_eq!(rows.try_next().await.unwrap(), None);
                }
                Ok::<_, CommandError>(tx.complete(()))
            })
            .await
            .unwrap();
        }
        for (value, expected) in [
            (1, vec![]),
            (3, vec![10, 30, 40]),
            (6, vec![10, 20, 30, 40, 50]),
        ] {
            let query = Item::select(Item::id)
                .filter(Item::quantity.lt(p.value))
                .order_by(Item::id.asc());
            assert_eq!(
                read(&db, query, Threshold { value }).await.unwrap(),
                expected
            );
        }
        for (offset, limit, expected) in [
            (0, 1, vec![30]),
            (1, 2, vec![40, 10]),
            (3, 2, vec![20, 50]),
            (5, 2, vec![]),
            (0, 0, vec![]),
        ] {
            let query = Item::select(Item::id)
                .order_by(Item::quantity.asc())
                .order_by(Item::id.asc())
                .page(offset, limit);
            assert_eq!(read(&db, query, ()).await.unwrap(), expected);
        }
    });
}

#[test]
fn rust_literals_infer_the_destination_integer_type() {
    use db::IntoExpr;

    block_on(async {
        let db = catalog().await;
        let update = Item::update()
            .filter(Item::id.eq(10))
            .set(Item::quantity, 3_000_000_001);
        assert_eq!(write(&db, update, ()).await, Ok(1));

        let query = Item::select((
            Item::quantity - 3_000_000_000,
            Item::quantity.nullable().eq(None),
            Item::quantity.nullable().eq(Some(3_000_000_001)),
        ))
        .filter(Item::quantity.eq(3_000_000_001))
        .filter(Item::quantity.eq(3_000_000_001.into_expr()))
        .filter(Item::quantity.eq(Expr::literal(3_000_000_001)));
        assert_eq!(read(&db, query, ()).await.unwrap(), [(1, None, Some(true))]);
    });
}

#[test]
fn converting_a_typed_source_to_an_expression_infers_its_original_type() {
    use db::IntoExpr;

    block_on(async {
        let db = catalog().await;
        let quantity = Item::quantity.into_expr();
        let bucket = Item::bucket.into_expr();
        let threshold = Threshold::layout().slots().value.into_expr();
        let query = Item::select((Item::id, bucket))
            .filter(quantity.gt(1))
            .filter(Item::quantity.eq(threshold.cast::<i64>()));
        assert_eq!(
            read(&db, query, Threshold { value: 2 }).await.unwrap(),
            [(10, Some(2))]
        );
    });
}

#[test]
fn generic_scalar_comparisons_keep_non_null_results_and_basic_ordering() {
    use db::{Column, Order, Scalar};

    fn filter_and_order<T: Table, V: Scalar>(
        column: Column<T, V>,
        value: V,
    ) -> (Expr<T, bool>, Order<T>) {
        (column.eq(value), column.asc())
    }

    block_on(async {
        let db = catalog().await;
        let (predicate, order) = filter_and_order(Item::quantity, 1);
        let query = Item::select(Item::id)
            .filter(predicate)
            .order_by(order)
            .order_by(Item::id.asc());
        assert_eq!(read(&db, query, ()).await.unwrap(), [30, 40]);
    });
}

#[test]
fn null_order_is_explicit_and_independent_of_direction() {
    block_on(async {
        let db = catalog().await;
        for (descending, nulls, expected) in [
            (false, Nulls::First, [20, 50, 30, 40, 10]),
            (false, Nulls::Last, [30, 40, 10, 20, 50]),
            (true, Nulls::First, [20, 50, 10, 30, 40]),
            (true, Nulls::Last, [10, 30, 40, 20, 50]),
        ] {
            let order = if descending {
                Item::bucket.desc_nulls(nulls)
            } else {
                Item::bucket.asc_nulls(nulls)
            };
            let query = Item::select(Item::id)
                .order_by(order)
                .order_by(Item::id.asc());
            assert_eq!(read(&db, query, ()).await.unwrap(), expected);
        }
        assert!(
            read(
                &db,
                Item::select(Item::id).filter(Item::bucket.eq(None)),
                ()
            )
            .await
            .unwrap()
            .is_empty()
        );
    });
}

#[test]
fn joins_use_three_valued_on_and_type_the_missing_side_as_nullable() {
    block_on(async {
        let db = catalog().await;
        type Inner = InnerJoin<Item, Tag>;
        type Left = LeftJoin<Item, Tag>;
        type Right = RightJoin<Item, Tag>;
        type Full = FullJoin<Item, Tag>;
        let on = Inner::left(Item::bucket).eq(Inner::right(Tag::bucket));
        let inner = Item::query()
            .inner_join(Tag::query(), on.clone())
            .select((Inner::left(Item::id), Inner::right(Tag::id)))
            .order_by(Inner::left(Item::id).asc())
            .order_by(Inner::right(Tag::id).asc());
        assert_eq!(
            read(&db, inner, ()).await.unwrap(),
            [(30, 100), (30, 101), (40, 100), (40, 101)]
        );

        let left = Item::query()
            .left_join(Tag::query(), on.clone())
            .select((
                Left::left(Item::id),
                Left::right(Tag::id),
                Left::right(Tag::label),
            ))
            .order_by(Left::left(Item::id).asc())
            .order_by(Left::right(Tag::id).asc_nulls(Nulls::Last));
        assert_eq!(
            read(&db, left, ()).await.unwrap(),
            [
                (10, None, None),
                (20, None, None),
                (30, Some(100), Some("first".into())),
                (30, Some(101), None),
                (40, Some(100), Some("first".into())),
                (40, Some(101), None),
                (50, None, None),
            ]
        );

        let right = Item::query()
            .right_join(Tag::query(), on.clone())
            .select((Right::left(Item::id), Right::right(Tag::id)))
            .order_by(Right::right(Tag::id).asc())
            .order_by(Right::left(Item::id).asc_nulls(Nulls::Last));
        assert_eq!(
            read(&db, right, ()).await.unwrap(),
            [
                (Some(30), 100),
                (Some(40), 100),
                (Some(30), 101),
                (Some(40), 101),
                (None, 102),
                (None, 103),
            ]
        );

        for (exclude_left, exclude_right, expected) in [
            (false, false, vec![(Some(10), None), (None, Some(103))]),
            (true, false, vec![(None, Some(103))]),
            (false, true, vec![(Some(10), None)]),
            (true, true, vec![]),
        ] {
            let left = Item::query().filter(Item::id.eq(if exclude_left { 999 } else { 10 }));
            let right = Tag::query().filter(Tag::id.eq(if exclude_right { 999 } else { 103 }));
            let full = left
                .full_join(right, on.clone())
                .select((Full::left(Item::id), Full::right(Tag::id)))
                .order_by(Full::left(Item::id).asc_nulls(Nulls::Last));
            assert_eq!(read(&db, full, ()).await.unwrap(), expected);
        }
    });
}

#[test]
fn a_joined_aggregate_shares_one_parameter_layout_through_its_source_and_expressions() {
    #[derive(Params)]
    struct Filter {
        min_item: i64,
        min_tag: i64,
        floor: i64,
    }

    fn item_range(slot: db::Param<i64, Filter>) -> Expr<Item, bool, db::Uses<Filter>> {
        Item::id.ge(slot)
    }

    block_on(async {
        let db = catalog().await;
        let params = Filter::layout();
        let p = params.slots();
        type Pair = InnerJoin<Item, Tag>;
        type ByBucket = Group<Pair, Option<i32>>;
        let matching = Pair::left(Item::bucket).eq(Pair::right(Tag::bucket));
        let operation = Item::query()
            .filter(item_range(p.min_item))
            .inner_join(Tag::query().filter(Tag::id.ge(p.min_tag)), matching)
            .group_by(Pair::left(Item::bucket))
            .having(ByBucket::count_all().ge(p.floor))
            .select((
                ByBucket::keys(),
                ByBucket::sum(Pair::right(Tag::id) + p.floor),
            ))
            .order_by(Expr::<ByBucket, i64, _>::from(p.floor).asc());
        let pipeline = Pipeline::new(PipelineDescriptor { operation, params });
        let prepared = db.prepare(&pipeline).await.unwrap();
        for (min_item, min_tag, floor, expected) in [
            (20, 100, 1, Some((Some(1), Some(406)))),
            (40, 101, 1, Some((Some(1), Some(102)))),
            (40, 101, 2, None),
        ] {
            db.transaction(async |tx| {
                let bound = prepared
                    .bind(Filter {
                        min_item,
                        min_tag,
                        floor,
                    })
                    .unwrap();
                let ticket = tx.submit(Commands::read(bound)).await?.reads;
                {
                    let mut rows = tx.readback(ticket).await.unwrap();
                    assert_eq!(rows.try_next().await.unwrap(), expected);
                    assert_eq!(rows.try_next().await.unwrap(), None);
                }
                Ok::<_, CommandError>(tx.complete(()))
            })
            .await
            .unwrap();
        }
    });
}

#[test]
fn grouping_distinct_and_aggregates_treat_null_as_specified() {
    block_on(async {
        let db = catalog().await;
        type Whole = Group<Item, ()>;
        type ByBucket = Group<Item, Option<i32>>;
        let avg = Decimal::<38, 18>::from_coefficient(1_500_000_000_000_000_000).unwrap();
        for (predicate, expected) in [
            (
                Item::bucket.eq(Some(1)).or(Item::bucket.eq(Some(2))),
                (3, 3, Some(4), None, Some(1), Some(2)),
            ),
            (
                Item::id
                    .le(30)
                    .nullable()
                    .and((!Item::bucket.is_null()).nullable()),
                (2, 2, Some(3), Some(avg), Some(1), Some(2)),
            ),
            (
                Item::bucket.is_null().nullable(),
                (2, 0, None, None, None, None),
            ),
            (Item::id.eq(999).nullable(), (0, 0, None, None, None, None)),
        ] {
            // The repeating 4/3 average is tested separately as an inexact result.
            let source = Item::query().filter(predicate);
            if expected.0 == 3 {
                let query = source.aggregate().select(Whole::avg(Item::quantity));
                assert_eq!(
                    read(&db, query, ()).await,
                    Err(SubmitError::Aborted(ExecutionError::InexactResult))
                );
                continue;
            }
            let is_some = !Item::bucket.is_null();
            let value = is_some.case(Item::quantity.nullable(), None::<i64>);
            let query = source.aggregate().select((
                Whole::count_all(),
                Whole::count(value.clone()),
                Whole::sum(value.clone()),
                Whole::avg(value.clone()),
                Whole::min(value.clone()),
                Whole::max(value),
            ));
            assert_eq!(read(&db, query, ()).await.unwrap(), [expected]);
        }

        let grouped = Item::query()
            .group_by(Item::bucket)
            .select((
                ByBucket::key(),
                ByBucket::count_all(),
                ByBucket::sum(Item::quantity),
            ))
            .order_by(ByBucket::key().asc_nulls(Nulls::First));
        assert_eq!(
            read(&db, grouped, ()).await.unwrap(),
            [
                (None, 2, Some(8)),
                (Some(1), 2, Some(2)),
                (Some(2), 1, Some(2))
            ]
        );
        let composite = Item::query()
            .group_by((Item::bucket, Item::quantity))
            .select(Group::<Item, (Option<i32>, i64)>::keys());
        let mut actual = read(&db, composite, ()).await.unwrap();
        actual.sort();
        assert_eq!(actual, [(None, 3), (None, 5), (Some(1), 1), (Some(2), 2)]);

        for (condition, expected) in [
            (ByBucket::key().eq(1), vec![Some(1)]),
            (ByBucket::key().eq(None), vec![]),
            (ByBucket::count_all().gt(1).nullable(), vec![Some(1), None]),
        ] {
            let query = Item::query()
                .group_by(Item::bucket)
                .having(condition)
                .select(ByBucket::key())
                .order_by(ByBucket::key().asc_nulls(Nulls::Last));
            assert_eq!(read(&db, query, ()).await.unwrap(), expected);
        }

        for (offset, limit, expected) in [
            (0, 9, vec![None, Some(1), Some(2)]),
            (1, 1, vec![Some(1)]),
            (2, 5, vec![Some(2)]),
        ] {
            let query = Item::select(Item::bucket)
                .distinct()
                .order_by(Item::bucket.asc_nulls(Nulls::First))
                .page(offset, limit);
            assert_eq!(read(&db, query, ()).await.unwrap(), expected);
        }
    });
}

#[derive(Table, Params)]
struct Scalars {
    #[vitreon(primary_key)]
    id: i32,
    flag: bool,
    long: i64,
    decimal: Decimal<38, 4>,
    float: F64,
    text: String,
    bytes: Vec<u8>,
    uuid: Uuid,
    date: Date,
    timestamp: Timestamp,
}

#[derive(Schema)]
struct TypeSchema {
    values: Scalars,
}

fn float(value: f64) -> F64 {
    F64::new(value).unwrap()
}

fn decimal<const P: u32, const S: u32>(coefficient: i128) -> Decimal<P, S>
where
    DecimalPrecision<P>: ValidDecimalScale<S>,
{
    Decimal::from_coefficient(coefficient).unwrap()
}

#[test]
fn approved_types_round_trip_and_share_comparison_rules() {
    block_on(async {
        let db = database::<TypeSchema>().await;
        let cases = [
            (1, false, -1, -50_001, -0.0, "A", vec![1], [1; 16], -1, -1),
            (
                2,
                true,
                i64::MAX,
                50_001,
                0.0,
                "a",
                vec![255],
                [2; 16],
                0,
                0,
            ),
            (
                3,
                true,
                0,
                0,
                -1.5,
                "e\u{301}",
                vec![255, 0],
                [3; 16],
                1,
                999_999,
            ),
            (
                4,
                false,
                1,
                10_000,
                f64::MAX,
                "é",
                vec![],
                [0; 16],
                2,
                1_000_000,
            ),
        ];
        for (id, flag, long, coefficient, raw_float, text, bytes, uuid, days, micros) in cases {
            let row = Scalars {
                id,
                flag,
                long,
                decimal: decimal(coefficient),
                float: float(raw_float),
                text: text.into(),
                bytes: bytes.clone(),
                uuid: Uuid::from_bytes(uuid),
                date: Date::from_days_since_epoch(days),
                timestamp: Timestamp::from_micros_since_epoch(micros),
            };
            assert_eq!(
                write(
                    &db,
                    Scalars::insert().values(Scalars::layout().slots()),
                    row
                )
                .await,
                Ok(1)
            );
            let query = Scalars::select((
                Scalars::id,
                Scalars::flag,
                Scalars::long,
                Scalars::decimal,
                Scalars::float,
                (
                    Scalars::text,
                    Scalars::bytes,
                    Scalars::uuid,
                    Scalars::date,
                    Scalars::timestamp,
                ),
            ))
            .filter(Scalars::id.eq(id));
            let actual = read(&db, query, ()).await.unwrap();
            assert_eq!(
                actual,
                [(
                    id,
                    flag,
                    long,
                    decimal(coefficient),
                    float(raw_float),
                    (
                        text.into(),
                        bytes,
                        Uuid::from_bytes(uuid),
                        Date::from_days_since_epoch(days),
                        Timestamp::from_micros_since_epoch(micros)
                    )
                )]
            );
        }

        for (predicate, expected) in [
            (Scalars::flag.eq(true), vec![2, 3]),
            (Scalars::decimal.lt(decimal::<38, 4>(1)), vec![1, 3]),
            (Scalars::float.eq(float(-0.0)), vec![1, 2]),
            (Scalars::text.eq("é".to_owned()), vec![4]),
            (Scalars::text.lt("a".to_owned()), vec![1]),
            (Scalars::bytes.gt(vec![1]), vec![2, 3]),
            (Scalars::uuid.lt(Uuid::from_bytes([2; 16])), vec![1, 4]),
            (Scalars::date.lt(Date::from_days_since_epoch(1)), vec![1, 2]),
            (
                Scalars::timestamp.gt(Timestamp::from_micros_since_epoch(0)),
                vec![3, 4],
            ),
        ] {
            let query = Scalars::select(Scalars::id)
                .filter(predicate)
                .order_by(Scalars::id.asc());
            assert_eq!(read(&db, query, ()).await.unwrap(), expected);
        }
        let zeros = Scalars::select(Scalars::float)
            .filter(Scalars::float.eq(float(0.0)))
            .distinct();
        assert_eq!(read(&db, zeros, ()).await.unwrap(), [float(0.0)]);

        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(F64::try_from(invalid), Err(ExecutionError::NonFiniteFloat));
        }
        let limit = 10_i128.pow(38);
        assert_eq!(decimal::<38, 0>(limit - 1).coefficient(), limit - 1);
        for value in [limit, -limit, i128::MIN] {
            assert_eq!(
                Decimal::<38, 0>::from_coefficient(value),
                Err(ExecutionError::DecimalOverflow)
            );
        }
        let query = Scalars::select(Scalars::id)
            .filter(Scalars::long.ge(Threshold::layout().slots().value))
            .order_by(Scalars::id.asc());
        assert_eq!(
            read(&db, query, Threshold { value: 0 }).await.unwrap(),
            [2, 3, 4]
        );
    });
}

#[test]
fn distinct_check_expression_trees_preserve_arithmetic_grouping() {
    #[derive(Table, Params)]
    #[vitreon(check(((Self::left + Self::middle) * Self::right).ge(9_i64)))]
    #[vitreon(check((Self::left + Self::middle * Self::right).ge(9_i64)))]
    struct Calculation {
        left: i64,
        middle: i64,
        right: i64,
    }

    #[derive(Schema)]
    struct Calculations {
        rows: Calculation,
    }

    block_on(async {
        let db = database::<Calculations>().await;
        for (row, valid) in [
            (
                Calculation {
                    left: 3,
                    middle: 2,
                    right: 3,
                },
                true,
            ),
            (
                Calculation {
                    left: 1,
                    middle: 2,
                    right: 3,
                },
                false,
            ),
            (
                Calculation {
                    left: 10,
                    middle: -3,
                    right: -2,
                },
                false,
            ),
        ] {
            let result = write(
                &db,
                Calculation::insert().values(Calculation::layout().slots()),
                row,
            )
            .await;
            if valid {
                assert_eq!(result, Ok(1));
            } else {
                assert!(matches!(result, Err(ExecutionError::CheckViolation(_))));
            }
        }
    });
}

#[test]
fn typed_check_literals_preserve_nullable_comparisons_and_scalar_values() {
    type Count = i64;

    #[derive(Table, Params)]
    #[vitreon(check(Self::quantity.ge(Self::minimum)))]
    #[vitreon(check(Self::flag.or(Self::label.eq("alternate".to_owned()))))]
    #[vitreon(check(Self::nullable.ne(None::<i64>).or(Self::nullable.is_null().nullable())))]
    pub struct Item {
        #[vitreon(check(ge(2)), check(ge(0_i64)))]
        quantity: Count,
        minimum: i32,
        #[vitreon(check(ne(r"forbidden")))]
        label: String,
        flag: bool,
        #[vitreon(check(ge(Some(-1_i64))))]
        nullable: Option<i64>,
    }

    #[derive(Schema)]
    struct Items {
        rows: Item,
    }

    block_on(async {
        let db = database::<Items>().await;
        for (quantity, minimum, label, flag, nullable, valid) in [
            (2, 1, "good", true, None, true),
            (2, 2, "alternate", false, Some(-1), true),
            (1, 1, "good", true, None, false),
            (2, 3, "good", true, None, false),
            (2, 1, "forbidden", true, None, false),
            (2, 1, "good", false, None, false),
            (2, 1, "good", true, Some(-2), false),
        ] {
            let row = Item {
                quantity,
                minimum,
                label: label.into(),
                flag,
                nullable,
            };
            let result = write(&db, Item::insert().values(Item::layout().slots()), row).await;
            if valid {
                assert_eq!(result, Ok(1));
            } else {
                assert!(matches!(result, Err(ExecutionError::CheckViolation(_))));
            }
        }
    });
}

#[derive(Table, Params)]
struct Parent {
    #[vitreon(primary_key)]
    tenant: i32,
    #[vitreon(primary_key)]
    id: i64,
    #[vitreon(unique)]
    code: Option<i64>,
}

#[derive(Table, Params)]
#[vitreon(foreign_key((parent, tenant), (Parent::id, Parent::tenant)))]
struct Child {
    #[vitreon(primary_key)]
    id: i64,
    tenant: Option<i32>,
    parent: Option<i64>,
    #[vitreon(references(Parent::code))]
    code: Option<i64>,
    #[vitreon(check(gt(0_i64)))]
    score: Option<i64>,
}

#[derive(Schema)]
struct Relationships {
    parents: Parent,
    children: Child,
}

fn parent(tenant: i32, id: i64, code: Option<i64>) -> Parent {
    Parent { tenant, id, code }
}

fn child(
    id: i64,
    tenant: Option<i32>,
    parent: Option<i64>,
    code: Option<i64>,
    score: Option<i64>,
) -> Child {
    Child {
        id,
        tenant,
        parent,
        code,
        score,
    }
}

#[test]
fn each_constraint_accepts_valid_sets_and_rejects_violations() {
    block_on(async {
        let db = database::<Relationships>().await;
        for (row, expected) in [
            (parent(1, 1, Some(10)), Ok(1)),
            (parent(1, 2, Some(20)), Ok(1)),
            (parent(1, 3, None), Ok(1)),
            (parent(2, 3, None), Ok(1)),
            (
                parent(1, 1, Some(99)),
                Err(ExecutionError::DuplicatePrimaryKey),
            ),
            (
                parent(1, 5, Some(20)),
                Err(ExecutionError::UniqueViolation("Parent(code)")),
            ),
        ] {
            assert_eq!(
                write(&db, Parent::insert().values(Parent::layout().slots()), row).await,
                expected
            );
        }
        for (row, expected) in [
            (child(1, Some(1), Some(1), Some(10), Some(1)), Ok(1)),
            (child(2, None, Some(999), None, None), Ok(1)),
            (child(3, Some(999), None, None, None), Ok(1)),
            (
                child(4, Some(1), Some(999), None, None),
                Err(ExecutionError::ForeignKeyViolation(
                    "Child(parent, tenant) -> Parent(id, tenant)",
                )),
            ),
            (
                child(4, None, None, Some(999), None),
                Err(ExecutionError::ForeignKeyViolation(
                    "Child(code) -> Parent(code)",
                )),
            ),
            (
                child(4, None, None, None, Some(-1)),
                Err(ExecutionError::CheckViolation("Child(score) gt(0_i64)")),
            ),
        ] {
            assert_eq!(
                write(&db, Child::insert().values(Child::layout().slots()), row).await,
                expected
            );
        }
        assert_eq!(
            write(&db, Parent::delete().filter(Parent::id.eq(1)), ()).await,
            Err(ExecutionError::ForeignKeyViolation(
                "Child(parent, tenant) -> Parent(id, tenant)"
            ))
        );
        assert_eq!(
            write(
                &db,
                Parent::update().filter(Parent::id.eq(1)).set(Parent::id, 6),
                ()
            )
            .await,
            Err(ExecutionError::ForeignKeyViolation(
                "Child(parent, tenant) -> Parent(id, tenant)"
            ))
        );
        assert_eq!(
            write(
                &db,
                Parent::update()
                    .filter(Parent::id.eq(1))
                    .set(Parent::code, Some(30_i64)),
                ()
            )
            .await,
            Err(ExecutionError::ForeignKeyViolation(
                "Child(code) -> Parent(code)"
            ))
        );
        assert_eq!(
            write(
                &db,
                Child::delete().filter(Child::parent.eq(None::<i64>)),
                ()
            )
            .await,
            Ok(0)
        );
        assert_eq!(
            write(&db, Child::delete().filter(Child::parent.is_null()), ()).await,
            Ok(1)
        );
        assert_eq!(write(&db, Child::delete(), ()).await, Ok(2));
        assert_eq!(write(&db, Parent::delete(), ()).await, Ok(4));
    });
}

#[test]
fn set_mutations_validate_the_complete_candidate_and_abort_previous_commands() {
    block_on(async {
        let db = database::<Relationships>().await;
        assert_eq!(
            write(
                &db,
                Parent::insert().batch(),
                Batch::new(vec![parent(1, 1, Some(10)), parent(1, 2, Some(20))])
            )
            .await,
            Ok(2)
        );
        assert_eq!(
            write(
                &db,
                Child::insert().batch(),
                Batch::new(vec![
                    child(1, Some(1), Some(1), Some(10), Some(1)),
                    child(2, Some(1), Some(2), Some(20), None),
                ])
            )
            .await,
            Ok(2)
        );

        let swap = Parent::update()
            .set(Parent::id, Expr::<Parent, i64>::literal(3) - Parent::id)
            .set(
                Parent::code,
                Expr::<Parent, Option<i64>>::literal(Some(30)) - Parent::code,
            );
        assert_eq!(write(&db, swap, ()).await, Ok(2));

        let replace = Parent::upsert().batch();
        assert_eq!(
            write(
                &db,
                replace,
                Batch::new(vec![
                    parent(1, 1, Some(10)),
                    parent(1, 2, Some(20)),
                    parent(1, 3, Some(30)),
                ])
            )
            .await,
            Ok(3)
        );
        assert_eq!(
            write(
                &db,
                Parent::upsert().values(Parent::layout().slots()),
                parent(1, 3, Some(33))
            )
            .await,
            Ok(1)
        );

        for (rows, expected) in [
            (
                vec![parent(1, 1, Some(91)), parent(1, 1, Some(10))],
                ExecutionError::DuplicatePrimaryKey,
            ),
            (
                vec![parent(1, 1, Some(91))],
                ExecutionError::ForeignKeyViolation("Child(code) -> Parent(code)"),
            ),
        ] {
            assert_eq!(
                write(&db, Parent::upsert().batch(), Batch::new(rows)).await,
                Err(expected)
            );
        }

        let bad_set = Parent::update()
            .filter(Parent::id.le(2))
            .set(Parent::code, (Parent::id + 80_i64).nullable());
        let repair = Parent::update().set(
            Parent::code,
            (Expr::<Parent, i64>::literal(10) * Parent::id).nullable(),
        );
        let prior_write = Child::delete().filter(Child::id.eq(1));
        let prepare = |operation| {
            Pipeline::<Relationships>::new(PipelineDescriptor {
                operation,
                params: ParamLayout::<()>::new(),
            })
        };
        let bad = db.prepare(&prepare(bad_set)).await.unwrap();
        let repair = db.prepare(&prepare(repair)).await.unwrap();
        let prior_write = Pipeline::<Relationships>::new(PipelineDescriptor {
            operation: prior_write,
            params: ParamLayout::<()>::new(),
        });
        let prior_write = db.prepare(&prior_write).await.unwrap();
        let failure = ExecutionError::UniqueViolation("Parent(code)");
        let cause = ExecutionError::ForeignKeyViolation("Child(code) -> Parent(code)");
        let result = db.transaction(async |tx| {
            tx.submit(Commands::write(prior_write.bind(()).unwrap())).await?;
            let bad_then_repair = Commands::write(bad.bind(()).unwrap())
                .and(Commands::write(repair.bind(()).unwrap()));
            for error in [tx.submit(bad_then_repair).await.err(), tx.submit(Commands::empty()).await.err()] {
                assert!(matches!(
                    error,
                    Some(CommandError::Execution(BatchedError::Submit(SubmitError::Aborted(error))))
                        if error == cause
                ));
            }
            Ok::<_, CommandError>(tx.complete(()))
        }).await;
        assert!(matches!(
            result,
            Err(TransactionError::Commit {
                source: CommitError::NotCommitted(AbortCause::Execution(error)), ..
            }) if error == cause
        ));
        for (rows, expected) in [
            (
                vec![parent(1, 4, Some(44)), parent(1, 5, Some(44))],
                Err(failure),
            ),
            (vec![], Ok(0)),
        ] {
            assert_eq!(
                write(&db, Parent::insert().batch(), Batch::new(rows)).await,
                expected
            );
        }

        assert_eq!(
            read(
                &db,
                Parent::select((Parent::id, Parent::code)).order_by(Parent::id.asc()),
                ()
            )
            .await
            .unwrap(),
            [(1, Some(10)), (2, Some(20)), (3, Some(33))]
        );
        assert_eq!(
            read(&db, Child::select(Child::id).order_by(Child::id.asc()), ())
                .await
                .unwrap(),
            [1, 2]
        );
    });
}

#[test]
fn three_valued_truth_tables_short_circuit_and_case() {
    block_on(async {
        let db = catalog().await;
        for (lhs, rhs, and, or) in [
            (Some(true), Some(true), Some(true), Some(true)),
            (Some(true), Some(false), Some(false), Some(true)),
            (Some(true), None, None, Some(true)),
            (Some(false), Some(true), Some(false), Some(true)),
            (Some(false), Some(false), Some(false), Some(false)),
            (Some(false), None, Some(false), None),
            (None, Some(true), None, Some(true)),
            (None, Some(false), Some(false), None),
            (None, None, None, None),
        ] {
            let not = lhs.map(|value| !value);
            let lhs = Expr::<Item, Option<bool>>::literal(lhs);
            let query = Item::select((lhs.clone().and(rhs), lhs.clone().or(rhs), !lhs)).page(0, 1);
            assert_eq!(read(&db, query, ()).await.unwrap(), [(and, or, not)]);
        }
        let exploding = (Item::quantity / 0).eq(0).nullable();
        for (lhs, is_and, expected) in [
            (Some(false), true, Ok(vec![Some(false)])),
            (Some(true), false, Ok(vec![Some(true)])),
            (
                Some(true),
                true,
                Err(SubmitError::Aborted(ExecutionError::DivisionByZero)),
            ),
            (
                Some(false),
                false,
                Err(SubmitError::Aborted(ExecutionError::DivisionByZero)),
            ),
            (
                None,
                true,
                Err(SubmitError::Aborted(ExecutionError::DivisionByZero)),
            ),
            (
                None,
                false,
                Err(SubmitError::Aborted(ExecutionError::DivisionByZero)),
            ),
        ] {
            let left = Expr::<Item, Option<bool>>::literal(lhs);
            let expression = if is_and {
                left.and(exploding.clone())
            } else {
                left.or(exploding.clone())
            };
            assert_eq!(
                read(&db, Item::select(expression).page(0, 1), ()).await,
                expected
            );
        }
        for condition in [Some(true), Some(false), None] {
            let c = Expr::<Item, Option<bool>>::literal(condition);
            let failing = Item::quantity / 0;
            let value = if condition == Some(true) {
                c.clone().case(7, failing)
            } else {
                c.clone().case(failing, 7)
            };
            assert_eq!(
                read(&db, Item::select((value, !c)).page(0, 1), ()).await,
                Ok(vec![(7, condition.map(|value| !value))])
            );
        }
    });
}

#[test]
fn arithmetic_errors_and_exact_casts_flow_through_execution() {
    block_on(async {
        let db = catalog().await;
        let v = Expr::<Item, i64>::literal;
        let overflows = v(i64::MAX) + 1;
        let zero_divisor = v(1) / 0;
        for (expr, error) in [
            (overflows.clone(), ExecutionError::IntegerOverflow),
            (v(i64::MIN) - 1, ExecutionError::IntegerOverflow),
            (v(i64::MAX) * 2, ExecutionError::IntegerOverflow),
            (v(i64::MIN) / -1, ExecutionError::IntegerOverflow),
            (v(1) / 2, ExecutionError::InexactResult),
            (zero_divisor.clone(), ExecutionError::DivisionByZero),
            (
                overflows.clone() + zero_divisor.clone(),
                ExecutionError::IntegerOverflow,
            ),
            (
                zero_divisor.clone() + overflows,
                ExecutionError::DivisionByZero,
            ),
        ] {
            assert_eq!(
                read(&db, Item::select(expr), ()).await,
                Err(SubmitError::Aborted(error))
            );
        }

        for (value, expected) in [
            (123_i64, Ok(vec![123_i32])),
            (
                i64::MAX,
                Err(SubmitError::Aborted(ExecutionError::InvalidConversion)),
            ),
        ] {
            let query = Item::select(v(value).cast::<i32>()).page(0, 1);
            assert_eq!(read(&db, query, ()).await, expected);
        }
        for (value, expected) in [
            (1_i64 << 53, Ok(vec![float((1_i64 << 53) as f64)])),
            (
                (1_i64 << 53) + 1,
                Err(SubmitError::Aborted(ExecutionError::InvalidConversion)),
            ),
        ] {
            assert_eq!(
                read(&db, Item::select(v(value).cast::<F64>()).page(0, 1), ()).await,
                expected
            );
        }
        for (raw, expected) in [
            (float(-0.0), Ok(vec![decimal::<6, 3>(0)])),
            (float(0.125), Ok(vec![decimal::<6, 3>(125)])),
            (
                float(0.1),
                Err(SubmitError::Aborted(ExecutionError::InvalidConversion)),
            ),
        ] {
            let cast = Expr::<Item, F64>::literal(raw).cast::<Decimal<6, 3>>();
            assert_eq!(read(&db, Item::select(cast).page(0, 1), ()).await, expected);
        }
        let d = Expr::<Item, Decimal<4, 2>>::literal;
        for (expr, expected) in [
            (d(decimal(125)) * decimal(200), Ok(vec![decimal(250)])),
            (d(decimal(200)) / decimal(400), Ok(vec![decimal(50)])),
            (
                d(decimal(1)) / decimal(300),
                Err(SubmitError::Aborted(ExecutionError::InexactResult)),
            ),
            (
                d(decimal(9999)) + decimal(1),
                Err(SubmitError::Aborted(ExecutionError::DecimalOverflow)),
            ),
        ] {
            assert_eq!(read(&db, Item::select(expr).page(0, 1), ()).await, expected);
        }

        let f = Expr::<Item, F64>::literal;
        for (expr, error) in [
            (
                f(float(f64::MAX)) + float(f64::MAX),
                ExecutionError::NonFiniteFloat,
            ),
            (
                f(float(f64::MAX)) + float(2.0_f64.powi(969)),
                ExecutionError::NonFiniteFloat,
            ),
            (
                f(float(f64::MAX)) - float(f64::from_bits(1)),
                ExecutionError::InexactResult,
            ),
            (
                f(float(f64::from_bits(1))) / float(2.0),
                ExecutionError::InexactResult,
            ),
            (f(float(1.0)) / float(10.0), ExecutionError::InexactResult),
            (f(float(1.0)) / float(-0.0), ExecutionError::DivisionByZero),
        ] {
            assert_eq!(
                read(&db, Item::select(expr), ()).await,
                Err(SubmitError::Aborted(error))
            );
        }
        for (expression, expected) in [
            (f(float(3.5)) * float(2.0), 7.0),
            (f(float(1.0)) / float(-8.0), -0.125),
            (f(float(f64::from_bits(2))) / float(2.0), f64::from_bits(1)),
        ] {
            let operation = Item::select(expression).page(0, 1);
            assert_eq!(read(&db, operation, ()).await.unwrap(), [float(expected)]);
        }
        let cast = Expr::from(Item::bucket).cast::<Decimal<6, 2>>();
        let query = Item::select(cast).order_by(Item::id.asc());
        assert_eq!(
            read(&db, query, ()).await.unwrap(),
            [
                Some(decimal(200)),
                None,
                Some(decimal(100)),
                Some(decimal(100)),
                None
            ]
        );

        let null = Expr::<Item, Option<i64>>::literal(None);
        let null_arithmetic = Item::select(null.clone() + Some(1)).page(0, 1);
        assert_eq!(read(&db, null_arithmetic, ()).await.unwrap(), [None]);
        let query = Item::select(null + zero_divisor.nullable());
        assert_eq!(
            read(&db, query, ()).await,
            Err(SubmitError::Aborted(ExecutionError::DivisionByZero))
        );

        let failure = Item::update()
            .filter(Item::id.eq(10))
            .set(Item::quantity, Item::quantity / 0);
        assert_eq!(
            write(&db, failure, ()).await,
            Err(ExecutionError::DivisionByZero)
        );
        assert_eq!(
            read(
                &db,
                Item::select(Item::quantity).filter(Item::id.eq(10)),
                ()
            )
            .await
            .unwrap(),
            [2]
        );
    });
}

#[test]
fn decimal_values_and_nulls_are_supported_in_columns_parameters_and_literals() {
    block_on(async {
        #[derive(Table, Params)]
        struct Price {
            amount: Option<Decimal<38, 38>>,
        }
        #[derive(Schema)]
        struct Prices {
            prices: Price,
        }
        let db = database::<Prices>().await;
        let amount = Some(decimal(-1));
        assert_eq!(
            write(
                &db,
                Price::insert().values(Price::layout().slots()),
                Price { amount },
            )
            .await,
            Ok(1)
        );
        let null = Expr::<Price, Option<Decimal<38, 38>>>::literal(None);
        assert_eq!(
            read(&db, Price::select((Price::amount, null)), ()).await,
            Ok(vec![(amount, None)])
        );
    });
}

#[test]
fn floating_point_aggregates_require_exact_finite_results() {
    block_on(async {
        #[derive(Table)]
        struct Sample {
            value: Option<F64>,
        }
        #[derive(Schema)]
        struct Measurements {
            samples: Sample,
        }
        type Samples = Group<Sample, ()>;
        let tiny = f64::from_bits(1);
        for (inputs, expected_sum, expected_avg) in [
            (vec![], Ok(None), Ok(None)),
            (vec![None, None], Ok(None), Ok(None)),
            (
                vec![Some(1.0), None, Some(2.0)],
                Ok(Some(3.0)),
                Ok(Some(1.5)),
            ),
            (
                vec![Some(f64::MAX), Some(f64::MAX)],
                Err(ExecutionError::NonFiniteFloat),
                Ok(Some(f64::MAX)),
            ),
            (
                vec![
                    Some(f64::MAX),
                    Some(f64::MAX),
                    Some(-f64::MAX),
                    Some(-f64::MAX),
                ],
                Ok(Some(0.0)),
                Ok(Some(0.0)),
            ),
            (
                vec![Some(tiny), Some(0.0)],
                Ok(Some(tiny)),
                Err(ExecutionError::InexactResult),
            ),
            (
                vec![Some(3.0 * tiny), Some(0.0)],
                Ok(Some(3.0 * tiny)),
                Err(ExecutionError::InexactResult),
            ),
            (
                vec![Some(2.0 * tiny), Some(0.0)],
                Ok(Some(2.0 * tiny)),
                Ok(Some(tiny)),
            ),
            (
                vec![Some(1.0), Some(tiny)],
                Err(ExecutionError::InexactResult),
                Err(ExecutionError::InexactResult),
            ),
        ] {
            let db = database::<Measurements>().await;
            let count = inputs.len() as u64;
            let rows = inputs
                .into_iter()
                .map(|value| Sample {
                    value: value.map(float),
                })
                .collect();
            assert_eq!(
                write(&db, Sample::insert().batch(), Batch::new(rows)).await,
                Ok(count)
            );
            let sum = Sample::query()
                .aggregate()
                .select(Samples::sum(Sample::value));
            let avg = Sample::query()
                .aggregate()
                .select(Samples::avg(Sample::value));
            assert_eq!(
                read(&db, sum, ()).await,
                expected_sum
                    .map(|value| vec![value.map(float)])
                    .map_err(SubmitError::Aborted)
            );
            assert_eq!(
                read(&db, avg, ()).await,
                expected_avg
                    .map(|value| vec![value.map(float)])
                    .map_err(SubmitError::Aborted)
            );
        }
    });
}

#[test]
fn new_operations_preserve_existing_column_shortcuts() {
    block_on(async {
        #[derive(Table, Params)]
        struct Named {
            #[vitreon(primary_key)]
            query: i64,
            r#delete: i64,
            upsert: i64,
        }
        #[derive(Schema)]
        struct WithNamedColumns {
            rows: Named,
        }

        let db = database::<WithNamedColumns>().await;
        for value in [1, 2] {
            let row = Named {
                query: 10,
                delete: value,
                upsert: value,
            };
            assert_eq!(
                write(
                    &db,
                    <Named as TableOperations>::upsert().values(Named::layout().slots()),
                    row
                )
                .await,
                Ok(1)
            );
        }
        let all = <Named as TableOperations>::query().select((
            Named::query,
            Named::delete,
            Named::upsert,
        ));
        assert_eq!(read(&db, all, ()).await.unwrap(), [(10, 2, 2)]);
        let delete = <Named as TableOperations>::delete().filter(Named::query.eq(10));
        assert_eq!(write(&db, delete, ()).await, Ok(1));
        assert!(
            read(&db, Named::select(Named::query), ())
                .await
                .unwrap()
                .is_empty()
        );
    });
}

#[test]
fn new_operations_preserve_existing_inherent_methods() {
    block_on(async {
        #[derive(Table, Params)]
        struct Named {
            #[vitreon(primary_key)]
            id: i64,
        }
        impl Named {
            fn query() -> &'static str {
                "application query"
            }

            fn delete() -> &'static str {
                "application delete"
            }

            fn upsert() -> &'static str {
                "application upsert"
            }
        }
        #[derive(Schema)]
        struct Catalog {
            rows: Named,
        }

        assert_eq!(Named::query(), "application query");
        assert_eq!(Named::delete(), "application delete");
        assert_eq!(Named::upsert(), "application upsert");

        let db = database::<Catalog>().await;
        let upsert = <Named as TableOperations>::upsert().values(Named::layout().slots());
        assert_eq!(write(&db, upsert, Named { id: 1 }).await, Ok(1));
        let query = <Named as TableOperations>::query().select(Named::id);
        assert_eq!(read(&db, query, ()).await.unwrap(), [1]);
        assert_eq!(
            write(&db, <Named as TableOperations>::delete(), ()).await,
            Ok(1)
        );
    });
}

mod application_table_extension {
    use db::Table;

    trait ApplicationQuery {
        fn query() -> i64;
    }

    #[derive(Table)]
    struct Row {
        id: i64,
    }

    impl ApplicationQuery for Row {
        fn query() -> i64 {
            42
        }
    }

    #[test]
    fn deriving_a_table_preserves_application_extension_traits() {
        assert_eq!(Row::query(), 42);
    }
}

#[test]
fn foreign_keys_can_reference_wide_primary_keys() {
    block_on(async {
        #[derive(Table)]
        struct WidePrimary {
            #[vitreon(primary_key)]
            a: i64,
            #[vitreon(primary_key)]
            b: i64,
            #[vitreon(primary_key)]
            c: i64,
            #[vitreon(primary_key)]
            d: i64,
            #[vitreon(primary_key)]
            e: i64,
            #[vitreon(primary_key)]
            f: i64,
            #[vitreon(primary_key)]
            g: i64,
        }

        #[derive(Table)]
        #[vitreon(foreign_key(
            (a, b, c, d, e, f, g),
            (WidePrimary::a, WidePrimary::b, WidePrimary::c, WidePrimary::d,
             WidePrimary::e, WidePrimary::f, WidePrimary::g),
        ))]
        struct WideReference {
            a: i64,
            b: i64,
            c: i64,
            d: i64,
            e: i64,
            f: i64,
            g: i64,
        }

        #[derive(Schema)]
        struct WideSchema {
            targets: WidePrimary,
            references: WideReference,
        }

        let db = database::<WideSchema>().await;
        let primary = WidePrimary {
            a: 1,
            b: 2,
            c: 3,
            d: 4,
            e: 5,
            f: 6,
            g: 7,
        };
        assert_eq!(
            write(
                &db,
                WidePrimary::insert().batch(),
                Batch::new(vec![primary])
            )
            .await,
            Ok(1)
        );

        for (g, expected) in [
            (7, Ok(1)),
            (
                8,
                Err(ExecutionError::ForeignKeyViolation(
                    "WideReference(a, b, c, d, e, f, g) -> WidePrimary(a, b, c, d, e, f, g)",
                )),
            ),
        ] {
            let reference = WideReference {
                a: 1,
                b: 2,
                c: 3,
                d: 4,
                e: 5,
                f: 6,
                g,
            };
            assert_eq!(
                write(
                    &db,
                    WideReference::insert().batch(),
                    Batch::new(vec![reference])
                )
                .await,
                expected
            );
        }
    });
}

#[test]
fn a_batch_can_create_its_own_foreign_key_targets() {
    block_on(async {
        #[derive(Table)]
        struct Node {
            #[vitreon(primary_key)]
            id: i64,
            #[vitreon(references(Self::id))]
            parent: Option<i64>,
        }
        #[derive(Schema)]
        struct Tree {
            nodes: Node,
        }

        let db = database::<Tree>().await;
        let batch = Batch::new(vec![
            Node {
                id: 1,
                parent: Some(2),
            },
            Node {
                id: 2,
                parent: None,
            },
        ]);
        assert_eq!(write(&db, Node::insert().batch(), batch).await, Ok(2));
        assert_eq!(
            write(&db, Node::delete().filter(Node::id.eq(2)), ()).await,
            Err(ExecutionError::ForeignKeyViolation(
                "Node(parent) -> Node(id)"
            ))
        );
        assert_eq!(write(&db, Node::delete(), ()).await, Ok(2));
    });
}
