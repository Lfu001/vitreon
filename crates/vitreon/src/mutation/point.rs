use crate::record::field_name;
use std::marker::PhantomData;

use crate::{
    AnyLayout, Column, Combined, ComparisonOperand, Expr, FieldToken, HasPrimaryKey, Here,
    InputLayout, MergeLayout, Next, Param, Params, Record, Scalar, ScalarValue, Table, UniqueKey,
    Uses,
    expression::Widened,
    record::{KeyShape, Position},
    schema::Invariant,
};

mod sealed {
    use super::*;

    // Select the first UNIQUE declaration or a subsequent one. The descriptor
    // is the same one from which the engine registers the constraint.
    pub trait UniqueAt<I> {
        type Positions;
    }

    impl<Positions, Name, Tail> UniqueAt<Here> for UniqueKey<Positions, Name, Tail> {
        type Positions = Positions;
    }

    impl<Positions, Name, Tail: UniqueAt<I>, I> UniqueAt<Next<I>> for UniqueKey<Positions, Name, Tail> {
        type Positions = Tail::Positions;
    }

    pub trait Value<V: ScalarValue> {
        type Layout: InputLayout;
        fn expression<T: Table>(self) -> Expr<T, V, Self::Layout>;
    }

    impl<V: ScalarValue> Value<V> for V {
        type Layout = AnyLayout;

        fn expression<T: Table>(self) -> Expr<T, V> {
            Expr::literal(self)
        }
    }

    impl<V: ScalarValue, P: Params> Value<V> for Param<V, P> {
        type Layout = Uses<P>;

        fn expression<T: Table>(self) -> Expr<T, V, Self::Layout> {
            Expr::from(self)
        }
    }

    impl<V: Scalar> Value<Option<V>> for V {
        type Layout = AnyLayout;

        fn expression<T: Table>(self) -> Expr<T, Option<V>> {
            Expr::literal(Some(self))
        }
    }

    impl<V: Scalar, P: Params> Value<Option<V>> for Param<V, P> {
        type Layout = Uses<P>;

        fn expression<T: Table>(self) -> Expr<T, Option<V>, Self::Layout> {
            Expr::<T, V, Uses<P>>::from(self).nullable()
        }
    }

    macro_rules! widen {
        ($from:ty, $to:ty) => {
            impl<P: Params> Value<$to> for Param<$from, P> {
                type Layout = Uses<P>;

                fn expression<T: Table>(self) -> Expr<T, $to, Self::Layout> {
                    <Self as ComparisonOperand<T, $to, Widened>>::into_comparison_expr(self)
                }
            }
        };
    }
    widen!(i32, i64);
    widen!(i32, Option<i64>);
    widen!(Option<i32>, Option<i64>);

    pub trait Values<T: Table, R: Record, Positions> {
        type Layout: InputLayout;
        fn append(self, base: usize, filters: &mut FilterList<T>);
    }

    impl<T: Table, R: Record> Values<T, R, ()> for () {
        type Layout = AnyLayout;

        fn append(self, _: usize, _: &mut FilterList<T>) {}
    }

    impl<T, R, I, Tail, V, Rest> Values<T, R, (I, Tail)> for (V, Rest)
    where
        T: Table,
        R: Position<I>,
        V: Value<<R::Field as FieldToken>::Value>,
        Rest: Values<T, R::After, Tail>,
        V::Layout: MergeLayout<Rest::Layout>,
    {
        type Layout = Combined<V::Layout, Rest::Layout>;

        fn append(self, base: usize, filters: &mut FilterList<T>) {
            let index = base + R::INDEX;
            let column = Column::from_record_position(field_name::<R::Field>, index);
            let condition = column.eq(self.0.expression::<T>());
            filters.0.push(condition.predicate().erase_layout());
            self.1.append(index + 1, filters);
        }
    }
}

// Primary positions are also relative to the fields after their predecessor.
// Derive them from the same typed field roles that define the actual key.
#[doc(hidden)]
pub trait PrimaryColumns: Record {
    type Positions: ShiftFirst;
}

pub use crate::record::ShiftFirst;

impl<R: Record> PrimaryColumns for R {
    type Positions = R::PrimaryPositions;
}

#[doc(hidden)]
pub trait UniqueAt<I>: sealed::UniqueAt<I> {}
impl<K: sealed::UniqueAt<I>, I> UniqueAt<I> for K {}

#[doc(hidden)]
pub trait KeyValues<T: Table, R: Record, Positions>: sealed::Values<T, R, Positions> {}
impl<T: Table, R: Record, Positions, V: sealed::Values<T, R, Positions>> KeyValues<T, R, Positions>
    for V
{
}

// The private constructor keeps the index-building implementation inaccessible
// to callers, including through a generic bound on KeyValues.
pub struct FilterList<T>(Vec<Expr<T, Option<bool>>>);

/// A predicate equating every component of one declared primary or UNIQUE key
/// to a literal or a typed parameter.
///
/// Key values form a nested tuple in the order of the table's fields. For a
/// one-column key use `(value, ())`; for two use `(first, (second, ()))`.
///
/// ```
/// use vitreon::{Here, PointKey, Table};
///
/// #[derive(Table)]
/// #[vitreon(unique(code, tenant))]
/// struct Item {
///     #[vitreon(primary_key)]
///     tenant: i32,
///     code: Option<i64>,
///     #[vitreon(primary_key)]
///     id: i64,
///     count: i64,
/// }
///
/// let primary = PointKey::<Item>::primary((1_i32, (2_i64, ())));
/// let change = Item::update().set(Item::count, 3_i64).filter_key(primary);
/// let unique = PointKey::<Item>::unique::<Here, _>((1_i32, (2_i64, ())));
/// let change_by_code = Item::update().set(Item::count, 3_i64).filter_key(unique);
/// ```
///
/// ```compile_fail,E0271
/// use vitreon::{PointKey, Table};
///
/// #[derive(Table)]
/// struct Keyless { count: i64 }
///
/// let invalid = PointKey::<Keyless>::primary(());
/// ```
///
/// ```compile_fail,E0277
/// use vitreon::{PointKey, Table};
///
/// #[derive(Table)]
/// struct Item {
///     #[vitreon(primary_key)] tenant: i32,
///     #[vitreon(primary_key)] id: i64,
/// }
/// let incomplete = PointKey::<Item>::primary((1_i32, ()));
/// ```
///
/// ```compile_fail,E0277
/// use vitreon::{Here, PointKey, Table};
///
/// #[derive(Table)]
/// struct Item { count: i64 }
///
/// let invalid = PointKey::<Item>::unique::<Here, _>((1_i64, ()));
/// ```
///
/// ```compile_fail,E0277
/// use vitreon::{PointKey, Table};
///
/// #[derive(Table)]
/// struct Item {
///     #[vitreon(primary_key)] id: i64,
///     count: i64,
/// }
/// let row_dependent = PointKey::<Item>::primary((Item::count, ()));
/// ```
pub struct PointKey<T, L = AnyLayout> {
    pub(super) filters: Vec<Expr<T, Option<bool>>>,
    layout: Invariant<L>,
}

impl<T: Table> PointKey<T> {
    /// Select the complete primary key.
    pub fn primary<V>(values: V) -> PointKey<T, V::Layout>
    where
        T::__Fields: PrimaryColumns,
        <T::__Fields as Record>::Key: KeyShape<Presence = HasPrimaryKey>,
        V: KeyValues<T, T::__Fields, <T::__Fields as PrimaryColumns>::Positions>,
    {
        let mut filters = FilterList(Vec::new());
        values.append(0, &mut filters);
        PointKey {
            filters: filters.0,
            layout: PhantomData,
        }
    }

    /// Select a declared UNIQUE key. Use `Here` for the first declaration and
    /// `Next<Here>` for the next one. Table-level declarations precede field-level
    /// declarations, each following its written order.
    pub fn unique<I, V>(values: V) -> PointKey<T, V::Layout>
    where
        T::__UniqueKeys: UniqueAt<I>,
        V: KeyValues<T, T::__Fields, <T::__UniqueKeys as sealed::UniqueAt<I>>::Positions>,
    {
        let mut filters = FilterList(Vec::new());
        values.append(0, &mut filters);
        PointKey {
            filters: filters.0,
            layout: PhantomData,
        }
    }
}
