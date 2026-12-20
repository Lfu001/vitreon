//! Fixed, typed CHECK expression declarations.

use crate::record::field_name;
use crate::{
    Column, Expr, FieldToken, Number, Predicate, Scalar, ScalarValue, Table, record::Position,
    schema::Invariant,
};

use super::{ConstraintName, Constraints};
use crate::Next;

mod sealed {
    use super::*;

    pub trait Expression<T: Table> {
        type Output: ScalarValue;
        fn build() -> Expr<T, Self::Output>;
    }

    pub trait Literal {
        type Value: ScalarValue;
        fn value() -> Self::Value;
    }

    pub trait Text {
        fn append(output: &mut String);
    }

    pub trait Checks<T: Table, I> {}
}

/// A parameter-free expression assembled from library-owned descriptor types.
#[doc(hidden)]
pub trait CheckExpression<T: Table>: sealed::Expression<T> {
    type Value: ScalarValue;
    fn expression() -> Expr<T, Self::Value>;
}

impl<T: Table, E: sealed::Expression<T>> CheckExpression<T> for E {
    type Value = E::Output;

    fn expression() -> Expr<T, Self::Value> {
        E::build()
    }
}

pub struct CheckColumn<I>(Invariant<I>);

impl<T: Table, I> sealed::Expression<T> for CheckColumn<I>
where
    T::__Fields: Position<I>,
{
    type Output = <<T::__Fields as Position<I>>::Field as FieldToken>::Value;

    fn build() -> Expr<T, Self::Output> {
        Expr::from(Column::from_record_position(
            field_name::<<T::__Fields as Position<I>>::Field>,
            <T::__Fields as Position<I>>::INDEX,
        ))
    }
}

pub struct CheckLiteral<L>(Invariant<L>);

impl<T: Table, L: sealed::Literal> sealed::Expression<T> for CheckLiteral<L> {
    type Output = L::Value;

    fn build() -> Expr<T, Self::Output> {
        Expr::literal(L::value())
    }
}

macro_rules! literal {
    ($name:ident, $ty:ty) => {
        pub struct $name<const V: $ty>;

        impl<const V: $ty> sealed::Literal for $name<V> {
            type Value = $ty;
            fn value() -> $ty {
                V
            }
        }
    };
}
literal!(CheckI32, i32);
literal!(CheckI64, i64);
literal!(CheckBool, bool);

pub struct CheckChar<const C: char, Tail>(Invariant<Tail>);

impl sealed::Text for () {
    fn append(_: &mut String) {}
}

impl<const C: char, Tail: sealed::Text> sealed::Text for CheckChar<C, Tail> {
    fn append(output: &mut String) {
        output.push(C);
        Tail::append(output);
    }
}

pub struct CheckText<Chars>(Invariant<Chars>);

impl<Chars: sealed::Text> sealed::Literal for CheckText<Chars> {
    type Value = String;

    fn value() -> String {
        let mut output = String::new();
        Chars::append(&mut output);
        output
    }
}

pub struct CheckSome<L>(Invariant<L>);
pub struct CheckNone<V>(Invariant<V>);

impl<L: sealed::Literal<Value: Scalar>> sealed::Literal for CheckSome<L> {
    type Value = Option<L::Value>;

    fn value() -> Self::Value {
        Some(L::value())
    }
}

impl<V: Scalar> sealed::Literal for CheckNone<V> {
    type Value = Option<V>;

    fn value() -> Self::Value {
        None
    }
}

macro_rules! compare {
    ($name:ident, $method:ident) => {
        pub struct $name<L, R>(Invariant<(L, R)>);

        impl<T: Table, L: CheckExpression<T>, R: CheckExpression<T, Value = L::Value>>
            sealed::Expression<T> for $name<L, R>
        {
            type Output = <L::Value as ScalarValue>::Truth;
            fn build() -> Expr<T, Self::Output> {
                L::expression().$method(R::expression())
            }
        }
    };
}
compare!(CheckEq, eq);
compare!(CheckNe, ne);
compare!(CheckLt, lt);
compare!(CheckLe, le);
compare!(CheckGt, gt);
compare!(CheckGe, ge);

macro_rules! binary {
    ($name:ident, $bound:ident, $expression:expr) => {
        pub struct $name<L, R>(Invariant<(L, R)>);

        impl<
            T: Table,
            L: CheckExpression<T, Value: $bound>,
            R: CheckExpression<T, Value = L::Value>,
        > sealed::Expression<T> for $name<L, R>
        {
            type Output = L::Value;
            fn build() -> Expr<T, Self::Output> {
                ($expression)(L::expression(), R::expression())
            }
        }
    };
}
binary!(CheckAdd, Number, |left, right| left + right);
binary!(CheckSub, Number, |left, right| left - right);
binary!(CheckMul, Number, |left, right| left * right);
binary!(CheckDiv, Number, |left, right| left / right);
binary!(CheckAnd, Predicate, Expr::and);
binary!(CheckOr, Predicate, Expr::or);

pub struct CheckNot<E>(Invariant<E>);
pub struct CheckIsNull<E>(Invariant<E>);
pub struct CheckNullable<E>(Invariant<E>);

impl<T: Table, E: CheckExpression<T, Value: Predicate>> sealed::Expression<T> for CheckNot<E> {
    type Output = E::Value;

    fn build() -> Expr<T, Self::Output> {
        !E::expression()
    }
}

impl<T: Table, E: CheckExpression<T>> sealed::Expression<T> for CheckIsNull<E> {
    type Output = bool;

    fn build() -> Expr<T, bool> {
        E::expression().is_null()
    }
}

impl<T: Table, E: CheckExpression<T>> sealed::Expression<T> for CheckNullable<E> {
    type Output = Option<<E::Value as ScalarValue>::Value>;

    fn build() -> Expr<T, Self::Output> {
        E::expression().nullable()
    }
}

// Preserve the existing lossless comparison conversions as explicit nodes.
/// A lossless integer widening in a CHECK expression.
pub struct CheckWiden<E, From, To>(Invariant<(E, From, To)>);

macro_rules! widen {
    ($from:ty, $to:ty, $convert:expr) => {
        impl<T: Table, E: CheckExpression<T, Value = $from>> sealed::Expression<T>
            for CheckWiden<E, $from, $to>
        {
            type Output = $to;
            fn build() -> Expr<T, $to> {
                E::expression().map("widen", |value| Ok(($convert)(value)))
            }
        }
    };
}
widen!(i32, i64, i64::from);
widen!(i32, Option<i64>, |v| Some(i64::from(v)));
widen!(Option<i32>, Option<i64>, |v: Option<i32>| v.map(i64::from));

/// One member of a table's fixed CHECK declaration list. Equal expression
/// types cannot occupy different positions, regardless of their names.
///
/// ```compile_fail,E0271
/// use vitreon::{ConstraintName, Field, FieldToken, Here, NoFields, Params, Record, Table};
/// use vitreon::check_declaration::{
///     CheckColumn, CheckDeclaration, CheckGe, CheckI64, CheckLiteral, CheckMember,
/// };
///
/// struct Score;
/// impl FieldToken for Score { type Value = i64; type Name = vitreon::field_name!(score); }
/// struct First;
/// impl ConstraintName for First { const NAME: &'static str = "first"; }
/// struct Second;
/// impl ConstraintName for Second { const NAME: &'static str = "second"; }
/// type Predicate = CheckGe<CheckColumn<Here>, CheckLiteral<CheckI64<0>>>;
/// struct Invalid { score: i64 }
/// impl CheckMember<Predicate> for Invalid { type Index = Here; }
/// impl vitreon::field_names::FieldMember<vitreon::field_name!(score)> for Invalid {
///     type Index = Here;
/// }
/// impl Table for Invalid {
///     type Columns = ();
///     type __Fields = Field<Score, NoFields>;
///     type __IdentityValues<P: Params> = ();
///     type __ForeignTargets = ();
///     type __UniqueKeys = ();
///     type __Checks = CheckDeclaration<Predicate, First, CheckDeclaration<Predicate, Second, ()>>;
///     fn __clone_row(&self) -> Self { Self { score: self.score } }
///     fn __row(&self) -> <Self::__Fields as Record>::Refs<'_> { (&self.score, ()) }
/// }
/// ```
#[doc(hidden)]
pub trait CheckMember<Expression> {
    type Index;
}

#[doc(hidden)]
pub struct CheckDeclaration<Expression, Name, Tail>(Invariant<(Expression, Name, Tail)>);

#[doc(hidden)]
pub trait CheckDeclarations<T: Table, I>: sealed::Checks<T, I> {
    fn register(registry: &mut Constraints);
}

impl<T: Table, I> sealed::Checks<T, I> for () {}
impl<T: Table, I> CheckDeclarations<T, I> for () {
    fn register(_: &mut Constraints) {}
}

impl<T, E, Name, Tail, I> sealed::Checks<T, I> for CheckDeclaration<E, Name, Tail>
where
    T: Table + CheckMember<E, Index = I>,
    E: CheckExpression<T, Value: Predicate>,
    Name: ConstraintName,
    Tail: CheckDeclarations<T, Next<I>>,
{
}

impl<T, E, Name, Tail, I> CheckDeclarations<T, I> for CheckDeclaration<E, Name, Tail>
where
    T: Table + CheckMember<E, Index = I>,
    E: CheckExpression<T, Value: Predicate>,
    Name: ConstraintName,
    Tail: CheckDeclarations<T, Next<I>>,
{
    fn register(registry: &mut Constraints) {
        registry.register_check::<T>(Name::NAME, E::expression());
        Tail::register(registry);
    }
}
