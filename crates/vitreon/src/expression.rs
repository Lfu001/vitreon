use std::{
    any::{Any, TypeId},
    cmp::Ordering,
    marker::PhantomData,
    ops::{Add, Div, Mul, Not, Sub},
    sync::Arc,
};

use crate::{
    EncodedParams, EncodedRow, EncodedScalar, EvalRow, ExecutionError, HistoricalRow, Number,
    Numeric, Params, Predicate, PrepareError, Scalar, ScalarValue, Table,
    input::{AnyLayout, Combined, InputLayout, MergeLayout, Uses},
    numeric::{self, Arithmetic},
    persistent_scalar,
    record::{FieldToken, ParameterInput, Position, field_name},
    schema::{Invariant, logical_name},
};

mod check;
use check::CheckArgument;
pub(crate) use check::{CheckProgram, SchemaExpression};

type CaseLayout<Condition, WhenTrue, Otherwise> =
    Combined<Combined<Condition, WhenTrue>, Otherwise>;

/// A typed reference to a column from table `T` with scalar type `V`.
///
/// Derive the column accessors from the declaring table. A position by itself
/// cannot construct a column.
///
/// ```compile_fail,E0308
/// use vitreon::{Column, Here, Table};
///
/// #[derive(Table)]
/// struct Entry { id: i64 }
///
/// let invalid = Column::<Entry, i64>::__field::<Here>(&());
/// ```
pub struct Column<T, V> {
    name: fn() -> &'static str,
    pub(crate) index: usize,
    types: Invariant<(T, V)>,
}

impl<T, V> Clone for Column<T, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T, V> Copy for Column<T, V> {}

impl<T: Table, V: ScalarValue> Column<T, V> {
    #[doc(hidden)]
    pub const fn __field<I>(_: &<T::__Fields as Position<I>>::Field) -> Self
    where
        T::__Fields: Position<I, Field: FieldToken<Value = V>>,
    {
        Self::from_record_position(
            field_name::<<T::__Fields as Position<I>>::Field>,
            <T::__Fields as Position<I>>::INDEX,
        )
    }

    pub(crate) const fn from_record_position(name: fn() -> &'static str, index: usize) -> Self {
        Self {
            name,
            index,
            types: PhantomData,
        }
    }

    pub(crate) fn name(&self) -> &'static str {
        (self.name)()
    }

    #[doc(hidden)]
    pub const fn __key_position(self) -> usize {
        self.index
    }

    pub(crate) fn get<'row>(&self, row: &'row EncodedRow) -> &'row V {
        row[self.index].get()
    }

    pub(crate) fn set(&self, row: &mut EncodedRow, value: V) {
        row[self.index] = EncodedScalar::new(value);
    }

    /// Test for equality, producing UNKNOWN if either value is NULL.
    pub fn eq<C, E: ComparisonOperand<T, V, C>>(self, rhs: E) -> Expr<T, V::Truth, E::Layout> {
        Expr::from(self).eq(rhs)
    }

    /// Test for inequality, producing UNKNOWN if either value is NULL.
    pub fn ne<C, E: ComparisonOperand<T, V, C>>(self, rhs: E) -> Expr<T, V::Truth, E::Layout> {
        Expr::from(self).ne(rhs)
    }

    /// Test for less than, producing UNKNOWN if either value is NULL.
    pub fn lt<C, E: ComparisonOperand<T, V, C>>(self, rhs: E) -> Expr<T, V::Truth, E::Layout> {
        Expr::from(self).lt(rhs)
    }

    /// Test for less than or equal, producing UNKNOWN if either value is NULL.
    pub fn le<C, E: ComparisonOperand<T, V, C>>(self, rhs: E) -> Expr<T, V::Truth, E::Layout> {
        Expr::from(self).le(rhs)
    }

    /// Test for greater than, producing UNKNOWN if either value is NULL.
    pub fn gt<C, E: ComparisonOperand<T, V, C>>(self, rhs: E) -> Expr<T, V::Truth, E::Layout> {
        Expr::from(self).gt(rhs)
    }

    /// Test for greater than or equal, producing UNKNOWN if either value is NULL.
    pub fn ge<C, E: ComparisonOperand<T, V, C>>(self, rhs: E) -> Expr<T, V::Truth, E::Layout> {
        Expr::from(self).ge(rhs)
    }

    /// Test whether this column is NULL.
    pub fn is_null(self) -> Expr<T, bool> {
        Expr::from(self).is_null()
    }

    /// Lift this column into a nullable expression.
    pub fn nullable(self) -> Expr<T, Option<V::Value>> {
        Expr::from(self).nullable()
    }

    /// Order nullable values ascending, with explicit NULL placement.
    pub fn asc_nulls(self, nulls: Nulls) -> Order<T> {
        Expr::from(self).asc_nulls(nulls)
    }

    /// Order nullable values descending, with explicit NULL placement.
    pub fn desc_nulls(self, nulls: Nulls) -> Order<T> {
        Expr::from(self).desc_nulls(nulls)
    }
}

impl<T: Table, V: Scalar> Column<T, V> {
    /// Order this non-null column ascending.
    pub fn asc(self) -> Order<T> {
        Expr::from(self).asc()
    }

    /// Order this non-null column descending.
    pub fn desc(self) -> Order<T> {
        Expr::from(self).desc()
    }
}

/// The placement of NULL values in an ordering term.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Nulls {
    /// NULLs precede all non-NULL values.
    First,
    /// NULLs follow all non-NULL values.
    Last,
}

pub(crate) type SortValue = Box<dyn Any>;
type Key = dyn Fn(&EvalRow, &EncodedParams) -> Result<SortValue, ExecutionError> + Send + Sync;
type Compare = dyn Fn(&SortValue, &SortValue) -> Ordering + Send + Sync;

/// A typed expression and comparison direction for sorting rows.
pub struct Order<T, L = AnyLayout> {
    layouts: Vec<TypeId>,
    pub(crate) key: Box<Key>,
    pub(crate) compare: Box<Compare>,
    row: Invariant<(T, L)>,
    pub(crate) fingerprint: Option<[u8; 32]>,
}

impl<T, L> Order<T, L> {
    pub(crate) fn erase_layout(self) -> Order<T> {
        Order {
            layouts: self.layouts,
            key: self.key,
            compare: self.compare,
            row: PhantomData,
            fingerprint: self.fingerprint,
        }
    }

    pub(crate) fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        validate_layouts(&self.layouts, params)
    }
}

/// A typed reference to a value supplied when a prepared pipeline is bound.
///
/// Obtain references through the owning parameter layout's slots. A consumer
/// cannot fabricate a parameter reference from its position and scalar type.
///
/// ```compile_fail,E0308
/// use vitreon::{Here, Param, Params};
///
/// #[derive(Params)]
/// struct Input { value: i64 }
///
/// let invalid = Param::<i64, Input>::__field::<Here>(&());
/// ```
pub struct Param<V, P = V> {
    pub(crate) index: usize,
    pub(crate) params: TypeId,
    value: Invariant<(V, P)>,
}

impl<V, P> Copy for Param<V, P> {}
impl<V, P> Clone for Param<V, P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<V: ScalarValue, P: Params> Param<V, P> {
    #[doc(hidden)]
    pub fn __field<I>(_: &<<P::__Input as ParameterInput>::Fields as Position<I>>::Field) -> Self
    where
        <P::__Input as ParameterInput>::Fields: Position<I, Field: FieldToken<Value = V>>,
    {
        Self {
            index: <<P::__Input as ParameterInput>::Fields as Position<I>>::INDEX,
            params: TypeId::of::<P>(),
            value: PhantomData,
        }
    }

    #[doc(hidden)]
    pub fn __validate_layout(&self, layout: TypeId) -> Result<(), PrepareError> {
        validate_layouts(&[self.params], layout)
    }

    pub(crate) fn get(&self, params: &EncodedParams) -> V {
        params.scalar(self.index).get::<V>().clone()
    }
}

type Evaluate<V> = dyn Fn(&EvalRow, &EncodedParams) -> Result<V, ExecutionError> + Send + Sync;

/// A typed scalar expression over a row and its bound parameters.
pub struct Expr<T, V, L = AnyLayout> {
    pub(crate) evaluate: Arc<Evaluate<V>>,
    pub(crate) fingerprints: Option<Fingerprints>,
    pub(crate) check_columns: Vec<&'static str>,
    pub(crate) layouts: Vec<TypeId>,
    row: Invariant<(T, L)>,
}

#[derive(Clone)]
pub(crate) struct Fingerprints {
    pub(crate) legacy: [u8; 32],
    pub(crate) logical: Arc<SchemaExpression>,
}

impl<T, V, L> Clone for Expr<T, V, L> {
    fn clone(&self) -> Self {
        Self {
            evaluate: self.evaluate.clone(),
            fingerprints: self.fingerprints.clone(),
            check_columns: self.check_columns.clone(),
            layouts: self.layouts.clone(),
            row: PhantomData,
        }
    }
}

pub(crate) fn validate_layouts(layouts: &[TypeId], params: TypeId) -> Result<(), PrepareError> {
    if layouts.iter().all(|layout| *layout == params) {
        Ok(())
    } else {
        Err(PrepareError::ParameterLayoutMismatch)
    }
}

impl<T: 'static, V: ScalarValue, L: InputLayout> Expr<T, V, L> {
    pub(crate) fn new(
        layouts: Vec<TypeId>,
        evaluate: impl Fn(&EvalRow, &EncodedParams) -> Result<V, ExecutionError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            evaluate: Arc::new(evaluate),
            fingerprints: None,
            check_columns: Vec::new(),
            layouts,
            row: PhantomData,
        }
    }

    pub(crate) fn describe(
        self,
        operation: &'static str,
        operands: &[Option<Fingerprints>],
    ) -> Self {
        self.describe_with(operation, operands, (), CheckArgument::None)
    }

    pub(crate) fn describe_projection(
        self,
        operation: &'static str,
        digest: Option<[u8; 32]>,
    ) -> Self {
        match digest {
            Some(digest) => {
                self.describe_with(operation, &[], digest, CheckArgument::Projection(digest))
            }
            None => self,
        }
    }

    pub(crate) fn migration_fingerprint(&self) -> Option<[u8; 32]> {
        CheckProgram::new(&self.fingerprints.as_ref()?.logical).fingerprint()
    }

    pub(crate) fn constrained_key_columns(&self) -> Vec<&str> {
        fn bound_value(node: &SchemaExpression) -> bool {
            matches!(
                node.argument,
                CheckArgument::Parameter(_) | CheckArgument::Literal(_)
            ) || matches!(
                (node.operation, node.operands.as_slice()),
                ("nullable" | "widen", [child]) if bound_value(child)
            )
        }

        fn collect<'a>(node: &'a SchemaExpression, names: &mut Vec<&'a str>) {
            match (node.operation, node.operands.as_slice()) {
                ("predicate", [child]) => collect(child, names),
                ("and", [left, right]) => {
                    collect(left, names);
                    collect(right, names);
                }
                ("eq", [left, right]) => {
                    for (column, value) in [(left, right), (right, left)] {
                        if let CheckArgument::Column(name) = &column.argument
                            && bound_value(value)
                        {
                            names.push(name);
                        }
                    }
                }
                _ => {}
            }
        }

        let mut keys = Vec::new();
        if let Some(fingerprints) = &self.fingerprints {
            collect(&fingerprints.logical, &mut keys);
        }
        keys
    }

    fn describe_with(
        mut self,
        operation: &'static str,
        operands: &[Option<Fingerprints>],
        argument: impl serde::Serialize,
        logical_argument: CheckArgument,
    ) -> Self {
        // Fixed-size child digests preserve tree structure independently of
        // compiler identities, closure addresses and expression depth.
        if operands.iter().all(Option::is_some) {
            let legacy_operands: Vec<_> = operands
                .iter()
                .map(|operand| operand.as_ref().map(|ids| ids.legacy))
                .collect();
            let bytes = serde_json::to_vec(&(
                operation,
                legacy_operands,
                persistent_scalar::scalar_type::<V>(),
                argument,
            ))
            .expect("expression descriptors contain only serializable values");
            self.fingerprints = Some(Fingerprints {
                legacy: *blake3::hash(&bytes).as_bytes(),
                logical: Arc::new(SchemaExpression {
                    operation,
                    operands: operands
                        .iter()
                        .flatten()
                        .map(|operand| operand.logical.clone())
                        .collect(),
                    scalar: persistent_scalar::scalar_type::<V>(),
                    argument: logical_argument,
                }),
            });
        }
        self
    }

    pub(crate) fn erase_layout(self) -> Expr<T, V> {
        Expr {
            evaluate: self.evaluate,
            fingerprints: self.fingerprints,
            check_columns: self.check_columns,
            layouts: self.layouts,
            row: PhantomData,
        }
    }

    pub(crate) fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        validate_layouts(&self.layouts, params)
    }

    pub(crate) fn evaluate(
        &self,
        row: &EvalRow,
        params: &EncodedParams,
    ) -> Result<V, ExecutionError> {
        (self.evaluate)(row, params)
    }

    pub(crate) fn map<R: ScalarValue>(
        self,
        name: &'static str,
        f: impl Fn(V) -> Result<R, ExecutionError> + Send + Sync + 'static,
    ) -> Expr<T, R, L> {
        let operands = [self.fingerprints];
        let columns = self.check_columns;
        Expr::new(self.layouts, move |row, params| {
            f((self.evaluate)(row, params)?)
        })
        .describe(name, &operands)
        .with_check_columns(columns)
    }

    fn combine<R: ScalarValue, M: InputLayout>(
        self,
        name: &'static str,
        rhs: impl IntoExpr<T, V, Layout = M>,
        eval: impl Fn(V, V) -> Result<R, ExecutionError> + Send + Sync + 'static,
    ) -> Expr<T, R, Combined<L, M>>
    where
        L: MergeLayout<M>,
    {
        let rhs = rhs.into_expr();
        let operands = [self.fingerprints, rhs.fingerprints];
        let columns = self
            .check_columns
            .into_iter()
            .chain(rhs.check_columns)
            .collect();
        let layouts = self.layouts.into_iter().chain(rhs.layouts).collect();
        Expr::new(layouts, move |row, params| {
            let left = (self.evaluate)(row, params)?;
            let right = (rhs.evaluate)(row, params)?;
            eval(left, right)
        })
        .describe(name, &operands)
        .with_check_columns(columns)
    }

    fn with_check_columns(mut self, mut columns: Vec<&'static str>) -> Self {
        columns.sort_unstable();
        columns.dedup();
        self.check_columns = columns;
        self
    }

    fn compare<C, E: ComparisonOperand<T, V, C>>(
        self,
        name: &'static str,
        rhs: E,
        test: fn(Ordering) -> bool,
    ) -> Expr<T, V::Truth, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        self.combine(name, rhs.into_comparison_expr(), move |a, b| {
            let result = a
                .__as_value()
                .zip(b.__as_value())
                .map(|(a, b)| test(a.cmp(b)));
            Ok(V::__truth(result))
        })
    }

    /// Test for equality, producing UNKNOWN if either operand is NULL.
    pub fn eq<C, E: ComparisonOperand<T, V, C>>(
        self,
        rhs: E,
    ) -> Expr<T, V::Truth, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        self.compare("eq", rhs, Ordering::is_eq)
    }

    /// Test for inequality, producing UNKNOWN if either operand is NULL.
    pub fn ne<C, E: ComparisonOperand<T, V, C>>(
        self,
        rhs: E,
    ) -> Expr<T, V::Truth, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        self.compare("ne", rhs, Ordering::is_ne)
    }

    /// Test for less than, producing UNKNOWN if either operand is NULL.
    pub fn lt<C, E: ComparisonOperand<T, V, C>>(
        self,
        rhs: E,
    ) -> Expr<T, V::Truth, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        self.compare("lt", rhs, Ordering::is_lt)
    }

    /// Test for less than or equal, producing UNKNOWN if either operand is NULL.
    pub fn le<C, E: ComparisonOperand<T, V, C>>(
        self,
        rhs: E,
    ) -> Expr<T, V::Truth, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        self.compare("le", rhs, Ordering::is_le)
    }

    /// Test for greater than, producing UNKNOWN if either operand is NULL.
    pub fn gt<C, E: ComparisonOperand<T, V, C>>(
        self,
        rhs: E,
    ) -> Expr<T, V::Truth, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        self.compare("gt", rhs, Ordering::is_gt)
    }

    /// Test for greater than or equal, producing UNKNOWN if either operand is NULL.
    pub fn ge<C, E: ComparisonOperand<T, V, C>>(
        self,
        rhs: E,
    ) -> Expr<T, V::Truth, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        self.compare("ge", rhs, Ordering::is_ge)
    }

    /// Test whether the operand evaluates to NULL.
    pub fn is_null(self) -> Expr<T, bool, L> {
        self.map("is_null", |value| Ok(value.__value().is_none()))
    }

    /// Lift a non-null value into a nullable value; preserve existing NULLs.
    pub fn nullable(self) -> Expr<T, Option<V::Value>, L> {
        self.map("nullable", |value| Ok(value.__value()))
    }

    /// Sort ascending with explicit NULL placement.
    pub fn asc_nulls(self, nulls: Nulls) -> Order<T, L> {
        self.order(false, nulls)
    }

    /// Sort descending with explicit NULL placement.
    pub fn desc_nulls(self, nulls: Nulls) -> Order<T, L> {
        self.order(true, nulls)
    }

    fn order(self, descending: bool, nulls: Nulls) -> Order<T, L> {
        let fingerprint = self.migration_fingerprint().map(|expression| {
            let mut order = crate::migration::Encoding::new(b"vitreon.migration.order.v1");
            order.raw(&expression);
            order.tag(u8::from(descending));
            order.tag(u8::from(nulls == Nulls::Last));
            order.digest()
        });
        Order {
            layouts: self.layouts,
            fingerprint,
            key: Box::new(move |row, params| Ok(Box::new((self.evaluate)(row, params)?))),
            row: PhantomData,
            compare: Box::new(move |a, b| {
                let a = a.downcast_ref::<V>().unwrap().__as_value();
                let b = b.downcast_ref::<V>().unwrap().__as_value();
                match (a, b) {
                    (Some(a), Some(b)) if descending => b.cmp(a),
                    (Some(a), Some(b)) => a.cmp(b),
                    (None, None) => Ordering::Equal,
                    (None, Some(_)) if nulls == Nulls::First => Ordering::Less,
                    (Some(_), None) if nulls == Nulls::Last => Ordering::Less,
                    _ => Ordering::Greater,
                }
            }),
        }
    }
}

impl<T: 'static, V: Scalar, L: InputLayout> Expr<T, V, L> {
    /// Sort a non-null expression ascending.
    pub fn asc(self) -> Order<T, L> {
        self.order(false, Nulls::Last)
    }

    /// Sort a non-null expression descending.
    pub fn desc(self) -> Order<T, L> {
        self.order(true, Nulls::Last)
    }
}

impl<T: 'static, P: Predicate, L: InputLayout> Expr<T, P, L> {
    /// Evaluate left to right. FALSE on the left skips the right operand.
    pub fn and<E: IntoExpr<T, P>>(self, rhs: E) -> Expr<T, P, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        self.logical(rhs, false)
    }

    /// Evaluate left to right. TRUE on the left skips the right operand.
    pub fn or<E: IntoExpr<T, P>>(self, rhs: E) -> Expr<T, P, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        self.logical(rhs, true)
    }

    fn logical<E: IntoExpr<T, P>>(
        self,
        rhs: E,
        decisive: bool,
    ) -> Expr<T, P, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        let rhs = rhs.into_expr();
        let operands = [self.fingerprints, rhs.fingerprints];
        let columns = self
            .check_columns
            .into_iter()
            .chain(rhs.check_columns)
            .collect();
        let layouts = self.layouts.into_iter().chain(rhs.layouts).collect();
        Expr::new(layouts, move |row, params| {
            let lhs = (self.evaluate)(row, params)?.__into_truth();
            if lhs == Some(decisive) {
                return Ok(P::__truth(lhs));
            }
            let rhs = (rhs.evaluate)(row, params)?.__into_truth();
            let result = match (lhs, rhs) {
                (Some(_), rhs) => rhs,
                (None, Some(rhs)) if rhs == decisive => Some(decisive),
                (None, _) => None,
            };
            Ok(P::__truth(result))
        })
        .describe(if decisive { "or" } else { "and" }, &operands)
        .with_check_columns(columns)
    }

    /// Evaluate only the selected branch. FALSE and UNKNOWN select `otherwise`.
    pub fn case<V: ScalarValue, A: IntoExpr<T, V>, B: IntoExpr<T, V>>(
        self,
        when_true: A,
        otherwise: B,
    ) -> Expr<T, V, CaseLayout<L, A::Layout, B::Layout>>
    where
        L: MergeLayout<A::Layout>,
        Combined<L, A::Layout>: MergeLayout<B::Layout>,
    {
        let when_true = when_true.into_expr();
        let otherwise = otherwise.into_expr();
        let operands = [
            self.fingerprints,
            when_true.fingerprints,
            otherwise.fingerprints,
        ];
        let columns = self
            .check_columns
            .into_iter()
            .chain(when_true.check_columns)
            .chain(otherwise.check_columns)
            .collect();
        let layouts = self
            .layouts
            .into_iter()
            .chain(when_true.layouts)
            .chain(otherwise.layouts)
            .collect();
        Expr::new(layouts, move |row, params| {
            if (self.evaluate)(row, params)?.__into_truth() == Some(true) {
                (when_true.evaluate)(row, params)
            } else {
                (otherwise.evaluate)(row, params)
            }
        })
        .describe("case", &operands)
        .with_check_columns(columns)
    }

    pub(crate) fn predicate(self) -> Expr<T, Option<bool>, L> {
        self.map("predicate", |value| Ok(value.__into_truth()))
    }
}

impl<T: 'static, P: Predicate, L: InputLayout> Not for Expr<T, P, L> {
    type Output = Self;

    fn not(self) -> Self {
        self.map("not", |value| {
            Ok(P::__truth(value.__into_truth().map(|v| !v)))
        })
    }
}

impl<T: 'static, V: Number, L: InputLayout> Expr<T, V, L> {
    /// Convert exactly to the requested numeric type, preserving NULL.
    pub fn cast<N: Numeric>(self) -> Expr<T, V::With<N>, L> {
        self.map("cast", |value| {
            let converted = value.__value().map(numeric::cast).transpose()?;
            Ok(V::__with(converted))
        })
    }

    fn arithmetic<E: IntoExpr<T, V>>(
        self,
        rhs: E,
        op: Arithmetic,
    ) -> Expr<T, V, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        let name = match op {
            Arithmetic::Add => "add",
            Arithmetic::Sub => "sub",
            Arithmetic::Mul => "mul",
            Arithmetic::Div => "div",
        };
        self.combine(name, rhs, move |a, b| {
            let value = a
                .__value()
                .zip(b.__value())
                .map(|(a, b)| numeric::arithmetic(op, a, b))
                .transpose()?;
            Ok(V::__number(value))
        })
    }
}

impl<T: 'static, V: ScalarValue> Expr<T, V> {
    /// Construct a typed literal.
    pub fn literal(value: V) -> Self {
        let stored = persistent_scalar::encode(&value);
        Self::new(Vec::new(), move |_, _| Ok(value.clone())).describe_with(
            "literal",
            &[],
            &stored,
            CheckArgument::Literal(stored.clone()),
        )
    }
}

/// A value, column, parameter, or computed expression usable in an operation.
///
/// Convert a value to an expression of its existing type. Use [`Expr::cast`]
/// for checked numeric conversions or [`Expr::nullable`] to lift a value
/// into a nullable expression. For example, `Item::update().set(Item::quantity, 5_i32)`
/// can update an `i32` column. Rust rejects the following implicit narrowing
/// from `i64` to `i32`.
///
/// ```compile_fail,E0277
/// use vitreon::Table;
///
/// #[derive(Table)]
/// struct Item { quantity: i32 }
///
/// let change = Item::update().set(Item::quantity, i64::MAX);
/// ```
pub trait IntoExpr<T: 'static, V: ScalarValue> {
    #[doc(hidden)]
    type Layout: InputLayout;

    /// Convert this value into a typed expression.
    fn into_expr(self) -> Expr<T, V, Self::Layout>;
}

impl<T: 'static, V: ScalarValue, L: InputLayout> IntoExpr<T, V> for Expr<T, V, L> {
    type Layout = L;

    fn into_expr(self) -> Self {
        self
    }
}

impl<T: 'static, V: ScalarValue> IntoExpr<T, V> for V {
    type Layout = AnyLayout;

    fn into_expr(self) -> Expr<T, V> {
        Expr::literal(self)
    }
}

impl<T: 'static, V: ScalarValue, P: Params> From<Param<V, P>> for Expr<T, V, Uses<P>> {
    fn from(param: Param<V, P>) -> Self {
        Self::new(vec![param.params], move |_, p| Ok(param.get(p))).describe_with(
            "parameter",
            &[],
            param.index,
            CheckArgument::Parameter(param.index),
        )
    }
}

impl<T: Table, V: ScalarValue> From<Column<T, V>> for Expr<T, V> {
    fn from(column: Column<T, V>) -> Self {
        let name = column.name();
        Self::new(Vec::new(), move |row, _| Ok(column.get(row.get()).clone()))
            .describe_with(
                "column",
                &[],
                (column.index, name),
                CheckArgument::Column(logical_name(name).to_owned()),
            )
            .with_check_columns(vec![name])
    }
}

impl<V: ScalarValue> Expr<HistoricalRow, V> {
    pub(crate) fn historical_column(name: String) -> Self {
        Self::new(Vec::new(), |_, _| {
            unreachable!("historical columns describe a CHECK")
        })
        .describe_with("column", &[], &name, CheckArgument::Column(name.clone()))
    }
}

impl<T: 'static, V: ScalarValue, P: Params> IntoExpr<T, V> for Param<V, P> {
    type Layout = Uses<P>;

    fn into_expr(self) -> Expr<T, V, Self::Layout> {
        Expr::from(self)
    }
}

impl<T: Table, V: ScalarValue> IntoExpr<T, V> for Column<T, V> {
    type Layout = AnyLayout;

    fn into_expr(self) -> Expr<T, V> {
        Expr::from(self)
    }
}

/// A right-hand operand accepted by a comparison.
///
/// Comparisons lift non-null values, columns, and parameters when the left
/// expression is nullable. A typed `i32` column or parameter can widen to
/// `i64`. Comparison context supplies the type of an unsuffixed literal.
/// Use [`Expr::cast`] to change the numeric type of an existing expression.
/// The conversion marker `C` is inferred by the compiler.
pub trait ComparisonOperand<T: 'static, V: ScalarValue, C> {
    #[doc(hidden)]
    type Layout: InputLayout;

    #[doc(hidden)]
    fn into_comparison_expr(self) -> Expr<T, V, Self::Layout>;
}

pub struct Exact;
pub struct Widened;

impl<T: 'static, V: ScalarValue, E: IntoExpr<T, V>> ComparisonOperand<T, V, Exact> for E {
    type Layout = E::Layout;

    fn into_comparison_expr(self) -> Expr<T, V, Self::Layout> {
        self.into_expr()
    }
}

impl<T: 'static, V: Scalar> ComparisonOperand<T, Option<V>, Widened> for V {
    type Layout = AnyLayout;

    fn into_comparison_expr(self) -> Expr<T, Option<V>> {
        Expr::literal(Some(self))
    }
}

impl<T: 'static, V: Scalar, P: Params> ComparisonOperand<T, Option<V>, Widened> for Param<V, P> {
    type Layout = Uses<P>;

    fn into_comparison_expr(self) -> Expr<T, Option<V>, Self::Layout> {
        Expr::from(self).nullable()
    }
}

impl<T: Table, V: Scalar> ComparisonOperand<T, Option<V>, Widened> for Column<T, V> {
    type Layout = AnyLayout;

    fn into_comparison_expr(self) -> Expr<T, Option<V>> {
        self.nullable()
    }
}

macro_rules! widen {
    ($from:ty, $to:ty, $convert:expr) => {
        impl<T: 'static, P: Params> ComparisonOperand<T, $to, Widened> for Param<$from, P> {
            type Layout = Uses<P>;

            fn into_comparison_expr(self) -> Expr<T, $to, Self::Layout> {
                Expr::from(self).map("widen", |value| Ok($convert(value)))
            }
        }

        impl<T: Table> ComparisonOperand<T, $to, Widened> for Column<T, $from> {
            type Layout = AnyLayout;

            fn into_comparison_expr(self) -> Expr<T, $to> {
                Expr::from(self).map("widen", |value| Ok($convert(value)))
            }
        }
    };
}

widen!(i32, i64, i64::from);
widen!(i32, Option<i64>, |v| Some(i64::from(v)));
widen!(Option<i32>, Option<i64>, |v: Option<i32>| v.map(i64::from));

macro_rules! arithmetic_operator {
    ($trait:ident, $method:ident, $variant:ident) => {
        impl<T: 'static, V: Number, L: MergeLayout<R::Layout>, R: IntoExpr<T, V>> $trait<R>
            for Expr<T, V, L>
        {
            type Output = Expr<T, V, Combined<L, R::Layout>>;

            fn $method(self, rhs: R) -> Self::Output {
                self.arithmetic(rhs, Arithmetic::$variant)
            }
        }

        impl<T: Table, V: Number, R: IntoExpr<T, V>> $trait<R> for Column<T, V> {
            type Output = Expr<T, V, R::Layout>;

            fn $method(self, rhs: R) -> Self::Output {
                Expr::from(self).$method(rhs)
            }
        }
    };
}

arithmetic_operator!(Add, add, Add);
arithmetic_operator!(Sub, sub, Sub);
arithmetic_operator!(Mul, mul, Mul);
arithmetic_operator!(Div, div, Div);

pub(crate) fn matches<T: 'static>(
    row: &EvalRow,
    params: &EncodedParams,
    filters: &[Expr<T, Option<bool>>],
) -> Result<bool, ExecutionError> {
    for filter in filters {
        if filter.evaluate(row, params)? != Some(true) {
            return Ok(false);
        }
    }
    Ok(true)
}
