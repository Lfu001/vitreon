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
    numeric::{self, Arithmetic},
    persistent_scalar,
    schema::{Invariant, logical_name},
};

mod check;
use check::CheckArgument;
pub(crate) use check::{CheckProgram, SchemaExpression};

/// A typed reference to a column from table `T` with scalar type `V`.
pub struct Column<T, V> {
    pub(crate) name: &'static str,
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
    pub const fn __new(name: &'static str, index: usize) -> Self {
        Self {
            name,
            index,
            types: PhantomData,
        }
    }

    pub(crate) fn get<'row>(&self, row: &'row EncodedRow) -> &'row V {
        row[self.index].get()
    }

    pub(crate) fn set(&self, row: &mut EncodedRow, value: V) {
        row[self.index] = EncodedScalar::new(value);
    }

    /// Test for equality, producing UNKNOWN if either value is NULL.
    pub fn eq<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        Expr::from(self).eq(rhs)
    }

    /// Test for inequality, producing UNKNOWN if either value is NULL.
    pub fn ne<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        Expr::from(self).ne(rhs)
    }

    /// Test for less than, producing UNKNOWN if either value is NULL.
    pub fn lt<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        Expr::from(self).lt(rhs)
    }

    /// Test for less than or equal, producing UNKNOWN if either value is NULL.
    pub fn le<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        Expr::from(self).le(rhs)
    }

    /// Test for greater than, producing UNKNOWN if either value is NULL.
    pub fn gt<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        Expr::from(self).gt(rhs)
    }

    /// Test for greater than or equal, producing UNKNOWN if either value is NULL.
    pub fn ge<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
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
pub struct Order<T> {
    layouts: Vec<TypeId>,
    pub(crate) key: Box<Key>,
    pub(crate) compare: Box<Compare>,
    row: Invariant<T>,
    pub(crate) fingerprint: Option<[u8; 32]>,
}

impl<T> Order<T> {
    pub(crate) fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        validate_layouts(&self.layouts, params)
    }
}

/// A typed reference to a value supplied when a prepared pipeline is bound.
pub struct Param<V> {
    index: usize,
    pub(crate) params: TypeId,
    value: Invariant<V>,
}

impl<V> Copy for Param<V> {}
impl<V> Clone for Param<V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<V: ScalarValue> Param<V> {
    #[doc(hidden)]
    pub fn __new<P: Params>(index: usize) -> Self {
        Self {
            index,
            params: TypeId::of::<P>(),
            value: PhantomData,
        }
    }

    #[doc(hidden)]
    pub fn __validate_layout(&self, layout: TypeId) -> Result<(), PrepareError> {
        validate_layouts(&[self.params], layout)
    }

    #[doc(hidden)]
    pub fn __slot(&self) -> (TypeId, usize) {
        (self.params, self.index)
    }

    pub(crate) fn get(&self, params: &EncodedParams) -> V {
        params.scalar(self.index).get::<V>().clone()
    }
}

type Evaluate<V> = dyn Fn(&EvalRow, &EncodedParams) -> Result<V, ExecutionError> + Send + Sync;

/// A typed scalar expression over a row and its bound parameters.
pub struct Expr<T, V> {
    pub(crate) evaluate: Arc<Evaluate<V>>,
    pub(crate) fingerprints: Option<Fingerprints>,
    pub(crate) check_columns: Vec<&'static str>,
    pub(crate) layouts: Vec<TypeId>,
    row: Invariant<T>,
}

#[derive(Clone)]
pub(crate) struct Fingerprints {
    pub(crate) legacy: [u8; 32],
    pub(crate) logical: Arc<SchemaExpression>,
}

impl<T, V> Clone for Expr<T, V> {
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

impl<T: 'static, V: ScalarValue> Expr<T, V> {
    pub(crate) fn new(
        layouts: Vec<TypeId>,
        evaluate: impl Fn(&EvalRow, &EncodedParams) -> Result<V, ExecutionError> + Send + Sync + 'static,
    ) -> Self {
        let evaluate = move |row: &EvalRow, params: &EncodedParams| {
            if V::__VALID_TYPE {
                evaluate(row, params)
            } else {
                Err(ExecutionError::InvalidDecimalType)
            }
        };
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
                            && matches!(
                                value.argument,
                                CheckArgument::Parameter(_) | CheckArgument::Literal(_)
                            )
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

    fn map<R: ScalarValue>(
        self,
        name: &'static str,
        f: impl Fn(V) -> Result<R, ExecutionError> + Send + Sync + 'static,
    ) -> Expr<T, R> {
        let operands = [self.fingerprints];
        let columns = self.check_columns;
        Expr::new(self.layouts, move |row, params| {
            f((self.evaluate)(row, params)?)
        })
        .describe(name, &operands)
        .with_check_columns(columns)
    }

    fn combine<R: ScalarValue>(
        self,
        name: &'static str,
        rhs: impl IntoExpr<T, V>,
        eval: impl Fn(V, V) -> Result<R, ExecutionError> + Send + Sync + 'static,
    ) -> Expr<T, R> {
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

    fn compare<C>(
        self,
        name: &'static str,
        rhs: impl ComparisonOperand<T, V, C>,
        test: fn(Ordering) -> bool,
    ) -> Expr<T, V::Truth> {
        self.combine(name, rhs.into_comparison_expr(), move |a, b| {
            let result = a
                .__as_value()
                .zip(b.__as_value())
                .map(|(a, b)| test(a.cmp(b)));
            Ok(V::__truth(result))
        })
    }

    /// Test for equality, producing UNKNOWN if either operand is NULL.
    pub fn eq<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        self.compare("eq", rhs, Ordering::is_eq)
    }

    /// Test for inequality, producing UNKNOWN if either operand is NULL.
    pub fn ne<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        self.compare("ne", rhs, Ordering::is_ne)
    }

    /// Test for less than, producing UNKNOWN if either operand is NULL.
    pub fn lt<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        self.compare("lt", rhs, Ordering::is_lt)
    }

    /// Test for less than or equal, producing UNKNOWN if either operand is NULL.
    pub fn le<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        self.compare("le", rhs, Ordering::is_le)
    }

    /// Test for greater than, producing UNKNOWN if either operand is NULL.
    pub fn gt<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        self.compare("gt", rhs, Ordering::is_gt)
    }

    /// Test for greater than or equal, producing UNKNOWN if either operand is NULL.
    pub fn ge<C>(self, rhs: impl ComparisonOperand<T, V, C>) -> Expr<T, V::Truth> {
        self.compare("ge", rhs, Ordering::is_ge)
    }

    /// Test whether the operand evaluates to NULL.
    pub fn is_null(self) -> Expr<T, bool> {
        self.map("is_null", |value| Ok(value.__value().is_none()))
    }

    /// Lift a non-null value into a nullable value; preserve existing NULLs.
    pub fn nullable(self) -> Expr<T, Option<V::Value>> {
        self.map("nullable", |value| Ok(value.__value()))
    }

    /// Sort ascending with explicit NULL placement.
    pub fn asc_nulls(self, nulls: Nulls) -> Order<T> {
        self.order(false, nulls)
    }

    /// Sort descending with explicit NULL placement.
    pub fn desc_nulls(self, nulls: Nulls) -> Order<T> {
        self.order(true, nulls)
    }

    fn order(self, descending: bool, nulls: Nulls) -> Order<T> {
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

impl<T: 'static, V: Scalar> Expr<T, V> {
    /// Sort a non-null expression ascending.
    pub fn asc(self) -> Order<T> {
        self.order(false, Nulls::Last)
    }

    /// Sort a non-null expression descending.
    pub fn desc(self) -> Order<T> {
        self.order(true, Nulls::Last)
    }
}

impl<T: 'static, P: Predicate> Expr<T, P> {
    /// Evaluate left to right. FALSE on the left skips the right operand.
    pub fn and(self, rhs: impl IntoExpr<T, P>) -> Self {
        self.logical(rhs, false)
    }

    /// Evaluate left to right. TRUE on the left skips the right operand.
    pub fn or(self, rhs: impl IntoExpr<T, P>) -> Self {
        self.logical(rhs, true)
    }

    fn logical(self, rhs: impl IntoExpr<T, P>, decisive: bool) -> Self {
        let rhs = rhs.into_expr();
        let operands = [self.fingerprints, rhs.fingerprints];
        let columns = self
            .check_columns
            .into_iter()
            .chain(rhs.check_columns)
            .collect();
        let layouts = self.layouts.into_iter().chain(rhs.layouts).collect();
        Self::new(layouts, move |row, params| {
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
    pub fn case<V: ScalarValue>(
        self,
        when_true: impl IntoExpr<T, V>,
        otherwise: impl IntoExpr<T, V>,
    ) -> Expr<T, V> {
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

    pub(crate) fn predicate(self) -> Expr<T, Option<bool>> {
        self.map("predicate", |value| Ok(value.__into_truth()))
    }
}

impl<T: 'static, P: Predicate> Not for Expr<T, P> {
    type Output = Self;

    fn not(self) -> Self {
        self.map("not", |value| {
            Ok(P::__truth(value.__into_truth().map(|v| !v)))
        })
    }
}

impl<T: 'static, V: Number> Expr<T, V> {
    /// Convert exactly to the requested numeric type, preserving NULL.
    pub fn cast<N: Numeric>(self) -> Expr<T, V::With<N>> {
        self.map("cast", |value| {
            let converted = value.__value().map(numeric::cast).transpose()?;
            Ok(V::__with(converted))
        })
    }

    fn arithmetic(self, rhs: impl IntoExpr<T, V>, op: Arithmetic) -> Self {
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
    /// Convert this value into a typed expression.
    fn into_expr(self) -> Expr<T, V>;
}

impl<T: 'static, V: ScalarValue> IntoExpr<T, V> for Expr<T, V> {
    fn into_expr(self) -> Self {
        self
    }
}

impl<T: 'static, V: ScalarValue> IntoExpr<T, V> for V {
    fn into_expr(self) -> Expr<T, V> {
        Expr::literal(self)
    }
}

impl<T: 'static, V: ScalarValue> From<Param<V>> for Expr<T, V> {
    fn from(param: Param<V>) -> Self {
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
        Self::new(Vec::new(), move |row, _| Ok(column.get(row.get()).clone()))
            .describe_with(
                "column",
                &[],
                (column.index, column.name),
                CheckArgument::Column(logical_name(column.name).to_owned()),
            )
            .with_check_columns(vec![column.name])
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

impl<T: 'static, V: ScalarValue> IntoExpr<T, V> for Param<V> {
    fn into_expr(self) -> Expr<T, V> {
        Expr::from(self)
    }
}

impl<T: Table, V: ScalarValue> IntoExpr<T, V> for Column<T, V> {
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
    fn into_comparison_expr(self) -> Expr<T, V>;
}

pub struct Exact;
pub struct Widened;

impl<T: 'static, V: ScalarValue, E: IntoExpr<T, V>> ComparisonOperand<T, V, Exact> for E {
    fn into_comparison_expr(self) -> Expr<T, V> {
        self.into_expr()
    }
}

impl<T: 'static, V: Scalar> ComparisonOperand<T, Option<V>, Widened> for V {
    fn into_comparison_expr(self) -> Expr<T, Option<V>> {
        Expr::literal(Some(self))
    }
}

impl<T: 'static, V: Scalar> ComparisonOperand<T, Option<V>, Widened> for Param<V> {
    fn into_comparison_expr(self) -> Expr<T, Option<V>> {
        Expr::from(self).nullable()
    }
}

impl<T: Table, V: Scalar> ComparisonOperand<T, Option<V>, Widened> for Column<T, V> {
    fn into_comparison_expr(self) -> Expr<T, Option<V>> {
        self.nullable()
    }
}

macro_rules! widen {
    ($from:ty, $to:ty, $convert:expr) => {
        impl<T: 'static> ComparisonOperand<T, $to, Widened> for Param<$from> {
            fn into_comparison_expr(self) -> Expr<T, $to> {
                Expr::from(self).map("widen", |value| Ok($convert(value)))
            }
        }

        impl<T: Table> ComparisonOperand<T, $to, Widened> for Column<T, $from> {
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
        impl<T: 'static, V: Number, R: IntoExpr<T, V>> $trait<R> for Expr<T, V> {
            type Output = Self;

            fn $method(self, rhs: R) -> Self {
                self.arithmetic(rhs, Arithmetic::$variant)
            }
        }

        impl<T: Table, V: Number, R: IntoExpr<T, V>> $trait<R> for Column<T, V> {
            type Output = Expr<T, V>;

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
