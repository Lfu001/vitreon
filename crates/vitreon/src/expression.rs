use std::{
    any::{Any, TypeId},
    cmp::Ordering,
    ops::Sub,
    sync::Arc,
};

use crate::{ExecutionError, Params, PrepareError, Table};

mod sealed {
    pub trait Scalar {}
    impl Scalar for bool {}
    impl Scalar for i32 {}
    impl Scalar for i64 {}
    impl Scalar for String {}
    impl Scalar for Vec<u8> {}
}

/// A scalar that can be stored in a table or bound as a parameter.
///
/// Includes `bool`, `i32`, `i64`, `String`, and `Vec<u8>`.
pub trait Scalar: sealed::Scalar + Clone + Ord + Send + Sync + 'static {}
impl<T> Scalar for T where T: sealed::Scalar + Clone + Ord + Send + Sync + 'static {}

/// A typed reference to a column from table `T` with scalar type `V`.
pub struct Column<T, V> {
    pub(crate) get: fn(&T) -> &V,
    pub(crate) set: fn(&mut T, V),
}

impl<T, V> Clone for Column<T, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T, V> Copy for Column<T, V> {}

impl<T: Table, V: Scalar> Column<T, V> {
    #[doc(hidden)]
    pub const fn __new(get: fn(&T) -> &V, set: fn(&mut T, V)) -> Self {
        Self { get, set }
    }

    /// Test whether this column equals the expression.
    pub fn eq(self, rhs: impl IntoExpr<T, V>) -> Expr<T, bool> {
        self.into_expr().eq(rhs)
    }

    /// Test whether this column is less than the expression.
    pub fn lt(self, rhs: impl IntoExpr<T, V>) -> Expr<T, bool> {
        self.into_expr().lt(rhs)
    }

    /// Test whether this column is greater than the expression.
    pub fn gt(self, rhs: impl IntoExpr<T, V>) -> Expr<T, bool> {
        self.into_expr().gt(rhs)
    }

    /// Order rows by this column in ascending order.
    pub fn asc(self) -> Order<T> {
        Order(Arc::new(move |a, b| (self.get)(a).cmp((self.get)(b))))
    }

    /// Order rows by this column in descending order.
    pub fn desc(self) -> Order<T> {
        Order(Arc::new(move |a, b| (self.get)(b).cmp((self.get)(a))))
    }
}

type Compare<T> = dyn Fn(&T, &T) -> Ordering + Send + Sync;

/// An ordering term for rows of table `T`.
pub struct Order<T>(pub(crate) Arc<Compare<T>>);

/// A typed reference to a value supplied when a prepared pipeline is bound.
#[derive(Clone, Copy)]
pub struct Param<V> {
    get: fn(&dyn Any) -> &V,
    params: TypeId,
}

impl<V: Scalar> Param<V> {
    #[doc(hidden)]
    pub fn __new<P: Params>(get: fn(&dyn Any) -> &V) -> Self {
        Self {
            get,
            params: TypeId::of::<P>(),
        }
    }
    #[doc(hidden)]
    pub fn __validate_layout(&self, layout: TypeId) -> Result<(), PrepareError> {
        if self.params == layout {
            Ok(())
        } else {
            Err(PrepareError::ParameterLayoutMismatch)
        }
    }

    #[doc(hidden)]
    pub fn __get(&self, params: &dyn Any) -> V {
        (self.get)(params).clone()
    }
}

type Evaluate<T, V> = dyn Fn(&T, &dyn Any) -> Result<V, ExecutionError> + Send + Sync;

/// A typed expression over a row and the bound parameters.
pub struct Expr<T, V> {
    evaluate: Arc<Evaluate<T, V>>,
    layouts: Vec<TypeId>,
}

impl<T: Table, V: Scalar> Expr<T, V> {
    fn new(
        layouts: Vec<TypeId>,
        evaluate: impl Fn(&T, &dyn Any) -> Result<V, ExecutionError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            evaluate: Arc::new(evaluate),
            layouts,
        }
    }

    pub(crate) fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        if self.layouts.iter().all(|layout| *layout == params) {
            Ok(())
        } else {
            Err(PrepareError::ParameterLayoutMismatch)
        }
    }

    pub(crate) fn evaluate(&self, row: &T, params: &dyn Any) -> Result<V, ExecutionError> {
        (self.evaluate)(row, params)
    }

    fn combine<R: Scalar>(
        self,
        rhs: impl IntoExpr<T, V>,
        eval: impl Fn(V, V) -> Result<R, ExecutionError> + Send + Sync + 'static,
    ) -> Expr<T, R> {
        let rhs = rhs.into_expr();
        let layouts = self.layouts.into_iter().chain(rhs.layouts).collect();
        Expr::new(layouts, move |row, params| {
            eval((self.evaluate)(row, params)?, (rhs.evaluate)(row, params)?)
        })
    }

    /// Test whether these expressions are equal.
    pub fn eq(self, rhs: impl IntoExpr<T, V>) -> Expr<T, bool> {
        self.combine(rhs, |a, b| Ok(a == b))
    }

    /// Test whether this expression is less than the other.
    pub fn lt(self, rhs: impl IntoExpr<T, V>) -> Expr<T, bool> {
        self.combine(rhs, |a, b| Ok(a < b))
    }

    /// Test whether this expression is greater than the other.
    pub fn gt(self, rhs: impl IntoExpr<T, V>) -> Expr<T, bool> {
        self.combine(rhs, |a, b| Ok(a > b))
    }
}

impl<T: Table> Expr<T, bool> {
    /// Test whether both expressions are true. Evaluate the right side only
    /// when the left side is true.
    pub fn and(self, rhs: impl IntoExpr<T, bool>) -> Self {
        let rhs = rhs.into_expr();
        let layouts = self.layouts.into_iter().chain(rhs.layouts).collect();
        Expr::new(layouts, move |row, params| {
            Ok((self.evaluate)(row, params)? && (rhs.evaluate)(row, params)?)
        })
    }
}

/// A value, column, parameter, or computed expression usable in an operation.
pub trait IntoExpr<T: Table, V: Scalar> {
    /// Convert this value into a typed expression.
    fn into_expr(self) -> Expr<T, V>;
}

impl<T: Table, V: Scalar> IntoExpr<T, V> for Expr<T, V> {
    fn into_expr(self) -> Self {
        self
    }
}

impl<T: Table, V: Scalar> IntoExpr<T, V> for V {
    fn into_expr(self) -> Expr<T, V> {
        Expr::new(Vec::new(), move |_, _| Ok(self.clone()))
    }
}

impl<T: Table, V: Scalar> IntoExpr<T, V> for Param<V> {
    fn into_expr(self) -> Expr<T, V> {
        Expr::new(vec![self.params], move |_, p| Ok((self.get)(p).clone()))
    }
}

impl<T: Table, V: Scalar> IntoExpr<T, V> for Column<T, V> {
    fn into_expr(self) -> Expr<T, V> {
        Expr::new(Vec::new(), move |row, _| Ok((self.get)(row).clone()))
    }
}

macro_rules! checked_subtraction {
    ($integer:ty) => {
        impl<T: Table, R: IntoExpr<T, $integer>> Sub<R> for Column<T, $integer> {
            type Output = Expr<T, $integer>;

            fn sub(self, rhs: R) -> Self::Output {
                self.into_expr().combine(rhs, |a, b| {
                    a.checked_sub(b).ok_or(ExecutionError::IntegerOverflow)
                })
            }
        }
    };
}

checked_subtraction!(i32);
checked_subtraction!(i64);
