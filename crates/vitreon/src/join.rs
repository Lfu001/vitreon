use std::{any::Any, sync::Arc};

use crate::{Column, ExecutionError, Expr, Predicate, Query, ScalarValue, Table, database::Data};

/// A row of an inner join. Both input sides are present.
pub type InnerJoin<L, R> = JoinRow<Present<L>, Present<R>>;
/// A row of a left join. The right side may be absent.
pub type LeftJoin<L, R> = JoinRow<Present<L>, Optional<R>>;
/// A row of a right join. The left side may be absent.
pub type RightJoin<L, R> = JoinRow<Optional<L>, Present<R>>;
/// A row of a full outer join. Either side may be absent.
pub type FullJoin<L, R> = JoinRow<Optional<L>, Optional<R>>;

/// The typed row context for a join.
#[derive(Clone)]
pub struct JoinRow<L, R> {
    left: L,
    right: R,
}

#[doc(hidden)]
pub struct Present<T>(Arc<T>);

impl<T> Clone for Present<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

#[doc(hidden)]
pub struct Optional<T>(Option<Arc<T>>);

impl<T> Clone for Optional<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<L: Table, R: 'static> JoinRow<Present<L>, R> {
    /// Read a column from the left input.
    pub fn left<V: ScalarValue>(column: Column<L, V>) -> Expr<Self, V> {
        Self::left_expr(Expr::from(column))
    }
}

impl<L: 'static, R: 'static> JoinRow<Present<L>, R> {
    /// Evaluate an expression against the left input.
    pub fn left_expr<V: ScalarValue>(expression: Expr<L, V>) -> Expr<Self, V> {
        Expr::new(expression.layouts, move |row: &Self, params| {
            (expression.evaluate)(&row.left.0, params)
        })
    }
}

impl<L: Table, R: 'static> JoinRow<Optional<L>, R> {
    /// Read a column from the left input, returning NULL if that side is absent.
    pub fn left<V: ScalarValue>(column: Column<L, V>) -> Expr<Self, Option<V::Value>> {
        Self::left_expr(Expr::from(column))
    }
}

impl<L: 'static, R: 'static> JoinRow<Optional<L>, R> {
    /// Evaluate against the left input when present, returning NULL otherwise.
    pub fn left_expr<V: ScalarValue>(expression: Expr<L, V>) -> Expr<Self, Option<V::Value>> {
        Expr::new(expression.layouts, move |row: &Self, params| {
            row.left
                .0
                .as_ref()
                .map(|left| (expression.evaluate)(left, params))
                .transpose()
                .map(|value| value.and_then(V::__value))
        })
    }
}

impl<L: 'static, R: Table> JoinRow<L, Present<R>> {
    /// Read a column from the right input.
    pub fn right<V: ScalarValue>(column: Column<R, V>) -> Expr<Self, V> {
        Self::right_expr(Expr::from(column))
    }
}

impl<L: 'static, R: 'static> JoinRow<L, Present<R>> {
    /// Evaluate an expression against the right input.
    pub fn right_expr<V: ScalarValue>(expression: Expr<R, V>) -> Expr<Self, V> {
        Expr::new(expression.layouts, move |row: &Self, params| {
            (expression.evaluate)(&row.right.0, params)
        })
    }
}

impl<L: 'static, R: Table> JoinRow<L, Optional<R>> {
    /// Read a column from the right input, returning NULL if that side is absent.
    pub fn right<V: ScalarValue>(column: Column<R, V>) -> Expr<Self, Option<V::Value>> {
        Self::right_expr(Expr::from(column))
    }
}

impl<L: 'static, R: 'static> JoinRow<L, Optional<R>> {
    /// Evaluate against the right input when present, returning NULL otherwise.
    pub fn right_expr<V: ScalarValue>(expression: Expr<R, V>) -> Expr<Self, Option<V::Value>> {
        Expr::new(expression.layouts, move |row: &Self, params| {
            row.right
                .0
                .as_ref()
                .map(|right| (expression.evaluate)(right, params))
                .transpose()
                .map(|value| value.and_then(V::__value))
        })
    }
}

struct Join<L, R> {
    left: Query<L>,
    right: Query<R>,
    on: Expr<InnerJoin<L, R>, Option<bool>>,
}

impl<L: 'static, R: 'static> Join<L, R> {
    fn query<Out: Clone + 'static>(
        self,
        matched: fn(Arc<L>, Arc<R>) -> Out,
        only_left: Option<fn(Arc<L>) -> Out>,
        only_right: Option<fn(Arc<R>) -> Out>,
    ) -> Query<Out> {
        let tables = self
            .left
            .tables
            .iter()
            .chain(&self.right.tables)
            .copied()
            .collect();
        let join = Arc::new(self);
        let validate = join.clone();
        Query::new(
            tables,
            Out::clone,
            move |params| {
                validate.left.validate(params)?;
                validate.right.validate(params)?;
                validate.on.validate(params)
            },
            move |data, params, output| {
                join.scan(data, params, &mut |pair| {
                    let row = match pair {
                        Pair::Both(l, r) => Some(matched(l, r)),
                        Pair::Left(l) => only_left.map(|emit| emit(l)),
                        Pair::Right(r) => only_right.map(|emit| emit(r)),
                    };
                    if let Some(row) = row {
                        output(&row)?;
                    }
                    Ok(())
                })
            },
        )
    }

    fn scan(
        &self,
        data: &Data,
        params: &dyn Any,
        output: &mut dyn FnMut(Pair<L, R>) -> Result<(), ExecutionError>,
    ) -> Result<(), ExecutionError> {
        let mut right = Vec::new();
        self.right.scan(data, params, &mut |row| {
            right.push((Arc::new((self.right.copy)(row)), false));
            Ok(())
        })?;
        self.left.scan(data, params, &mut |row| {
            let left = Arc::new((self.left.copy)(row));
            let mut matched = false;
            for (right, matched_right) in &mut right {
                let row = InnerJoin {
                    left: Present(left.clone()),
                    right: Present(right.clone()),
                };
                if self.on.evaluate(&row, params)? == Some(true) {
                    output(Pair::Both(left.clone(), right.clone()))?;
                    matched = true;
                    *matched_right = true;
                }
            }
            if !matched {
                output(Pair::Left(left))?;
            }
            Ok(())
        })?;
        for (right, matched) in right {
            if !matched {
                output(Pair::Right(right))?;
            }
        }
        Ok(())
    }
}

enum Pair<L, R> {
    Both(Arc<L>, Arc<R>),
    Left(Arc<L>),
    Right(Arc<R>),
}

impl<L: 'static> Query<L> {
    /// Join matching pairs. Only TRUE in the ON expression matches.
    pub fn inner_join<R: 'static>(
        self,
        right: Query<R>,
        on: Expr<InnerJoin<L, R>, impl Predicate>,
    ) -> Query<InnerJoin<L, R>> {
        Join {
            left: self,
            right,
            on: on.predicate(),
        }
        .query(
            |left, right| JoinRow {
                left: Present(left),
                right: Present(right),
            },
            None,
            None,
        )
    }

    /// Join matching pairs and preserve unmatched rows from the left input.
    pub fn left_join<R: 'static>(
        self,
        right: Query<R>,
        on: Expr<InnerJoin<L, R>, impl Predicate>,
    ) -> Query<LeftJoin<L, R>> {
        Join {
            left: self,
            right,
            on: on.predicate(),
        }
        .query(
            |left, right| JoinRow {
                left: Present(left),
                right: Optional(Some(right)),
            },
            Some(|left| JoinRow {
                left: Present(left),
                right: Optional(None),
            }),
            None,
        )
    }

    /// Join matching pairs and preserve unmatched rows from the right input.
    pub fn right_join<R: 'static>(
        self,
        right: Query<R>,
        on: Expr<InnerJoin<L, R>, impl Predicate>,
    ) -> Query<RightJoin<L, R>> {
        Join {
            left: self,
            right,
            on: on.predicate(),
        }
        .query(
            |left, right| JoinRow {
                left: Optional(Some(left)),
                right: Present(right),
            },
            None,
            Some(|right| JoinRow {
                left: Optional(None),
                right: Present(right),
            }),
        )
    }

    /// Join matching pairs and preserve unmatched rows from both inputs.
    pub fn full_join<R: 'static>(
        self,
        right: Query<R>,
        on: Expr<InnerJoin<L, R>, impl Predicate>,
    ) -> Query<FullJoin<L, R>> {
        Join {
            left: self,
            right,
            on: on.predicate(),
        }
        .query(
            |left, right| JoinRow {
                left: Optional(Some(left)),
                right: Optional(Some(right)),
            },
            Some(|left| JoinRow {
                left: Optional(Some(left)),
                right: Optional(None),
            }),
            Some(|right| JoinRow {
                left: Optional(None),
                right: Optional(Some(right)),
            }),
        )
    }
}
