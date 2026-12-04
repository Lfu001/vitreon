use std::{marker::PhantomData, sync::Arc};

use crate::{
    Column, EncodedParams, EvalRow, ExecutionError, Expr, Predicate, Query, ScalarValue, Table,
    database::Data, schema::Invariant,
};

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
pub struct Present<T>(EvalRow, Invariant<T>);

impl<T> Present<T> {
    fn new(row: EvalRow) -> Self {
        Self(row, PhantomData)
    }
}

impl<T> Clone for Present<T> {
    fn clone(&self) -> Self {
        Self::new(self.0.clone())
    }
}

#[doc(hidden)]
pub struct Optional<T>(Option<EvalRow>, Invariant<T>);

impl<T> Optional<T> {
    fn new(row: Option<EvalRow>) -> Self {
        Self(row, PhantomData)
    }
}

impl<T> Clone for Optional<T> {
    fn clone(&self) -> Self {
        Self::new(self.0.clone())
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
        Expr::new(expression.layouts, move |row, params| {
            (expression.evaluate)(&row.get::<Self>().left.0, params)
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
        Expr::new(expression.layouts, move |row, params| {
            row.get::<Self>()
                .left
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
        Expr::new(expression.layouts, move |row, params| {
            (expression.evaluate)(&row.get::<Self>().right.0, params)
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
        Expr::new(expression.layouts, move |row, params| {
            row.get::<Self>()
                .right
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
    fn query<A: Send + Sync + 'static, B: Send + Sync + 'static>(
        self,
        matched: fn(EvalRow, EvalRow) -> JoinRow<A, B>,
        only_left: Option<fn(EvalRow) -> JoinRow<A, B>>,
        only_right: Option<fn(EvalRow) -> JoinRow<A, B>>,
    ) -> Query<JoinRow<A, B>> {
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
                        output(&EvalRow::join(row))?;
                    }
                    Ok(())
                })
            },
        )
    }

    fn scan(
        &self,
        data: &Data,
        params: &EncodedParams,
        output: &mut dyn FnMut(Pair) -> Result<(), ExecutionError>,
    ) -> Result<(), ExecutionError> {
        let mut right = Vec::new();
        self.right.scan(data, params, &mut |row| {
            right.push((row.clone(), false));
            Ok(())
        })?;
        self.left.scan(data, params, &mut |row| {
            let left = row.clone();
            let mut matched = false;
            for (right, matched_right) in &mut right {
                let row = EvalRow::join(InnerJoin::<L, R> {
                    left: Present::new(left.clone()),
                    right: Present::new(right.clone()),
                });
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

enum Pair {
    Both(EvalRow, EvalRow),
    Left(EvalRow),
    Right(EvalRow),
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
                left: Present::new(left),
                right: Present::new(right),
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
                left: Present::new(left),
                right: Optional::new(Some(right)),
            },
            Some(|left| JoinRow {
                left: Present::new(left),
                right: Optional::new(None),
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
                left: Optional::new(Some(left)),
                right: Present::new(right),
            },
            None,
            Some(|right| JoinRow {
                left: Optional::new(None),
                right: Present::new(right),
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
                left: Optional::new(Some(left)),
                right: Optional::new(Some(right)),
            },
            Some(|left| JoinRow {
                left: Optional::new(Some(left)),
                right: Optional::new(None),
            }),
            Some(|right| JoinRow {
                left: Optional::new(None),
                right: Optional::new(Some(right)),
            }),
        )
    }
}
