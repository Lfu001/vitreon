use std::{marker::PhantomData, sync::Arc};

use crate::{
    Column, EvalRow, Expr, Predicate, Query, ScalarValue, Table,
    input::{Combined, InputLayout, MergeLayout},
    membership::JoinedSources,
    migration::Encoding,
    schema::Invariant,
    stream::Cursor,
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
    pub fn left_expr<V: ScalarValue, P: InputLayout>(
        expression: Expr<L, V, P>,
    ) -> Expr<Self, V, P> {
        let fingerprints = [expression.fingerprints.clone()];
        Expr::new(expression.layouts, move |row, params| {
            (expression.evaluate)(&row.get::<Self>().left.0, params)
        })
        .describe("join-left", &fingerprints)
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
    pub fn left_expr<V: ScalarValue, P: InputLayout>(
        expression: Expr<L, V, P>,
    ) -> Expr<Self, Option<V::Value>, P> {
        let fingerprints = [expression.fingerprints.clone()];
        Expr::new(expression.layouts, move |row, params| {
            row.get::<Self>()
                .left
                .0
                .as_ref()
                .map(|left| (expression.evaluate)(left, params))
                .transpose()
                .map(|value| value.and_then(V::__value))
        })
        .describe("join-left-optional", &fingerprints)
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
    pub fn right_expr<V: ScalarValue, P: InputLayout>(
        expression: Expr<R, V, P>,
    ) -> Expr<Self, V, P> {
        let fingerprints = [expression.fingerprints.clone()];
        Expr::new(expression.layouts, move |row, params| {
            (expression.evaluate)(&row.get::<Self>().right.0, params)
        })
        .describe("join-right", &fingerprints)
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
    pub fn right_expr<V: ScalarValue, P: InputLayout>(
        expression: Expr<R, V, P>,
    ) -> Expr<Self, Option<V::Value>, P> {
        let fingerprints = [expression.fingerprints.clone()];
        Expr::new(expression.layouts, move |row, params| {
            row.get::<Self>()
                .right
                .0
                .as_ref()
                .map(|right| (expression.evaluate)(right, params))
                .transpose()
                .map(|value| value.and_then(V::__value))
        })
        .describe("join-right-optional", &fingerprints)
    }
}

struct Join<L, R, Left, Right> {
    left: Query<L, Left>,
    right: Query<R, Right>,
    on: Expr<InnerJoin<L, R>, Option<bool>>,
}

impl<L: 'static, R: 'static, Left: 'static, Right: 'static> Join<L, R, Left, Right> {
    fn query<A: Send + Sync + 'static, B: Send + Sync + 'static, P: InputLayout>(
        self,
        matched: fn(EvalRow, EvalRow) -> JoinRow<A, B>,
        only_left: Option<fn(EvalRow) -> JoinRow<A, B>>,
        only_right: Option<fn(EvalRow) -> JoinRow<A, B>>,
    ) -> Query<JoinRow<A, B>, JoinedSources<Left, Right>, P> {
        let tables = self
            .left
            .tables
            .iter()
            .chain(&self.right.tables)
            .copied()
            .collect();
        let join = Arc::new(self);
        let validate = join.clone();
        let describe = join.clone();
        Query::new(
            tables,
            move |layout| {
                let mut descriptor = Encoding::new(b"vitreon.migration.join.v1");
                descriptor.raw(&describe.left.migration_fingerprint(layout)?);
                descriptor.raw(&describe.right.migration_fingerprint(layout)?);
                descriptor.raw(&describe.on.migration_fingerprint()?);
                descriptor.tag(u8::from(only_left.is_some()));
                descriptor.tag(u8::from(only_right.is_some()));
                Some(descriptor.digest())
            },
            move |params| {
                validate.left.validate(params)?;
                validate.right.validate(params)?;
                validate.on.validate(params)
            },
            move || {
                let mut pairs = join.cursor();
                Box::new(move |data, params, work| {
                    while let Some(pair) = pairs(data, params, work)? {
                        let row = match pair {
                            Pair::Both(l, r) => Some(matched(l, r)),
                            Pair::Left(l) => only_left.map(|emit| emit(l)),
                            Pair::Right(r) => only_right.map(|emit| emit(r)),
                        };
                        if let Some(row) = row {
                            return Ok(Some(EvalRow::join(row)));
                        }
                    }
                    Ok(None)
                })
            },
        )
    }

    fn cursor(&self) -> Cursor<Pair> {
        let mut left = self.left.cursor();
        let mut right = self.right.cursor();
        let on = self.on.clone();

        let mut right_rows = Vec::new();
        let mut right_loaded = false;
        let mut left_done = false;
        let mut left_row = None;
        let mut position = 0;
        let mut matched_left = false;
        Box::new(move |data, params, work| {
            if !right_loaded {
                while let Some(row) = right(data, params, work)? {
                    right_rows.push((row, false));
                }
                right_loaded = true;
            }

            while !left_done {
                if left_row.is_none() {
                    left_row = left(data, params, work)?;
                    position = 0;
                    matched_left = false;
                }
                let Some(row) = &left_row else {
                    left_done = true;
                    break;
                };
                for (right, matched_right) in &mut right_rows[position..] {
                    work.step()?;
                    position += 1;
                    let pair = EvalRow::join(InnerJoin::<L, R> {
                        left: Present::new(row.clone()),
                        right: Present::new(right.clone()),
                    });
                    if on.evaluate(&pair, params)? == Some(true) {
                        matched_left = true;
                        *matched_right = true;
                        return Ok(Some(Pair::Both(row.clone(), right.clone())));
                    }
                }
                let row = left_row.take().expect("left row was compared");
                if !matched_left {
                    return Ok(Some(Pair::Left(row)));
                }
            }

            for (right, matched) in &right_rows[position..] {
                position += 1;
                if !matched {
                    return Ok(Some(Pair::Right(right.clone())));
                }
            }
            Ok(None)
        })
    }
}

enum Pair {
    Both(EvalRow, EvalRow),
    Left(EvalRow),
    Right(EvalRow),
}

type JoinedQuery<Row, Left, Right, P, Q, On> =
    Query<Row, JoinedSources<Left, Right>, Combined<Combined<P, Q>, On>>;

impl<L: 'static, Left: 'static, P: InputLayout> Query<L, Left, P> {
    /// Join matching pairs. Only TRUE in the ON expression matches.
    pub fn inner_join<R: 'static, Right: 'static, Q: InputLayout, On: InputLayout>(
        self,
        right: Query<R, Right, Q>,
        on: Expr<InnerJoin<L, R>, impl Predicate, On>,
    ) -> JoinedQuery<InnerJoin<L, R>, Left, Right, P, Q, On>
    where
        P: MergeLayout<Q>,
        Combined<P, Q>: MergeLayout<On>,
    {
        Join {
            left: self.with_layout(),
            right: right.with_layout(),
            on: on.predicate().erase_layout(),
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
    pub fn left_join<R: 'static, Right: 'static, Q: InputLayout, On: InputLayout>(
        self,
        right: Query<R, Right, Q>,
        on: Expr<InnerJoin<L, R>, impl Predicate, On>,
    ) -> JoinedQuery<LeftJoin<L, R>, Left, Right, P, Q, On>
    where
        P: MergeLayout<Q>,
        Combined<P, Q>: MergeLayout<On>,
    {
        Join {
            left: self.with_layout(),
            right: right.with_layout(),
            on: on.predicate().erase_layout(),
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
    pub fn right_join<R: 'static, Right: 'static, Q: InputLayout, On: InputLayout>(
        self,
        right: Query<R, Right, Q>,
        on: Expr<InnerJoin<L, R>, impl Predicate, On>,
    ) -> JoinedQuery<RightJoin<L, R>, Left, Right, P, Q, On>
    where
        P: MergeLayout<Q>,
        Combined<P, Q>: MergeLayout<On>,
    {
        Join {
            left: self.with_layout(),
            right: right.with_layout(),
            on: on.predicate().erase_layout(),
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
    pub fn full_join<R: 'static, Right: 'static, Q: InputLayout, On: InputLayout>(
        self,
        right: Query<R, Right, Q>,
        on: Expr<InnerJoin<L, R>, impl Predicate, On>,
    ) -> JoinedQuery<FullJoin<L, R>, Left, Right, P, Q, On>
    where
        P: MergeLayout<Q>,
        Combined<P, Q>: MergeLayout<On>,
    {
        Join {
            left: self.with_layout(),
            right: right.with_layout(),
            on: on.predicate().erase_layout(),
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
