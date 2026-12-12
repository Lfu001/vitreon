use std::{any::TypeId, collections::HashMap, hash::Hash, marker::PhantomData, sync::Arc};

use crate::{
    EncodedParams, EvalRow, ExecutionError, Expr, Number, Numeric, Predicate, Projection, Query,
    ScalarValue, Select, migration::Encoding, numeric::Sum, schema::Invariant,
};

/// A group of rows with the same key, or the sole group of an unkeyed aggregate.
pub struct Group<T, K> {
    key: K,
    rows: Arc<Vec<EvalRow>>,
    input: Invariant<T>,
}

impl<T, K: Clone> Clone for Group<T, K> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            rows: self.rows.clone(),
            input: PhantomData,
        }
    }
}

/// A projection that returns the whole group key, including tuple keys.
pub struct GroupKey<T, K>(PhantomData<fn(T) -> K>);

impl<T: 'static, K: Clone + Send + Sync + 'static> Projection<Group<T, K>> for GroupKey<T, K> {
    type Row = K;

    fn __project(&self, row: &EvalRow, _: &EncodedParams) -> Result<K, ExecutionError> {
        Ok(row.get::<Group<T, K>>().key.clone())
    }

    fn __layouts(&self) -> Vec<TypeId> {
        Vec::new()
    }

    fn __migration_fingerprint(&self) -> Option<[u8; 32]> {
        Some(Encoding::new(b"vitreon.migration.group.keys.v1").digest())
    }
}

impl<T: 'static, K: ScalarValue> Group<T, K> {
    /// Read a scalar group key, including a NULL key.
    pub fn key() -> Expr<Self, K> {
        Expr::new(Vec::new(), |row, _| Ok(row.get::<Self>().key.clone())).describe("group-key", &[])
    }
}

impl<T: 'static, K: 'static> Group<T, K> {
    /// Project the whole key, including tuple keys.
    pub fn keys() -> GroupKey<T, K> {
        GroupKey(PhantomData)
    }

    /// Count all rows, including rows that contain NULL.
    pub fn count_all() -> Expr<Self, i64> {
        Expr::new(Vec::new(), |row, _| {
            i64::try_from(row.get::<Self>().rows.len()).map_err(|_| ExecutionError::IntegerOverflow)
        })
        .describe("group-count-all", &[])
    }

    /// Count rows for which the expression is non-NULL.
    pub fn count<V: ScalarValue>(value: impl Projection<T, Row = V>) -> Expr<Self, i64> {
        let fingerprint = value.__migration_fingerprint();
        Expr::new(value.__layouts(), move |row, params| {
            let group = row.get::<Self>();
            let mut count = 0_u64;
            for row in group.rows.iter() {
                if value.__project(row, params)?.__value().is_some() {
                    count += 1;
                }
            }
            i64::try_from(count).map_err(|_| ExecutionError::IntegerOverflow)
        })
        .describe_projection("group-count", fingerprint)
    }

    /// Sum non-NULL values. An empty or all-NULL input produces NULL.
    /// The sum must be representable exactly in the output type.
    pub fn sum<V: Number>(value: impl Projection<T, Row = V>) -> Expr<Self, Option<V::Value>> {
        Self::numeric("group-sum", value, |sum, _| sum.finish())
    }

    /// Average non-NULL values. An empty or all-NULL input produces NULL.
    ///
    /// Integer averages use `Decimal<38, 18>`. The average must be
    /// representable exactly in its output type.
    pub fn avg<V: Number>(
        value: impl Projection<T, Row = V>,
    ) -> Expr<Self, Option<<V::Value as Numeric>::Average>> {
        Self::numeric("group-average", value, Sum::average)
    }

    fn numeric<V: Number, N: Numeric>(
        kind: &'static str,
        value: impl Projection<T, Row = V>,
        finish: fn(Sum, u64) -> Result<Option<N>, ExecutionError>,
    ) -> Expr<Self, Option<N>> {
        let fingerprint = value.__migration_fingerprint();
        Expr::new(value.__layouts(), move |row, params| {
            let group = row.get::<Self>();
            let mut sum = Sum::new();
            let mut count = 0_u64;
            for row in group.rows.iter() {
                if let Some(value) = value.__project(row, params)?.__value() {
                    sum.push(value);
                    count += 1;
                }
            }
            finish(sum, count)
        })
        .describe_projection(kind, fingerprint)
    }

    /// Find the least non-NULL value, returning NULL if none exists.
    pub fn min<V: ScalarValue>(value: impl Projection<T, Row = V>) -> Expr<Self, Option<V::Value>> {
        Self::extreme("group-min", value, Ord::min)
    }

    /// Find the greatest non-NULL value, returning NULL if none exists.
    pub fn max<V: ScalarValue>(value: impl Projection<T, Row = V>) -> Expr<Self, Option<V::Value>> {
        Self::extreme("group-max", value, Ord::max)
    }

    fn extreme<V: ScalarValue>(
        kind: &'static str,
        value: impl Projection<T, Row = V>,
        pick: fn(V::Value, V::Value) -> V::Value,
    ) -> Expr<Self, Option<V::Value>> {
        let fingerprint = value.__migration_fingerprint();
        Expr::new(value.__layouts(), move |row, params| {
            let group = row.get::<Self>();
            let mut result = None;
            for row in group.rows.iter() {
                if let Some(current) = value.__project(row, params)?.__value() {
                    result = Some(match result {
                        None => current,
                        Some(previous) => pick(previous, current),
                    });
                }
            }
            Ok(result)
        })
        .describe_projection(kind, fingerprint)
    }
}

/// A grouped row source. Apply HAVING before projecting the groups.
pub struct Grouped<T, K>(Query<Group<T, K>>);

impl<T: 'static, K: 'static> Grouped<T, K> {
    /// Keep only groups whose predicate is TRUE.
    pub fn having(self, predicate: Expr<Group<T, K>, impl Predicate>) -> Self {
        Self(self.0.filter(predicate))
    }

    /// Choose a key, aggregate, expression, or tuple of values to return.
    pub fn select<P: Projection<Group<T, K>>>(self, projection: P) -> Select<Group<T, K>, P::Row> {
        self.0.select(projection)
    }
}

impl<T: 'static> Query<T> {
    /// Group by a typed value or tuple of values. NULLs in the same key field
    /// are equal. No input produces no groups.
    pub fn group_by<P: Projection<T>>(self, key: P) -> Grouped<T, P::Row>
    where
        P::Row: Clone + Eq + Hash,
    {
        let input = Arc::new(self);
        let validate = input.clone();
        let key = Arc::new(key);
        let validate_key = key.clone();
        let describe = input.clone();
        let describe_key = key.clone();
        Grouped(Query::new(
            input.tables.clone(),
            move |layout| {
                let mut descriptor = Encoding::new(b"vitreon.migration.group-by.v1");
                descriptor.raw(&describe.migration_fingerprint(layout)?);
                descriptor.raw(&describe_key.__migration_fingerprint()?);
                Some(descriptor.digest())
            },
            move |params| {
                validate.validate(params)?;
                validate_key.__validate(params)
            },
            move || {
                let mut input = input.cursor();
                let key = key.clone();
                let mut groups = None;
                Box::new(move |data, params, work| {
                    if groups.is_none() {
                        let mut indices = HashMap::new();
                        let mut collected = Vec::<(_, Vec<EvalRow>)>::new();
                        while let Some(row) = input(data, params, work)? {
                            let key = key.__project(&row, params)?;
                            let index = *indices.entry(key.clone()).or_insert_with(|| {
                                collected.push((key, Vec::new()));
                                collected.len() - 1
                            });
                            collected[index].1.push(row);
                        }
                        groups = Some(collected.into_iter());
                    }

                    Ok(groups
                        .as_mut()
                        .expect("groups built")
                        .next()
                        .map(|(key, rows)| {
                            EvalRow::group(Group::<T, P::Row> {
                                key,
                                rows: Arc::new(rows),
                                input: PhantomData,
                            })
                        }))
                })
            },
        ))
    }

    /// Form one aggregate group over the input, including when there are no rows.
    pub fn aggregate(self) -> Grouped<T, ()> {
        let input = Arc::new(self);
        let validate = input.clone();
        let describe = input.clone();
        Grouped(Query::new(
            input.tables.clone(),
            move |layout| {
                let mut descriptor = Encoding::new(b"vitreon.migration.aggregate.v1");
                descriptor.raw(&describe.migration_fingerprint(layout)?);
                Some(descriptor.digest())
            },
            move |params| validate.validate(params),
            move || {
                let mut input = input.cursor();
                let mut emitted = false;
                Box::new(move |data, params, work| {
                    if emitted {
                        return Ok(None);
                    }
                    let mut rows = Vec::new();
                    while let Some(row) = input(data, params, work)? {
                        rows.push(row);
                    }
                    emitted = true;
                    Ok(Some(EvalRow::group(Group::<T, ()> {
                        key: (),
                        rows: Arc::new(rows),
                        input: PhantomData,
                    })))
                })
            },
        ))
    }
}
