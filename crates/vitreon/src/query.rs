use std::{any::TypeId, cmp::Ordering, collections::HashSet, hash::Hash};

use crate::{
    Column, EncodedParams, EvalRow, ExecutionError, Expr, Operation, Order, Param, Predicate,
    PrepareError, ReadOperation, ScalarValue, Table,
    concurrency::RowId,
    database::Data,
    expression::{SortValue, matches},
    operation::sealed,
};

mod projection_sealed {
    pub trait Sealed<T> {}
}

/// A column, expression, or tuple that determines the type of a result row.
pub trait Projection<T>: projection_sealed::Sealed<T> + Send + Sync + 'static {
    /// The projected row type.
    type Row: Send + Sync + 'static;

    #[doc(hidden)]
    fn __project(&self, row: &EvalRow, params: &EncodedParams)
    -> Result<Self::Row, ExecutionError>;

    #[doc(hidden)]
    fn __layouts(&self) -> Vec<TypeId>;

    #[doc(hidden)]
    fn __validate(&self, params: TypeId) -> Result<(), PrepareError> {
        crate::expression::validate_layouts(&self.__layouts(), params)
    }
}

impl<T, V> projection_sealed::Sealed<T> for Column<T, V> {}
impl<T: Table, V: ScalarValue> Projection<T> for Column<T, V> {
    type Row = V;

    fn __project(&self, row: &EvalRow, _: &EncodedParams) -> Result<V, ExecutionError> {
        Ok(self.get(row.get()).clone())
    }

    fn __layouts(&self) -> Vec<TypeId> {
        Vec::new()
    }
}

impl<T, V> projection_sealed::Sealed<T> for Expr<T, V> {}
impl<T: 'static, V: ScalarValue> Projection<T> for Expr<T, V> {
    type Row = V;

    fn __project(&self, row: &EvalRow, params: &EncodedParams) -> Result<V, ExecutionError> {
        self.evaluate(row, params)
    }

    fn __layouts(&self) -> Vec<TypeId> {
        self.layouts.clone()
    }
}

macro_rules! tuple_projection {
    ($($projection:ident : $index:tt),+) => {
        impl<T, $($projection: projection_sealed::Sealed<T>),+> projection_sealed::Sealed<T> for ($($projection,)+) {}

        impl<T, $($projection: Projection<T>),+> Projection<T> for ($($projection,)+) {
            type Row = ($($projection::Row,)+);

            fn __project(&self, row: &EvalRow, params: &EncodedParams) -> Result<Self::Row, ExecutionError> {
                Ok(($(self.$index.__project(row, params)?,)+))
            }

            fn __layouts(&self) -> Vec<TypeId> {
                let mut layouts = Vec::new();
                $(layouts.extend(self.$index.__layouts());)+
                layouts
            }
        }
    };
}

tuple_projection!(A: 0, B: 1);
tuple_projection!(A: 0, B: 1, C: 2);
tuple_projection!(A: 0, B: 1, C: 2, D: 3);
tuple_projection!(A: 0, B: 1, C: 2, D: 3, E: 4);
tuple_projection!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5);

type Validate = dyn Fn(TypeId) -> Result<(), PrepareError> + Send + Sync;
type Scan =
    dyn Fn(&Data, &EncodedParams, &mut Consumer) -> Result<(), ExecutionError> + Send + Sync;
type Consumer<'a> = dyn FnMut(&EvalRow) -> Result<(), ExecutionError> + 'a;

/// A typed row source before projection. Use it to filter, group, or join tables.
pub struct Query<T> {
    pub(crate) tables: Vec<TypeId>,
    validate: Box<Validate>,
    scan: Box<Scan>,
    filters: Vec<Expr<T, Option<bool>>>,
}

impl<T: 'static> Query<T> {
    pub(crate) fn new(
        tables: Vec<TypeId>,
        validate: impl Fn(TypeId) -> Result<(), PrepareError> + Send + Sync + 'static,
        scan: impl Fn(&Data, &EncodedParams, &mut Consumer) -> Result<(), ExecutionError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            tables,
            validate: Box::new(validate),
            scan: Box::new(scan),
            filters: Vec::new(),
        }
    }

    #[doc(hidden)]
    pub fn __table() -> Self
    where
        T: Table,
    {
        Self::new(
            vec![TypeId::of::<T>()],
            |_| Ok(()),
            |data, _, consume| {
                for row in data.rows::<T>() {
                    consume(row)?;
                }
                Ok(())
            },
        )
    }

    /// Find table rows by equality with a bound value using a column index.
    ///
    /// The temporary database builds the index on the first lookup for a table
    /// version and shares it across readers of that version. Lookup returns all
    /// equal non-NULL rows. A NULL argument matches no rows.
    pub fn lookup<V: ScalarValue>(column: Column<T, V>, value: Param<V>) -> Self
    where
        T: Table,
    {
        Self::new(
            vec![TypeId::of::<T>()],
            move |layout| value.__validate_layout(layout),
            move |data, params, consume| {
                for row in data.lookup(column, value.get(params)) {
                    consume(row)?;
                }
                Ok(())
            },
        )
    }

    /// Keep only rows whose predicate is TRUE.
    pub fn filter(mut self, predicate: Expr<T, impl Predicate>) -> Self {
        self.filters.push(predicate.predicate());
        self
    }

    /// Choose a column, expression, or tuple of values to return.
    pub fn select<P: Projection<T>>(self, projection: P) -> Select<T, P::Row> {
        Select {
            source: self,
            projection: Box::new(projection),
            order: Vec::new(),
            distinct: None,
            offset: 0,
            limit: usize::MAX,
            lock_rows: false,
        }
    }

    pub(crate) fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        (self.validate)(params)?;
        for filter in &self.filters {
            filter.validate(params)?;
        }
        Ok(())
    }

    pub(crate) fn scan(
        &self,
        data: &Data,
        params: &EncodedParams,
        consume: &mut Consumer,
    ) -> Result<(), ExecutionError> {
        self.scan_reporting_filter_errors(data, params, consume, |_| {})
    }

    fn scan_reporting_filter_errors(
        &self,
        data: &Data,
        params: &EncodedParams,
        consume: &mut Consumer,
        mut failed: impl FnMut(&EvalRow),
    ) -> Result<(), ExecutionError> {
        (self.scan)(
            data,
            params,
            &mut |row| match matches(row, params, &self.filters) {
                Ok(true) => consume(row),
                Ok(false) => Ok(()),
                Err(error) => {
                    failed(row);
                    Err(error)
                }
            },
        )
    }
}

type Selected<R> = (R, Option<RowId>);
type Distinct<R> = fn(&mut Vec<Selected<R>>);

/// A typed selection from a table, join, or grouped source.
pub struct Select<T, R> {
    source: Query<T>,
    projection: Box<dyn Projection<T, Row = R>>,
    order: Vec<Order<T>>,
    distinct: Option<Distinct<R>>,
    offset: usize,
    limit: usize,
    lock_rows: bool,
}

impl<T: 'static, R: Send + Sync + 'static> Select<T, R> {
    #[doc(hidden)]
    pub fn __new(projection: impl Projection<T, Row = R>) -> Self
    where
        T: Table,
    {
        Query::__table().select(projection)
    }

    /// Keep only rows whose predicate is TRUE. Multiple filters run in order.
    pub fn filter(mut self, predicate: Expr<T, impl Predicate>) -> Self {
        self.source = self.source.filter(predicate);
        self
    }

    /// Append a sort term. Specify additional terms to order ties.
    pub fn order_by(mut self, order: Order<T>) -> Self {
        self.order.push(order);
        self
    }

    /// Deduplicate projected values, treating NULLs in the same field as equal.
    /// With ordering, the first ordered occurrence represents each value.
    pub fn distinct(mut self) -> Self
    where
        R: Clone + Eq + Hash,
    {
        self.distinct = Some(|rows| {
            let mut seen = HashSet::new();
            rows.retain(|(row, _)| seen.insert(row.clone()));
        });
        self
    }

    /// Skip `offset` rows and return up to `limit` after ordering and deduplication.
    pub fn page(mut self, offset: usize, limit: usize) -> Self {
        self.offset = offset;
        self.limit = limit;
        self
    }
}

impl<T: Table, R: Send + Sync + 'static> Select<T, R> {
    /// Lock the base rows supplying this selection until the transaction ends.
    ///
    /// A competing locking selection or mutation of a locked row waits
    /// asynchronously. Ordinary reads use their serializable snapshots while
    /// locks are held. Only the rows retained after sorting, distinct and
    /// pagination are locked, with the first occurrence representing each
    /// distinct value. An empty result locks no rows. Predicate and absent
    /// key dependencies are still checked for serializability. Recording a
    /// locking selection requires a transaction on a writable handle.
    pub fn for_update(mut self) -> Self {
        self.lock_rows = true;
        self
    }
}

#[allow(private_interfaces)]
impl<T: 'static, R: Send + Sync + 'static> sealed::Read<R> for Select<T, R> {
    fn locks_rows(&self) -> bool {
        self.lock_rows
    }

    fn execute(
        &self,
        data: &Data,
        params: &EncodedParams,
        locked: &mut Option<HashSet<RowId>>,
    ) -> Result<Vec<R>, ExecutionError> {
        let mut selected = Vec::<(Vec<SortValue>, Selected<R>)>::new();
        let mut failed_projection = None;
        let mut failed_filter = None;
        let scanned = self.source.scan_reporting_filter_errors(
            data,
            params,
            &mut |row| {
                failed_projection = self.lock_rows.then(|| row.id().clone());
                let keys = self
                    .order
                    .iter()
                    .map(|term| (term.key)(row, params))
                    .collect::<Result<_, _>>()?;
                let projected = self.projection.__project(row, params)?;
                selected.push((keys, (projected, failed_projection.take())));
                Ok(())
            },
            |row| failed_filter = self.lock_rows.then(|| row.id().clone()),
        );
        if let Err(error) = scanned {
            if self.lock_rows {
                // A failed selection has no final page. Its prospective locks
                // include visited matches and the row that failed evaluation.
                locked.get_or_insert_with(HashSet::new).extend(
                    selected
                        .into_iter()
                        .filter_map(|(_, (_, id))| id)
                        .chain(failed_projection)
                        .chain(failed_filter),
                );
            }
            return Err(error);
        }

        if !self.order.is_empty() {
            selected.sort_by(|(a, _), (b, _)| {
                self.order
                    .iter()
                    .zip(a.iter().zip(b))
                    .map(|(term, (a, b))| (term.compare)(a, b))
                    .find(|ordering| *ordering != Ordering::Equal)
                    .unwrap_or(Ordering::Equal)
            });
        }
        let mut rows = selected.into_iter().map(|(_, row)| row).collect();
        if let Some(distinct) = self.distinct {
            distinct(&mut rows);
        }
        if self.lock_rows {
            locked.get_or_insert_with(HashSet::new);
        }
        Ok(rows
            .into_iter()
            .skip(self.offset)
            .take(self.limit)
            .map(|(row, id)| {
                if let Some(id) = id {
                    locked.as_mut().expect("locking select").insert(id);
                }
                row
            })
            .collect())
    }
}

impl<T: 'static, R: Send + Sync + 'static> ReadOperation for Select<T, R> {
    type Row = R;
}
impl<T: 'static, R: Send + Sync + 'static> Operation for Select<T, R> {}

impl<T: 'static, R: Send + Sync + 'static> sealed::Operation for Select<T, R> {
    fn tables(&self) -> Vec<TypeId> {
        self.source.tables.clone()
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        self.source.validate(params)?;
        self.projection.__validate(params)?;
        for term in &self.order {
            term.validate(params)?;
        }
        Ok(())
    }
}

impl<T: 'static, K: Clone + Send + Sync + 'static> projection_sealed::Sealed<crate::Group<T, K>>
    for crate::GroupKey<T, K>
{
}

impl<T, V> projection_sealed::Sealed<T> for Param<V> {}
impl<T: 'static, V: ScalarValue> Projection<T> for Param<V> {
    type Row = V;

    fn __project(&self, _: &EvalRow, params: &EncodedParams) -> Result<V, ExecutionError> {
        Ok(self.get(params))
    }

    fn __layouts(&self) -> Vec<TypeId> {
        vec![self.params]
    }
}
