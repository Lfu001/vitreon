use std::{any::TypeId, cmp::Ordering, collections::HashSet, hash::Hash, sync::Arc};

use crate::{
    Column, EncodedParams, EncodedScalar, EvalRow, ExecutionError, Expr, Operation, Order, Param,
    Predicate, PrepareError, ReadOperation, ScalarValue, StreamError, Table,
    concurrency::RowId,
    database::Data,
    expression::{SortValue, matches},
    migration::Encoding,
    operation::sealed,
    persistent::Layout,
    stream::{Cursor, ScanWork},
};

mod group;
mod join;

pub use group::{Group, GroupKey, Grouped};
pub use join::{FullJoin, InnerJoin, JoinRow, LeftJoin, RightJoin};
#[doc(hidden)]
pub use join::{Optional, Present};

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
    fn __migration_fingerprint(&self) -> Option<[u8; 32]>;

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

    fn __migration_fingerprint(&self) -> Option<[u8; 32]> {
        Expr::from(*self).migration_fingerprint()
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

    fn __migration_fingerprint(&self) -> Option<[u8; 32]> {
        self.migration_fingerprint()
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

            fn __migration_fingerprint(&self) -> Option<[u8; 32]> {
                let mut descriptor = Encoding::new(b"vitreon.migration.tuple.v1");
                $(descriptor.raw(&self.$index.__migration_fingerprint()?);)+
                Some(descriptor.digest())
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
type Open = dyn Fn() -> Cursor<EvalRow> + Send + Sync;
type Fingerprint = dyn Fn(&Layout) -> Option<[u8; 32]> + Send + Sync;

/// A typed row source before projection. Use it to filter, group, or join tables.
pub struct Query<T> {
    pub(crate) tables: Vec<TypeId>,
    validate: Box<Validate>,
    open: Box<Open>,
    filters: Arc<Vec<Expr<T, Option<bool>>>>,
    fingerprint: Box<Fingerprint>,
}

impl<T: 'static> Query<T> {
    pub(crate) fn new(
        tables: Vec<TypeId>,
        fingerprint: impl Fn(&Layout) -> Option<[u8; 32]> + Send + Sync + 'static,
        validate: impl Fn(TypeId) -> Result<(), PrepareError> + Send + Sync + 'static,
        open: impl Fn() -> Cursor<EvalRow> + Send + Sync + 'static,
    ) -> Self {
        Self {
            tables,
            fingerprint: Box::new(fingerprint),
            validate: Box::new(validate),
            open: Box::new(open),
            filters: Arc::new(Vec::new()),
        }
    }

    #[doc(hidden)]
    pub fn __table() -> Self
    where
        T: Table,
    {
        Self::new(
            vec![TypeId::of::<T>()],
            |layout| {
                let mut descriptor = Encoding::new(b"vitreon.migration.table.v1");
                descriptor.string(&layout.table(TypeId::of::<T>())?.definition.name);
                Some(descriptor.digest())
            },
            |_| Ok(()),
            || {
                let mut next = 0;
                Box::new(move |data, _, work| {
                    if next >= data.row_count::<T>() {
                        return Ok(None);
                    }
                    work.step()?;
                    let row = data.row::<T>(next)?;
                    next += 1;
                    Ok(row)
                })
            },
        )
    }

    /// Find table rows by equality with a bound value using a column index.
    ///
    /// The temporary database builds the index on the first lookup for a table
    /// version and shares it across readers of that version. Lookup returns all
    /// equal non-NULL rows. A NULL argument matches no rows. A batched read
    /// on a temporary table uses a scan so that cold index construction does
    /// not bypass its work budget. Persistent indexed reads verify requested
    /// pages and charge each examined row to the budget.
    pub fn lookup<V: ScalarValue>(column: Column<T, V>, value: Param<V>) -> Self
    where
        T: Table,
    {
        Self::new(
            vec![TypeId::of::<T>()],
            move |layout| {
                let mut descriptor = Encoding::new(b"vitreon.migration.lookup.v1");
                descriptor.string(&layout.table(TypeId::of::<T>())?.definition.name);
                descriptor.raw(&Expr::from(column).migration_fingerprint()?);
                descriptor.raw(&Expr::<T, V>::from(value).migration_fingerprint()?);
                Some(descriptor.digest())
            },
            move |layout| value.__validate_layout(layout),
            move || {
                let mut next = 0;
                let mut index_positions = None;
                let mut encoded = None;
                Box::new(move |data, params, work| {
                    let value =
                        encoded.get_or_insert_with(|| EncodedScalar::new(value.get(params)));
                    if value.is_null() {
                        return Ok(None);
                    }

                    // A temporary cold index can scan its entire table.
                    // Persistent index pages already exist and are read on demand.
                    let scanning = work.is_bounded() && !data.has_stored_index::<T>();
                    if !scanning && index_positions.is_none() {
                        index_positions = Some(data.lookup_positions(column, value)?);
                    }
                    loop {
                        let position = if let Some(positions) = &index_positions {
                            positions.at(next)?
                        } else {
                            (next < data.row_count::<T>()).then_some(next)
                        };
                        let Some(position) = position else {
                            return Ok(None);
                        };
                        work.step()?;
                        let row = data
                            .row::<T>(position)?
                            .expect("index position is in bounds");
                        next += 1;
                        if &row.get::<crate::EncodedRow>()[column.index] == value {
                            return Ok(Some(row));
                        }
                    }
                })
            },
        )
    }

    /// Keep only rows whose predicate is TRUE.
    pub fn filter(mut self, predicate: Expr<T, impl Predicate>) -> Self {
        Arc::make_mut(&mut self.filters).push(predicate.predicate());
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
        for filter in self.filters.iter() {
            filter.validate(params)?;
        }
        Ok(())
    }

    pub(crate) fn migration_fingerprint(&self, layout: &Layout) -> Option<[u8; 32]> {
        let mut descriptor = Encoding::new(b"vitreon.migration.query.v1");
        descriptor.raw(&(self.fingerprint)(layout)?);
        descriptor.u64(self.filters.len() as u64);
        for filter in self.filters.iter() {
            descriptor.raw(&filter.migration_fingerprint()?);
        }
        Some(descriptor.digest())
    }

    pub(crate) fn cursor(&self) -> Cursor<EvalRow> {
        let mut source = (self.open)();
        let filters = self.filters.clone();
        Box::new(move |data, params, work| {
            while let Some(row) = source(data, params, work)? {
                match matches(&row, params, &filters) {
                    Ok(true) => return Ok(Some(row)),
                    Ok(false) => {}
                    Err(error) => {
                        work.failed_filter = Some(row);
                        return Err(error.into());
                    }
                }
            }
            Ok(None)
        })
    }
}

type Selected<R> = (R, Option<RowId>);
type Seen<R> = Box<dyn FnMut(&R) -> bool + Send + Sync>;
type Distinct<R> = fn() -> Seen<R>;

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
        self.distinct = Some(|| {
            let mut seen = HashSet::new();
            Box::new(move |row| seen.insert(row.clone()))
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

impl<T: 'static, R: Send + Sync + 'static> Select<T, R> {
    fn materialize(
        &self,
        data: &Data,
        params: &EncodedParams,
        locked: &mut Option<HashSet<RowId>>,
        work: &mut ScanWork,
    ) -> Result<Vec<R>, StreamError> {
        let mut selected = Vec::<(Vec<SortValue>, Selected<R>)>::new();
        let mut failed_projection = None;
        let mut source = self.source.cursor();
        let scanned = (|| {
            while let Some(row) = source(data, params, work)? {
                failed_projection = self.lock_rows.then(|| row.id().clone());
                let keys = self
                    .order
                    .iter()
                    .map(|term| (term.key)(&row, params))
                    .collect::<Result<_, _>>()?;
                let projected = self.projection.__project(&row, params)?;
                selected.push((keys, (projected, failed_projection.take())));
            }
            Ok(())
        })();
        if let Err(error) = scanned {
            if self.lock_rows {
                // A failed selection has no final page. Its prospective locks
                // include visited matches and the row that failed evaluation.
                locked.get_or_insert_with(HashSet::new).extend(
                    selected
                        .into_iter()
                        .filter_map(|(_, (_, id))| id)
                        .chain(failed_projection)
                        .chain(work.failed_filter.take().map(|row| row.id().clone())),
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
        let mut distinct = self.distinct.map(|distinct| distinct());
        if self.lock_rows {
            locked.get_or_insert_with(HashSet::new);
        }
        Ok(selected
            .into_iter()
            .map(|(_, row)| row)
            .filter(|(row, _)| distinct.as_mut().is_none_or(|unseen| unseen(row)))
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
        work: &mut ScanWork,
    ) -> Result<Vec<R>, StreamError> {
        self.materialize(data, params, locked, work)
    }

    fn cursor(self: Arc<Self>) -> Cursor<R> {
        if !self.order.is_empty() {
            let mut rows = None;
            return Box::new(move |data, params, work| {
                if rows.is_none() {
                    rows = Some(self.materialize(data, params, &mut None, work)?.into_iter());
                }
                Ok(rows.as_mut().expect("materialized rows").next())
            });
        }

        let mut source = self.source.cursor();
        let mut offset = self.offset;
        let mut limit = self.limit;
        let mut distinct = self.distinct.map(|distinct| distinct());
        Box::new(move |data, params, work| {
            while let Some(row) = source(data, params, work)? {
                // Retain eager expression semantics even outside the page.
                let projected = self.projection.__project(&row, params)?;
                if distinct.as_mut().is_some_and(|unseen| !unseen(&projected)) {
                    continue;
                }
                if offset > 0 {
                    offset -= 1;
                } else if limit > 0 {
                    limit -= 1;
                    return Ok(Some(projected));
                }
            }
            Ok(None)
        })
    }
}

impl<T: 'static, R: Send + Sync + 'static> ReadOperation for Select<T, R> {
    type Row = R;
}
impl<T: 'static, R: Send + Sync + 'static> Operation for Select<T, R> {}

#[allow(private_interfaces)]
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

    fn migration_fingerprint(&self, layout: &Layout) -> Option<[u8; 32]> {
        if self.lock_rows {
            return None;
        }
        let mut descriptor = Encoding::new(b"vitreon.migration.select.v1");
        descriptor.raw(&self.source.migration_fingerprint(layout)?);
        descriptor.raw(&self.projection.__migration_fingerprint()?);
        descriptor.u64(self.order.len() as u64);
        for term in &self.order {
            descriptor.raw(&term.fingerprint?);
        }
        descriptor.tag(u8::from(self.distinct.is_some()));
        descriptor.u64(self.offset as u64);
        descriptor.u64(if self.limit == usize::MAX {
            u64::MAX
        } else {
            self.limit as u64
        });
        Some(descriptor.digest())
    }
}

impl<T: 'static, K: Clone + Send + Sync + 'static> projection_sealed::Sealed<Group<T, K>>
    for GroupKey<T, K>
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

    fn __migration_fingerprint(&self) -> Option<[u8; 32]> {
        Expr::<T, V>::from(*self).migration_fingerprint()
    }
}
