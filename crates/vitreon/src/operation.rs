use std::{
    any::{Any, TypeId},
    cmp::Ordering,
    collections::HashSet,
    marker::PhantomData,
    sync::Arc,
};

use crate::{
    BindError, Column, ExecutionError, Expr, IntoExpr, Order, ParamLayout, Params, PrepareError,
    Scalar, Schema, Table, database::Data, schema::Invariant,
};

/// A logical operation and the layout for its bound inputs.
pub struct PipelineDescriptor<O, P> {
    /// The read or write to execute.
    pub operation: O,
    /// The typed inputs required by the operation.
    pub params: ParamLayout<P>,
}

/// A logical operation for schema `S`, with inputs `P` and operation `O`.
///
/// An operation can be prepared separately on databases with the same schema.
pub struct Pipeline<S, P = (), O = ()> {
    pub(crate) operation: Arc<O>,
    types: Invariant<(S, P)>,
}

impl<S: Schema> Pipeline<S> {
    /// Define a pipeline from a typed operation and parameter layout.
    pub fn new<P: Params, O: Operation>(descriptor: PipelineDescriptor<O, P>) -> Pipeline<S, P, O> {
        Pipeline {
            operation: Arc::new(descriptor.operation),
            types: PhantomData,
        }
    }
}

/// A pipeline validated for a particular database.
pub struct Prepared<S, P, O> {
    database: Arc<()>,
    operation: Arc<O>,
    types: Invariant<(S, P)>,
}

impl<S, P: Params, O: Operation> Prepared<S, P, O> {
    pub(crate) fn new(database: Arc<()>, operation: Arc<O>) -> Self {
        Self {
            database,
            operation,
            types: PhantomData,
        }
    }

    /// Supply the parameter values for one use of the pipeline.
    pub fn bind(&self, params: P) -> Result<Bound<S, P, O>, BindError> {
        Ok(Bound {
            database: self.database.clone(),
            operation: self.operation.clone(),
            params,
            types: PhantomData,
        })
    }
}

/// A prepared operation with the parameter values for one execution.
pub struct Bound<S, P, O> {
    pub(crate) database: Arc<()>,
    pub(crate) operation: Arc<O>,
    pub(crate) params: P,
    types: Invariant<(S, P)>,
}

/// An operation that can be prepared as a pipeline.
pub trait Operation: sealed::Operation {}

/// A pipeline operation that produces rows.
pub trait ReadOperation: Operation + sealed::Read<Self::Row> {
    /// The type of one projected row.
    type Row: Send + Sync + 'static;
}

/// A pipeline operation that writes and produces a committed output.
pub trait WriteOperation: Operation + sealed::Write<Self::Output> {
    /// The type of the output available after commit.
    type Output: Send + Sync + 'static;
}

#[allow(private_interfaces)]
mod sealed {
    use super::*;

    pub trait Projection {}

    pub trait Operation: Send + Sync + 'static {
        fn table_id() -> TypeId;
        fn validate(&self, params: TypeId) -> Result<(), PrepareError>;
    }

    pub trait Read<R>: Operation {
        fn execute(&self, data: &Data, params: &dyn Any) -> Result<Vec<R>, ExecutionError>;
    }

    pub trait Write<R>: Operation {
        fn execute(&self, data: &mut Data, params: &dyn Any) -> Result<R, ExecutionError>;
    }
}

/// A column or tuple of columns that specifies the type of a selected row.
pub trait Projection<T: Table>: sealed::Projection + Send + Sync + 'static {
    /// The type of the projected row.
    type Row: Send + Sync + 'static;

    #[doc(hidden)]
    fn __project(&self, row: &T) -> Self::Row;
}

impl<T, V> sealed::Projection for Column<T, V> {}

impl<T: Table, V: Scalar> Projection<T> for Column<T, V> {
    type Row = V;

    fn __project(&self, row: &T) -> Self::Row {
        (self.get)(row).clone()
    }
}

macro_rules! tuple_projection {
    ($($scalar:ident : $index:tt),+) => {
        impl<T, $($scalar),+> sealed::Projection for ($(Column<T, $scalar>,)+) {}

        impl<T: Table, $($scalar: Scalar),+> Projection<T> for ($(Column<T, $scalar>,)+) {
            type Row = ($($scalar,)+);

            fn __project(&self, row: &T) -> Self::Row {
                ($(self.$index.__project(row),)+)
            }
        }
    };
}

tuple_projection!(A: 0, B: 1);
tuple_projection!(A: 0, B: 1, C: 2);
tuple_projection!(A: 0, B: 1, C: 2, D: 3);

type Project<T, R> = dyn Fn(&T) -> R + Send + Sync;

/// A typed selection from one table.
pub struct Select<T, R> {
    project: Box<Project<T, R>>,
    filters: Vec<Expr<T, bool>>,
    order_by: Vec<Order<T>>,
}

impl<T: Table, R: Send + Sync + 'static> Select<T, R> {
    #[doc(hidden)]
    pub fn __new(projection: impl Projection<T, Row = R>) -> Self {
        Self {
            project: Box::new(move |row| projection.__project(row)),
            filters: Vec::new(),
            order_by: Vec::new(),
        }
    }

    /// Keep rows that satisfy the predicate. Additional filters must also pass.
    pub fn filter(mut self, predicate: Expr<T, bool>) -> Self {
        self.filters.push(predicate);
        self
    }

    /// Append an ordering term. Earlier terms are evaluated first.
    pub fn order_by(mut self, order: Order<T>) -> Self {
        self.order_by.push(order);
        self
    }
}

#[allow(private_interfaces)]
impl<T: Table, R: Send + Sync + 'static> sealed::Read<R> for Select<T, R> {
    fn execute(&self, data: &Data, params: &dyn Any) -> Result<Vec<R>, ExecutionError> {
        let mut selected = Vec::new();
        for row in data.rows::<T>() {
            if matches(row, params, &self.filters)? {
                selected.push(row);
            }
        }

        if !self.order_by.is_empty() {
            selected.sort_by(|a, b| {
                self.order_by
                    .iter()
                    .map(|term| (term.0)(a, b))
                    .find(|ordering| *ordering != Ordering::Equal)
                    .unwrap_or(Ordering::Equal)
            });
        }
        Ok(selected
            .into_iter()
            .map(|row| (self.project)(row))
            .collect())
    }
}

impl<T: Table, R: Send + Sync + 'static> ReadOperation for Select<T, R> {
    type Row = R;
}

impl<T: Table, R: Send + Sync + 'static> Operation for Select<T, R> {}

impl<T: Table, R: Send + Sync + 'static> sealed::Operation for Select<T, R> {
    fn table_id() -> TypeId {
        TypeId::of::<T>()
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        self.filters
            .iter()
            .try_for_each(|filter| filter.validate(params))
    }
}

/// An insert awaiting a mapping from input slots to table columns.
pub struct InsertBuilder<T>(PhantomData<fn() -> T>);

impl<T: Table> InsertBuilder<T> {
    #[doc(hidden)]
    pub fn __new() -> Self {
        Self(PhantomData)
    }

    /// Map each destination column to the parameter reference in its named slot.
    pub fn values(self, slots: T::Slots) -> Insert<T>
    where
        T: Params,
        T::Slots: InsertSlots<T>,
    {
        Insert {
            slots: Box::new(slots),
        }
    }
}

#[doc(hidden)]
pub trait InsertSlots<T>: Send + Sync + 'static {
    fn __validate_layout(&self, layout: TypeId) -> Result<(), PrepareError>;
    fn __row(&self, params: &dyn Any) -> T;
}

/// An insert that contributes the number of rows inserted as its output.
pub struct Insert<T> {
    slots: Box<dyn InsertSlots<T>>,
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Write<u64> for Insert<T> {
    fn execute(&self, data: &mut Data, params: &dyn Any) -> Result<u64, ExecutionError> {
        let row = self.slots.__row(params);
        if let Some(key) = row.__primary_key()
            && data
                .rows::<T>()
                .iter()
                .any(|other| other.__primary_key().as_ref() == Some(&key))
        {
            return Err(ExecutionError::DuplicatePrimaryKey);
        }

        data.rows_mut().push(row);
        Ok(1)
    }
}

impl<T: Table> WriteOperation for Insert<T> {
    type Output = u64;
}

impl<T: Table> Operation for Insert<T> {}

impl<T: Table> sealed::Operation for Insert<T> {
    fn table_id() -> TypeId {
        TypeId::of::<T>()
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        self.slots.__validate_layout(params)
    }
}

type Validate = dyn Fn(TypeId) -> Result<(), PrepareError> + Send + Sync;
type Apply<T> = dyn Fn(&T, &dyn Any, &mut T) -> Result<(), ExecutionError> + Send + Sync;

struct Assignment<T> {
    validate: Box<Validate>,
    apply: Box<Apply<T>>,
}

/// An update that contributes the number of matched rows as its output.
pub struct Update<T> {
    filters: Vec<Expr<T, bool>>,
    assignments: Vec<Assignment<T>>,
}

impl<T: Table> Update<T> {
    #[doc(hidden)]
    pub fn __new() -> Self {
        Self {
            filters: Vec::new(),
            assignments: Vec::new(),
        }
    }

    /// Update only rows that satisfy the predicate. Additional filters must also pass.
    pub fn filter(mut self, predicate: Expr<T, bool>) -> Self {
        self.filters.push(predicate);
        self
    }

    /// Assign a value to a column. The expression reads the row before the update.
    pub fn set<V: Scalar>(mut self, column: Column<T, V>, value: impl IntoExpr<T, V>) -> Self {
        let value = Arc::new(value.into_expr());
        let for_validation = value.clone();
        self.assignments.push(Assignment {
            validate: Box::new(move |params| for_validation.validate(params)),
            apply: Box::new(move |row, params, updated| {
                (column.set)(updated, value.evaluate(row, params)?);
                Ok(())
            }),
        });
        self
    }
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Write<u64> for Update<T> {
    fn execute(&self, data: &mut Data, params: &dyn Any) -> Result<u64, ExecutionError> {
        let rows = data.rows::<T>();
        let mut changes = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            if matches(row, params, &self.filters)? {
                let mut updated = row.__clone_row();
                for assignment in &self.assignments {
                    (assignment.apply)(row, params, &mut updated)?;
                }
                changes.push((index, updated));
            }
        }
        validate_keys(rows, &changes)?;

        let count = changes.len() as u64;
        if count != 0 {
            let rows = data.rows_mut::<T>();
            for (index, updated) in changes {
                rows[index] = updated;
            }
        }
        Ok(count)
    }
}

impl<T: Table> WriteOperation for Update<T> {
    type Output = u64;
}

impl<T: Table> Operation for Update<T> {}

impl<T: Table> sealed::Operation for Update<T> {
    fn table_id() -> TypeId {
        TypeId::of::<T>()
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        if self.assignments.is_empty() {
            return Err(PrepareError::MissingAssignments);
        }
        for filter in &self.filters {
            filter.validate(params)?;
        }
        self.assignments
            .iter()
            .try_for_each(|assignment| (assignment.validate)(params))
    }
}

fn matches<T: Table>(
    row: &T,
    params: &dyn Any,
    filters: &[Expr<T, bool>],
) -> Result<bool, ExecutionError> {
    for filter in filters {
        if !filter.evaluate(row, params)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn validate_keys<T: Table>(rows: &[T], changes: &[(usize, T)]) -> Result<(), ExecutionError> {
    let mut keys = HashSet::new();
    let mut updates = changes.iter().peekable();
    for (index, before) in rows.iter().enumerate() {
        let after = updates
            .next_if(|(updated_index, _)| *updated_index == index)
            .map_or(before, |(_, row)| row);
        if let Some(key) = after.__primary_key()
            && !keys.insert(key)
        {
            return Err(ExecutionError::DuplicatePrimaryKey);
        }
    }
    Ok(())
}
