use std::{
    any::{Any, TypeId},
    collections::{HashMap, HashSet},
    marker::PhantomData,
};

use crate::{
    Column, ExecutionError, Expr, IntoExpr, Operation, ParamLayout, Params, Predicate,
    PrepareError, ScalarValue, Table, WriteOperation, database::Data, expression::matches,
    operation::sealed,
};

/// An insert or primary-key upsert awaiting its typed input mapping.
pub struct InsertBuilder<T> {
    upsert: bool,
    table: PhantomData<fn() -> T>,
}

impl<T: Table> InsertBuilder<T> {
    #[doc(hidden)]
    pub fn __new() -> Self {
        Self {
            upsert: false,
            table: PhantomData,
        }
    }

    #[doc(hidden)]
    pub fn __upsert() -> Self {
        Self {
            upsert: true,
            table: PhantomData,
        }
    }

    /// Map each destination column to the parameter reference in its named slot.
    pub fn values(self, slots: T::Slots) -> Insert<T>
    where
        T: Params,
        T::Slots: InsertSlots<T>,
    {
        Insert {
            slots: Box::new(slots),
            upsert: self.upsert,
        }
    }

    /// Take all rows from one [`Batch<T>`] parameter in a single operation.
    pub fn batch(self) -> BatchInsert<T> {
        BatchInsert {
            upsert: self.upsert,
            table: PhantomData,
        }
    }
}

#[doc(hidden)]
pub trait InsertSlots<T>: Send + Sync + 'static {
    fn __validate_layout(&self, layout: TypeId) -> Result<(), PrepareError>;
    fn __row(&self, params: &dyn Any) -> T;
}

/// A typed set of rows for one batch insert or upsert.
pub struct Batch<T>(Vec<T>);

impl<T: Table> Batch<T> {
    /// Use these rows as a single mutation's typed input.
    pub fn new(rows: Vec<T>) -> Self {
        Self(rows)
    }

    /// The parameter layout to use with a batch mutation.
    pub fn layout() -> ParamLayout<Self> {
        ParamLayout::new()
    }
}

impl<T: Table> Params for Batch<T> {
    type Slots = ();
    fn __slots() -> Self::Slots {}
}

/// An insert or upsert that reports the number of rows inserted or replaced.
pub struct Insert<T> {
    slots: Box<dyn InsertSlots<T>>,
    upsert: bool,
}

/// A batch insert or upsert that reports the number of rows inserted or replaced.
pub struct BatchInsert<T> {
    upsert: bool,
    table: PhantomData<fn() -> T>,
}

fn validate_upsert<T: Table>(upsert: bool) -> Result<(), PrepareError> {
    if upsert && T::__primary_key_columns().is_empty() {
        return Err(PrepareError::MissingPrimaryKey);
    }
    Ok(())
}

fn insert<T: Table>(
    data: &mut Data,
    rows: impl IntoIterator<Item = T>,
    upsert: bool,
) -> Result<u64, ExecutionError> {
    let mut rows = rows.into_iter().peekable();
    if rows.peek().is_none() {
        return Ok(0);
    }
    let table = data.rows_mut::<T>();
    if !upsert {
        let before = table.len();
        table.extend(rows);
        validate_primary_key(table)?;
        return Ok((table.len() - before) as u64);
    }

    let existing: HashMap<_, _> = table
        .iter()
        .enumerate()
        .filter_map(|(index, row)| row.__primary_key().map(|key| (key, index)))
        .collect();
    let mut seen = HashSet::new();
    for row in rows {
        let key = primary_key(&row)?.ok_or(ExecutionError::NullPrimaryKey)?;
        let index = existing.get(&key);
        if !seen.insert(key) {
            return Err(ExecutionError::DuplicatePrimaryKey);
        }
        if let Some(&index) = index {
            table[index] = row;
        } else {
            table.push(row);
        }
    }
    Ok(seen.len() as u64)
}

fn primary_key<T: Table>(row: &T) -> Result<Option<T::PrimaryKey>, ExecutionError> {
    if row.__primary_key_contains_null() {
        return Err(ExecutionError::NullPrimaryKey);
    }
    Ok(row.__primary_key())
}

fn validate_primary_key<T: Table>(rows: &[T]) -> Result<(), ExecutionError> {
    let mut keys = HashSet::new();
    for row in rows {
        if let Some(key) = primary_key(row)?
            && !keys.insert(key)
        {
            return Err(ExecutionError::DuplicatePrimaryKey);
        }
    }
    Ok(())
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Write<u64> for Insert<T> {
    fn execute(&self, data: &mut Data, params: &dyn Any) -> Result<u64, ExecutionError> {
        insert(data, [self.slots.__row(params)], self.upsert)
    }
}

impl<T: Table> sealed::Operation for Insert<T> {
    fn tables(&self) -> Vec<TypeId> {
        vec![TypeId::of::<T>()]
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        validate_upsert::<T>(self.upsert)?;
        self.slots.__validate_layout(params)
    }
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Write<u64> for BatchInsert<T> {
    fn execute(&self, data: &mut Data, params: &dyn Any) -> Result<u64, ExecutionError> {
        let batch = params
            .downcast_ref::<Batch<T>>()
            .expect("batch parameter layout validated");
        insert(data, batch.0.iter().map(T::__clone_row), self.upsert)
    }
}

impl<T: Table> sealed::Operation for BatchInsert<T> {
    fn tables(&self) -> Vec<TypeId> {
        vec![TypeId::of::<T>()]
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        validate_upsert::<T>(self.upsert)?;
        if params != TypeId::of::<Batch<T>>() {
            return Err(PrepareError::ParameterLayoutMismatch);
        }
        Ok(())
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
    filters: Vec<Expr<T, Option<bool>>>,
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

    /// Update only rows whose predicate is TRUE. Multiple filters run in order.
    pub fn filter(mut self, predicate: Expr<T, impl Predicate>) -> Self {
        self.filters.push(predicate.predicate());
        self
    }

    /// Assign a value to a column. Each expression reads the row before the update.
    pub fn set<V: ScalarValue>(mut self, column: Column<T, V>, value: impl IntoExpr<T, V>) -> Self {
        let value = value.into_expr();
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
        let mut changes = Vec::new();
        for (index, row) in data.rows::<T>().iter().enumerate() {
            if matches(row, params, &self.filters)? {
                let mut updated = row.__clone_row();
                for assignment in &self.assignments {
                    (assignment.apply)(row, params, &mut updated)?;
                }
                changes.push((index, updated));
            }
        }
        let count = changes.len() as u64;
        if count != 0 {
            let rows = data.rows_mut::<T>();
            for (index, updated) in changes {
                rows[index] = updated;
            }
            validate_primary_key(rows)?;
        }
        Ok(count)
    }
}

impl<T: Table> sealed::Operation for Update<T> {
    fn tables(&self) -> Vec<TypeId> {
        vec![TypeId::of::<T>()]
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

/// A deletion that contributes the number of removed rows as its output.
pub struct Delete<T> {
    filters: Vec<Expr<T, Option<bool>>>,
}

impl<T: Table> Delete<T> {
    #[doc(hidden)]
    pub fn __new() -> Self {
        Self {
            filters: Vec::new(),
        }
    }

    /// Delete only rows whose predicate is TRUE. Multiple filters run in order.
    pub fn filter(mut self, predicate: Expr<T, impl Predicate>) -> Self {
        self.filters.push(predicate.predicate());
        self
    }
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Write<u64> for Delete<T> {
    fn execute(&self, data: &mut Data, params: &dyn Any) -> Result<u64, ExecutionError> {
        let selected = data
            .rows::<T>()
            .iter()
            .map(|row| matches(row, params, &self.filters))
            .collect::<Result<Vec<_>, _>>()?;
        let count = selected.iter().filter(|selected| **selected).count();
        if count != 0 {
            let mut selected = selected.into_iter();
            data.rows_mut::<T>()
                .retain(|_| !selected.next().expect("one result per row"));
        }
        Ok(count as u64)
    }
}

impl<T: Table> sealed::Operation for Delete<T> {
    fn tables(&self) -> Vec<TypeId> {
        vec![TypeId::of::<T>()]
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        self.filters
            .iter()
            .try_for_each(|filter| filter.validate(params))
    }
}

macro_rules! write_operation {
    ($($operation:ident),+) => {
        $(
            impl<T: Table> Operation for $operation<T> {}
            impl<T: Table> WriteOperation for $operation<T> { type Output = u64; }
        )+
    };
}

write_operation!(Insert, BatchInsert, Update, Delete);
