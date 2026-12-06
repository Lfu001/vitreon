use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    marker::PhantomData,
};

use crate::{
    BatchLimitError, BindError, Column, EncodedParams, EncodedRow, EncodedScalar, EvalRow,
    ExecutionError, Expr, IntoExpr, Operation, Param, ParamLayout, Params, Predicate, PrepareError,
    ScalarValue, Table, WriteOperation,
    concurrency::RowId,
    database::Data,
    expression::matches,
    migration::Encoding,
    operation::sealed,
    persistent::Layout,
    schema::{Invariant, logical_name},
    transaction::IdentitySlot,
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
            slots: slots.__positions(),
            upsert: self.upsert,
            table: PhantomData,
        }
    }

    /// Generate the value of a table's single `i64` primary key column.
    ///
    /// Supply each other column with [`IdentityInsert::value`]. The generated
    /// key is the command's output if the transaction commits.
    pub fn generated_identity(self, column: Column<T, i64>) -> IdentityInsert<T> {
        IdentityInsert {
            column,
            upsert: self.upsert,
            inputs: Vec::new(),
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
    fn __positions(&self) -> Vec<(TypeId, usize)>;
}

/// A typed set of rows for one batch insert or upsert.
pub struct Batch<T>(Vec<T>);

impl<T: Table> Batch<T> {
    /// Use these rows as a single mutation's typed input.
    pub fn new(rows: Vec<T>) -> Self {
        Self(rows)
    }

    /// Collect at most `limit` rows for one atomic insert or upsert.
    ///
    /// If there is another row after the limit, return an error without
    /// producing a partial batch. The iterator is advanced at most one item
    /// past the limit. Each row's scalar payload size is independent of the
    /// row count.
    pub fn try_from_iter(
        rows: impl IntoIterator<Item = T>,
        limit: usize,
    ) -> Result<Self, BatchLimitError> {
        let mut collected = Vec::new();
        for row in rows {
            if collected.len() == limit {
                return Err(BatchLimitError { limit });
            }
            collected.push(row);
        }
        Ok(Self(collected))
    }

    /// The parameter layout to use with a batch mutation.
    pub fn layout() -> ParamLayout<Self> {
        ParamLayout::new()
    }
}

impl<T: Table> Params for Batch<T> {
    type Slots = ();
    fn __slots() -> Self::Slots {}

    fn __migration_fields() -> Option<Vec<crate::StoredColumn>> {
        T::__persistent_columns()
    }

    fn __migration_batch_rows(&self) -> Option<usize> {
        Some(self.0.len())
    }

    fn __encode_params(&self) -> Result<EncodedParams, BindError> {
        let rows = self
            .0
            .iter()
            .map(T::__encode_row)
            .collect::<Result<_, _>>()?;
        Ok(EncodedParams::Batch(rows))
    }
}

/// An insert or upsert that reports the number of rows inserted or replaced.
pub struct Insert<T> {
    slots: Vec<(TypeId, usize)>,
    upsert: bool,
    table: Invariant<T>,
}

/// A batch insert or upsert that reports the number of rows inserted or replaced.
pub struct BatchInsert<T> {
    upsert: bool,
    table: PhantomData<fn() -> T>,
}

/// An insert that returns a generated primary key as its committed output.
///
/// The first evaluation of each command reserves a key from the table's
/// sequence. Automatic retries of that command reuse its reservation. Dropping
/// or aborting the transaction may leave a gap, and commit order can differ
/// from reservation order. An explicitly supplied primary key can conflict
/// with the generated value, in which case normal constraint checking applies.
pub struct IdentityInsert<T> {
    column: Column<T, i64>,
    upsert: bool,
    inputs: Vec<(usize, TypeId, usize)>,
}

impl<T: Table> IdentityInsert<T> {
    /// Map a non-identity column to a parameter of the same scalar type.
    pub fn value<V: ScalarValue>(mut self, column: Column<T, V>, value: Param<V>) -> Self {
        let (layout, source) = value.__slot();
        self.inputs.push((column.index, layout, source));
        self
    }
}

impl<T: Table> sealed::Operation for IdentityInsert<T> {
    fn tables(&self) -> Vec<TypeId> {
        vec![TypeId::of::<T>()]
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        if self.upsert {
            return Err(PrepareError::IdentityUpsert);
        }
        if T::__PRIMARY_KEY_POSITIONS != [self.column.index] {
            return Err(PrepareError::InvalidIdentityColumn);
        }
        let mut mapped = HashSet::from([self.column.index]);
        for &(destination, layout, _) in &self.inputs {
            if layout != params {
                return Err(PrepareError::ParameterLayoutMismatch);
            }
            if destination >= T::__COLUMN_COUNT || !mapped.insert(destination) {
                return Err(PrepareError::InvalidIdentityMapping);
            }
        }
        if mapped.len() != T::__COLUMN_COUNT {
            return Err(PrepareError::InvalidIdentityMapping);
        }
        Ok(())
    }
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Write<i64> for IdentityInsert<T> {
    fn execute(
        &self,
        data: &mut Data,
        params: &EncodedParams,
        identity: &mut IdentitySlot<'_>,
        touched: &mut HashSet<RowId>,
    ) -> Result<i64, ExecutionError> {
        let id = identity.reserve(TypeId::of::<T>())?;
        let mut row = vec![EncodedScalar::new(id); T::__COLUMN_COUNT];
        for &(destination, _, source) in &self.inputs {
            row[destination] = params.scalar(source).clone();
        }
        insert::<T>(data, [EvalRow::table(row)], false, touched)?;
        Ok(id)
    }
}

impl<T: Table> Operation for IdentityInsert<T> {}
impl<T: Table> WriteOperation for IdentityInsert<T> {
    type Output = i64;
}

fn validate_upsert<T: Table>(upsert: bool) -> Result<(), PrepareError> {
    if upsert && T::__PRIMARY_KEY_POSITIONS.is_empty() {
        return Err(PrepareError::MissingPrimaryKey);
    }
    Ok(())
}

fn insert<T: Table>(
    data: &mut Data,
    rows: impl IntoIterator<Item = EvalRow>,
    upsert: bool,
    touched: &mut HashSet<RowId>,
) -> Result<u64, ExecutionError> {
    let mut rows = rows.into_iter().peekable();
    if rows.peek().is_none() {
        return Ok(0);
    }
    let table = data.rows_mut::<T>()?;
    if !upsert {
        let before = table.len();
        table.extend(rows);
        validate_primary_key::<T>(table)?;
        return Ok((table.len() - before) as u64);
    }

    let existing: HashMap<_, _> = table
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let key = primary_key::<T>(row)?.expect("upserts have a primary key");
            Ok((key, index))
        })
        .collect::<Result<_, ExecutionError>>()?;
    let mut seen = HashSet::new();
    for row in rows {
        let key = primary_key::<T>(&row)?.expect("upserts have a primary key");
        let index = existing.get(&key);
        if let Some(&index) = index {
            touched.insert(table[index].id().clone());
        }
        if !seen.insert(key) {
            return Err(ExecutionError::DuplicatePrimaryKey);
        }
        if let Some(&index) = index {
            table[index] = table[index].replacement(row.get::<EncodedRow>().clone());
        } else {
            table.push(row);
        }
    }
    Ok(seen.len() as u64)
}

fn primary_key<T: Table>(row: &EvalRow) -> Result<Option<EncodedRow>, ExecutionError> {
    if T::__PRIMARY_KEY_POSITIONS.is_empty() {
        return Ok(None);
    }
    let fields = row.get::<EncodedRow>();
    let mut key = Vec::with_capacity(T::__PRIMARY_KEY_POSITIONS.len());
    for &index in T::__PRIMARY_KEY_POSITIONS {
        let field = &fields[index];
        if field.is_null() {
            return Err(ExecutionError::NullPrimaryKey);
        }
        key.push(field.clone());
    }
    Ok(Some(key))
}

fn validate_primary_key<T: Table>(rows: &[EvalRow]) -> Result<(), ExecutionError> {
    let mut keys = HashSet::new();
    for row in rows {
        if let Some(key) = primary_key::<T>(row)?
            && !keys.insert(key)
        {
            return Err(ExecutionError::DuplicatePrimaryKey);
        }
    }
    Ok(())
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Write<u64> for Insert<T> {
    fn execute(
        &self,
        data: &mut Data,
        params: &EncodedParams,
        _: &mut IdentitySlot<'_>,
        touched: &mut HashSet<RowId>,
    ) -> Result<u64, ExecutionError> {
        let row: EncodedRow = self
            .slots
            .iter()
            .map(|&(_, index)| params.scalar(index).clone())
            .collect();
        insert::<T>(data, [EvalRow::table(row)], self.upsert, touched)
    }
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Operation for Insert<T> {
    fn tables(&self) -> Vec<TypeId> {
        vec![TypeId::of::<T>()]
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        validate_upsert::<T>(self.upsert)?;
        if self.slots.iter().all(|&(layout, _)| layout == params) {
            Ok(())
        } else {
            Err(PrepareError::ParameterLayoutMismatch)
        }
    }

    fn migration_fingerprint(&self, layout: &Layout) -> Option<[u8; 32]> {
        let table = layout.table(TypeId::of::<T>())?;
        let mut slots: Vec<_> = table
            .columns
            .iter()
            .zip(&self.slots)
            .map(|(column, &(_, index))| (column.name, index))
            .collect();
        slots.sort_unstable_by_key(|&(name, _)| name);
        let mut descriptor = Encoding::new(b"vitreon.migration.insert.v1");
        descriptor.string(&table.definition.name);
        descriptor.tag(u8::from(self.upsert));
        for (name, index) in slots {
            descriptor.string(name);
            descriptor.u64(index as u64);
        }
        Some(descriptor.digest())
    }
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Write<u64> for BatchInsert<T> {
    fn execute(
        &self,
        data: &mut Data,
        params: &EncodedParams,
        _: &mut IdentitySlot<'_>,
        touched: &mut HashSet<RowId>,
    ) -> Result<u64, ExecutionError> {
        let EncodedParams::Batch(rows) = params else {
            unreachable!("batch parameter layout validated");
        };
        insert::<T>(
            data,
            rows.iter().cloned().map(EvalRow::table),
            self.upsert,
            touched,
        )
    }
}

#[allow(private_interfaces)]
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

    fn migration_fingerprint(&self, layout: &Layout) -> Option<[u8; 32]> {
        let mut descriptor = Encoding::new(b"vitreon.migration.batch.v1");
        descriptor.string(&layout.table(TypeId::of::<T>())?.definition.name);
        descriptor.tag(u8::from(self.upsert));
        Some(descriptor.digest())
    }
}

fn mutation_matches<T: 'static>(
    row: &EvalRow,
    params: &EncodedParams,
    filters: &[Expr<T, Option<bool>>],
    touched: &mut HashSet<RowId>,
) -> Result<bool, ExecutionError> {
    let matched = matches(row, params, filters);
    if matched != Ok(false) {
        touched.insert(row.id().clone());
    }
    matched
}

type Validate = dyn Fn(TypeId) -> Result<(), PrepareError> + Send + Sync;
type Apply =
    dyn Fn(&EvalRow, &EncodedParams, &mut EncodedRow) -> Result<(), ExecutionError> + Send + Sync;

struct Assignment {
    validate: Box<Validate>,
    apply: Box<Apply>,
    name: &'static str,
    fingerprint: Option<[u8; 32]>,
}

/// An update that contributes the number of matched rows as its output.
pub struct Update<T> {
    filters: Vec<Expr<T, Option<bool>>>,
    assignments: Vec<Assignment>,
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
            name: logical_name(column.name),
            fingerprint: value.migration_fingerprint(),
            validate: Box::new(move |params| for_validation.validate(params)),
            apply: Box::new(move |row, params, updated| {
                column.set(updated, value.evaluate(row, params)?);
                Ok(())
            }),
        });
        self
    }
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Write<u64> for Update<T> {
    fn execute(
        &self,
        data: &mut Data,
        params: &EncodedParams,
        _: &mut IdentitySlot<'_>,
        touched: &mut HashSet<RowId>,
    ) -> Result<u64, ExecutionError> {
        let mut changes = Vec::new();
        for (index, row) in data.rows::<T>()?.iter().enumerate() {
            if mutation_matches(row, params, &self.filters, touched)? {
                let mut updated = row.get::<EncodedRow>().clone();
                for assignment in &self.assignments {
                    (assignment.apply)(row, params, &mut updated)?;
                }
                changes.push((index, row.replacement(updated)));
            }
        }
        let count = changes.len() as u64;
        if count != 0 {
            let rows = data.rows_mut::<T>()?;
            for (index, updated) in changes {
                rows[index] = updated;
            }
            validate_primary_key::<T>(rows)?;
        }
        Ok(count)
    }
}

#[allow(private_interfaces)]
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

    fn migration_fingerprint(&self, layout: &Layout) -> Option<[u8; 32]> {
        let table = layout.table(TypeId::of::<T>())?;
        if !has_unique_target(layout, table, &self.filters) {
            return None;
        }
        let mut descriptor = Encoding::new(b"vitreon.migration.update.v1");
        descriptor.string(&table.definition.name);
        describe_filters(&mut descriptor, &self.filters)?;
        descriptor.u64(self.assignments.len() as u64);
        for assignment in &self.assignments {
            descriptor.string(assignment.name);
            descriptor.raw(&assignment.fingerprint?);
        }
        Some(descriptor.digest())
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
    fn execute(
        &self,
        data: &mut Data,
        params: &EncodedParams,
        _: &mut IdentitySlot<'_>,
        touched: &mut HashSet<RowId>,
    ) -> Result<u64, ExecutionError> {
        let selected = data
            .rows::<T>()?
            .iter()
            .map(|row| mutation_matches(row, params, &self.filters, touched))
            .collect::<Result<Vec<_>, _>>()?;
        let count = selected.iter().filter(|selected| **selected).count();
        if count != 0 {
            let mut selected = selected.into_iter();
            data.rows_mut::<T>()?
                .retain(|_| !selected.next().expect("one result per row"));
        }
        Ok(count as u64)
    }
}

#[allow(private_interfaces)]
impl<T: Table> sealed::Operation for Delete<T> {
    fn tables(&self) -> Vec<TypeId> {
        vec![TypeId::of::<T>()]
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        self.filters
            .iter()
            .try_for_each(|filter| filter.validate(params))
    }

    fn migration_fingerprint(&self, layout: &Layout) -> Option<[u8; 32]> {
        let table = layout.table(TypeId::of::<T>())?;
        if !has_unique_target(layout, table, &self.filters) {
            return None;
        }
        let mut descriptor = Encoding::new(b"vitreon.migration.delete.v1");
        descriptor.string(&table.definition.name);
        describe_filters(&mut descriptor, &self.filters)?;
        Some(descriptor.digest())
    }
}

fn has_unique_target<T: Table>(
    layout: &Layout,
    table: &crate::StoredTable,
    filters: &[Expr<T, Option<bool>>],
) -> bool {
    let columns: HashSet<_> = filters
        .iter()
        .flat_map(Expr::constrained_key_columns)
        .collect();
    let included =
        |key: &[String]| !key.is_empty() && key.iter().all(|name| columns.contains(name.as_str()));
    included(&table.definition.logical().key)
        || layout.definition.constraints.iter().any(|constraint| {
            constraint.table == table.definition.name
                && matches!(constraint.kind, crate::persistent::ConstraintKind::Unique)
                && included(&constraint.columns)
        })
}

fn describe_filters<T: Table>(
    descriptor: &mut Encoding,
    filters: &[Expr<T, Option<bool>>],
) -> Option<()> {
    descriptor.u64(filters.len() as u64);
    for filter in filters {
        descriptor.raw(&filter.migration_fingerprint()?);
    }
    Some(())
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
