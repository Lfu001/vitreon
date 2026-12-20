use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    marker::PhantomData,
};

use crate::{
    BatchLimitError, Column, EncodedParams, EncodedRow, EncodedScalar, EvalRow, ExecutionError,
    Expr, HasPrimaryKey, IntoExpr, Operation, ParamLayout, Params, Predicate, PrepareError,
    ScalarValue, Table, WriteOperation,
    concurrency::RowId,
    database::Data,
    expression::matches,
    input::{AnyLayout, Combined, InputLayout, MergeLayout, Uses},
    membership::TableSource,
    migration::Encoding,
    operation::sealed,
    persistent::Layout,
    record::{
        BatchInput, FieldToken, KeyShape, NoFields, ParameterInput, Position, Record, Without,
        primary_key_columns,
    },
    schema::{Invariant, SingleKeyAt, logical_name},
    transaction::IdentitySlot,
};

mod point;
pub use point::{KeyValues, PointKey, PrimaryColumns, ShiftFirst, UniqueAt};

/// An insert or primary-key upsert awaiting its typed input mapping.
pub struct InsertBuilder<T, Mode = NewRow> {
    upsert: bool,
    types: Invariant<(T, Mode)>,
}

#[doc(hidden)]
pub struct NewRow;

#[doc(hidden)]
pub struct ReplaceRow;

impl<T: Table> InsertBuilder<T> {
    #[doc(hidden)]
    pub fn __new() -> Self {
        Self {
            upsert: false,
            types: PhantomData,
        }
    }

    /// Insert with a generated value for the table's sole `i64` primary key.
    ///
    /// Pass the derived `TableIdentityValues` struct, with the table's name
    /// in place of `Table`, to map every other column to a parameter slot.
    /// For a table with only its primary key, pass `()`.
    /// The generated key is available after commit.
    ///
    /// ```
    /// use vitreon::{Schema, Table, pipeline};
    ///
    /// type Identity = i64;
    ///
    /// #[derive(Table)]
    /// struct Item {
    ///     code: String,
    ///     #[vitreon(primary_key)]
    ///     id: Identity,
    ///     count: i64,
    /// }
    ///
    /// #[derive(Schema)]
    /// struct Shop { items: Item }
    ///
    /// #[derive(vitreon::Params)]
    /// struct NewItem { count: i64, code: String }
    ///
    /// let add = pipeline! {
    ///     schema: Shop,
    ///     params: NewItem as p,
    ///     operation: Item::insert().generated_identity(ItemIdentityValues {
    ///         code: p.code,
    ///         count: p.count,
    ///     }),
    /// };
    /// ```
    ///
    /// ```compile_fail,E0063
    /// use vitreon::{ParamLayout, Table};
    ///
    /// #[derive(Table)]
    /// struct Item {
    ///     #[vitreon(primary_key)]
    ///     id: i64,
    ///     code: String,
    ///     count: i64,
    /// }
    ///
    /// let code = ParamLayout::<String>::new().slots();
    /// let incomplete = Item::insert().generated_identity(ItemIdentityValues { code });
    /// ```
    ///
    /// ```compile_fail,E0271
    /// use vitreon::Table;
    ///
    /// type Key = i32;
    ///
    /// #[derive(Table)]
    /// struct Item {
    ///     #[vitreon(primary_key)]
    ///     id: Key,
    /// }
    ///
    /// let invalid = Item::insert().generated_identity::<(), _>(());
    /// ```
    ///
    /// A mapping cannot assign the same column twice.
    ///
    /// ```compile_fail,E0062
    /// use vitreon::{ParamLayout, Table};
    ///
    /// #[derive(Table)]
    /// struct Item {
    ///     #[vitreon(primary_key)]
    ///     id: i64,
    ///     count: i64,
    /// }
    ///
    /// let count = ParamLayout::<i64>::new().slots();
    /// let invalid = Item::insert().generated_identity(ItemIdentityValues { count, count });
    /// ```
    pub fn generated_identity<P: Params, I>(
        self,
        values: T::__IdentityValues<P>,
    ) -> IdentityInsert<T, P>
    where
        T::__Fields:
            Record<Key = SingleKeyAt<I>> + Without<I> + Position<I, Field: FieldToken<Value = i64>>,
        T::__IdentityValues<P>: IdentityValues<<T::__Fields as Without<I>>::Rest, P>,
    {
        let mut slots = Vec::new();
        <T::__Fields as Without<I>>::Rest::slot_indices(values.__values(), &mut slots);
        IdentityInsert {
            key: <T::__Fields as Position<I>>::INDEX,
            slots,
            types: PhantomData,
        }
    }
}

impl<T: Table> InsertBuilder<T, ReplaceRow>
where
    <T::__Fields as Record>::Key: KeyShape<Presence = HasPrimaryKey>,
{
    #[doc(hidden)]
    pub fn __upsert() -> Self {
        Self {
            upsert: true,
            types: PhantomData,
        }
    }
}

impl<T: Table, Mode> InsertBuilder<T, Mode> {
    /// Map each destination column to the parameter reference in its named slot.
    ///
    /// Every slot in the mapping must come from the same input layout.
    ///
    /// ```compile_fail,E0308
    /// use vitreon::{Params, Table};
    ///
    /// #[derive(Table, Params)]
    /// struct Item { id: i64, count: i64 }
    ///
    /// #[derive(Params)]
    /// struct Source { id: i64 }
    ///
    /// let wrong = Item::insert().values(ItemSlots {
    ///     id: Source::layout().slots().id,
    ///     count: Item::layout().slots().count,
    /// });
    /// ```
    pub fn values<P: Params>(self, slots: T::__SlotsFor<P>) -> Insert<T, P>
    where
        T: Params,
        T::__SlotsFor<P>: InsertSlots<T, P>,
    {
        let mut indices = Vec::new();
        T::__Fields::slot_indices(slots.__values(), &mut indices);
        Insert {
            slots: indices,
            upsert: self.upsert,
            table: PhantomData,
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
pub trait InsertSlots<T: Table, P: Params>: Send + Sync + 'static {
    fn __values(&self) -> <T::__Fields as Record>::Slots<P>;
}

#[doc(hidden)]
pub trait IdentityValues<R: Record, P: Params> {
    fn __values(self) -> R::Slots<P>;
}

impl<P: Params> IdentityValues<NoFields, P> for () {
    fn __values(self) {}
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
    type __Input = BatchInput<T>;
    type __SlotsFor<P: Params> = ();

    fn __slots() -> Self::Slots {}

    fn __input(&self) -> <Self::__Input as ParameterInput>::Refs<'_> {
        &self.0
    }
}

/// An insert or upsert that reports the number of rows inserted or replaced.
pub struct Insert<T, P = T> {
    slots: Vec<usize>,
    upsert: bool,
    table: Invariant<(T, P)>,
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
pub struct IdentityInsert<T, P = ()> {
    key: usize,
    slots: Vec<usize>,
    types: Invariant<(T, P)>,
}

impl<T: Table, P: Params> sealed::Operation for IdentityInsert<T, P> {
    type Tables = TableSource<T>;
    type Layout = Uses<P>;

    fn tables(&self) -> Vec<TypeId> {
        vec![TypeId::of::<T>()]
    }

    fn validate(&self, _: TypeId) -> Result<(), PrepareError> {
        Ok(())
    }
}

#[allow(private_interfaces)]
impl<T: Table, P: Params> sealed::Write<i64> for IdentityInsert<T, P> {
    fn execute(
        &self,
        data: &mut Data,
        params: &EncodedParams,
        identity: &mut IdentitySlot<'_>,
        touched: &mut HashSet<RowId>,
    ) -> Result<i64, ExecutionError> {
        let id = identity.reserve(TypeId::of::<T>())?;
        let mut row = Vec::with_capacity(T::__Fields::LEN);
        let (before, after) = self.slots.split_at(self.key);
        row.extend(before.iter().map(|&source| params.scalar(source).clone()));
        row.push(EncodedScalar::new(id));
        row.extend(after.iter().map(|&source| params.scalar(source).clone()));
        insert::<T>(data, [EvalRow::table(row)], false, touched)?;
        Ok(id)
    }
}

impl<T: Table, P: Params> Operation for IdentityInsert<T, P> {}
impl<T: Table, P: Params> WriteOperation for IdentityInsert<T, P> {
    type Output = i64;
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
    if T::__Fields::KEY_LEN == 0 {
        return Ok(None);
    }
    let fields = row.get::<EncodedRow>();
    let mut key = Vec::with_capacity(T::__Fields::KEY_LEN);
    for (index, _) in primary_key_columns::<T>() {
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
impl<T: Table, P: Params> sealed::Write<u64> for Insert<T, P> {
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
            .map(|&index| params.scalar(index).clone())
            .collect();
        insert::<T>(data, [EvalRow::table(row)], self.upsert, touched)
    }
}

#[allow(private_interfaces)]
impl<T: Table, P: Params> sealed::Operation for Insert<T, P> {
    type Tables = TableSource<T>;
    type Layout = Uses<P>;

    fn tables(&self) -> Vec<TypeId> {
        vec![TypeId::of::<T>()]
    }

    fn validate(&self, _: TypeId) -> Result<(), PrepareError> {
        Ok(())
    }

    fn migration_fingerprint(&self, layout: &Layout) -> Option<[u8; 32]> {
        let table = layout.table(TypeId::of::<T>())?;
        let mut slots: Vec<_> = table
            .columns
            .iter()
            .zip(&self.slots)
            .map(|(column, &index)| (column.name, index))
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
    type Tables = TableSource<T>;
    type Layout = Uses<Batch<T>>;

    fn tables(&self) -> Vec<TypeId> {
        vec![TypeId::of::<T>()]
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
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
pub struct Update<T, L = AnyLayout, State = Assigned> {
    filters: Vec<Expr<T, Option<bool>>>,
    assignments: Vec<Assignment>,
    types: Invariant<(L, State)>,
}

/// An update awaiting its first assignment.
///
/// A draft may be filtered, but it becomes an operation only after a call to
/// [`set`](Update::set).
///
/// ```compile_fail,E0277
/// use vitreon::{Schema, Table, pipeline};
///
/// #[derive(Table)]
/// struct Item { count: i64 }
///
/// #[derive(Schema)]
/// struct Shop { items: Item }
///
/// let draft = Item::update().filter(Item::count.gt(0));
/// let update = pipeline! { schema: Shop, operation: draft };
/// ```
pub type UpdateDraft<T> = Update<T, AnyLayout, Unassigned>;

#[doc(hidden)]
pub struct Unassigned;
#[doc(hidden)]
pub struct Assigned;

impl<T: Table> UpdateDraft<T> {
    #[doc(hidden)]
    pub fn __new() -> Self {
        Self {
            filters: Vec::new(),
            assignments: Vec::new(),
            types: PhantomData,
        }
    }
}

impl<T: Table, L: InputLayout, State> Update<T, L, State> {
    /// Update only rows whose predicate is TRUE. Multiple filters run in order.
    pub fn filter<M: InputLayout>(
        mut self,
        predicate: Expr<T, impl Predicate, M>,
    ) -> Update<T, Combined<L, M>, State>
    where
        L: MergeLayout<M>,
    {
        self.filters.push(predicate.predicate().erase_layout());
        Update {
            filters: self.filters,
            assignments: self.assignments,
            types: PhantomData,
        }
    }

    /// Assign a value to a column. Each expression reads the row before the update.
    pub fn set<V: ScalarValue, E: IntoExpr<T, V>>(
        mut self,
        column: Column<T, V>,
        value: E,
    ) -> Update<T, Combined<L, E::Layout>>
    where
        L: MergeLayout<E::Layout>,
    {
        let value = value.into_expr();
        let for_validation = value.clone();
        self.assignments.push(Assignment {
            name: logical_name(column.name()),
            fingerprint: value.migration_fingerprint(),
            validate: Box::new(move |params| for_validation.validate(params)),
            apply: Box::new(move |row, params, updated| {
                column.set(updated, value.evaluate(row, params)?);
                Ok(())
            }),
        });
        Update {
            filters: self.filters,
            assignments: self.assignments,
            types: PhantomData,
        }
    }
}

impl<T: Table, L: InputLayout> Update<T, L> {
    /// Require equality with every component of a declared unique key.
    /// Add any other filters before choosing the key.
    pub fn filter_key<M: InputLayout>(
        mut self,
        key: PointKey<T, M>,
    ) -> PointMutation<Update<T, Combined<L, M>>>
    where
        L: MergeLayout<M>,
    {
        self.filters.extend(key.filters);
        PointMutation(Update {
            filters: self.filters,
            assignments: self.assignments,
            types: PhantomData,
        })
    }
}

#[allow(private_interfaces)]
impl<T: Table, L: InputLayout> sealed::Write<u64> for Update<T, L> {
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
impl<T: Table, L: InputLayout> sealed::Operation for Update<T, L> {
    type Tables = TableSource<T>;
    type Layout = L;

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
pub struct Delete<T, L = AnyLayout> {
    filters: Vec<Expr<T, Option<bool>>>,
    layout: Invariant<L>,
}

impl<T: Table> Delete<T> {
    #[doc(hidden)]
    pub fn __new() -> Self {
        Self {
            filters: Vec::new(),
            layout: PhantomData,
        }
    }
}

impl<T: Table, L: InputLayout> Delete<T, L> {
    /// Delete only rows whose predicate is TRUE. Multiple filters run in order.
    pub fn filter<M: InputLayout>(
        mut self,
        predicate: Expr<T, impl Predicate, M>,
    ) -> Delete<T, Combined<L, M>>
    where
        L: MergeLayout<M>,
    {
        self.filters.push(predicate.predicate().erase_layout());
        Delete {
            filters: self.filters,
            layout: PhantomData,
        }
    }

    /// Require equality with every component of a declared unique key.
    /// Additional filters can narrow the match further.
    pub fn filter_key<M: InputLayout>(
        mut self,
        key: PointKey<T, M>,
    ) -> PointMutation<Delete<T, Combined<L, M>>>
    where
        L: MergeLayout<M>,
    {
        self.filters.extend(key.filters);
        PointMutation(Delete {
            filters: self.filters,
            layout: PhantomData,
        })
    }
}

#[allow(private_interfaces)]
impl<T: Table, L: InputLayout> sealed::Write<u64> for Delete<T, L> {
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
impl<T: Table, L: InputLayout> sealed::Operation for Delete<T, L> {
    type Tables = TableSource<T>;
    type Layout = L;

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
    included(&table.definition.logical_key())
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

impl<T: Table, P: Params> Operation for Insert<T, P> {}
impl<T: Table, P: Params> WriteOperation for Insert<T, P> {
    type Output = u64;
}

impl<T: Table> Operation for BatchInsert<T> {}
impl<T: Table> WriteOperation for BatchInsert<T> {
    type Output = u64;
}

impl<T: Table, L: InputLayout> Operation for Update<T, L> {}
impl<T: Table, L: InputLayout> WriteOperation for Update<T, L> {
    type Output = u64;
}

impl<T: Table, L: InputLayout> Operation for Delete<T, L> {}
impl<T: Table, L: InputLayout> WriteOperation for Delete<T, L> {
    type Output = u64;
}

/// An update or deletion restricted to a declared primary or UNIQUE key.
///
/// Obtain it by choosing a [`PointKey`] with [`Update::filter_key`] or
/// [`Delete::filter_key`].
pub struct PointMutation<O>(O);

impl<T: Table, L: InputLayout> PointMutation<Update<T, L>> {
    /// Further restrict the rows eligible for the update.
    pub fn filter<M: InputLayout>(
        self,
        predicate: Expr<T, impl Predicate, M>,
    ) -> PointMutation<Update<T, Combined<L, M>>>
    where
        L: MergeLayout<M>,
    {
        PointMutation(self.0.filter(predicate))
    }
}

impl<T: Table, L: InputLayout> PointMutation<Delete<T, L>> {
    /// Further restrict the rows eligible for the deletion.
    pub fn filter<M: InputLayout>(
        self,
        predicate: Expr<T, impl Predicate, M>,
    ) -> PointMutation<Delete<T, Combined<L, M>>>
    where
        L: MergeLayout<M>,
    {
        PointMutation(self.0.filter(predicate))
    }
}

impl<O: WriteOperation<Output = u64>> Operation for PointMutation<O> {}
impl<O: WriteOperation<Output = u64>> WriteOperation for PointMutation<O> {
    type Output = u64;
}

#[allow(private_interfaces)]
impl<O: WriteOperation<Output = u64>> sealed::Operation for PointMutation<O> {
    type Tables = O::Tables;
    type Layout = O::Layout;

    fn tables(&self) -> Vec<TypeId> {
        self.0.tables()
    }

    fn validate(&self, params: TypeId) -> Result<(), PrepareError> {
        self.0.validate(params)
    }

    fn migration_fingerprint(&self, layout: &Layout) -> Option<[u8; 32]> {
        self.0.migration_fingerprint(layout)
    }
}

#[allow(private_interfaces)]
impl<O: WriteOperation<Output = u64>> sealed::Write<u64> for PointMutation<O> {
    fn execute(
        &self,
        data: &mut Data,
        params: &EncodedParams,
        identity: &mut IdentitySlot<'_>,
        touched: &mut HashSet<RowId>,
    ) -> Result<u64, ExecutionError> {
        self.0.execute(data, params, identity, touched)
    }
}
