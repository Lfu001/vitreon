//! The field order and scalar types used by accessors and encoders.
//!
//! A handwritten table cannot list the same field twice, even if it has no
//! declared key or CHECK constraint and is never used.
//!
//! ```compile_fail,E0271
//! use vitreon::{Field, FieldToken, Here, NoFields, Params, Record, Table, field_name};
//! use vitreon::field_names::FieldMember;
//! struct Score;
//! impl FieldToken for Score { type Value = i64; type Name = field_name!(score); }
//! struct Invalid { score: i64 }
//! impl FieldMember<field_name!(score)> for Invalid { type Index = Here; }
//! impl Table for Invalid {
//!     type Columns = ();
//!     type __Fields = Field<Score, Field<Score, NoFields>>;
//!     type __IdentityValues<P: Params> = ();
//!     type __ForeignTargets = ();
//!     type __Checks = ();
//!     type __UniqueKeys = ();
//!     fn __clone_row(&self) -> Self { Self { score: self.score } }
//!     fn __row(&self) -> <Self::__Fields as Record>::Refs<'_> { (&self.score, (&self.score, ())) }
//! }
//! ```
//!
//! The scalar type and token type are independent of a field's canonical
//! name. Two different tokens cannot declare the same name at different
//! positions, including ordinary and raw spellings of the same identifier.
//!
//! ```compile_fail,E0271
//! use vitreon::{Field, FieldToken, Here, NoFields, Params, Record, Table, field_name};
//! use vitreon::field_names::FieldMember;
//! struct Score;
//! impl FieldToken for Score { type Value = i64; type Name = field_name!(score); }
//! struct Other;
//! impl FieldToken for Other { type Value = i32; type Name = field_name!(r#score); }
//! struct Invalid { score: i64, other: i32 }
//! impl FieldMember<field_name!(score)> for Invalid { type Index = Here; }
//! impl Table for Invalid {
//!     type Columns = ();
//!     type __Fields = Field<Score, Field<Other, NoFields>>;
//!     type __IdentityValues<P: Params> = ();
//!     type __ForeignTargets = ();
//!     type __Checks = ();
//!     type __UniqueKeys = ();
//!     fn __clone_row(&self) -> Self { Self { score: self.score, other: self.other } }
//!     fn __row(&self) -> <Self::__Fields as Record>::Refs<'_> { (&self.score, (&self.other, ())) }
//! }
//! ```
//!
//! The hidden field-name types cannot bypass the raw identifier normalization
//! performed by `field_name!`.
//!
//! ```compile_fail,E0119
//! use vitreon::{Here, field_names::{FieldMember, NameHead, NameEnd5}};
//! struct Invalid;
//! type Raw = NameHead<'r', '#', NameEnd5<'s', 'c', 'o', 'r', 'e'>>;
//! impl FieldMember<Raw> for Invalid { type Index = Here; }
//! ```
//!
//! The same structural check applies to handwritten parameter layouts.
//!
//! ```compile_fail,E0271
//! use vitreon::{Field, FieldToken, Here, NoFields, Params, Record, ScalarInput, ParameterFields, field_name};
//! use vitreon::field_names::FieldMember;
//! struct Score;
//! impl FieldToken for Score { type Value = i64; type Name = field_name!(score); }
//! struct Invalid { score: i64 }
//! impl FieldMember<field_name!(score), ParameterFields> for Invalid { type Index = Here; }
//! impl Params for Invalid {
//!     type Slots = ();
//!     type __SlotsFor<P: Params> = ();
//!     type __Input = ScalarInput<Field<Score, Field<Score, NoFields>>>;
//!     fn __slots() -> Self::Slots {}
//!     fn __input(&self) -> <Self::__Input as vitreon::ParameterInput>::Refs<'_> {
//!         (&self.score, (&self.score, ()))
//!     }
//! }
//! ```

use std::marker::PhantomData;

use crate::{
    EncodedParams, EncodedRow, EncodedScalar, Param, Params, Scalar, ScalarValue, StoredColumn,
    Table,
    membership::{Here, Next},
    schema::{HasPrimaryKey, Invariant, NoPrimaryKey, SingleKeyAt},
};

pub mod name;
use name::{FieldMember, FieldName};

mod sealed {
    pub trait Record {}
    pub trait Input {}
    pub trait ColumnRole {}
    pub trait Position<I> {}
    pub trait ValidRecord<Owner, Kind, I> {}
    pub trait ValidInput<Owner> {}
}

/// A field's name and scalar type. Derives generate one token per field.
#[doc(hidden)]
pub trait FieldToken: 'static {
    type Value: ScalarValue;
    type Name: FieldName;
}

pub(crate) fn field_name<F: FieldToken>() -> &'static str {
    F::Name::as_str()
}

/// A record with no fields remaining.
#[doc(hidden)]
pub struct NoFields;

/// One field followed by the rest of a record.
#[doc(hidden)]
pub struct Field<F, Tail, Role = DataColumn>(Invariant<(F, Tail, Role)>);

/// An ordinary column.
#[doc(hidden)]
pub struct DataColumn;

/// A non-nullable primary key component.
#[doc(hidden)]
pub struct PrimaryColumn;

pub trait ColumnRole<V: ScalarValue>: sealed::ColumnRole + 'static {
    const PRIMARY: bool;
    type TogetherWith<Tail: KeyShape>: KeyShape;
    type PositionsWith<Tail: ShiftFirst>: ShiftFirst;
}

impl sealed::ColumnRole for DataColumn {}
impl<V: ScalarValue> ColumnRole<V> for DataColumn {
    const PRIMARY: bool = false;
    type TogetherWith<Tail: KeyShape> = Tail::Shifted;
    type PositionsWith<Tail: ShiftFirst> = Tail::Shifted;
}

impl sealed::ColumnRole for PrimaryColumn {}
impl<V: Scalar> ColumnRole<V> for PrimaryColumn {
    const PRIMARY: bool = true;
    type TogetherWith<Tail: KeyShape> = Tail::WithLeadingKey;
    type PositionsWith<Tail: ShiftFirst> = (Here, Tail);
}

#[doc(hidden)]
pub trait ShiftFirst {
    type Shifted: ShiftFirst;
}

impl ShiftFirst for () {
    type Shifted = ();
}

impl<I, Tail> ShiftFirst for (I, Tail) {
    type Shifted = (Next<I>, Tail);
}

pub trait KeyShape {
    type Presence;
    type Shifted: KeyShape;
    type WithLeadingKey: KeyShape;
}

impl KeyShape for NoPrimaryKey {
    type Presence = Self;
    type Shifted = Self;
    type WithLeadingKey = SingleKeyAt<Here>;
}

impl<I> KeyShape for SingleKeyAt<I> {
    type Presence = HasPrimaryKey;
    type Shifted = SingleKeyAt<Next<I>>;
    type WithLeadingKey = CompositePrimaryKey;
}

pub struct CompositePrimaryKey;

impl KeyShape for CompositePrimaryKey {
    type Presence = HasPrimaryKey;
    type Shifted = Self;
    type WithLeadingKey = Self;
}

pub struct KeyColumn {
    name: fn() -> &'static str,
    skip: usize,
    tail: Option<&'static Self>,
}

/// The ordered fields of a table or parameter record.
#[doc(hidden)]
pub trait Record: sealed::Record + 'static {
    const LEN: usize;
    const KEY_LEN: usize;
    const KEY_COLUMNS: Option<&'static KeyColumn>;
    type Key: KeyShape;
    type PrimaryPositions: ShiftFirst;
    type Refs<'a>;
    type Slots<P: Params>;

    fn encode_values(values: Self::Refs<'_>, encoded: &mut EncodedRow);
    fn slot_indices<P: Params>(slots: Self::Slots<P>, indices: &mut Vec<usize>);
    fn describe_columns(columns: &mut Vec<StoredColumn>);
}

impl sealed::Record for NoFields {}
impl Record for NoFields {
    const LEN: usize = 0;
    const KEY_LEN: usize = 0;
    const KEY_COLUMNS: Option<&'static KeyColumn> = None;
    type Key = NoPrimaryKey;
    type PrimaryPositions = ();
    type Refs<'a> = ();
    type Slots<P: Params> = ();

    fn encode_values(_: (), _: &mut EncodedRow) {}
    fn slot_indices<P: Params>(_: (), _: &mut Vec<usize>) {}
    fn describe_columns(_: &mut Vec<StoredColumn>) {}
}

impl<F: FieldToken, Tail: Record, Role: ColumnRole<F::Value>> sealed::Record
    for Field<F, Tail, Role>
{
}
impl<F: FieldToken, Tail: Record, Role: ColumnRole<F::Value>> Record for Field<F, Tail, Role> {
    const LEN: usize = 1 + Tail::LEN;
    const KEY_LEN: usize = Role::PRIMARY as usize + Tail::KEY_LEN;
    const KEY_COLUMNS: Option<&'static KeyColumn> = if Role::PRIMARY {
        Some(&KeyColumn {
            name: F::Name::as_str,
            skip: 0,
            tail: Tail::KEY_COLUMNS,
        })
    } else if let Some(first) = Tail::KEY_COLUMNS {
        Some(&KeyColumn {
            name: first.name,
            skip: first.skip + 1,
            tail: first.tail,
        })
    } else {
        None
    };
    type Key = Role::TogetherWith<Tail::Key>;
    type PrimaryPositions = Role::PositionsWith<Tail::PrimaryPositions>;
    type Refs<'a> = (&'a F::Value, Tail::Refs<'a>);
    type Slots<P: Params> = (Param<F::Value, P>, Tail::Slots<P>);

    fn encode_values((value, tail): Self::Refs<'_>, encoded: &mut EncodedRow) {
        encoded.push(EncodedScalar::new(value.clone()));
        Tail::encode_values(tail, encoded);
    }

    fn slot_indices<P: Params>((slot, tail): Self::Slots<P>, indices: &mut Vec<usize>) {
        indices.push(slot.index);
        Tail::slot_indices(tail, indices);
    }

    fn describe_columns(columns: &mut Vec<StoredColumn>) {
        columns.push(StoredColumn::__new::<F::Value>(F::Name::as_str()));
        Tail::describe_columns(columns);
    }
}

/// The two record namespaces of a type deriving both Table and Params.
#[doc(hidden)]
pub struct TableFields;

#[doc(hidden)]
pub struct ParameterFields;

/// Validate the name at every position, independent of field token identity.
#[doc(hidden)]
pub trait ValidRecord<Owner, Kind, I>: sealed::ValidRecord<Owner, Kind, I> {}

impl<Owner, Kind, I> sealed::ValidRecord<Owner, Kind, I> for NoFields {}

// Check four fields at a time to avoid adding a recursive bound per field to
// the existing record and position checks on wide tables and parameter sets.
macro_rules! field_list {
    ($tail:ty;) => { $tail };
    ($tail:ty; $head:ident:$role:ident $(, $rest:ident:$rest_role:ident)*) => {
        Field<$head, field_list!($tail; $($rest:$rest_role),*), $role>
    };
}
macro_rules! next_position {
    ($index:ty;) => { $index };
    ($index:ty; $head:ident $(, $rest:ident)*) => {
        Next<next_position!($index; $($rest),*)>
    };
}
macro_rules! valid_record {
    ($tail:ty; $($extra:ident),*; $($field:ident:$role:ident => $position:ty),+) => {
        impl<Owner, Kind, I, $($extra,)* $($field: FieldToken, $role),+>
            sealed::ValidRecord<Owner, Kind, I> for field_list!($tail; $($field:$role),+)
        where
            $(Owner: FieldMember<$field::Name, Kind, Index = $position>,)*
            $tail: sealed::ValidRecord<Owner, Kind, next_position!(I; $($field),+)>,
        {}
    };
}
valid_record!(NoFields; ; A:RA => I);
valid_record!(NoFields; ; A:RA => I, B:RB => Next<I>);
valid_record!(NoFields; ; A:RA => I, B:RB => Next<I>, C:RC => Next<Next<I>>);
valid_record!(Tail; Tail;
    A:RA => I, B:RB => Next<I>, C:RC => Next<Next<I>>, D:RD => Next<Next<Next<I>>>);

impl<R: sealed::ValidRecord<Owner, Kind, I>, Owner, Kind, I> ValidRecord<Owner, Kind, I> for R {}

// The type-only position check used inside nested foreign-key tuples.
// A table's record is already validated. Skip four fields per recursion step
// so proving the field and its scalar type does not lower the supported width.
pub(crate) trait FieldAt<I, V> {}

impl<F: FieldToken<Value = V>, Tail, Role, V: ScalarValue> FieldAt<Here, V>
    for Field<F, Tail, Role>
{
}

macro_rules! field_at {
    ($index:ty; $($extra:ident),*; $($field:ident:$role:ident),+) => {
        impl<V, Tail: FieldAt<$index, V>, $($extra,)* $($field, $role),+>
            FieldAt<next_position!($index; $($field),+), V>
            for field_list!(Tail; $($field:$role),+)
        {}
    };
}
field_at!(Here; ; A:RA);
field_at!(Here; ; A:RA, B:RB);
field_at!(Here; ; A:RA, B:RB, C:RC);
field_at!(I; I; A:RA, B:RB, C:RC, D:RD);

/// A checked position into a record, represented by a chain of type markers.
#[doc(hidden)]
pub trait Position<I>: Record + sealed::Position<I> {
    type Field: FieldToken;
    type After: Record;
    const INDEX: usize;
}

impl<F: FieldToken, Tail: Record, Role: ColumnRole<F::Value>> sealed::Position<Here>
    for Field<F, Tail, Role>
{
}
impl<F: FieldToken, Tail: Record, Role: ColumnRole<F::Value>> Position<Here>
    for Field<F, Tail, Role>
{
    type Field = F;
    type After = Tail;
    const INDEX: usize = 0;
}

impl<F: FieldToken, Tail: Position<I>, Role: ColumnRole<F::Value>, I> sealed::Position<Next<I>>
    for Field<F, Tail, Role>
{
}
impl<F: FieldToken, Tail: Position<I>, Role: ColumnRole<F::Value>, I> Position<Next<I>>
    for Field<F, Tail, Role>
{
    type Field = Tail::Field;
    type After = Tail::After;
    const INDEX: usize = 1 + Tail::INDEX;
}

/// The fields remaining after removing one checked position.
#[doc(hidden)]
pub trait Without<I>: Position<I> {
    type Rest: Record;
}

impl<F: FieldToken, Tail: Record, Role: ColumnRole<F::Value>> Without<Here>
    for Field<F, Tail, Role>
{
    type Rest = Tail;
}

impl<F: FieldToken, Tail: Without<I>, Role: ColumnRole<F::Value>, I> Without<Next<I>>
    for Field<F, Tail, Role>
{
    type Rest = Field<F, Tail::Rest, Role>;
}

pub(crate) fn primary_key_columns<T: Table>() -> impl Iterator<Item = (usize, fn() -> &'static str)>
{
    let first = T::__Fields::KEY_COLUMNS.map(|column| (column.skip, column));
    std::iter::successors(first, |(index, column)| {
        column.tail.map(|next| (index + 1 + next.skip, next))
    })
    .map(|(index, column)| (index, column.name))
}

pub struct ScalarField<V>(pub(crate) PhantomData<V>);

impl<V: ScalarValue> FieldToken for ScalarField<V> {
    type Value = V;
    type Name = name::NameHead<'v', 'a', name::NameEnd3<'l', 'u', 'e'>>;
}

/// The typed input record accepted by a parameter layout.
#[doc(hidden)]
pub trait ParameterInput: sealed::Input + 'static {
    type Fields: Record;
    type Refs<'a>;

    fn encode(input: Self::Refs<'_>) -> EncodedParams;
    fn columns() -> Option<Vec<StoredColumn>>;
    fn batch_len(_: &Self::Refs<'_>) -> Option<usize> {
        None
    }
}

/// A parameter input with unique canonical names.
#[doc(hidden)]
pub trait ValidInput<Owner>: sealed::ValidInput<Owner> {}

impl<R: ValidRecord<Owner, ParameterFields, Here>, Owner> sealed::ValidInput<Owner>
    for ScalarInput<R>
{
}
impl<T: Table, Owner> sealed::ValidInput<Owner> for BatchInput<T> {}

impl<Input: sealed::ValidInput<Owner>, Owner> ValidInput<Owner> for Input {}

impl<V: ScalarValue> FieldMember<<ScalarField<V> as FieldToken>::Name, ParameterFields> for V {
    type Index = Here;
}

/// The input record for a parameter layout with scalar fields.
#[doc(hidden)]
pub struct ScalarInput<R>(Invariant<R>);

impl<R: Record> sealed::Input for ScalarInput<R> {}
impl<R: Record> ParameterInput for ScalarInput<R> {
    type Fields = R;
    type Refs<'a> = R::Refs<'a>;

    fn encode(input: Self::Refs<'_>) -> EncodedParams {
        let mut encoded = Vec::new();
        R::encode_values(input, &mut encoded);
        EncodedParams::Scalars(encoded)
    }

    fn columns() -> Option<Vec<StoredColumn>> {
        let mut columns = Vec::new();
        R::describe_columns(&mut columns);
        Some(columns)
    }
}

/// The input record for a batch of rows of a single table.
#[doc(hidden)]
pub struct BatchInput<T>(Invariant<T>);

impl<T: Table> sealed::Input for BatchInput<T> {}
impl<T: Table> ParameterInput for BatchInput<T> {
    type Fields = NoFields;
    type Refs<'a> = &'a [T];

    fn encode(input: Self::Refs<'_>) -> EncodedParams {
        EncodedParams::Batch(input.iter().map(encode_row::<T>).collect())
    }

    fn columns() -> Option<Vec<StoredColumn>> {
        table_columns::<T>()
    }

    fn batch_len(input: &Self::Refs<'_>) -> Option<usize> {
        Some(input.len())
    }
}

pub(crate) fn encode_params<P: Params>(params: &P) -> EncodedParams {
    P::__Input::encode(params.__input())
}

pub(crate) fn param_columns<P: Params>() -> Option<Vec<StoredColumn>> {
    P::__Input::columns()
}

pub(crate) fn table_columns<T: Table>() -> Option<Vec<StoredColumn>> {
    let mut columns = Vec::new();
    if T::__PERSISTENT {
        T::__Fields::describe_columns(&mut columns);
        Some(columns)
    } else {
        None
    }
}

fn encode_row<T: Table>(row: &T) -> EncodedRow {
    let mut encoded = Vec::new();
    T::__Fields::encode_values(row.__row(), &mut encoded);
    encoded
}
