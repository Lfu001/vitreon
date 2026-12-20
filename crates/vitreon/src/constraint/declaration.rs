use crate::record::field_name;
use crate::{
    Table,
    membership::Next,
    record::{Position, Record},
    schema::Invariant,
};

use super::{
    Constraints, Key, PositionedKey,
    key_set::{AnyUnique, CandidateOf, DistinctPositions, Missing, Paired, RelativeMask},
};

mod sealed {
    pub trait Unique<T> {}
    pub trait Columns<R> {}
    pub trait Targets<T, I> {}
    pub trait Identity<T> {
        type Pairs;
    }
}

/// A generated diagnostic name for a constraint.
#[doc(hidden)]
pub trait ConstraintName: 'static {
    const NAME: &'static str;
}

/// A unique key over ascending positions in a typed row record.
#[doc(hidden)]
pub struct UniqueKey<Columns, Name, Tail>(Invariant<(Columns, Name, Tail)>);

pub struct KeyColumn {
    // Each position is relative to the fields after its predecessor.
    position: usize,
    name: fn() -> &'static str,
    next: Option<&'static Self>,
}

pub trait Columns<R: Record>: sealed::Columns<R> + 'static {
    const COLUMNS: Option<&'static KeyColumn>;
}

impl<R: Record> sealed::Columns<R> for () {}
impl<R: Record> Columns<R> for () {
    const COLUMNS: Option<&'static KeyColumn> = None;
}

impl<R: Position<I>, I: 'static, Tail: Columns<R::After>> sealed::Columns<R> for (I, Tail) {}
impl<R: Position<I>, I: 'static, Tail: Columns<R::After>> Columns<R> for (I, Tail) {
    const COLUMNS: Option<&'static KeyColumn> = Some(&KeyColumn {
        position: R::INDEX,
        name: field_name::<R::Field>,
        next: Tail::COLUMNS,
    });
}

/// A table's unique-key declarations, used for validation and execution.
///
/// Handwritten declarations cannot repeat a key, even with a different
/// diagnostic name.
/// ```compile_fail,E0277
/// use vitreon::{ConstraintName, Field, FieldToken, Here, NoFields, Params, Record, Table, UniqueKey};
/// struct Code;
/// impl FieldToken for Code { type Value = i64; type Name = vitreon::field_name!(code); }
/// struct First;
/// impl ConstraintName for First { const NAME: &'static str = "first"; }
/// struct Second;
/// impl ConstraintName for Second { const NAME: &'static str = "second"; }
/// struct Item { code: i64 }
/// impl vitreon::field_names::FieldMember<vitreon::field_name!(code)> for Item {
///     type Index = Here;
/// }
/// impl Table for Item {
///     type Columns = ();
///     type __Fields = Field<Code, NoFields>;
///     type __IdentityValues<P: Params> = ();
///     type __ForeignTargets = ();
///     type __Checks = ();
///     type __UniqueKeys = UniqueKey<(Here, ()), First, UniqueKey<(Here, ()), Second, ()>>;
///     fn __clone_row(&self) -> Self { Self { code: self.code } }
///     fn __row(&self) -> <Self::__Fields as Record>::Refs<'_> { (&self.code, ()) }
/// }
/// ```
#[doc(hidden)]
pub trait UniqueKeys<T: Table>: sealed::Unique<T> + 'static {
    fn register(constraints: &mut Constraints);
}

impl<T: Table> sealed::Unique<T> for () {}
impl<T: Table> UniqueKeys<T> for () {
    fn register(_: &mut Constraints) {}
}

impl<T, I, ColumnsTail, Name, Tail> sealed::Unique<T> for UniqueKey<(I, ColumnsTail), Name, Tail>
where
    T: Table,
    (I, ColumnsTail): Columns<T::__Fields> + RelativeMask,
    Name: ConstraintName,
    Tail: UniqueKeys<T> + AnyUnique<<(I, ColumnsTail) as RelativeMask>::Mask>,
    <Tail as AnyUnique<<(I, ColumnsTail) as RelativeMask>::Mask>>::Hit: Missing,
{
}

impl<T, I, ColumnsTail, Name, Tail> UniqueKeys<T> for UniqueKey<(I, ColumnsTail), Name, Tail>
where
    T: Table,
    (I, ColumnsTail): Columns<T::__Fields> + RelativeMask,
    Name: ConstraintName,
    Tail: UniqueKeys<T> + AnyUnique<<(I, ColumnsTail) as RelativeMask>::Mask>,
    <Tail as AnyUnique<<(I, ColumnsTail) as RelativeMask>::Mask>>::Hit: Missing,
{
    fn register(constraints: &mut Constraints) {
        let mut columns = Vec::new();
        let mut column = <(I, ColumnsTail) as Columns<T::__Fields>>::COLUMNS;
        let mut start = 0;
        while let Some(current) = column {
            let position = start + current.position;
            columns.push((position, (current.name)()));
            start = position + 1;
            column = current.next;
        }
        constraints.register_unique::<T>(Name::NAME, columns);
        Tail::register(constraints);
    }
}

/// The field accessor type at a generated column position.
#[doc(hidden)]
pub trait ConstraintColumn<const N: usize> {
    type Column;
    type Index;
}

/// A positioned key whose columns are one declared primary or UNIQUE key.
#[doc(hidden)]
pub trait CandidateKey<T: Table>: PositionedKey<T> {}

impl<T: Table, K: PositionedKey<T>> CandidateKey<T> for K where
    K::Positions: CandidateOf<<T::__Fields as Record>::PrimaryPositions, T::__UniqueKeys>
{
}

/// The two typed keys of one foreign-key declaration.
/// Registration is owned by the library's validated list of declarations.
///
/// The declared positions and scalar types are checked even if the columns
/// are never constructed.
///
/// ```compile_fail,E0277
/// use vitreon::{ForeignDefinition, Here, Next, PositionedColumn, Table};
/// #[derive(Table)] struct Parent { #[vitreon(primary_key)] id: i64 }
/// #[derive(Table)] struct Child { parent: i64 }
/// struct Invalid;
/// impl ForeignDefinition<Child> for Invalid {
///     type Target = Parent;
///     type Local = PositionedColumn<Child, i64, Next<Here>>;
///     type Remote = PositionedColumn<Parent, i64, Here>;
///     const NAME: &'static str = "invalid";
///     fn columns() -> (Self::Local, Self::Remote) { unimplemented!() }
/// }
/// ```
///
/// ```compile_fail,E0271
/// use vitreon::{ForeignDefinition, Here, PositionedColumn, Table};
/// #[derive(Table)] struct Parent { #[vitreon(primary_key)] id: i64 }
/// #[derive(Table)] struct Child { parent: i32 }
/// struct Invalid;
/// impl ForeignDefinition<Child> for Invalid {
///     type Target = Parent;
///     type Local = PositionedColumn<Child, i64, Here>;
///     type Remote = PositionedColumn<Parent, i64, Here>;
///     const NAME: &'static str = "invalid";
///     fn columns() -> (Self::Local, Self::Remote) { unimplemented!() }
/// }
/// ```
///
/// ```compile_fail,E0271
/// use vitreon::{ForeignDefinition, Here, PositionedColumn, Table};
/// #[derive(Table)] struct Parent { #[vitreon(primary_key)] id: i32 }
/// #[derive(Table)] struct Child { parent: i64 }
/// struct Invalid;
/// impl ForeignDefinition<Child> for Invalid {
///     type Target = Parent;
///     type Local = PositionedColumn<Child, i64, Here>;
///     type Remote = PositionedColumn<Parent, i64, Here>;
///     const NAME: &'static str = "invalid";
///     fn columns() -> (Self::Local, Self::Remote) { unimplemented!() }
/// }
/// ```
#[doc(hidden)]
pub trait ForeignDefinition<T: Table>: 'static {
    type Target: Table;
    type Local: PositionedKey<T>;
    type Remote: CandidateKey<Self::Target, Values = <Self::Local as Key<T>>::Values>;
    const NAME: &'static str;
    fn columns() -> (Self::Local, Self::Remote);
}

type LocalPositions<T, D> = <<D as ForeignDefinition<T>>::Local as PositionedKey<T>>::Positions;
type RemotePositions<T, D> = <<D as ForeignDefinition<T>>::Remote as PositionedKey<
    <D as ForeignDefinition<T>>::Target,
>>::Positions;
type PairedPositions<T, D> = <LocalPositions<T, D> as Paired<RemotePositions<T, D>>>::Pairs;

/// Canonical identity of a validated foreign-key declaration.
#[doc(hidden)]
pub trait ForeignIdentity<T: Table>: ForeignDefinition<T> + sealed::Identity<T> {
    type Pairs;
}

impl<T: Table, D: ForeignDefinition<T>> sealed::Identity<T> for D
where
    LocalPositions<T, D>: Paired<RemotePositions<T, D>>,
    PairedPositions<T, D>: DistinctPositions,
{
    type Pairs = <PairedPositions<T, D> as DistinctPositions>::Mask;
}

impl<T: Table, D: ForeignDefinition<T> + sealed::Identity<T>> ForeignIdentity<T> for D {
    type Pairs = <D as sealed::Identity<T>>::Pairs;
}

/// One position in an owning table's foreign-key declaration list.
/// The same target and pairing cannot occupy two distinct positions.
#[doc(hidden)]
pub trait ForeignMember<U: Table, Pairs> {
    type Index;
}

/// A foreign-key declaration followed by the remaining declarations.
#[doc(hidden)]
pub struct ForeignKey<D, Tail>(Invariant<(D, Tail)>);

/// The declared foreign keys of an owning table.
///
/// Duplicate declarations cannot occupy the same canonical foreign-key identity
/// at distinct positions, even in an otherwise unused handwritten table.
/// Reordering the pairs or changing the diagnostic name does not change their identity.
/// ```compile_fail,E0271
/// use vitreon::{
///     Field, FieldToken, ForeignDefinition, ForeignKey, ForeignMember, ForeignPresent, Here, Next,
///     NoFields, Params, PositionedColumn, Record, Table,
/// };
/// #[derive(Table)]
/// struct Parent {
///     #[vitreon(primary_key)]
///     x: i64,
///     #[vitreon(primary_key)]
///     y: i64,
/// }
/// struct A;
/// impl FieldToken for A {
///     type Value = i64;
///     type Name = vitreon::field_name!(a);
/// }
/// struct B;
/// impl FieldToken for B {
///     type Value = i64;
///     type Name = vitreon::field_name!(b);
/// }
/// struct Child {
///     a: i64,
///     b: i64,
/// }
/// struct First;
/// struct Second;
/// impl ForeignDefinition<Child> for First {
///     type Target = Parent;
///     type Local = (
///         PositionedColumn<Child, i64, Here>,
///         PositionedColumn<Child, i64, Next<Here>>,
///     );
///     type Remote = (
///         PositionedColumn<Parent, i64, Here>,
///         PositionedColumn<Parent, i64, Next<Here>>,
///     );
///     const NAME: &'static str = "fk";
///     fn columns() -> (Self::Local, Self::Remote) {
///         let p = Parent::__positioned_columns();
///         (
///             (
///                 PositionedColumn::<Child, i64>::__field::<Here>(&A),
///                 PositionedColumn::<Child, i64>::__field::<Next<Here>>(&B),
///             ),
///             (p.x, p.y),
///         )
///     }
/// }
/// impl ForeignDefinition<Child> for Second {
///     type Target = Parent;
///     type Local = (
///         PositionedColumn<Child, i64, Next<Here>>,
///         PositionedColumn<Child, i64, Here>,
///     );
///     type Remote = (
///         PositionedColumn<Parent, i64, Next<Here>>,
///         PositionedColumn<Parent, i64, Here>,
///     );
///     const NAME: &'static str = "other fk";
///     fn columns() -> (Self::Local, Self::Remote) {
///         let p = Parent::__positioned_columns();
///         (
///             (
///                 PositionedColumn::<Child, i64>::__field::<Next<Here>>(&B),
///                 PositionedColumn::<Child, i64>::__field::<Here>(&A),
///             ),
///             (p.y, p.x),
///         )
///     }
/// }
/// impl ForeignMember<Parent, (ForeignPresent<Here>, (ForeignPresent<Next<Here>>, ()))> for Child {
///     type Index = Here;
/// }
/// impl vitreon::field_names::FieldMember<vitreon::field_name!(a)> for Child {
///     type Index = Here;
/// }
/// impl vitreon::field_names::FieldMember<vitreon::field_name!(b)> for Child {
///     type Index = Next<Here>;
/// }
/// impl Table for Child {
///     type Columns = ();
///     type __Fields = Field<A, Field<B, NoFields>>;
///     type __IdentityValues<P: Params> = ();
///     type __UniqueKeys = ();
///     type __ForeignTargets = ForeignKey<First, ForeignKey<Second, ()>>;
///     type __Checks = ();
///     fn __clone_row(&self) -> Self {
///         Self {
///             a: self.a,
///             b: self.b,
///         }
///     }
///     fn __row(&self) -> <Self::__Fields as Record>::Refs<'_> {
///         (&self.a, (&self.b, ()))
///     }
/// }
/// ```
///
/// A foreign-key declaration must reference a complete candidate key.
/// ```compile_fail,E0277
/// use vitreon::{Field, FieldToken, ForeignDefinition, ForeignIdentity, ForeignKey, ForeignMember, Here, Next, NoFields, Params, PositionedColumn, Record, Table};
/// #[derive(Table)]
/// struct Parent { #[vitreon(primary_key)] id: i64, ordinary: i64 }
/// struct ParentColumn;
/// impl FieldToken for ParentColumn { type Value = i64; type Name = vitreon::field_name!(parent); }
/// struct Child { parent: i64 }
/// struct Reference;
/// impl ForeignDefinition<Child> for Reference {
///     type Target = Parent;
///     type Local = PositionedColumn<Child, i64, Here>;
///     type Remote = PositionedColumn<Parent, i64, Next<Here>>;
///     const NAME: &'static str = "Child(parent)";
///     fn columns() -> (Self::Local, Self::Remote) {
///         (PositionedColumn::<Child, i64>::__field::<Here>(&ParentColumn), Parent::__positioned_columns().ordinary)
///     }
/// }
/// impl ForeignMember<Parent, <Reference as ForeignIdentity<Child>>::Pairs> for Child { type Index = Here; }
/// impl vitreon::field_names::FieldMember<vitreon::field_name!(parent)> for Child {
///     type Index = Here;
/// }
/// impl Table for Child {
///     type Columns = ();
///     type __Fields = Field<ParentColumn, NoFields>;
///     type __IdentityValues<P: Params> = ();
///     type __ForeignTargets = ForeignKey<Reference, ()>;
///     type __Checks = ();
///     type __UniqueKeys = ();
///     fn __clone_row(&self) -> Self { Self { parent: self.parent } }
///     fn __row(&self) -> <Self::__Fields as Record>::Refs<'_> { (&self.parent, ()) }
/// }
/// ```
#[doc(hidden)]
pub trait ForeignTargets<T: Table, I>: sealed::Targets<T, I> {
    fn register(registry: &mut Constraints);
}

impl<T: Table, I> sealed::Targets<T, I> for () {}
impl<T: Table, I> ForeignTargets<T, I> for () {
    fn register(_: &mut Constraints) {}
}

impl<T, D, Tail, I> sealed::Targets<T, I> for ForeignKey<D, Tail>
where
    T: Table + ForeignMember<D::Target, <D as ForeignIdentity<T>>::Pairs, Index = I>,
    D: ForeignIdentity<T>,
    Tail: ForeignTargets<T, Next<I>>,
{
}

impl<T, D, Tail, I> ForeignTargets<T, I> for ForeignKey<D, Tail>
where
    T: Table + ForeignMember<D::Target, <D as ForeignIdentity<T>>::Pairs, Index = I>,
    D: ForeignIdentity<T>,
    Tail: ForeignTargets<T, Next<I>>,
{
    fn register(registry: &mut Constraints) {
        let (local, remote) = D::columns();
        registry.register_foreign::<T, D::Target, _, _>(D::NAME, local, remote);
        Tail::register(registry);
    }
}

pub(crate) fn table_constraint_scope<T: Table>(registry: &mut Constraints) {
    use super::check::CheckDeclarations;
    T::__UniqueKeys::register(registry);
    T::__ForeignTargets::register(registry);
    T::__Checks::register(registry);
}
