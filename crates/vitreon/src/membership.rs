//! Type-level evidence for all tables referenced by an operation.

use std::{any::TypeId, collections::HashSet};

use crate::{
    Constraints, ForeignDefinition, ForeignKey, Schema, StoredTable, Table,
    record::name::{FieldMember, FieldName},
    schema::Invariant,
};

mod sealed {
    pub trait List {}
    pub trait Name {}
    pub trait ValidFor<S: ?Sized, Root, I> {}
}

/// The end of a schema's table list.
#[doc(hidden)]
pub struct NoTables;

/// The name of a table in a schema's persistent layout.
#[doc(hidden)]
pub trait TableName: sealed::Name + 'static {
    fn name() -> Option<&'static str>;
}

impl<N: FieldName> sealed::Name for N {}
impl<N: FieldName> TableName for N {
    fn name() -> Option<&'static str> {
        Some(N::as_str())
    }
}

/// A table without a persistent name, as in a temporary-only schema.
#[doc(hidden)]
pub struct AnonymousTable;

impl sealed::Name for AnonymousTable {}
impl TableName for AnonymousTable {
    fn name() -> Option<&'static str> {
        None
    }
}

/// The field-name namespace of a schema's table declaration.
#[doc(hidden)]
pub struct SchemaNames;

trait NameAt<S: ?Sized, I> {}
impl<S: ?Sized, I> NameAt<S, I> for AnonymousTable {}
impl<S: ?Sized, I, Name: FieldName> NameAt<S, I> for Name where
    S: FieldMember<Name, SchemaNames, Index = I>
{
}

/// One table followed by the rest of a schema's table list.
#[doc(hidden)]
pub struct TableList<T, Tail, Name = AnonymousTable>(Invariant<(T, Tail, Name)>);

/// A schema's ordered table types. Implemented only by Vitreon's list types.
#[doc(hidden)]
pub trait SchemaTables: sealed::List + 'static {
    fn contains_id(id: TypeId) -> bool;
    fn collect_constraints(constraints: &mut Constraints);
    fn insert_types(seen: &mut HashSet<TypeId>) -> bool;
    fn collect_persistent_tables(tables: &mut Vec<StoredTable>) -> Option<()>;
}

impl sealed::List for NoTables {}
impl SchemaTables for NoTables {
    fn contains_id(_: TypeId) -> bool {
        false
    }

    fn collect_constraints(_: &mut Constraints) {}

    fn insert_types(_: &mut HashSet<TypeId>) -> bool {
        true
    }

    fn collect_persistent_tables(_: &mut Vec<StoredTable>) -> Option<()> {
        Some(())
    }
}

impl<T: Table, Tail: SchemaTables, Name: TableName> sealed::List for TableList<T, Tail, Name> {}
impl<T: Table, Tail: SchemaTables, Name: TableName> SchemaTables for TableList<T, Tail, Name> {
    fn contains_id(id: TypeId) -> bool {
        id == TypeId::of::<T>() || Tail::contains_id(id)
    }

    fn collect_constraints(constraints: &mut Constraints) {
        crate::constraint::table_constraint_scope::<T>(constraints);
        Tail::collect_constraints(constraints);
    }

    fn insert_types(seen: &mut HashSet<TypeId>) -> bool {
        seen.insert(TypeId::of::<T>()) && Tail::insert_types(seen)
    }

    fn collect_persistent_tables(tables: &mut Vec<StoredTable>) -> Option<()> {
        let name = Name::name()?;
        tables.push(StoredTable::__new::<T>(name)?);
        Tail::collect_persistent_tables(tables)
    }
}

/// A table's unique position in a schema declaration.
///
/// The schema derive implements this once per table type, including aliases.
#[doc(hidden)]
pub trait SchemaMember<T: Table> {
    type Index;
}

// Check the independent membership declaration against the actual table list.
// The same member type cannot have two distinct positions.
#[doc(hidden)]
pub trait ValidSchemaTables<S: ?Sized, Root, I>: sealed::ValidFor<S, Root, I> {}

impl<S: ?Sized, Root, I> sealed::ValidFor<S, Root, I> for NoTables {}
impl<S: ?Sized, Root, I, L> ValidSchemaTables<S, Root, I> for L where L: sealed::ValidFor<S, Root, I>
{}

// Use the declared membership position to check each foreign target against
// the root list. An extra membership declaration does not prove inclusion.
trait TargetsPresent<S: ?Sized, Root, Owner> {}
impl<S: ?Sized, Root, Owner> TargetsPresent<S, Root, Owner> for () {}
impl<S: ?Sized, Root, Owner, D, Tail> TargetsPresent<S, Root, Owner> for ForeignKey<D, Tail>
where
    Owner: Table,
    D: ForeignDefinition<Owner>,
    S: SchemaMember<D::Target>,
    Root: TableAt<D::Target, <S as SchemaMember<D::Target>>::Index>,
    Tail: TargetsPresent<S, Root, Owner>,
{
}

trait TableAt<T, I> {}
impl<T: Table, Tail, Name: TableName> TableAt<T, Here> for TableList<T, Tail, Name> {}

// Skip several tables per trait-resolution step. Foreign-target lookup occurs
// within the recursive schema check, so a single-table step at both levels
// would exhaust rustc's default recursion limit for otherwise valid schemas.
macro_rules! table_list_pattern {
    ($tail:ty;) => { $tail };
    ($tail:ty; $head:ident:$name:ident $(, $rest:ident:$rest_name:ident)*) => {
        TableList<$head, table_list_pattern!($tail; $($rest:$rest_name),*), $name>
    };
}

macro_rules! index_pattern {
    ($tail:ty;) => { $tail };
    ($tail:ty; $head:ident $(, $rest:ident)*) => {
        Next<index_pattern!($tail; $($rest),*)>
    };
}

macro_rules! table_at {
    ($($head:ident:$name:ident),+) => {
        impl<T: Table, Tail, Name: TableName, $($head: Table, $name: TableName),+>
            TableAt<T, index_pattern!(Here; $($head),+)>
            for table_list_pattern!(TableList<T, Tail, Name>; $($head:$name),+)
        {}
    };
    (chunk $($head:ident:$name:ident),+) => {
        impl<T: Table, I, Tail: TableAt<T, I>, $($head: Table, $name: TableName),+>
            TableAt<T, index_pattern!(I; $($head),+)>
            for table_list_pattern!(Tail; $($head:$name),+)
        {}
    };
}

table_at!(A:NA);
table_at!(A:NA, B:NB);
table_at!(A:NA, B:NB, C:NC);
table_at!(A:NA, B:NB, C:NC, D:ND);
table_at!(A:NA, B:NB, C:NC, D:ND, E:NE);
table_at!(A:NA, B:NB, C:NC, D:ND, E:NE, F:NF);
table_at!(A:NA, B:NB, C:NC, D:ND, E:NE, F:NF, G:NG);
table_at!(chunk A:NA, B:NB, C:NC, D:ND, E:NE, F:NF, G:NG, H:NH);

// Validate the membership of up to eight tables in each recursive step.
// This keeps supported schema sizes comparable to the runtime table list alone.
macro_rules! validate_schema_tables {
    ($tail:ty; $($extra:ident),*; $($head:ident:$name:ident => $position:ty),+) => {
        impl<S: ?Sized, Root, I, $($extra,)* $($head: Table, $name: TableName),+>
            sealed::ValidFor<S, Root, I>
            for table_list_pattern!($tail; $($head:$name),+)
        where
            $(S: SchemaMember<$head, Index = $position>,
            $name: NameAt<S, $position>,
            $head::__ForeignTargets: TargetsPresent<S, Root, $head>,)*
            $tail: sealed::ValidFor<S, Root, index_pattern!(I; $($head),+)>,
        {}
    };
}

validate_schema_tables!(NoTables; ; A:NA => I);
validate_schema_tables!(NoTables; ; A:NA => I, B:NB => Next<I>);
validate_schema_tables!(NoTables; ; A:NA => I, B:NB => Next<I>, C:NC => Next<Next<I>>);
validate_schema_tables!(NoTables; ;
    A:NA => I, B:NB => Next<I>, C:NC => Next<Next<I>>, D:ND => Next<Next<Next<I>>>);
validate_schema_tables!(NoTables; ;
    A:NA => I, B:NB => Next<I>, C:NC => Next<Next<I>>, D:ND => Next<Next<Next<I>>>,
    E:NE => Next<Next<Next<Next<I>>>>);
validate_schema_tables!(NoTables; ;
    A:NA => I, B:NB => Next<I>, C:NC => Next<Next<I>>, D:ND => Next<Next<Next<I>>>,
    E:NE => Next<Next<Next<Next<I>>>>, F:NF => Next<Next<Next<Next<Next<I>>>>>);
validate_schema_tables!(NoTables; ;
    A:NA => I, B:NB => Next<I>, C:NC => Next<Next<I>>, D:ND => Next<Next<Next<I>>>,
    E:NE => Next<Next<Next<Next<I>>>>, F:NF => Next<Next<Next<Next<Next<I>>>>>,
    G:NG => Next<Next<Next<Next<Next<Next<I>>>>>>);
validate_schema_tables!(Tail; Tail;
    A:NA => I, B:NB => Next<I>, C:NC => Next<Next<I>>, D:ND => Next<Next<Next<I>>>,
    E:NE => Next<Next<Next<Next<I>>>>, F:NF => Next<Next<Next<Next<Next<I>>>>>,
    G:NG => Next<Next<Next<Next<Next<Next<I>>>>>>,
    H:NH => Next<Next<Next<Next<Next<Next<Next<I>>>>>>>);

pub(crate) fn contains_table<S: Schema>(id: TypeId) -> bool {
    S::__Tables::contains_id(id)
}

pub(crate) fn unique_tables<S: Schema>() -> bool {
    S::__Tables::insert_types(&mut HashSet::new())
}

pub(crate) fn constraints<S: Schema>() -> Constraints {
    let mut constraints = Constraints::new();
    S::__Tables::collect_constraints(&mut constraints);
    constraints
}

pub(crate) fn persistent_tables<S: Schema>() -> Option<Vec<StoredTable>> {
    let mut tables = Vec::new();
    S::__Tables::collect_persistent_tables(&mut tables)?;
    Some(tables)
}

// Shared field positions used by typed row and parameter accessors.
pub struct Here;
pub struct Next<I>(Invariant<I>);

// Keep membership proofs private so a caller cannot choose an
// occurrence of a repeated table in a handwritten schema declaration.
pub struct MemberHere;
pub struct MemberNext<I>(Invariant<I>);

pub trait Contains<T, I>: SchemaTables {}
impl<T: Table, Tail: SchemaTables, Name: TableName> Contains<T, MemberHere>
    for TableList<T, Tail, Name>
{
}
impl<T: Table, Head: Table, Tail: Contains<T, I>, Name: TableName, I> Contains<T, MemberNext<I>>
    for TableList<Head, Tail, Name>
{
}

/// The table requirement of a single-table query or mutation.
#[doc(hidden)]
pub struct TableSource<T>(Invariant<T>);

/// Both table requirements of a joined row source.
#[doc(hidden)]
pub struct JoinedSources<L, R>(Invariant<(L, R)>);

pub trait Within<S: Schema, I> {}
impl<S: Schema, T, I> Within<S, I> for TableSource<T> where S::__Tables: Contains<T, I> {}
impl<S: Schema, L: Within<S, A>, R: Within<S, B>, A, B> Within<S, (A, B)> for JoinedSources<L, R> {}
