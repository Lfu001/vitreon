use std::marker::PhantomData;

use crate::{
    ForeignTargets, Param, ScalarValue, SchemaHistory, SchemaTables, UniqueKeys, ValidSchemaTables,
    constraint::check::CheckDeclarations,
    membership::Here,
    record::{
        Field, NoFields, ParameterInput, Record, ScalarField, ScalarInput, TableFields, ValidInput,
        ValidRecord,
    },
};

/// Preserve the exact type identity used by runtime checks. For example,
/// a database cannot change schema through function pointer subtyping,
/// even though a function accepting any borrow can accept a static one.
///
/// ```compile_fail,E0308
/// use std::marker::PhantomData;
/// use vitreon::{Database, NoTables, Schema};
///
/// struct TypedSchema<T>(PhantomData<T>);
///
/// impl<T: Send + Sync + 'static> Schema for TypedSchema<T> {
///     type __Tables = NoTables;
/// }
///
/// fn replace_schema(
///     db: Database<TypedSchema<fn(&u8)>>,
/// ) -> Database<TypedSchema<fn(&'static u8)>> {
///     db
/// }
/// ```
pub(crate) type Invariant<T> = PhantomData<fn(T) -> T>;

pub(crate) fn logical_name(name: &str) -> &str {
    name.strip_prefix("r#").unwrap_or(name)
}

/// A database's table set. Implement with [`derive(Schema)`](derive@crate::Schema)
/// on a concrete struct whose fields have distinct [`Table`] types. A type
/// alias denotes the same table as the underlying type. Table names are
/// unique within a schema, with raw Rust identifier spellings normalized.
///
/// A handwritten schema with distinct table types still cannot register the
/// same persistent name at two positions.
///
/// ```compile_fail,E0271
/// use vitreon::{Here, Next, NoTables, Schema, SchemaMember, SchemaNames, Table, TableList, field_name};
/// use vitreon::field_names::FieldMember;
/// #[derive(Table)] struct First { a: i32 }
/// #[derive(Table)] struct Second { b: i64 }
/// struct Invalid;
/// impl SchemaMember<First> for Invalid { type Index = Here; }
/// impl SchemaMember<Second> for Invalid { type Index = Next<Here>; }
/// impl FieldMember<field_name!(same), SchemaNames> for Invalid { type Index = Here; }
/// impl Schema for Invalid {
///     type __Tables = TableList<First, TableList<Second, NoTables, field_name!(r#same)>, field_name!(same)>;
/// }
/// ```
///
/// Each table supplies its UNIQUE, foreign-key, and CHECK declarations.
/// A schema must include the target of every foreign key.
/// Use `#[vitreon(history = function)]` to bind a shared, validated
/// [`SchemaHistory`] for a versioned persistent database.
///
/// ```
/// use vitreon::{Schema, Table};
///
/// #[derive(Table)]
/// struct Item { id: i64 }
/// #[derive(Table)]
/// struct ArchivedItem { id: i64 }
///
/// type Current = Item;
///
/// #[derive(Schema)]
/// struct Inventory {
///     current: Current,
///     archived: ArchivedItem,
/// }
/// ```
///
/// ```compile_fail,E0119
/// use vitreon::{Schema, Table};
///
/// #[derive(Table)]
/// struct Item { id: i64 }
///
/// #[derive(Schema)]
/// struct Inventory {
///     current: Item,
///     archived: Item,
/// }
/// ```
///
/// ```compile_fail,E0119
/// use vitreon::{Schema, Table};
///
/// #[derive(Table)]
/// struct Item { id: i64 }
/// mod catalog {
///     pub(super) type Current = super::Item;
/// }
///
/// #[derive(Schema)]
/// struct Inventory {
///     current: catalog::Current,
///     archived: Item,
/// }
/// ```
///
/// The table list supplies the schema's constraints. A schema implementation
/// cannot override the registry.
///
/// ```compile_fail,E0407
/// use vitreon::{Constraints, NoTables, Schema};
///
/// struct Manual;
/// impl Schema for Manual {
///     type __Tables = NoTables;
///
///     fn __constraints() -> Constraints {
///         Constraints::default()
///     }
/// }
/// ```
///
/// A handwritten schema must use a distinct position for each table type.
///
/// ```compile_fail,E0271
/// use vitreon::{Here, NoTables, Schema, SchemaMember, Table, TableList};
///
/// #[derive(Table)]
/// struct Item { id: i64 }
/// type Alias = Item;
///
/// struct Invalid;
/// impl SchemaMember<Item> for Invalid { type Index = Here; }
/// impl Schema for Invalid {
///     type __Tables = TableList<Item, TableList<Alias, NoTables>>;
/// }
/// ```
///
/// Declaring membership independently cannot authorize a missing foreign target.
///
/// ```compile_fail,E0277
/// use vitreon::{Here, Next, NoTables, Schema, SchemaMember, Table, TableList};
///
/// #[derive(Table)]
/// struct Parent { #[vitreon(primary_key)] id: i64 }
///
/// #[derive(Table)]
/// struct Child { #[vitreon(references(Parent::id))] parent: i64 }
///
/// struct Invalid;
/// impl SchemaMember<Child> for Invalid { type Index = Here; }
/// impl SchemaMember<Parent> for Invalid { type Index = Next<Here>; }
/// impl Schema for Invalid { type __Tables = TableList<Child, NoTables>; }
/// ```
pub trait Schema: Send + Sync + 'static {
    #[doc(hidden)]
    type __Tables: SchemaTables + ValidSchemaTables<Self, Self::__Tables, Here>;

    #[doc(hidden)]
    fn __history() -> Option<&'static SchemaHistory> {
        None
    }
}

/// A row type. Implement with [`derive(Table)`](derive@crate::Table) on a concrete
/// struct with named scalar fields. Mark primary key columns with
/// `#[vitreon(primary_key)]`. Multiple marked columns form one composite
/// primary key. Every key column must use a non-null [`Scalar`](crate::Scalar).
///
/// Every column is available through the derived `columns()` method. Columns
/// whose names are distinct from the generated methods also have shortcuts
/// such as `Stock::sku`.
///
/// Field names identify columns and are unique within their table. An ordinary
/// Rust identifier and its raw spelling designate the same column. For a
/// handwritten table, `field_name!` defines the canonical name type and
/// the record validates its unique position.
///
/// Declare a UNIQUE key, foreign key, or CHECK on the table that owns it.
/// A CHECK rejects FALSE and permits TRUE or UNKNOWN. Use `Self::field` to
/// compare columns on the same row. CHECK declarations use a fixed expression
/// syntax, checked even when the table is unused. Equivalent spellings of the
/// same typed expression cannot declare it twice.
///
/// Operands may use any scalar column on the row. Literal operands support
/// signed `i32` and `i64` integers (with or without the matching suffix),
/// booleans, and UTF-8 string literals. A bare string literal and its
/// `.to_owned()` or `.to_string()` spelling produce the same String value.
/// An unsuffixed integer uses the receiving operand's resolved integer type,
/// or `i32` when no such type is available. Use `None` or `None::<Scalar>` for
/// NULL and `Some(literal)` for an explicit non-null nullable literal. A
/// matching bare literal is also valid in a comparison with a nullable column.
///
/// The supported operations are `eq`, `ne`, `lt`, `le`, `gt`, `ge`, `is_null`,
/// `is_not_null`, `nullable`, `and`, `or`, unary `!`, and checked arithmetic
/// `+`, `-`, `*`, and `/`. Arbitrary Rust functions, named constants,
/// and constructors such as `String::from` and `Decimal::from_coefficient`
/// cannot appear in a CHECK. Parameter slots are also disallowed.
/// The ordinary query expression API continues to accept scalar values
/// computed in Rust.
///
/// ```
/// use vitreon::{Schema, Table};
///
/// #[derive(Table)]
/// #[vitreon(unique(tenant, code))]
/// struct Parent {
///     #[vitreon(primary_key)]
///     id: i64,
///     tenant: i32,
///     code: Option<i64>,
/// }
///
/// // The target's UNIQUE column set is the same, with pairs in written order.
/// #[derive(Table)]
/// #[vitreon(foreign_key((code, tenant), (Parent::code, Parent::tenant)))]
/// #[vitreon(check(Self::start.le(Self::end)))]
/// struct Child {
///     #[vitreon(references(Parent::id))]
///     parent: i64,
///     tenant: i32,
///     code: Option<i64>,
///     #[vitreon(check(ge(0)))]
///     start: i64,
///     end: i64,
/// }
///
/// #[derive(Schema)]
/// struct Shop {
///     children: Child,
///     parents: Parent,
/// }
/// ```
///
/// Column types must be valid even if the table is never used.
///
/// ```compile_fail,E0277
/// use vitreon::{Decimal, Table};
///
/// type Amount = Option<Decimal<2, 3>>;
///
/// #[derive(Table)]
/// struct Price { amount: Amount }
/// ```
///
/// ```
/// use vitreon::Table;
///
/// type Tenant = i32;
///
/// #[derive(Table)]
/// struct Parent {
///     #[vitreon(primary_key)]
///     tenant: Tenant,
///     #[vitreon(primary_key)]
///     id: i64,
///     code: Option<i64>,
/// }
/// ```
///
/// ```compile_fail,E0277
/// use vitreon::Table;
///
/// type Id = Option<i64>;
///
/// #[derive(Table)]
/// struct Item {
///     #[vitreon(primary_key)]
///     id: Id,
///     code: Option<i64>,
/// }
/// ```
///
/// ```compile_fail,E0277
/// use vitreon::Table;
///
/// #[derive(Table)]
/// struct Parent {
///     #[vitreon(primary_key)]
///     tenant: Option<i32>,
///     #[vitreon(primary_key)]
///     id: i64,
///     code: Option<i64>,
/// }
/// ```
///
/// A handwritten implementation declares the primary key in its typed field
/// record. A nullable field cannot use the primary key role.
///
/// ```compile_fail,E0277
/// use vitreon::{Field, FieldToken, NoFields, Params, PrimaryColumn, Record, Table};
///
/// struct Id;
/// impl FieldToken for Id {
///     type Value = Option<i64>;
///     type Name = vitreon::field_name!(id);
/// }
///
/// struct Invalid { id: Option<i64> }
/// impl vitreon::field_names::FieldMember<vitreon::field_name!(id)> for Invalid {
///     type Index = vitreon::Here;
/// }
/// impl Table for Invalid {
///     type Columns = ();
///     type __Fields = Field<Id, NoFields, PrimaryColumn>;
///     type __IdentityValues<P: Params> = ();
///     type __ForeignTargets = ();
///     type __Checks = ();
///     type __UniqueKeys = ();
///
///     fn __clone_row(&self) -> Self { Self { id: self.id } }
///     fn __row(&self) -> <Self::__Fields as Record>::Refs<'_> { (&self.id, ()) }
/// }
/// ```
pub trait Table: Sized + Send + Sync + 'static {
    #[doc(hidden)]
    type Columns;

    #[doc(hidden)]
    type __Fields: Record + ValidRecord<Self, TableFields, Here>;

    #[doc(hidden)]
    type __IdentityValues<P: Params>;

    #[doc(hidden)]
    fn __clone_row(&self) -> Self;

    #[doc(hidden)]
    const __PERSISTENT: bool = false;

    #[doc(hidden)]
    type __UniqueKeys: UniqueKeys<Self>;

    #[doc(hidden)]
    type __ForeignTargets: ForeignTargets<Self, Here>;

    #[doc(hidden)]
    type __Checks: CheckDeclarations<Self, Here>;

    #[doc(hidden)]
    fn __row(&self) -> <Self::__Fields as Record>::Refs<'_>;
}

#[doc(hidden)]
pub struct HasPrimaryKey;

#[doc(hidden)]
pub struct NoPrimaryKey;

#[doc(hidden)]
pub struct SingleKeyAt<I>(Invariant<I>);

/// The named inputs of a pipeline. Implement with [`derive(Params)`](derive@crate::Params)
/// on a concrete struct with scalar fields. Use `()` for a pipeline with no inputs.
///
/// ```compile_fail,E0277
/// use vitreon::{Decimal, Params};
///
/// #[derive(Params)]
/// struct Search { limit: Option<Decimal<39, 0>> }
/// ```
pub trait Params: Sized + Send + Sync + 'static {
    /// Parameter references with the same names and scalar types as the inputs.
    type Slots;

    #[doc(hidden)]
    type __Input: ParameterInput + ValidInput<Self>;

    #[doc(hidden)]
    type __SlotsFor<P: Params>;

    #[doc(hidden)]
    fn __slots() -> Self::Slots;

    #[doc(hidden)]
    fn __input(&self) -> <Self::__Input as ParameterInput>::Refs<'_>;
}

impl Params for () {
    type Slots = ();
    type __Input = ScalarInput<NoFields>;
    type __SlotsFor<P: Params> = ();

    fn __slots() -> Self::Slots {}
    fn __input(&self) {}
}

impl<V: ScalarValue> Params for V {
    type Slots = Param<V>;
    type __Input = ScalarInput<Field<ScalarField<V>, NoFields>>;
    type __SlotsFor<P: Params> = Param<V, P>;

    fn __slots() -> Self::Slots {
        Param::__field::<Here>(&ScalarField(PhantomData))
    }

    fn __input(&self) -> <Self::__Input as ParameterInput>::Refs<'_> {
        (self, ())
    }
}

/// The input layout a pipeline uses to prepare and bind its parameters.
pub struct ParamLayout<P>(Invariant<P>);

impl<P: Params> ParamLayout<P> {
    /// Construct the layout for `P`.
    pub const fn new() -> Self {
        Self(PhantomData)
    }

    /// Get references to the parameters for use in an operation.
    pub fn slots(&self) -> P::Slots {
        P::__slots()
    }
}

impl<P: Params> Default for ParamLayout<P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P> Clone for ParamLayout<P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<P> Copy for ParamLayout<P> {}
