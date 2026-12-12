use std::{any::TypeId, hash::Hash, marker::PhantomData};

use crate::{
    BindError, Constraints, EncodedParams, EncodedRow, EncodedScalar, Param, ScalarValue,
    SchemaError, SchemaHistory, StoredColumn, StoredTable,
};

/// Preserve the exact type identity used by runtime checks. For example,
/// a database cannot change schema through function pointer subtyping,
/// even though a function accepting any borrow can accept a static one.
///
/// ```compile_fail,E0308
/// use std::{any::TypeId, marker::PhantomData};
/// use vitreon::{Database, Schema};
///
/// struct TypedSchema<T>(PhantomData<T>);
///
/// impl<T: Send + Sync + 'static> Schema for TypedSchema<T> {
///     fn __table_ids() -> &'static [TypeId] {
///         &[]
///     }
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
/// on a concrete struct whose field types implement [`Table`].
///
/// Use `#[vitreon(constraints = function)]` to register additional constraints.
/// See [`Constraints`] for typed UNIQUE, foreign-key, and CHECK declarations.
/// Use `#[vitreon(history = function)]` to bind a shared, validated
/// [`SchemaHistory`] for a versioned persistent database.
pub trait Schema: Send + Sync + 'static {
    #[doc(hidden)]
    fn __table_ids() -> &'static [TypeId];

    #[doc(hidden)]
    fn __persistent_tables() -> Option<Vec<StoredTable>> {
        None
    }

    #[doc(hidden)]
    fn __validate_columns() -> Result<(), SchemaError> {
        Ok(())
    }

    #[doc(hidden)]
    fn __constraints() -> Constraints {
        Constraints::new()
    }

    #[doc(hidden)]
    fn __history() -> Option<&'static SchemaHistory> {
        None
    }
}

/// A row type. Implement with [`derive(Table)`](derive@crate::Table) on a concrete
/// struct with named scalar fields. Mark primary key columns with
/// `#[vitreon(primary_key)]`.
///
/// Every column is available through the derived `columns()` method. Columns
/// whose names are distinct from the generated methods also have shortcuts
/// such as `Stock::sku`.
pub trait Table: Sized + Send + Sync + 'static {
    #[doc(hidden)]
    type Columns;

    #[doc(hidden)]
    type PrimaryKey: Eq + Hash + Send + Sync;

    #[doc(hidden)]
    fn __primary_key(&self) -> Option<Self::PrimaryKey>;

    #[doc(hidden)]
    fn __primary_key_columns() -> &'static [&'static str] {
        &[]
    }

    #[doc(hidden)]
    fn __primary_key_contains_null(&self) -> bool {
        false
    }

    #[doc(hidden)]
    fn __validate_columns() -> Result<(), SchemaError> {
        Ok(())
    }

    #[doc(hidden)]
    fn __clone_row(&self) -> Self;

    #[doc(hidden)]
    const __PRIMARY_KEY_POSITIONS: &'static [usize] = &[];

    #[doc(hidden)]
    const __COLUMN_COUNT: usize = 0;

    #[doc(hidden)]
    fn __persistent_columns() -> Option<Vec<StoredColumn>> {
        None
    }

    #[doc(hidden)]
    fn __encode_row(&self) -> Result<EncodedRow, BindError> {
        Err(BindError::MissingEncoding)
    }
}

#[doc(hidden)]
pub const fn __table_id<T: Table>() -> TypeId {
    TypeId::of::<T>()
}

/// The named inputs of a pipeline. Implement with [`derive(Params)`](derive@crate::Params)
/// on a concrete struct with scalar fields. Use `()` for a pipeline with no inputs.
pub trait Params: Sized + Send + Sync + 'static {
    /// Parameter references with the same names and scalar types as the inputs.
    type Slots;

    #[doc(hidden)]
    fn __slots() -> Self::Slots;

    #[doc(hidden)]
    fn __invalid_type() -> Option<&'static str> {
        None
    }

    #[doc(hidden)]
    fn __migration_fields() -> Option<Vec<crate::StoredColumn>> {
        None
    }

    #[doc(hidden)]
    fn __migration_batch_rows(&self) -> Option<usize> {
        None
    }

    #[doc(hidden)]
    fn __encode_params(&self) -> Result<EncodedParams, BindError> {
        Err(BindError::MissingEncoding)
    }
}

impl Params for () {
    type Slots = ();

    fn __slots() -> Self::Slots {}

    fn __migration_fields() -> Option<Vec<crate::StoredColumn>> {
        Some(Vec::new())
    }

    fn __encode_params(&self) -> Result<EncodedParams, BindError> {
        Ok(EncodedParams::Scalars(Vec::new()))
    }
}

impl<V: ScalarValue> Params for V {
    type Slots = Param<V>;

    #[doc(hidden)]
    fn __slots() -> Self::Slots {
        Param::__new::<Self>(0)
    }

    #[doc(hidden)]
    fn __invalid_type() -> Option<&'static str> {
        (!V::__VALID_TYPE).then_some("value")
    }

    #[doc(hidden)]
    fn __migration_fields() -> Option<Vec<crate::StoredColumn>> {
        Some(vec![crate::StoredColumn::__new::<V>("value")])
    }

    #[doc(hidden)]
    fn __encode_params(&self) -> Result<EncodedParams, BindError> {
        Ok(EncodedParams::Scalars(vec![EncodedScalar::new(
            self.clone(),
        )]))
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
