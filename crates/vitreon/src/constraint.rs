//! Constraint compilation is independent of database creation.
//!
//! ```compile_fail,E0277
//! use vitreon::{Schema, Table};
//!
//! #[derive(Table)]
//! struct Parent { #[vitreon(primary_key)] id: i64 }
//! #[derive(Table)]
//! struct Child { #[vitreon(references(Parent::id))] parent: i64 }
//! #[derive(Schema)]
//! struct MissingParent { children: Child }
//! ```
//!
//! ```compile_fail,E0277
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! struct Parent { code: i64 }
//! #[derive(Table)]
//! struct Child { #[vitreon(references(Parent::code))] parent: i64 }
//! ```
//!
//! ```compile_fail,E0277
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! #[vitreon(unique(tenant, code))]
//! struct Parent { tenant: i32, code: i64 }
//! #[derive(Table)]
//! struct Child { #[vitreon(references(Parent::code))] parent: i64 }
//! ```
//!
//! ```compile_fail,E0277
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! struct Parent {
//!     #[vitreon(primary_key)] tenant: i64,
//!     #[vitreon(primary_key)] id: i64,
//! }
//! type Alias = Parent;
//! #[derive(Table)]
//! #[vitreon(foreign_key((tenant, parent), (Parent::id, Alias::id)))]
//! struct Child { tenant: i64, parent: i64 }
//! ```
//!
//! ```compile_fail
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! struct Parent {
//!     #[vitreon(primary_key)] tenant: i64,
//!     #[vitreon(primary_key)] id: i64,
//! }
//! #[derive(Table)]
//! #[vitreon(foreign_key((parent, parent), (Parent::tenant, Parent::id)))]
//! struct Child { parent: i64 }
//! ```
//!
//! ```compile_fail,E0271
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! struct Parent { #[vitreon(primary_key)] id: i64 }
//! #[derive(Table)]
//! struct Child { #[vitreon(references(Parent::id))] parent: i32 }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! struct Parent { #[vitreon(primary_key)] id: i64 }
//! type Alias = Parent;
//! #[derive(Table)]
//! struct Child {
//!    #[vitreon(references(Parent::id), references(Alias::id))]
//!    parent: i64,
//! }
//! ```
//!
//! ```compile_fail
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! #[vitreon(unique(tenant, id), unique(id, tenant))]
//! struct DuplicateKey { tenant: i64, id: i64 }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! #[vitreon(check(Self::id.ge(0)))]
//! struct DuplicateCheck { #[vitreon(check(ge(0)))] id: i64 }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! #[vitreon(check((Self::score).ge(0_i64)))]
//! struct DuplicateCheck { #[vitreon(check(ge(0_i64)))] score: i64 }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! #[vitreon(check(Self::r#score.ge((0xA_i64),)))]
//! struct DuplicateCheck { #[vitreon(check(ge(10i64)))] score: i64 }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! #[vitreon(check(Self::score.ge(-(0x1_i64))))]
//! struct DuplicateCheck { #[vitreon(check(ge(-1i64)))] score: i64 }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! #[vitreon(check(((Self::first + Self::second)).eq((3_i64))))]
//! #[vitreon(check((Self::first + Self::second).eq(3_i64)))]
//! struct DuplicateCheck { first: i64, second: i64 }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//!
//! #[derive(Table)]
//! #[vitreon(check(!(Self::score).is_null()))]
//! struct DuplicateCheck { #[vitreon(check(is_not_null()))] score: Option<i64> }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//! type Score = i64;
//! #[derive(Table)]
//! #[vitreon(check(Self::score.ge(0_i64)))]
//! struct DuplicateCheck { #[vitreon(check(ge(0)))] score: Score }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//! type Score = Option<i64>;
//! #[derive(Table)]
//! #[vitreon(check(Self::score.ge(Some(0_i64))))]
//! struct DuplicateCheck { #[vitreon(check(ge(0)))] score: Score }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//! #[derive(Table)]
//! #[vitreon(check(Self::label.ne(r"abc".to_string())))]
//! struct DuplicateCheck { #[vitreon(check(ne("abc".to_owned())))] label: String }
//! ```
//!
//! ```compile_fail,E0119
//! use vitreon::Table;
//! #[derive(Table)]
//! #[vitreon(check(Self::left.eq(Self::right)))]
//! #[vitreon(check(Self::left.eq(Self::right.nullable())))]
//! struct DuplicateCheck { left: Option<i64>, right: i64 }
//! ```
//!
//! ```compile_fail
//! use vitreon::{Params, Table};
//!
//! #[derive(Params)]
//! struct Limit { min: i64 }
//! #[derive(Table)]
//! #[vitreon(check(Self::score.ge(Limit::layout().slots().min + 1_i64)))]
//! struct BadCheck { score: i64 }
//! ```

use std::{any::TypeId, collections::HashSet, hash::Hash, marker::PhantomData};

pub mod check;
mod declaration;
mod key_set;
pub(crate) use declaration::table_constraint_scope;
pub use declaration::{
    ConstraintColumn, ConstraintName, ForeignDefinition, ForeignIdentity, ForeignKey,
    ForeignMember, ForeignTargets, UniqueKey, UniqueKeys,
};
pub use key_set::{Absent as ForeignAbsent, Present as ForeignPresent};

use crate::{
    Column, EncodedParams, EncodedRow, EvalRow, ExecutionError, Expr, Predicate, ScalarValue,
    Schema, SchemaError, Table,
    database::Data,
    expression::{CheckProgram, Fingerprints},
    persistent::{ConstraintDefinition, ConstraintKind, StoredTable},
    record::{FieldAt, FieldToken, Position},
    schema::{Invariant, logical_name},
};

mod sealed {
    pub trait Key<T> {}
    pub trait PositionedKey<T> {}
}

/// A column or tuple of columns that can declare or reference a relational key.
///
/// Each tuple can hold up to twelve items. Nest tuples to describe wider keys.
/// A foreign key and its target use the same tuple structure, with matching
/// non-null types at each position.
pub trait Key<T: Table>: sealed::Key<T> + Send + Sync + 'static {
    /// The key's ordered non-null component types.
    type Values: Eq + Hash;

    #[doc(hidden)]
    fn __columns(&self) -> Vec<&'static str>;

    #[doc(hidden)]
    fn __values(&self, row: &EvalRow) -> Option<Self::Values>;
}

impl<T, V> sealed::Key<T> for Column<T, V> {}

impl<T: Table, V: ScalarValue> Key<T> for Column<T, V> {
    type Values = V::Value;

    fn __columns(&self) -> Vec<&'static str> {
        vec![self.name()]
    }

    fn __values(&self, row: &EvalRow) -> Option<Self::Values> {
        self.get(row.get()).__as_value().cloned()
    }
}

/// A column reference that retains its checked field position for constraint
/// declarations. The normal query column type can erase this position.
#[doc(hidden)]
pub struct PositionedColumn<T, V, I = ()> {
    column: Column<T, V>,
    position: Invariant<I>,
}

impl<T: Table, V: ScalarValue> PositionedColumn<T, V> {
    #[doc(hidden)]
    pub const fn __field<I>(
        field: &<T::__Fields as Position<I>>::Field,
    ) -> PositionedColumn<T, V, I>
    where
        T::__Fields: Position<I, Field: FieldToken<Value = V>>,
    {
        PositionedColumn {
            column: Column::__field::<I>(field),
            position: PhantomData,
        }
    }
}

impl<T, I, V> sealed::Key<T> for PositionedColumn<T, V, I> {}

impl<T: Table, I: 'static, V: ScalarValue> Key<T> for PositionedColumn<T, V, I> {
    type Values = V::Value;

    fn __columns(&self) -> Vec<&'static str> {
        self.column.__columns()
    }

    fn __values(&self, row: &EvalRow) -> Option<Self::Values> {
        self.column.__values(row)
    }
}

/// A single column or tuple with statically known column positions.
pub trait PositionedKey<T: Table>: Key<T> + sealed::PositionedKey<T> {
    type Positions: key_set::Positions;
}

impl<T, I, V> sealed::PositionedKey<T> for PositionedColumn<T, V, I> {}

impl<T: Table, I: 'static, V: ScalarValue> PositionedKey<T> for PositionedColumn<T, V, I>
where
    T::__Fields: FieldAt<I, V>,
{
    type Positions = (I, ());
}

macro_rules! key_positions {
    ($head:ident) => { $head::Positions };
    ($head:ident, $($tail:ident),+) => {
        <$head::Positions as key_set::Positions>::Append<key_positions!($($tail),+)>
    };
}

macro_rules! tuple_key {
    ($($key:ident : $index:tt),+) => {
        impl<T, $($key: sealed::Key<T>),+> sealed::Key<T> for ($($key,)+) {}

        impl<T: Table, $($key: Key<T>),+> Key<T> for ($($key,)+) {
            type Values = ($($key::Values,)+);

            fn __columns(&self) -> Vec<&'static str> {
                let mut columns = Vec::new();
                $(columns.extend(self.$index.__columns());)+
                columns
            }

            fn __values(&self, row: &EvalRow) -> Option<Self::Values> {
                Some(($(self.$index.__values(row)?,)+))
            }
        }

        impl<T: Table, $($key: PositionedKey<T>),+> sealed::PositionedKey<T> for ($($key,)+) {}
        impl<T: Table, $($key: PositionedKey<T>),+> PositionedKey<T> for ($($key,)+)
        where key_positions!($($key),+): key_set::Positions,
        {
            type Positions = key_positions!($($key),+);
        }
    };
}

tuple_key!(A: 0, B: 1);
tuple_key!(A: 0, B: 1, C: 2);
tuple_key!(A: 0, B: 1, C: 2, D: 3);
tuple_key!(A: 0, B: 1, C: 2, D: 3, E: 4);
tuple_key!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5);
tuple_key!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6);
tuple_key!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6, H: 7);
tuple_key!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6, H: 7, I: 8);
tuple_key!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6, H: 7, I: 8, J: 9);
tuple_key!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6, H: 7, I: 8, J: 9, K: 10);
tuple_key!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6, H: 7, I: 8, J: 9, K: 10, L: 11);

struct Columns {
    table: TypeId,
    names: Vec<&'static str>,
}

impl Columns {
    fn new<T: Table>(names: Vec<&'static str>) -> Self {
        Self {
            table: TypeId::of::<T>(),
            names,
        }
    }

    fn same_key(&self, other: &Self) -> bool {
        self.table == other.table
            && self.names.len() == other.names.len()
            && self.names.iter().all(|name| other.names.contains(name))
    }

    fn valid_key(&self) -> bool {
        !self.names.is_empty()
            && self.names.iter().collect::<HashSet<_>>().len() == self.names.len()
    }
}

type Validate = dyn Fn(&Data) -> Result<(), ExecutionError> + Send + Sync;

struct Constraint {
    name: &'static str,
    local: Columns,
    kind: Kind,
    validate: Box<Validate>,
}

enum Kind {
    Unique,
    Foreign {
        target: Columns,
        primary: bool,
    },
    Check {
        parameters: bool,
        fingerprints: Option<Fingerprints>,
    },
}

#[derive(Default)]
pub struct Constraints(Vec<Constraint>);

impl Constraints {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn register_foreign<T, U, K, Target>(&mut self, name: &'static str, from: K, to: Target)
    where
        T: Table,
        U: Table,
        K: Key<T>,
        Target: Key<U, Values = K::Values>,
    {
        let target = Columns::new::<U>(to.__columns());
        let columns = crate::record::primary_key_columns::<U>()
            .map(|(_, name)| name())
            .collect();
        let primary = target.same_key(&Columns::new::<U>(columns));
        self.0.push(Constraint {
            name,
            local: Columns::new::<T>(from.__columns()),
            kind: Kind::Foreign { target, primary },
            validate: Box::new(move |data| {
                let targets: HashSet<_> = data
                    .rows::<U>()?
                    .iter()
                    .filter_map(|row| to.__values(row))
                    .collect();
                for value in data
                    .rows::<T>()?
                    .iter()
                    .filter_map(|row| from.__values(row))
                {
                    if !targets.contains(&value) {
                        return Err(ExecutionError::ForeignKeyViolation(name));
                    }
                }
                Ok(())
            }),
        });
    }

    fn register_unique<T: Table>(
        &mut self,
        name: &'static str,
        columns: Vec<(usize, &'static str)>,
    ) {
        self.0.push(Constraint {
            name,
            local: Columns::new::<T>(columns.iter().map(|(_, name)| *name).collect()),
            kind: Kind::Unique,
            validate: Box::new(move |data| {
                let mut keys = HashSet::new();
                let rows = data.rows::<T>()?;
                for row in rows.iter() {
                    let values = row.get::<EncodedRow>();
                    let key = columns.iter().map(|&(index, _)| &values[index]);
                    if key.clone().all(|value| !value.is_null())
                        && !keys.insert(key.collect::<Vec<_>>())
                    {
                        return Err(ExecutionError::UniqueViolation(name));
                    }
                }
                Ok(())
            }),
        });
    }

    fn register_check<T: Table>(&mut self, name: &'static str, condition: Expr<T, impl Predicate>) {
        self.0.push(Constraint {
            name,
            local: Columns::new::<T>(condition.check_columns.clone()),
            kind: Kind::Check {
                parameters: !condition.layouts.is_empty(),
                fingerprints: condition.fingerprints.clone(),
            },
            validate: Box::new(move |data| {
                let params = EncodedParams::Scalars(Vec::new());
                for row in data.rows::<T>()?.iter() {
                    if condition.evaluate(row, &params)?.__into_truth() == Some(false) {
                        return Err(ExecutionError::CheckViolation(name));
                    }
                }
                Ok(())
            }),
        });
    }
}

impl Constraints {
    pub(crate) fn validate_schema<S: Schema>(&self) -> Result<(), SchemaError> {
        if !crate::membership::unique_tables::<S>() {
            return Err(SchemaError::DuplicateTable);
        }
        let mut keys = HashSet::new();
        let mut checks = HashSet::new();
        for constraint in &self.0 {
            let name = constraint.name;
            if !crate::membership::contains_table::<S>(constraint.local.table) {
                return Err(SchemaError::ConstraintTableMissing(name));
            }
            match &constraint.kind {
                Kind::Unique => {
                    if !constraint.local.valid_key() {
                        return Err(SchemaError::RepeatedKeyColumn(name));
                    }
                    let mut columns = constraint.local.names.clone();
                    columns.sort_unstable();
                    if !keys.insert((constraint.local.table, columns)) {
                        return Err(SchemaError::DuplicateConstraint(name));
                    }
                }
                Kind::Foreign { target, primary } => {
                    if !crate::membership::contains_table::<S>(target.table) {
                        return Err(SchemaError::ConstraintTableMissing(name));
                    }
                    if !constraint.local.valid_key() || !target.valid_key() {
                        return Err(SchemaError::RepeatedKeyColumn(name));
                    }
                    if !primary
                        && !self.0.iter().any(|candidate| {
                            matches!(candidate.kind, Kind::Unique)
                                && candidate.local.same_key(target)
                        })
                    {
                        return Err(SchemaError::ForeignTargetNotUnique(name));
                    }
                }
                Kind::Check {
                    parameters: true, ..
                } => {
                    return Err(SchemaError::CheckUsesParams(name));
                }
                Kind::Check {
                    fingerprints: Some(ids),
                    ..
                } => {
                    let program = CheckProgram::new(&ids.logical);
                    if let Some(fingerprint) = program.fingerprint()
                        && !checks.insert((constraint.local.table, fingerprint))
                    {
                        return Err(SchemaError::DuplicateConstraint(name));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn definitions(
        &self,
        tables: &[StoredTable],
        versioned: bool,
    ) -> Result<Vec<ConstraintDefinition>, SchemaError> {
        let table = |id: TypeId| {
            tables
                .iter()
                .find(|table| table.id == id)
                .map(|table| table.definition.name.clone())
        };
        let column_names = |columns: &Columns| {
            columns
                .names
                .iter()
                .map(|name| if versioned { logical_name(name) } else { name }.to_string())
                .collect::<Vec<_>>()
        };
        let mut definitions = Vec::new();
        for constraint in &self.0 {
            let missing_table = || SchemaError::ConstraintTableMissing(constraint.name);
            let table_name = table(constraint.local.table).ok_or_else(missing_table)?;
            let kind = match &constraint.kind {
                Kind::Unique => ConstraintKind::Unique,
                Kind::Foreign { target, .. } => ConstraintKind::Foreign {
                    table: table(target.table).ok_or_else(missing_table)?,
                    columns: column_names(target),
                },
                Kind::Check { fingerprints, .. } => {
                    let ids = fingerprints
                        .as_ref()
                        .ok_or(SchemaError::UnsupportedPersistentCheck(constraint.name))?;
                    let program = versioned.then(|| CheckProgram::new(&ids.logical));
                    let fingerprint = program
                        .as_ref()
                        .and_then(CheckProgram::fingerprint)
                        .unwrap_or(ids.legacy);
                    ConstraintKind::Check {
                        fingerprint,
                        program,
                    }
                }
            };
            let mut columns = column_names(&constraint.local);
            if matches!(constraint.kind, Kind::Unique) {
                columns.sort_unstable();
            }
            if matches!(constraint.kind, Kind::Check { .. }) {
                if versioned {
                    columns.sort_unstable();
                } else {
                    columns.clear();
                }
            }
            let mut definition = ConstraintDefinition {
                table: table_name,
                columns,
                kind,
            };
            if versioned {
                definition.canonicalize_foreign_pairs();
            }
            definitions.push(definition);
        }
        definitions.sort_by(ConstraintDefinition::compare);
        Ok(definitions)
    }

    pub(crate) fn validate_data(
        &self,
        data: &Data,
        changed: TypeId,
        deps: &mut HashSet<TypeId>,
    ) -> Result<(), ExecutionError> {
        for constraint in &self.0 {
            if constraint.local.table == changed
                || matches!(&constraint.kind, Kind::Foreign { target, .. } if target.table == changed)
            {
                deps.insert(constraint.local.table);
                if let Kind::Foreign { target, .. } = &constraint.kind {
                    deps.insert(target.table);
                }
                (constraint.validate)(data)?;
            }
        }
        Ok(())
    }

    pub(crate) fn write_dependencies(&self, table: TypeId) -> impl Iterator<Item = TypeId> {
        self.0.iter().filter_map(move |constraint| {
            let Kind::Foreign { target, .. } = &constraint.kind else {
                return None;
            };
            if constraint.local.table == table {
                Some(target.table)
            } else if target.table == table {
                Some(constraint.local.table)
            } else {
                None
            }
        })
    }

    pub(crate) fn validate_all(&self, data: &Data) -> Result<(), ExecutionError> {
        for constraint in &self.0 {
            (constraint.validate)(data)?;
        }
        Ok(())
    }
}
