use std::{any::TypeId, collections::HashSet, hash::Hash};

use crate::{
    Column, EncodedParams, EvalRow, ExecutionError, Expr, Predicate, ScalarValue, Schema,
    SchemaError, Table,
    database::Data,
    expression::{CheckProgram, Fingerprints},
    persistent::{ConstraintDefinition, ConstraintKind, StoredTable},
    schema::logical_name,
};

mod sealed {
    pub trait Key<T> {}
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
        vec![self.name]
    }

    fn __values(&self, row: &EvalRow) -> Option<Self::Values> {
        self.get(row.get()).__as_value().cloned()
    }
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
    ordered: Vec<&'static str>,
}

impl Columns {
    fn new<T: Table>(mut names: Vec<&'static str>) -> Self {
        let ordered = names.clone();
        names.sort_unstable();
        Self {
            table: TypeId::of::<T>(),
            names,
            ordered,
        }
    }

    fn same_key(&self, other: &Self) -> bool {
        self.table == other.table && self.names == other.names
    }

    fn has_duplicate(&self) -> bool {
        self.names.windows(2).any(|pair| pair[0] == pair[1])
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

/// Typed UNIQUE, foreign-key, and CHECK declarations for a schema.
///
/// Pass a function that returns this registry to
/// `#[vitreon(constraints = function)]` on a derived [`Schema`]. Ordinary
/// primary keys are declared on the table fields. Every mutation validates
/// affected constraints on its complete candidate set.
#[derive(Default)]
pub struct Constraints(Vec<Constraint>);

impl Constraints {
    /// Start with no additional constraints.
    pub fn new() -> Self {
        Self::default()
    }

    /// Require that fully non-null keys occur at most once.
    pub fn unique<T: Table>(mut self, name: &'static str, key: impl Key<T>) -> Self {
        self.0.push(Constraint {
            name,
            local: Columns::new::<T>(key.__columns()),
            kind: Kind::Unique,
            validate: Box::new(move |data| {
                let mut keys = HashSet::new();
                for value in data.rows::<T>()?.iter().filter_map(|row| key.__values(row)) {
                    if !keys.insert(value) {
                        return Err(ExecutionError::UniqueViolation(name));
                    }
                }
                Ok(())
            }),
        });
        self
    }

    /// Reference a primary or unique key with the same non-null component types.
    ///
    /// MATCH SIMPLE permits a referencing key with any NULL component.
    /// Updates and deletes that leave a dangling reference fail.
    pub fn foreign_key<T, U, K, Target>(mut self, name: &'static str, from: K, to: Target) -> Self
    where
        T: Table,
        U: Table,
        K: Key<T>,
        Target: Key<U, Values = K::Values>,
    {
        let target = Columns::new::<U>(to.__columns());
        let primary = target.same_key(&Columns::new::<U>(U::__primary_key_columns().to_vec()));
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
        self
    }

    /// Require a row predicate to evaluate to TRUE or UNKNOWN.
    ///
    /// A schema predicate uses columns and literals and has no bound parameters.
    pub fn check<T: Table>(
        mut self,
        name: &'static str,
        condition: Expr<T, impl Predicate>,
    ) -> Self {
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
        self
    }

    pub(crate) fn validate_schema<S: Schema>(&self) -> Result<(), SchemaError> {
        let mut names = HashSet::new();
        for constraint in &self.0 {
            let name = constraint.name;
            if !names.insert(name) {
                return Err(SchemaError::DuplicateConstraint(name));
            }
            if !S::__table_ids().contains(&constraint.local.table) {
                return Err(SchemaError::ConstraintTableMissing(name));
            }
            if constraint.local.has_duplicate() {
                return Err(SchemaError::RepeatedKeyColumn(name));
            }
            match &constraint.kind {
                Kind::Foreign { target, primary } => {
                    if !S::__table_ids().contains(&target.table) {
                        return Err(SchemaError::ConstraintTableMissing(name));
                    }
                    if target.has_duplicate() {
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
                } => return Err(SchemaError::CheckUsesParams(name)),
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
                .ordered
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
            if matches!(constraint.kind, Kind::Check { .. }) {
                if versioned {
                    columns.sort_unstable();
                } else {
                    columns.clear();
                }
            }
            definitions.push(ConstraintDefinition {
                name: constraint.name.to_owned(),
                table: table_name,
                columns,
                kind,
            });
        }
        definitions.sort_by(|a, b| a.name.cmp(&b.name));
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
