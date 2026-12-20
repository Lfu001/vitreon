use std::{
    any::TypeId,
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
};

use serde::{Deserialize, Serialize};
mod encoding;
mod lock;
mod plan;
mod references;
mod transform;

pub(crate) use encoding::Encoding;
pub(crate) use plan::MigrationStep;
pub use plan::{MigrationPlan, MigrationPlanDraft, MigrationRequest, MigrationStatus};
use references::{ColumnSource, TableSource};
pub use references::{HistoricalColumn, HistoricalTable};
use transform::TransformSpec;
pub use transform::{
    RegisteredTransformInput, RegisteredTransformOutput, Transform, TransformBuilder,
    TransformContext, TransformError, TransformHandles, TransformInput, TransformLimits,
    TransformOutput, TransformRows, TransformWrite,
};

use crate::{
    Column, Expr, Predicate, ScalarValue, Schema, SchemaError, StoredTable, Table, Uuid,
    expression::CheckProgram,
    persistent::{ConstraintDefinition, ConstraintKind, Layout, duplicate_logical_name},
    persistent_scalar::{self, ScalarType, Value},
    schema::logical_name,
};

/// The identity of a table or column within a schema lineage.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectId([u8; 32]);

impl ObjectId {
    /// Return the full identifier, suitable for recording outside the database.
    pub const fn to_bytes(self) -> [u8; 32] {
        self.0
    }
}

/// A specific schema version in one unbranched history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaPoint {
    lineage: [u8; 16],
    version: u64,
    record: [u8; 32],
}

impl SchemaPoint {
    /// Return the lineage fixed at the start of this history.
    pub fn lineage(self) -> Uuid {
        Uuid::from_bytes(self.lineage)
    }

    /// Return the application version declared at this point.
    pub const fn version(self) -> u64 {
        self.version
    }

    /// Return the identifier of the canonical history up to this point.
    pub const fn history_id(self) -> [u8; 32] {
        self.record
    }
}

/// An invalid schema history declaration.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum HistoryError {
    /// The lineage must be a UUIDv4 generated once for this schema family.
    #[error("a schema lineage must use a UUIDv4")]
    InvalidLineage,
    /// Each migration's version must be greater than its predecessor's.
    #[error("schema versions must strictly increase")]
    VersionOrder,
    /// The schema cannot be encoded.
    #[error(transparent)]
    Schema(#[from] crate::SchemaError),
    /// An operation references an absent, incompatible, or already used object.
    #[error("invalid migration operation at position {0}")]
    InvalidOperation(usize),
    /// The declared operations do not produce the complete destination schema.
    #[error("migration operations do not produce the destination schema")]
    DestinationMismatch,
    /// Two creation sites or history records produced the same identifier.
    #[error("schema history identifier collision")]
    IdentityCollision,
    /// The generated history lock has an invalid header or descriptor.
    #[error("invalid schema history lock")]
    InvalidLock,
    /// A historical name or scalar type is absent at the selected point.
    #[error("unknown or incompatible historical schema reference")]
    InvalidReference,
    /// An existing lock is absent from the start of the proposed history.
    #[error("the proposed history changes records fixed by the existing lock")]
    RewrittenHistory,
    /// A transform registration is duplicated or binds a different execution schema.
    #[error("a transform must have one registration at the declared schema point")]
    TransformRegistration,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LogicalTable {
    #[serde(deserialize_with = "lock::unique_map")]
    pub(crate) columns: BTreeMap<String, ScalarType>,
    pub(crate) key: Vec<String>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct LogicalSchema {
    #[serde(deserialize_with = "lock::unique_map")]
    tables: BTreeMap<String, LogicalTable>,
    constraints: Vec<ConstraintDefinition>,
}

impl LogicalSchema {
    fn from_layout(layout: &Layout) -> Result<Self, SchemaError> {
        let mut tables = BTreeMap::new();
        for table in &layout.tables {
            let name = logical_name(&table.definition.name);
            if tables.contains_key(name) {
                return Err(SchemaError::DuplicateTableName(name.to_owned()));
            }
            tables.insert(name.to_owned(), table.definition.logical()?);
        }
        Ok(Self {
            tables,
            constraints: layout.definition.constraints.clone(),
        })
    }

    fn valid_constraints(&self) -> bool {
        if duplicate_logical_name(self.tables.keys().map(String::as_str)).is_some()
            || self.tables.values().any(|table| {
                duplicate_logical_name(table.columns.keys().map(String::as_str)).is_some()
            })
        {
            return false;
        }
        let primary = self
            .tables
            .iter()
            .filter(|(_, table)| !table.key.is_empty())
            .map(|(name, table)| (name.as_str(), sorted_key(&table.key)));
        let unique = self
            .constraints
            .iter()
            .filter(|constraint| {
                matches!(constraint.kind, ConstraintKind::Unique) && !constraint.columns.is_empty()
            })
            .map(|constraint| (constraint.table.as_str(), sorted_key(&constraint.columns)));
        let keys: HashSet<_> = primary.chain(unique).collect();
        if !self
            .constraints
            .windows(2)
            .all(|pair| pair[0].compare(&pair[1]).is_lt())
        {
            return false;
        }
        self.constraints.iter().all(|constraint| {
            let Some(local) = self.tables.get(&constraint.table) else {
                return false;
            };
            if !local.contains_key_columns(&constraint.columns) {
                return false;
            }
            match &constraint.kind {
                ConstraintKind::Foreign { table, columns } => {
                    let Some(target) = self.tables.get(table) else {
                        return false;
                    };
                    !columns.is_empty()
                        && constraint.columns.len() == columns.len()
                        && constraint.columns.is_sorted()
                        && target.contains_key_columns(columns)
                        && keys.contains(&(table.as_str(), sorted_key(columns)))
                        && constraint
                            .columns
                            .iter()
                            .zip(columns)
                            .all(|(from, to)| local.columns[from].same_kind(target.columns[to]))
                }
                ConstraintKind::Check {
                    fingerprint,
                    program,
                } => program.as_ref().is_some_and(|program| {
                    program.fingerprint() == Some(*fingerprint)
                        && !program.uses_parameters()
                        && program
                            .column_types()
                            .all(|(column, ty)| local.columns.get(column) == Some(&ty))
                        && program
                            .columns()
                            .into_iter()
                            .eq(constraint.columns.iter().map(String::as_str))
                }),
                ConstraintKind::Unique => !constraint.columns.is_empty(),
            }
        })
    }
}

impl LogicalTable {
    fn contains_key_columns(&self, columns: &[String]) -> bool {
        let mut names = HashSet::new();
        columns
            .iter()
            .all(|column| self.columns.contains_key(column) && names.insert(column))
    }
}

fn unique_key(
    table: impl Into<String>,
    columns: impl IntoIterator<Item = impl Into<String>>,
) -> ConstraintDefinition {
    let mut columns: Vec<_> = columns.into_iter().map(Into::into).collect();
    columns.sort_unstable();
    ConstraintDefinition {
        table: table.into(),
        columns,
        kind: ConstraintKind::Unique,
    }
}

fn foreign_key(
    table: impl Into<String>,
    columns: impl IntoIterator<Item = impl Into<String>>,
    target: impl Into<String>,
    target_columns: impl IntoIterator<Item = impl Into<String>>,
) -> ConstraintDefinition {
    let mut definition = ConstraintDefinition {
        table: table.into(),
        columns: columns.into_iter().map(Into::into).collect(),
        kind: ConstraintKind::Foreign {
            table: target.into(),
            columns: target_columns.into_iter().map(Into::into).collect(),
        },
    };
    definition.canonicalize_foreign_pairs();
    definition
}

fn check_rule(
    table: impl Into<String>,
    condition: Expr<HistoricalRow, impl Predicate>,
) -> Option<ConstraintDefinition> {
    let program = CheckProgram::new(&condition.fingerprints?.logical);
    if program.uses_parameters() {
        return None;
    }
    Some(ConstraintDefinition {
        table: table.into(),
        columns: program
            .columns()
            .into_iter()
            .map(ToOwned::to_owned)
            .collect(),
        kind: ConstraintKind::Check {
            fingerprint: program.fingerprint()?,
            program: Some(program),
        },
    })
}

fn sorted_key(columns: &[String]) -> Vec<&str> {
    let mut names: Vec<_> = columns.iter().map(String::as_str).collect();
    names.sort_unstable();
    names
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct HistoryTable {
    pub(crate) id: ObjectId,
    #[serde(deserialize_with = "lock::unique_map")]
    pub(crate) columns: BTreeMap<String, ObjectId>,
}

/// A validated, append-only sequence of schema versions.
///
/// Build the root from the original Rust schema, then append explicit
/// [`Migration`] declarations. Bind the resulting descriptor to the latest
/// schema with `#[vitreon(history = function)]`. Generate a lock in the build
/// and have that function mount it once with [`SchemaHistory::from_lock`].
/// Creating and opening databases from a mounted lock does not replay history.
///
/// ```
/// use vitreon::{Migration, Schema, SchemaHistory, Table, Uuid};
///
/// #[derive(Table)]
/// struct OldStock {
///     available: i64,
/// }
/// #[derive(Schema)]
/// struct V1 {
///     stock: OldStock,
/// }
/// #[derive(Table)]
/// struct Stock {
///     on_hand: i64,
/// }
/// #[derive(Schema)]
/// struct V2 {
///     stock: Stock,
/// }
///
/// let lineage = Uuid::from_bytes([0, 0, 0, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 1]);
/// let first = SchemaHistory::initial::<V1>(lineage, 1)?;
/// let root_lock = first.initialize_lock::<V1>()?;
/// let next = Migration::after(first, 2)
///     .rename_column(OldStock::available, "on_hand")
///     .finish::<V2>()?;
/// let bytes = next.update_lock::<V2>(&root_lock)?;
/// # assert!(!bytes.is_empty());
/// # Ok::<(), vitreon::HistoryError>(())
/// ```
#[derive(Clone)]
pub struct SchemaHistory {
    point: SchemaPoint,
    parent: Option<[u8; 32]>,
    logical: LogicalSchema,
    pub(crate) tables: BTreeMap<String, HistoryTable>,
    bindings: HashMap<TypeId, String>,
    objects: HashSet<ObjectId>,
    records: HashSet<[u8; 32]>,
    created: Vec<ObjectId>,
    bytes: Cow<'static, [u8]>,
    body_hash: [u8; 32],
    builder_hash: Option<blake3::Hasher>,
}

impl SchemaHistory {
    /// Freeze `S` as the first schema of a lineage.
    ///
    /// Keep the initial definition and the UUIDv4 with the application
    /// sources. Reuse them across builds, databases, and hosts.
    pub fn initial<S: Schema>(lineage: Uuid, version: u64) -> Result<Self, HistoryError> {
        let lineage = lineage.to_bytes();
        if lineage[6] >> 4 != 4 || lineage[8] >> 6 != 2 {
            return Err(HistoryError::InvalidLineage);
        }
        let layout = Layout::unbound::<S>(&crate::membership::constraints::<S>(), true)?;
        let logical = LogicalSchema::from_layout(&layout)?;
        let mut record = Encoding::new(b"vitreon.schema.root.v1");
        record.raw(&lineage);
        record.u64(version);
        record.u64(logical.tables.len() as u64);
        for (name, table) in &logical.tables {
            record.string(name);
            record.table(table);
        }
        record.constraints(&logical.constraints);
        let point = SchemaPoint {
            lineage,
            version,
            record: record.digest(),
        };
        let mut history = Self {
            point,
            parent: None,
            logical,
            bindings: bindings(&layout),
            tables: BTreeMap::new(),
            objects: HashSet::new(),
            records: HashSet::from([point.record]),
            created: Vec::new(),
            bytes: Cow::Owned(Vec::new()),
            body_hash: [0; 32],
            builder_hash: Some(blake3::Hasher::new()),
        };
        for (position, (name, definition)) in history.logical.tables.clone().into_iter().enumerate()
        {
            let table = history.create_table(position, &definition)?;
            history.tables.insert(name, table);
        }
        history.push_record(record, Vec::new(), &[]);
        Ok(history)
    }

    /// Return the current version and history identity.
    pub const fn point(&self) -> SchemaPoint {
        self.point
    }

    /// Verify the fully derived history tip against the current Rust schema.
    pub fn verify_schema<S: Schema>(&self) -> Result<(), HistoryError> {
        let layout = Layout::unbound::<S>(&crate::membership::constraints::<S>(), true)?;
        if self.matches(&layout) {
            Ok(())
        } else {
            Err(HistoryError::DestinationMismatch)
        }
    }

    pub(crate) fn matches(&self, layout: &Layout) -> bool {
        LogicalSchema::from_layout(layout).is_ok_and(|logical| self.logical == logical)
    }

    pub(crate) fn storage_definition(&self) -> crate::persistent::SchemaDefinition {
        crate::persistent::SchemaDefinition::versioned(
            &self.logical.tables,
            &self.logical.constraints,
        )
    }

    pub(crate) fn is_extension_of(&self, previous: &Self) -> bool {
        self.point.lineage == previous.point.lineage
            && self.parent == Some(previous.point.record)
            && self.bytes.starts_with(&previous.bytes)
    }

    pub(crate) fn changes_from(&self, previous: &Self, changed: &mut HashSet<ObjectId>) {
        for (current, other) in [(self, previous), (previous, self)] {
            for (name, table) in &current.tables {
                let same = other.tables.get(name).is_some_and(|old| {
                    table.id == old.id
                        && table.columns == old.columns
                        && current.logical.tables[name] == other.logical.tables[name]
                });
                if !same {
                    changed.insert(table.id);
                }
            }
            for constraint in &current.logical.constraints {
                if !other.logical.constraints.contains(constraint) {
                    changed.insert(current.tables[&constraint.table].id);
                    if let ConstraintKind::Foreign { table, .. } = &constraint.kind {
                        // A write to either end observes this constraint.
                        changed.insert(current.tables[table].id);
                    }
                }
            }
        }
    }

    pub(crate) fn include_constraint_dependencies(&self, affected: &mut HashSet<ObjectId>) {
        loop {
            let before = affected.len();
            for constraint in &self.logical.constraints {
                if let ConstraintKind::Foreign { table, .. } = &constraint.kind {
                    let local = self.tables[&constraint.table].id;
                    let remote = self.tables[table].id;
                    if affected.contains(&local) || affected.contains(&remote) {
                        affected.extend([local, remote]);
                    }
                }
            }
            if affected.len() == before {
                break;
            }
        }
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn body_hash(&self) -> [u8; 32] {
        self.body_hash
    }

    pub(crate) fn body_is_valid(&self) -> bool {
        self.builder_hash.is_some() || blake3::hash(&self.bytes).as_bytes() == &self.body_hash
    }

    pub(crate) fn copy_verified_body(&self, output: &mut Vec<u8>) -> bool {
        if self.builder_hash.is_some() {
            output.extend(self.bytes.as_ref());
            return true;
        }
        let mut hasher = blake3::Hasher::new();
        for chunk in self.bytes.chunks(65_536) {
            let start = output.len();
            output.extend(chunk);
            hasher.update(&output[start..]);
        }
        hasher.finalize().as_bytes() == &self.body_hash
    }

    pub(crate) fn validate_records(&self) -> Result<(), HistoryError> {
        if self.builder_hash.is_some() {
            Ok(())
        } else {
            self.clone().resume_builder()
        }
    }

    pub(crate) fn fingerprint(&self) -> [u8; 32] {
        let mut out = Encoding::new(b"vitreon.schema.descriptor.v1");
        out.raw(&self.point.lineage);
        out.u64(self.point.version);
        out.raw(&self.point.record);
        if let Some(parent) = self.parent {
            out.tag(1);
            out.raw(&parent);
        } else {
            out.tag(0);
        }
        out.u64(self.tables.len() as u64);
        for (name, table) in &self.tables {
            out.string(name);
            out.raw(&table.id.0);
            out.table(&self.logical.tables[name]);
            for id in table.columns.values() {
                out.raw(&id.0);
            }
        }
        out.constraints(&self.logical.constraints);
        out.digest()
    }

    fn valid_descriptor(&self, digest: [u8; 32]) -> bool {
        if self.point.lineage[6] >> 4 != 4
            || self.point.lineage[8] >> 6 != 2
            || !self.tables.keys().eq(self.logical.tables.keys())
            || !self.logical.valid_constraints()
            || self.logical.tables.values().any(|table| {
                !table
                    .key
                    .iter()
                    .all(|column| table.columns.contains_key(column))
            })
        {
            return false;
        }
        let mut objects = HashSet::new();
        for (name, table) in &self.tables {
            if !objects.insert(table.id)
                || !table
                    .columns
                    .keys()
                    .eq(self.logical.tables[name].columns.keys())
                || !table.columns.values().all(|&id| objects.insert(id))
            {
                return false;
            }
        }
        self.fingerprint() == digest
    }

    fn push_record(
        &mut self,
        record: Encoding,
        fills: Vec<(ObjectId, Value)>,
        transforms: &[TransformSpec],
    ) {
        let length = (record.0.len() as u64).to_le_bytes();
        let creations = (self.created.len() as u64).to_le_bytes();
        let descriptor = self.fingerprint();
        let bytes = self.bytes.to_mut();
        let start = bytes.len();
        bytes.extend(length);
        bytes.extend(record.0);
        bytes.extend(creations);
        for id in self.created.drain(..) {
            bytes.extend(id.0);
        }
        let fills = if transforms.is_empty() {
            serde_json::to_vec(&fills)
        } else {
            serde_json::to_vec(&(fills, transforms))
        }
        .expect("migration data bindings are serializable");
        let fill_len = (fills.len() as u64).to_le_bytes();
        bytes.extend(fill_len);
        bytes.extend(fills);
        bytes.extend(fill_len);
        bytes.extend(descriptor);
        let hasher = self.builder_hash.as_mut().expect("history builder");
        hasher.update(&bytes[start..]);
        self.body_hash = *hasher.finalize().as_bytes();
    }

    fn new_object(
        &mut self,
        kind: u8,
        position: usize,
        child: usize,
    ) -> Result<ObjectId, HistoryError> {
        let mut input = Encoding::new(b"vitreon.schema.object.v1");
        input.raw(&self.point.lineage);
        input.raw(&self.point.record);
        input.tag(kind);
        input.u64(position as u64);
        input.u64(child as u64);
        let id = ObjectId(input.digest());
        if !self.objects.insert(id) {
            return Err(HistoryError::IdentityCollision);
        }
        self.created.push(id);
        Ok(id)
    }

    fn create_table(
        &mut self,
        position: usize,
        definition: &LogicalTable,
    ) -> Result<HistoryTable, HistoryError> {
        let id = self.new_object(0, position, 0)?;
        let columns = definition
            .columns
            .keys()
            .enumerate()
            .map(|(child, name)| {
                self.new_object(1, position, child)
                    .map(|id| (name.clone(), id))
            })
            .collect::<Result<_, _>>()?;
        Ok(HistoryTable { id, columns })
    }
}

fn bindings(layout: &Layout) -> HashMap<TypeId, String> {
    layout
        .tables
        .iter()
        .map(|table| (table.id, table.definition.name.clone()))
        .collect()
}

enum Change {
    RenameTable(TableSource, String),
    DropTable(TableSource),
    AddTable(TypeId),
    CreateTable(String, Option<LogicalTable>),
    RenameColumn(ColumnSource, ScalarType, String),
    DropColumn(ColumnSource, ScalarType),
    AddColumn(TypeId, &'static str, ScalarType, Value),
    AddHistoricalColumn(HistoricalTable, String, ScalarType, Value),
    AddColumnTo(String, String, ScalarType, Value),
    AddConstraint(Option<ConstraintDefinition>),
    DropConstraint(Option<ConstraintDefinition>),
}

/// An ordered series of explicit operations after a verified history point.
///
/// Finish the declaration against the new Rust schema to validate its entire
/// logical structure and derive the next history descriptor.
pub struct Migration {
    previous: SchemaHistory,
    version: u64,
    changes: Vec<Change>,
    transforms: Vec<(TransformSpec, LogicalSchema)>,
}

/// The row of a historical CHECK declaration.
///
/// Use [`Migration::check_column`] to build its typed expressions.
pub enum HistoricalRow {}

impl Migration {
    /// Start a migration after the current point in `previous`.
    pub fn after(previous: SchemaHistory, version: u64) -> Self {
        Self {
            previous,
            version,
            changes: Vec::new(),
            transforms: Vec::new(),
        }
    }

    /// Declare a registered transform to run after the version's schema changes.
    ///
    /// Multiple transforms run in declaration order. The stable key, contract,
    /// and position are part of the append-only history. The function itself
    /// is supplied when constructing a [`MigrationPlan`].
    pub fn transform<S: Schema>(mut self, transform: &Transform<S>) -> Self {
        self.transforms.push((
            transform.registration.spec.clone(),
            transform.logical.clone(),
        ));
        self
    }

    /// Rename a table from the predecessor schema, keeping its identity and rows.
    pub fn rename_table<T: Table>(mut self, name: impl Into<String>) -> Self {
        self.changes.push(Change::RenameTable(
            TableSource::Rust(TypeId::of::<T>()),
            name.into(),
        ));
        self
    }

    /// Drop a table from the predecessor schema and discard its rows.
    pub fn drop_table<T: Table>(mut self) -> Self {
        self.changes
            .push(Change::DropTable(TableSource::Rust(TypeId::of::<T>())));
        self
    }

    /// Rename a table using a reference derived from the predecessor history.
    pub fn rename_historical_table(
        mut self,
        table: HistoricalTable,
        name: impl Into<String>,
    ) -> Self {
        self.changes.push(Change::RenameTable(
            TableSource::History(table),
            name.into(),
        ));
        self
    }

    /// Drop a table using a reference derived from the predecessor history.
    pub fn drop_historical_table(mut self, table: HistoricalTable) -> Self {
        self.changes
            .push(Change::DropTable(TableSource::History(table)));
        self
    }

    /// Create an empty table declared in the destination schema.
    pub fn add_table<T: Table>(mut self) -> Self {
        self.changes.push(Change::AddTable(TypeId::of::<T>()));
        self
    }

    /// Create an empty table from an explicit table name and row definition.
    ///
    /// The row definition belongs to the recorded operation and can be used
    /// when deriving an intermediate version without a full Rust schema.
    pub fn create_table<T: Table>(mut self, name: &'static str) -> Self {
        let definition = StoredTable::__new::<T>(name);
        self.changes.push(Change::CreateTable(
            name.to_owned(),
            definition.and_then(|table| table.definition.logical().ok()),
        ));
        self
    }

    /// Rename a predecessor column, preserving its identity and values.
    pub fn rename_column<V: ScalarValue>(
        mut self,
        column: impl Into<HistoricalColumn<V>>,
        name: impl Into<String>,
    ) -> Self {
        self.changes.push(Change::RenameColumn(
            column.into().source,
            persistent_scalar::scalar_type::<V>(),
            name.into(),
        ));
        self
    }

    /// Drop a predecessor column outside its primary key and discard its values.
    pub fn drop_column<V: ScalarValue>(mut self, column: impl Into<HistoricalColumn<V>>) -> Self {
        self.changes.push(Change::DropColumn(
            column.into().source,
            persistent_scalar::scalar_type::<V>(),
        ));
        self
    }

    /// Add a destination column, filling existing rows with a typed value.
    pub fn add_column<T: Table, V: ScalarValue>(mut self, column: Column<T, V>, fill: V) -> Self {
        self.changes.push(Change::AddColumn(
            TypeId::of::<T>(),
            logical_name(column.name()),
            persistent_scalar::scalar_type::<V>(),
            persistent_scalar::encode(&fill),
        ));
        self
    }

    /// Add a typed column to a historical table and fill its existing rows.
    pub fn add_historical_column<V: ScalarValue>(
        mut self,
        table: HistoricalTable,
        name: impl Into<String>,
        fill: V,
    ) -> Self {
        self.changes.push(Change::AddHistoricalColumn(
            table,
            name.into(),
            persistent_scalar::scalar_type::<V>(),
            persistent_scalar::encode(&fill),
        ));
        self
    }

    /// Add a typed column to the table currently named `table` in this migration.
    ///
    /// The table can have been created by an earlier operation in the same
    /// migration. The fill value applies to any existing rows.
    pub fn add_column_to<V: ScalarValue>(
        mut self,
        table: impl Into<String>,
        name: impl Into<String>,
        fill: V,
    ) -> Self {
        self.changes.push(Change::AddColumnTo(
            table.into(),
            name.into(),
            persistent_scalar::scalar_type::<V>(),
            persistent_scalar::encode(&fill),
        ));
        self
    }

    /// Declare a new UNIQUE key on the named columns of a historical table.
    pub fn add_unique(
        mut self,
        table: impl Into<String>,
        columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.changes
            .push(Change::AddConstraint(Some(unique_key(table, columns))));
        self
    }

    /// Declare a foreign key with the local and target columns paired by position.
    /// Reordering the pairs together denotes the same foreign key.
    pub fn add_foreign_key(
        mut self,
        table: impl Into<String>,
        columns: impl IntoIterator<Item = impl Into<String>>,
        target: impl Into<String>,
        target_columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.changes.push(Change::AddConstraint(Some(foreign_key(
            table,
            columns,
            target,
            target_columns,
        ))));
        self
    }

    /// Type a column reference in a CHECK declaration recorded in a migration.
    ///
    /// Vitreon checks the column's name and scalar type against the table named
    /// by [`Self::add_check`] at the time the declaration is added.
    pub fn check_column<V: ScalarValue>(name: impl Into<String>) -> Expr<HistoricalRow, V> {
        Expr::historical_column(name.into())
    }

    /// Declare a new CHECK using typed historical column expressions.
    pub fn add_check(
        mut self,
        table: impl Into<String>,
        condition: Expr<HistoricalRow, impl Predicate>,
    ) -> Self {
        self.changes
            .push(Change::AddConstraint(check_rule(table, condition)));
        self
    }

    /// Drop the UNIQUE key covering the named columns of a historical table.
    pub fn drop_unique(
        mut self,
        table: impl Into<String>,
        columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.changes
            .push(Change::DropConstraint(Some(unique_key(table, columns))));
        self
    }

    /// Drop a foreign key identified by its local and target column pairs.
    /// The pairs may be supplied in any order.
    pub fn drop_foreign_key(
        mut self,
        table: impl Into<String>,
        columns: impl IntoIterator<Item = impl Into<String>>,
        target: impl Into<String>,
        target_columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.changes.push(Change::DropConstraint(Some(foreign_key(
            table,
            columns,
            target,
            target_columns,
        ))));
        self
    }

    /// Drop a CHECK identified by its predicate over a historical table.
    pub fn drop_check(
        mut self,
        table: impl Into<String>,
        condition: Expr<HistoricalRow, impl Predicate>,
    ) -> Self {
        self.changes
            .push(Change::DropConstraint(check_rule(table, condition)));
        self
    }

    /// Verify that the ordered changes result in the entire declared schema `S`.
    pub fn finish<S: Schema>(self) -> Result<SchemaHistory, HistoryError> {
        let layout = Layout::unbound::<S>(&crate::membership::constraints::<S>(), true)?;
        self.build(
            Some(LogicalSchema::from_layout(&layout)?),
            bindings(&layout),
        )
    }

    /// Derive a historical version entirely from the recorded changes.
    ///
    /// Use historical references for operations that need the predecessor.
    /// Operations that read a destination Rust declaration require [`Self::finish`].
    pub fn derive(self) -> Result<SchemaHistory, HistoryError> {
        self.build(None, HashMap::new())
    }

    fn build(
        self,
        destination: Option<LogicalSchema>,
        destination_bindings: HashMap<TypeId, String>,
    ) -> Result<SchemaHistory, HistoryError> {
        let Self {
            mut previous,
            version,
            changes,
            transforms,
        } = self;
        if version <= previous.point.version {
            return Err(HistoryError::VersionOrder);
        }
        previous.resume_builder()?;
        // A newly created object is referred to by its creation position until
        // all operations have been encoded and the record ID is available.
        let mut working = Working::new(&previous, destination.as_ref(), &destination_bindings);
        let domain: &[u8] = if transforms.is_empty() {
            b"vitreon.schema.migration.v1"
        } else {
            b"vitreon.schema.migration.v2"
        };
        let mut record = Encoding::new(domain);
        record.raw(&previous.point.record);
        record.u64(version);
        record.u64(changes.len() as u64);
        for (position, change) in changes.into_iter().enumerate() {
            working
                .apply(position, change, &mut record)
                .ok_or(HistoryError::InvalidOperation(position))?;
        }
        let logical = working.schema();
        if destination
            .as_ref()
            .is_some_and(|destination| destination != &logical)
            || !logical.valid_constraints()
        {
            return Err(HistoryError::DestinationMismatch);
        }
        let mut keys = HashSet::new();
        if transforms.iter().any(|(transform, schema)| {
            schema != &logical || !keys.insert((&transform.name, transform.version))
        }) {
            return Err(HistoryError::TransformRegistration);
        }
        let transforms: Vec<_> = transforms.into_iter().map(|(spec, _)| spec).collect();
        if !transforms.is_empty() {
            record.raw(&transform_contract(&transforms));
        }
        let next_tables = working.tables;
        let record_id = record.digest();
        if !previous.records.insert(record_id) {
            return Err(HistoryError::IdentityCollision);
        }
        previous.parent = Some(previous.point.record);
        previous.point.version = version;
        previous.point.record = record_id;
        previous.logical = logical;
        previous.bindings = destination_bindings;
        previous.tables.clear();
        let mut fills = Vec::new();
        for (name, table) in next_tables {
            let id = table.id.resolve(&mut previous, 0)?;
            let mut columns = BTreeMap::new();
            for (name, column) in table.columns {
                let id = column.id.resolve(&mut previous, 1)?;
                if let Some(value) = column.fill {
                    fills.push((id, value));
                }
                columns.insert(name, id);
            }
            previous.tables.insert(name, HistoryTable { id, columns });
        }
        previous.push_record(record, fills, &transforms);
        Ok(previous)
    }
}

fn transform_contract(transforms: &[TransformSpec]) -> [u8; 32] {
    let mut descriptor = Encoding::new(b"vitreon.migration.registry.v1");
    descriptor.u64(transforms.len() as u64);
    for transform in transforms {
        transform.encode(&mut descriptor);
    }
    descriptor.digest()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Identity {
    Existing(ObjectId),
    New(usize, usize),
}

impl Identity {
    fn encode(self, record: &mut Encoding) {
        match self {
            Self::Existing(id) => {
                record.tag(0);
                record.raw(&id.0);
            }
            Self::New(position, child) => {
                record.tag(1);
                record.u64(position as u64);
                record.u64(child as u64);
            }
        }
    }

    fn resolve(self, history: &mut SchemaHistory, kind: u8) -> Result<ObjectId, HistoryError> {
        match self {
            Self::Existing(id) => Ok(id),
            Self::New(position, child) => history.new_object(kind, position, child),
        }
    }
}

struct WorkingColumn {
    id: Identity,
    scalar: ScalarType,
    fill: Option<Value>,
}

struct WorkingTable {
    id: Identity,
    columns: BTreeMap<String, WorkingColumn>,
    key: Vec<String>,
}

struct Working<'a> {
    previous: &'a SchemaHistory,
    destination: Option<&'a LogicalSchema>,
    destination_bindings: &'a HashMap<TypeId, String>,
    tables: BTreeMap<String, WorkingTable>,
    constraints: Vec<ConstraintDefinition>,
}

impl<'a> Working<'a> {
    fn new(
        previous: &'a SchemaHistory,
        destination: Option<&'a LogicalSchema>,
        destination_bindings: &'a HashMap<TypeId, String>,
    ) -> Self {
        let tables = previous
            .logical
            .tables
            .iter()
            .map(|(name, definition)| {
                let ids = &previous.tables[name];
                let columns = definition
                    .columns
                    .iter()
                    .map(|(name, &scalar)| {
                        let id = Identity::Existing(ids.columns[name]);
                        (
                            name.clone(),
                            WorkingColumn {
                                id,
                                scalar,
                                fill: None,
                            },
                        )
                    })
                    .collect();
                let table = WorkingTable {
                    id: Identity::Existing(ids.id),
                    columns,
                    key: definition.key.clone(),
                };
                (name.clone(), table)
            })
            .collect();
        Self {
            previous,
            destination,
            destination_bindings,
            tables,
            constraints: previous.logical.constraints.clone(),
        }
    }

    fn schema(&self) -> LogicalSchema {
        LogicalSchema {
            tables: self
                .tables
                .iter()
                .map(|(name, table)| {
                    (
                        name.clone(),
                        LogicalTable {
                            columns: table
                                .columns
                                .iter()
                                .map(|(name, column)| (name.clone(), column.scalar))
                                .collect(),
                            key: table.key.clone(),
                        },
                    )
                })
                .collect(),
            constraints: self.constraints.clone(),
        }
    }

    fn predecessor_table(&self, source: TableSource) -> Option<(&str, &HistoryTable)> {
        let original = match source {
            TableSource::Rust(ty) => self.previous.tables.get(self.previous.bindings.get(&ty)?)?,
            TableSource::History(table) if table.point == self.previous.point => self
                .previous
                .tables
                .values()
                .find(|entry| entry.id == table.id)?,
            TableSource::History(_) => return None,
        };
        self.tables
            .iter()
            .find(|(_, table)| table.id == Identity::Existing(original.id))
            .map(|(name, _)| (name.as_str(), original))
    }

    fn predecessor_column(
        &self,
        source: ColumnSource,
        scalar: ScalarType,
    ) -> Option<(String, String)> {
        let (table, id) = match source {
            ColumnSource::Rust(ty, name) => {
                let (table, original) = self.predecessor_table(TableSource::Rust(ty))?;
                (table, *original.columns.get(logical_name(name))?)
            }
            ColumnSource::History(table, id) => {
                (self.predecessor_table(TableSource::History(table))?.0, id)
            }
        };
        let (column, _) = self.tables[table]
            .columns
            .iter()
            .find(|(_, column)| column.id == Identity::Existing(id) && column.scalar == scalar)?;
        Some((table.to_owned(), column.clone()))
    }

    fn apply(&mut self, at: usize, change: Change, record: &mut Encoding) -> Option<()> {
        match change {
            Change::RenameTable(ty, name) => {
                if name.is_empty() || self.tables.contains_key(&name) {
                    return None;
                }
                let previous = self.predecessor_table(ty)?.0.to_owned();
                let table = self.tables.remove(&previous)?;
                record.tag(0);
                table.id.encode(record);
                record.string(&name);
                for constraint in &mut self.constraints {
                    if constraint.table == previous {
                        constraint.table.clone_from(&name);
                    }
                    if let ConstraintKind::Foreign { table, .. } = &mut constraint.kind
                        && *table == previous
                    {
                        table.clone_from(&name);
                    }
                }
                self.constraints.sort_by(ConstraintDefinition::compare);
                self.tables.insert(name, table);
            }
            Change::DropTable(ty) => {
                let previous = self.predecessor_table(ty)?.0.to_owned();
                let table = self.tables.remove(&previous)?;
                record.tag(1);
                table.id.encode(record);
            }
            Change::AddTable(ty) => {
                let name = self.destination_bindings.get(&ty)?;
                let definition = self.destination?.tables[name].clone();
                self.add_table(name.clone(), definition, at, record)?;
            }
            Change::CreateTable(name, definition) => {
                self.add_table(name, definition?, at, record)?;
            }
            Change::RenameColumn(source, scalar, name) => {
                let (table, old_name) = self.predecessor_column(source, scalar)?;
                self.rename_constraint_columns(&table, &old_name, &name)?;
                let table = self.tables.get_mut(&table)?;
                if name.is_empty() || table.columns.contains_key(&name) {
                    return None;
                }
                let column = table.columns.remove(&old_name)?;
                record.tag(3);
                table.id.encode(record);
                column.id.encode(record);
                record.string(&name);
                for key in &mut table.key {
                    if *key == old_name {
                        key.clone_from(&name);
                    }
                }
                table.columns.insert(name, column);
            }
            Change::DropColumn(source, scalar) => {
                let (table, name) = self.predecessor_column(source, scalar)?;
                let table = self.tables.get_mut(&table)?;
                if table.key.contains(&name) {
                    return None;
                }
                let column = table.columns.remove(&name)?;
                record.tag(4);
                table.id.encode(record);
                column.id.encode(record);
            }
            Change::AddColumn(ty, name, scalar, fill) => {
                let name_in_schema = self.destination_bindings.get(&ty)?;
                let table = self.tables.get_mut(name_in_schema)?;
                if self.destination?.tables[name_in_schema].columns.get(name) != Some(&scalar) {
                    return None;
                }
                Self::add_column(table, name.to_owned(), scalar, fill, at, record)?;
            }
            Change::AddHistoricalColumn(table, name, scalar, fill) => {
                let target = self
                    .predecessor_table(TableSource::History(table))?
                    .0
                    .to_owned();
                Self::add_column(
                    self.tables.get_mut(&target)?,
                    name,
                    scalar,
                    fill,
                    at,
                    record,
                )?;
            }
            Change::AddColumnTo(table, name, scalar, fill) => {
                Self::add_column(self.tables.get_mut(&table)?, name, scalar, fill, at, record)?;
            }
            Change::AddConstraint(constraint) => {
                let constraint = constraint?;
                let position = self
                    .constraints
                    .binary_search_by(|existing| existing.compare(&constraint))
                    .err()?;
                let table = self.tables.get(&constraint.table)?;
                if !constraint
                    .columns
                    .iter()
                    .all(|name| table.columns.contains_key(name))
                {
                    return None;
                }
                if let ConstraintKind::Check { program, .. } = &constraint.kind
                    && !program.as_ref()?.column_types().all(|(name, ty)| {
                        table
                            .columns
                            .get(name)
                            .is_some_and(|column| column.scalar == ty)
                    })
                {
                    return None;
                }
                record.tag(6);
                table.id.encode(record);
                record.constraints(std::slice::from_ref(&constraint));
                self.constraints.insert(position, constraint);
            }
            Change::DropConstraint(constraint) => {
                let constraint = constraint?;
                let position = self
                    .constraints
                    .binary_search_by(|existing| existing.compare(&constraint))
                    .ok()?;
                self.constraints.remove(position);
                record.tag(7);
                record.constraints(std::slice::from_ref(&constraint));
            }
        }
        Some(())
    }

    fn rename_constraint_columns(&mut self, table: &str, old: &str, new: &str) -> Option<()> {
        let rename = |columns: &mut [String]| {
            for column in columns {
                if column == old {
                    *column = new.to_owned();
                }
            }
        };
        for constraint in &mut self.constraints {
            if constraint.table == table {
                rename(&mut constraint.columns);
                if let ConstraintKind::Check {
                    fingerprint,
                    program,
                } = &mut constraint.kind
                {
                    let program = program.as_mut()?;
                    program.rename_column(old, new);
                    *fingerprint = program.fingerprint()?;
                }
                if !matches!(constraint.kind, ConstraintKind::Foreign { .. }) {
                    constraint.columns.sort_unstable();
                }
            }
            if let ConstraintKind::Foreign {
                table: target,
                columns,
            } = &mut constraint.kind
                && target == table
            {
                rename(columns);
            }
            constraint.canonicalize_foreign_pairs();
        }
        self.constraints.sort_by(ConstraintDefinition::compare);
        Some(())
    }

    fn add_table(
        &mut self,
        name: String,
        definition: LogicalTable,
        at: usize,
        record: &mut Encoding,
    ) -> Option<()> {
        if name.is_empty() || self.tables.contains_key(&name) {
            return None;
        }
        record.tag(2);
        record.string(&name);
        record.table(&definition);
        let columns = definition
            .columns
            .into_iter()
            .enumerate()
            .map(|(child, (name, scalar))| {
                let column = WorkingColumn {
                    id: Identity::New(at, child),
                    scalar,
                    fill: None,
                };
                (name, column)
            })
            .collect();
        self.tables.insert(
            name,
            WorkingTable {
                id: Identity::New(at, 0),
                columns,
                key: definition.key,
            },
        );
        Some(())
    }

    fn add_column(
        table: &mut WorkingTable,
        name: String,
        scalar: ScalarType,
        fill: Value,
        at: usize,
        record: &mut Encoding,
    ) -> Option<()> {
        if name.is_empty() || table.columns.contains_key(&name) || !scalar.valid() {
            return None;
        }
        record.tag(5);
        table.id.encode(record);
        record.string(&name);
        scalar.encode_history(record);
        fill.encode_history(record);
        table.columns.insert(
            name,
            WorkingColumn {
                id: Identity::New(at, 0),
                scalar,
                fill: Some(fill),
            },
        );
        Some(())
    }
}
