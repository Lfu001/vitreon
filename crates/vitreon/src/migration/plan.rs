use std::{collections::HashSet, iter, sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};

use super::{Transform, transform::Registration};
use crate::{
    Constraints, MigrationError, ObjectId, Schema, SchemaHistory, SchemaPoint,
    persistent::{Layout, RequestId, random_id},
};

/// A verified, ordered interval of schema history to apply in one publication.
///
/// Add each strict successor in order. Each step binds its complete Rust
/// schema so Vitreon can validate the intermediate data before proceeding.
#[derive(Clone)]
pub struct MigrationPlan {
    pub(crate) source: Arc<SchemaHistory>,
    previous: Vec<MigrationStep>,
    destination: MigrationStep,
    pub(crate) wait: Duration,
    #[cfg(feature = "fault-injection")]
    pub(crate) observe_encoding: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// The starting point for a migration plan.
///
/// Add a verified successor before requesting migration.
///
/// ```compile_fail,E0308
/// use vitreon::{Admin, MigrationPlan, SchemaHistory};
///
/// async fn request(admin: &Admin, source: &SchemaHistory) {
///     let draft = MigrationPlan::from(source);
///     admin.request(&draft).await.unwrap();
/// }
/// ```
#[derive(Clone)]
pub struct MigrationPlanDraft {
    source: Arc<SchemaHistory>,
    wait: Duration,
}

#[derive(Clone)]
pub(crate) struct MigrationStep {
    pub(crate) layout: Arc<Layout>,
    pub(crate) constraints: Arc<Constraints>,
    pub(crate) transforms: Vec<Registration>,
}

impl MigrationStep {
    pub(crate) fn history(&self) -> &SchemaHistory {
        self.layout.history.expect("migration step is versioned")
    }

    fn next<S: Schema>(
        previous: &SchemaHistory,
        bindings: &[Transform<S>],
    ) -> Result<Self, MigrationError> {
        let constraints = Arc::new(crate::membership::constraints::<S>());
        let layout = Layout::new::<S>(&constraints)?;
        let history = layout.history.ok_or(MigrationError::HistoryMismatch)?;
        if !history.is_extension_of(previous) {
            return Err(MigrationError::HistoryMismatch);
        }
        history
            .validate_records()
            .map_err(|_| MigrationError::HistoryMismatch)?;
        let expected = history
            .migration_transforms(previous)
            .map_err(|_| MigrationError::HistoryMismatch)?;
        if expected.len() != bindings.len() {
            return Err(MigrationError::TransformRegistration);
        }
        let mut transforms = Vec::new();
        for contract in expected {
            let mut candidates = bindings.iter().filter(|binding| {
                binding.registration.spec == contract && binding.logical == history.logical
            });
            let Some(binding) = candidates.next() else {
                return Err(MigrationError::TransformRegistration);
            };
            if candidates.next().is_some() {
                return Err(MigrationError::TransformRegistration);
            }
            transforms.push(binding.registration.clone());
        }
        Ok(Self {
            layout: Arc::new(layout),
            constraints,
            transforms,
        })
    }
}

impl MigrationPlanDraft {
    /// Add the first version, which must extend the starting point directly.
    pub fn then<S: Schema>(self) -> Result<MigrationPlan, MigrationError> {
        self.then_with::<S>(&[])
    }

    /// Add the first version with its exact callback registrations.
    pub fn then_with<S: Schema>(
        self,
        bindings: &[Transform<S>],
    ) -> Result<MigrationPlan, MigrationError> {
        let destination = MigrationStep::next::<S>(&self.source, bindings)?;
        Ok(MigrationPlan {
            source: self.source,
            previous: Vec::new(),
            destination,
            wait: self.wait,
            #[cfg(feature = "fault-injection")]
            observe_encoding: None,
        })
    }

    /// Set the admission wait limit for the plan.
    pub fn wait_timeout(mut self, wait: Duration) -> Self {
        self.wait = wait;
        self
    }
}

impl MigrationPlan {
    /// Start a plan from a previously adopted schema history.
    pub fn from(source: &SchemaHistory) -> MigrationPlanDraft {
        MigrationPlanDraft {
            source: Arc::new(source.clone()),
            wait: Duration::from_secs(30),
        }
    }

    /// Add the next version, which must extend the previous point directly.
    pub fn then<S: Schema>(self) -> Result<Self, MigrationError> {
        self.then_with::<S>(&[])
    }

    /// Add the next version with its exact callback registrations.
    ///
    /// Missing, duplicate and incompatible registrations fail before the
    /// request can start. Runtime registrations may be supplied in any order.
    /// Callbacks run in the order fixed by the history.
    pub fn then_with<S: Schema>(
        mut self,
        bindings: &[Transform<S>],
    ) -> Result<Self, MigrationError> {
        let destination = MigrationStep::next::<S>(self.destination.history(), bindings)?;
        if destination.transforms.iter().any(|next| {
            self.steps()
                .flat_map(|step| &step.transforms)
                .any(|previous| {
                    previous.spec.name == next.spec.name
                        && previous.spec.version == next.spec.version
                })
        }) {
            return Err(MigrationError::TransformRegistration);
        }
        let previous = std::mem::replace(&mut self.destination, destination);
        self.previous.push(previous);
        Ok(self)
    }

    /// Limit time spent waiting for the migration gate and for existing users.
    ///
    /// The default is 30 seconds. This limit applies before transformation
    /// starts. Zero permits admission only when no wait is required.
    pub fn wait_timeout(mut self, wait: Duration) -> Self {
        self.wait = wait;
        self
    }

    pub(crate) fn destination(&self) -> &MigrationStep {
        &self.destination
    }

    pub(crate) fn steps(&self) -> impl Iterator<Item = &MigrationStep> {
        self.previous.iter().chain(iter::once(&self.destination))
    }

    pub(crate) fn table_sets(&self) -> (HashSet<ObjectId>, HashSet<ObjectId>) {
        let mut changed = HashSet::new();
        let mut affected = HashSet::new();
        let mut previous = self.source.as_ref();
        for step in self.steps() {
            let history = step.history();
            history.changes_from(previous, &mut changed);
            for transform in &step.transforms {
                affected.extend(
                    transform
                        .spec
                        .reads
                        .iter()
                        .map(|table| history.tables[table].id),
                );
                changed.extend(
                    transform
                        .spec
                        .writes
                        .iter()
                        .map(|table| history.tables[table].id),
                );
            }
            previous = history;
        }
        affected.extend(changed.iter().copied());
        loop {
            let before = affected.len();
            self.source.include_constraint_dependencies(&mut affected);
            for step in self.steps() {
                step.history()
                    .include_constraint_dependencies(&mut affected);
            }
            if affected.len() == before {
                return (changed, affected);
            }
        }
    }
}

/// A serializable token for one migration request on one database.
///
/// Store this token before starting migration. Use the original plan and token
/// to retry. Both endpoints include canonical history identifiers, binding
/// the token to the exact history interval even across a process restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationRequest {
    pub(crate) database: [u8; 16],
    source: SchemaPoint,
    destination: SchemaPoint,
    nonce: [u8; 16],
}

impl MigrationRequest {
    pub(crate) fn new(database: [u8; 16], plan: &MigrationPlan) -> Result<Self, MigrationError> {
        Ok(Self {
            database,
            source: plan.source.point(),
            destination: plan.destination().history().point(),
            nonce: random_id()?,
        })
    }

    /// Return the requested starting history point.
    pub const fn source(self) -> SchemaPoint {
        self.source
    }

    /// Return the requested destination history point.
    pub const fn destination(self) -> SchemaPoint {
        self.destination
    }

    pub(crate) fn receipt(self) -> [u8; 32] {
        let mut digest = blake3::Hasher::new();
        digest.update(b"vitreon.migration.request.v1");
        digest.update(&self.database);
        digest.update(&self.source.lineage);
        digest.update(&self.source.version.to_le_bytes());
        digest.update(&self.source.record);
        digest.update(&self.destination.lineage);
        digest.update(&self.destination.version.to_le_bytes());
        digest.update(&self.destination.record);
        digest.update(&self.nonce);
        *digest.finalize().as_bytes()
    }

    pub(crate) fn commit_id(self) -> RequestId {
        let mut id = self.receipt();
        id[..16].copy_from_slice(&self.database);
        RequestId::from_bytes(id)
    }

    pub(crate) fn verify(self, plan: &MigrationPlan) -> Result<(), MigrationError> {
        if self.source == plan.source.point()
            && self.destination == plan.destination().history().point()
        {
            Ok(())
        } else {
            Err(MigrationError::RequestMismatch)
        }
    }
}

/// Verified state of a migration request. A status error leaves it unresolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationStatus {
    /// The database is at the verified source, and the request is idle.
    NotApplied,
    /// The request is still running or waiting for admission.
    Pending,
    /// The destination or a verified successor is already published.
    Reached {
        /// A durable completion record proves that this request published it.
        recorded: bool,
    },
    /// The request's database or history interval does not match.
    Mismatch,
}
