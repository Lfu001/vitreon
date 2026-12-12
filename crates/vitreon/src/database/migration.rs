use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    future::poll_fn,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Poll, Wake, Waker},
    thread::{self, Thread},
    time::Instant,
};

use crate::{
    Constraints, Database, ExecutionError, MigrationError, MigrationPlan, MigrationRequest,
    MigrationStatus, ObjectId, OpenError, Schema, SchemaHistory, StoredTable, Target,
    concurrency::{Lease, Owner, WaitResult},
    migration::MigrationStep,
    persistent::{Layout, MigrationSnapshot, Persistent},
    target::Location,
};

use super::{Data, State, Store};

pub(crate) struct SchemaBinding {
    pub(super) layout: Arc<Layout>,
    pub(super) tables: HashMap<TypeId, TableBinding>,
    by_id: HashMap<ObjectId, TypeId>,
}

pub(super) struct TableBinding {
    id: ObjectId,
    epoch: Arc<()>,
    layout_index: usize,
}

impl SchemaBinding {
    pub(super) fn initial(layout: Arc<Layout>) -> Option<Arc<Self>> {
        layout.history?;
        Some(Self::next(None, layout, &HashSet::new()))
    }

    fn next(
        previous: Option<&Self>,
        layout: Arc<Layout>,
        changed: &HashSet<ObjectId>,
    ) -> Arc<Self> {
        let history = layout.history.expect("versioned layout");
        let mut by_id = HashMap::new();
        let mut tables = HashMap::new();
        for (layout_index, table) in layout.tables.iter().enumerate() {
            let id = history.tables[&table.definition.name].id;
            let epoch = previous
                .filter(|_| !changed.contains(&id))
                .and_then(|old| old.by_id.get(&id).map(|ty| old.tables[ty].epoch.clone()))
                .unwrap_or_default();
            by_id.insert(id, table.id);
            tables.insert(
                table.id,
                TableBinding {
                    id,
                    epoch,
                    layout_index,
                },
            );
        }
        Arc::new(Self {
            layout,
            tables,
            by_id,
        })
    }

    pub(super) fn runtime(&self, ty: TypeId) -> &StoredTable {
        &self.layout.tables[self.tables[&ty].layout_index]
    }

    pub(super) fn resolve(&self, previous: &Self, table: TypeId) -> Option<TypeId> {
        let prior = previous.tables.get(&table)?;
        let current = *self.by_id.get(&prior.id)?;
        Arc::ptr_eq(&prior.epoch, &self.tables[&current].epoch).then_some(current)
    }
}

#[derive(Default)]
pub(super) struct SchemaAdmission {
    active: Option<Gate>,
    pins: HashMap<Owner, HashSet<ObjectId>>,
    requests: HashMap<Owner, [u8; 32]>,
}

struct Gate {
    owner: Owner,
    affected: HashSet<ObjectId>,
    thread: Thread,
    deadlock: bool,
}

impl SchemaAdmission {
    pub(super) fn owner(&self) -> Option<Owner> {
        self.active.as_ref().map(|gate| gate.owner)
    }

    pub(super) fn abort_deadlock(&mut self) {
        let gate = self.active.as_mut().expect("wait cycle includes migration");
        gate.deadlock = true;
        gate.thread.unpark();
    }

    pub(super) fn release(&mut self, owner: Owner) {
        if self.owner() == Some(owner) {
            self.active = None;
        }
        self.pins.remove(&owner);
        self.requests.remove(&owner);
    }

    fn blocker(&self, owner: Owner, tables: &HashSet<ObjectId>) -> Option<Owner> {
        let gate = self.active.as_ref()?;
        let held = self.pins.get(&owner);
        tables
            .iter()
            .any(|id| gate.affected.contains(id) && !held.is_some_and(|held| held.contains(id)))
            .then_some(gate.owner)
    }
}

impl Store {
    pub(crate) async fn pin_schema(
        &self,
        owner: Owner,
        base: &Data,
        tables: &[TypeId],
        writing: bool,
    ) -> Result<(), ExecutionError> {
        let Some(previous) = &base.binding else {
            return Ok(());
        };
        if tables.is_empty() {
            return Ok(());
        }
        let dependencies: HashSet<_> = if writing {
            tables
                .iter()
                .flat_map(|&table| {
                    std::iter::once(table).chain(base.constraints.write_dependencies(table))
                })
                .collect()
        } else {
            tables.iter().copied().collect()
        };
        let objects: HashSet<_> = dependencies
            .iter()
            .map(|table| previous.tables[table].id)
            .collect();
        poll_fn(|cx| {
            let waker = Arc::new(cx.waker().clone());
            let mut retired = None;
            let mut state = self.state.lock().unwrap();
            state.check_running()?;
            let active = state.data.binding.as_ref().expect("versioned database");
            if dependencies
                .iter()
                .any(|&table| active.resolve(previous, table).is_none())
            {
                return Poll::Ready(Err(ExecutionError::SchemaChanged));
            }
            let blockers = state
                .migration
                .blocker(owner, &objects)
                .into_iter()
                .collect();
            let migration = state.migration.owner();
            match state
                .locks
                .check_blockers(owner, blockers, migration, &waker, &mut retired)
            {
                Poll::Pending => Poll::Pending,
                Poll::Ready(WaitResult::AbortMigration) => {
                    state.migration.abort_deadlock();
                    Poll::Pending
                }
                Poll::Ready(WaitResult::Deadlock) => Poll::Ready(Err(ExecutionError::Deadlock)),
                Poll::Ready(WaitResult::Granted) => {
                    state
                        .migration
                        .pins
                        .entry(owner)
                        .or_default()
                        .extend(objects.iter().copied());
                    Poll::Ready(Ok(()))
                }
            }
        })
        .await
    }
}

/// Administrative access to a persistent database.
///
/// Acquire an administrative handle with [`Database::admin`] when the
/// database already has an owner in this process. Open a closed target with
/// [`Self::open`] to recover and inspect a request without knowing the schema
/// that was published.
///
/// # Migrate an open database
///
/// 1. Build a [MigrationPlan] from the current [SchemaHistory]. Add each
///    direct successor with [MigrationPlan::then] or use
///    [MigrationPlan::then_with] to supply its registered transforms.
/// 2. Call [Database::admin] on a writable handle. Save the token from
///    [Self::request] durably before passing it and the plan to [Self::migrate].
/// 3. If the response is lost, check [Self::status] with the saved token.
///    After a storage stop, release the owner and use [Self::open] first.
///    Retry the original plan and token only for [MigrationStatus::NotApplied].
///    Wait for [MigrationStatus::Pending]. For [MigrationStatus::Mismatch],
///    check the database identity and history interval.
/// 4. [MigrationStatus::Reached] means the destination or a successor is
///    current. Check its `recorded` field to distinguish a recorded completion
///    of this request. Use [Self::typed] with the current schema and prepare
///    new pipelines. Older handles can fail to begin or prepare after a
///    schema change.
#[derive(Clone)]
pub struct Admin {
    pub(super) store: Arc<Store>,
    read_only: bool,
}

impl<S: Schema> Database<S> {
    /// Use the database's existing owner to administer schema migrations.
    pub fn admin(&self) -> Admin {
        Admin {
            store: self.store.clone(),
            read_only: self.read_only,
        }
    }
}

impl Admin {
    /// Open and recover a persistent target without requiring a typed schema.
    ///
    /// A target already owned elsewhere remains exclusively owned. Use the
    /// current typed handle's administrative access for online migration.
    pub async fn open(target: &Target) -> Result<Self, MigrationError> {
        Self::open_for_migration(target, None)
    }

    pub(super) fn open_for_migration(
        target: &Target,
        expected: Option<&SchemaHistory>,
    ) -> Result<Self, MigrationError> {
        if matches!(target.0, Location::Temporary(_)) {
            return Err(MigrationError::Temporary);
        }
        let path = target.0.persistent_path(false).map_err(OpenError::from)?;
        let persistent = Persistent::open_admin(&path, expected)?;
        let store = Arc::new(Store::with_layout(
            TypeId::of::<()>(),
            Data::new(Constraints::new()),
            Some(persistent),
            HashMap::new(),
            false,
        ));
        Ok(Self {
            store,
            read_only: false,
        })
    }

    /// Bind a typed handle after verifying the entire currently published schema.
    pub async fn typed<S: Schema>(&self) -> Result<Database<S>, OpenError> {
        let mut view = Data::new(S::__constraints());
        let layout = Arc::new(Layout::new::<S>(&view.constraints)?);
        let view = self.store.with_stop_notification(|state| {
            let persistent = state.persistent.as_mut().ok_or(OpenError::SchemaMismatch)?;
            if state.typed_layout {
                persistent.verify_layout(&layout)?;
                if layout.history.is_some() {
                    view.binding = Some(SchemaBinding::next(
                        state.data.binding.as_deref(),
                        layout,
                        &HashSet::new(),
                    ));
                }
            } else {
                let (mut data, sequences) = persistent.bind_layout(layout.clone(), &view)?;
                data.binding = SchemaBinding::initial(layout);
                view.binding = data.binding.clone();
                *self.store.sequences.lock().unwrap() = sequences;
                state.data = Arc::new(data);
                state.typed_layout = true;
            }
            Ok::<_, OpenError>(view)
        })?;
        Ok(Database {
            store: self.store.clone(),
            read_only: self.read_only,
            view: Arc::new(view),
            schema: std::marker::PhantomData,
        })
    }

    /// Verify the current source and allocate a token before any transformation.
    pub async fn request(&self, plan: &MigrationPlan) -> Result<MigrationRequest, MigrationError> {
        self.store.with_stop_notification(|state| {
            state
                .persistent
                .as_mut()
                .ok_or(MigrationError::Temporary)?
                .migration_request(plan)
        })
    }

    /// Look up a saved request against the verified durable history.
    ///
    /// After an unknown publication outcome, drop all handles of the stopped
    /// owner and reopen the target with [`Self::open`] before querying.
    pub async fn status(
        &self,
        request: &MigrationRequest,
    ) -> Result<MigrationStatus, MigrationError> {
        self.store
            .with_stop_notification(|state| state.migration_status(*request))
    }

    /// Apply a saved request and atomically publish its complete history interval.
    ///
    /// Active users of affected tables finish before transformation starts.
    /// New users of those tables wait. Unrelated transactions can continue.
    /// If the destination was already reached, return its recorded status
    /// without running the transformation again.
    ///
    /// Dropping this future requests cancellation. Preparation and its table
    /// gate remain owned until the worker finishes. Once publication starts,
    /// canceling the wait does not establish whether publication succeeded.
    pub async fn migrate(
        &self,
        plan: &MigrationPlan,
        request: &MigrationRequest,
    ) -> Result<MigrationStatus, MigrationError> {
        if self.read_only {
            return Err(MigrationError::ReadOnly);
        }
        let request = *request;
        request.verify(plan)?;
        let lease = Lease::new(self.store.clone());
        let owner = lease.owner();
        let status = self.store.with_stop_notification(|state| {
            let status = state.migration_status(request)?;
            if status == MigrationStatus::NotApplied {
                state.migration.requests.insert(owner, request.receipt());
            }
            Ok::<_, MigrationError>(status)
        })?;
        match status {
            MigrationStatus::NotApplied => {}
            MigrationStatus::Mismatch => return Err(MigrationError::RequestMismatch),
            status => return Ok(status),
        }

        let (sender, receiver) = futures::channel::oneshot::channel();
        let canceled = Arc::new(AtomicBool::new(false));
        let worker_store = self.store.clone();
        let worker_cancel = canceled.clone();
        let plan = plan.clone();
        let worker = thread::Builder::new()
            .name("vitreon-migration".to_owned())
            .spawn(move || {
                let result = worker_store.run_migration(owner, &plan, request, &worker_cancel);
                // Completion lets the caller drop its handle and reopen immediately.
                drop(lease);
                drop(worker_store);
                drop(plan);
                let _ = sender.send(result);
            })
            .map_err(MigrationError::Worker)?;
        let _cancel = CancelWorker {
            canceled,
            thread: worker.thread().clone(),
        };
        receiver.await.map_err(|_| MigrationError::WorkerStopped)?
    }
}

struct CancelWorker {
    canceled: Arc<AtomicBool>,
    thread: Thread,
}

impl Drop for CancelWorker {
    fn drop(&mut self) {
        self.canceled.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

struct ThreadWaker(Thread);

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

impl State {
    fn migration_status(
        &mut self,
        request: MigrationRequest,
    ) -> Result<MigrationStatus, MigrationError> {
        let status = self
            .persistent
            .as_mut()
            .ok_or(MigrationError::Temporary)?
            .migration_status(request)?;
        if status == MigrationStatus::NotApplied
            && self
                .migration
                .requests
                .values()
                .any(|receipt| *receipt == request.receipt())
        {
            Ok(MigrationStatus::Pending)
        } else {
            Ok(status)
        }
    }

    fn migration_source(
        &mut self,
        plan: &MigrationPlan,
    ) -> Result<MigrationSnapshot, MigrationError> {
        self.persistent
            .as_mut()
            .expect("persistent migration")
            .check_migration_source(&plan.source)
    }
}

impl Store {
    fn run_migration(
        &self,
        owner: Owner,
        plan: &MigrationPlan,
        request: MigrationRequest,
        canceled: &Arc<AtomicBool>,
    ) -> Result<MigrationStatus, MigrationError> {
        let (changed, mut affected) = plan.table_sets();
        let snapshot = match self.wait_for_migration(owner, plan, request, &affected, canceled)? {
            Ok(snapshot) => snapshot,
            Err(status) => return Ok(status),
        };
        if !self.state.lock().unwrap().typed_layout {
            // An administrative owner can apply a plan without mounting the old
            // Rust schema. Capture its unaffected rows too, in case it remains
            // unbound until publication.
            for step in &plan.steps {
                affected.extend(step.history().tables.values().map(|table| table.id));
            }
        }
        let prepared = snapshot.prepare(plan, &affected, canceled)?;
        let destination = plan.destination()?;
        loop {
            check_canceled(canceled)?;
            let (live, basis, sequences) = self.with_stop_notification(|state| {
                let persistent = state.persistent.as_mut().expect("persistent migration");
                Ok::<_, MigrationError>((
                    state.data.clone(),
                    persistent.migration_basis()?,
                    persistent.migration_sequences(&plan.source, destination),
                ))
            })?;
            let candidate = prepared.merge_migration(&live, destination, &changed);
            let publication = basis.encode(plan, request, destination, &candidate, &sequences)?;

            let published = self.with_stop_notification(|state| {
                check_canceled(canceled)?;
                let persistent = state.persistent.as_mut().expect("persistent migration");
                // An unrelated commit or identity allocation can change the
                // image while it is being built. Re-encode the latest data
                // with the same private transform results.
                if !Arc::ptr_eq(&state.data, &live)
                    || persistent.migration_sequences(&plan.source, destination) != sequences
                {
                    return Ok(false);
                }
                let data = persistent.publish_migration(
                    request,
                    destination,
                    &candidate,
                    &sequences,
                    publication,
                )?;
                *self.sequences.lock().unwrap() = sequences;
                state.data = Arc::new(data);
                state.typed_layout = true;
                Ok::<_, MigrationError>(true)
            })?;
            if published {
                return Ok(MigrationStatus::Reached { recorded: true });
            }
        }
    }

    fn wait_for_migration(
        &self,
        owner: Owner,
        plan: &MigrationPlan,
        request: MigrationRequest,
        affected: &HashSet<ObjectId>,
        canceled: &AtomicBool,
    ) -> Result<Result<MigrationSnapshot, MigrationStatus>, MigrationError> {
        let start = Instant::now();
        let thread = thread::current();
        let waker = Arc::new(Waker::from(Arc::new(ThreadWaker(thread.clone()))));
        loop {
            check_canceled(canceled)?;
            {
                let mut retired = None;
                let mut state = self.state.lock().unwrap();
                state.check_running()?;
                let blockers = match state.migration.active.as_ref() {
                    Some(gate) if gate.owner != owner => HashSet::from([gate.owner]),
                    Some(gate) if gate.deadlock => return Err(MigrationError::Deadlock),
                    _ => {
                        if state.migration.active.is_none() {
                            let status = state
                                .persistent
                                .as_mut()
                                .expect("persistent migration")
                                .migration_status(request)?;
                            match status {
                                MigrationStatus::NotApplied => {}
                                MigrationStatus::Mismatch => {
                                    return Err(MigrationError::RequestMismatch);
                                }
                                status => return Ok(Err(status)),
                            }
                            state.migration.active = Some(Gate {
                                owner,
                                affected: affected.clone(),
                                thread: thread.clone(),
                                deadlock: false,
                            });
                        }
                        state
                            .migration
                            .pins
                            .iter()
                            .filter_map(|(&user, pins)| {
                                (!pins.is_disjoint(affected)).then_some(user)
                            })
                            .collect()
                    }
                };
                match state
                    .locks
                    .check_blockers(owner, blockers, None, &waker, &mut retired)
                {
                    Poll::Ready(WaitResult::Granted) => {
                        return Ok(Ok(state.migration_source(plan)?));
                    }
                    Poll::Ready(WaitResult::Deadlock) => return Err(MigrationError::Deadlock),
                    Poll::Ready(WaitResult::AbortMigration) => {
                        unreachable!("the waiting migration is the victim")
                    }
                    Poll::Pending => {}
                }
            }
            let Some(remaining) = plan.wait.checked_sub(start.elapsed()) else {
                return Err(MigrationError::WaitTimeout);
            };
            thread::park_timeout(remaining);
            if start.elapsed() >= plan.wait {
                return Err(MigrationError::WaitTimeout);
            }
        }
    }
}

impl Data {
    fn merge_migration(
        &self,
        live: &Data,
        destination: &MigrationStep,
        changed: &HashSet<ObjectId>,
    ) -> Self {
        let mut candidate = self.clone();
        let previous = live.binding.as_deref();
        candidate.binding = Some(SchemaBinding::next(
            previous,
            destination.layout.clone(),
            changed,
        ));
        if let Some(previous) = previous {
            for &source in previous.tables.keys() {
                if let Some(target) = candidate.active_table(live, source)
                    && let Some(rows) = live.tables.get(&source)
                {
                    let rows = Data::rebind_rows(rows, live, source, &candidate, target);
                    candidate.tables.insert(target, rows);
                }
            }
        }
        candidate
    }
}

fn check_canceled(canceled: &AtomicBool) -> Result<(), MigrationError> {
    if canceled.load(Ordering::Acquire) {
        Err(MigrationError::Canceled)
    } else {
        Ok(())
    }
}
