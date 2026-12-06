use std::{
    collections::{HashMap, HashSet},
    hash::{Hash, Hasher},
    sync::Arc,
    task::{Poll, Waker},
};

use crate::database::Store;

/// Stable across updates and distinct from the values of a table row.
#[derive(Clone)]
pub(crate) struct RowId(Arc<()>, usize);

impl RowId {
    pub(crate) fn new() -> Self {
        Self(Arc::new(()), 0)
    }

    pub(crate) fn at(namespace: Arc<()>, index: usize) -> Self {
        Self(namespace, index)
    }
}

impl PartialEq for RowId {
    fn eq(&self, other: &Self) -> bool {
        self.1 == other.1 && Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for RowId {}

impl Hash for RowId {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
        self.1.hash(state);
    }
}

pub(crate) struct Lease {
    store: Arc<Store>,
    token: Arc<()>,
}

impl Lease {
    pub(crate) fn new(store: Arc<Store>) -> Self {
        Self {
            store,
            token: Arc::new(()),
        }
    }

    pub(crate) fn owner(&self) -> Owner {
        Owner(Arc::as_ptr(&self.token) as usize)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.store.release(self.owner());
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Owner(usize);

pub(crate) enum WaitResult {
    Granted,
    Deadlock,
    AbortMigration,
}

struct Wait {
    blockers: HashSet<Owner>,
    waker: Arc<Waker>,
}

#[derive(Default)]
pub(crate) struct Locks {
    rows: HashMap<RowId, Owner>,
    waits: HashMap<Owner, Wait>,
}

impl Locks {
    /// Register a waiter, returning false if the request closes a wait cycle.
    pub(crate) fn check<'a>(
        &mut self,
        owner: Owner,
        rows: impl Iterator<Item = &'a RowId>,
        migration: Option<Owner>,
        waker: &Arc<Waker>,
        retired: &mut Option<Arc<Waker>>,
    ) -> Poll<WaitResult> {
        let blockers: HashSet<_> = rows
            .filter_map(|row| self.rows.get(row).copied())
            .filter(|blocker| *blocker != owner)
            .collect();
        self.check_blockers(owner, blockers, migration, waker, retired)
    }

    pub(crate) fn check_blockers(
        &mut self,
        owner: Owner,
        blockers: HashSet<Owner>,
        migration: Option<Owner>,
        waker: &Arc<Waker>,
        retired: &mut Option<Arc<Waker>>,
    ) -> Poll<WaitResult> {
        if blockers.is_empty() {
            *retired = self.waits.remove(&owner).map(|wait| wait.waker);
            return Poll::Ready(WaitResult::Granted);
        }

        if self.reaches(blockers.iter().copied().collect(), owner) {
            let abort_migration = migration.is_some_and(|migration| {
                migration != owner
                    && self.reaches(blockers.iter().copied().collect(), migration)
                    && self.reaches(vec![migration], owner)
            });
            if abort_migration {
                // The migration will release its gate and wake this waiter.
                self.waits.remove(&migration.unwrap());
            } else {
                *retired = self.waits.remove(&owner).map(|wait| wait.waker);
                return Poll::Ready(WaitResult::Deadlock);
            }
            *retired = self
                .waits
                .insert(
                    owner,
                    Wait {
                        blockers,
                        waker: waker.clone(),
                    },
                )
                .map(|wait| wait.waker);
            return Poll::Ready(WaitResult::AbortMigration);
        }

        *retired = self
            .waits
            .insert(
                owner,
                Wait {
                    blockers,
                    waker: waker.clone(),
                },
            )
            .map(|wait| wait.waker);
        Poll::Pending
    }

    fn reaches(&self, mut upstream: Vec<Owner>, target: Owner) -> bool {
        let mut visited = HashSet::new();
        while let Some(blocker) = upstream.pop() {
            if blocker == target {
                return true;
            }
            if visited.insert(blocker)
                && let Some(wait) = self.waits.get(&blocker)
            {
                upstream.extend(wait.blockers.iter().copied());
            }
        }
        false
    }

    pub(crate) fn hold(&mut self, owner: Owner, rows: &HashSet<RowId>) {
        self.rows
            .extend(rows.iter().cloned().map(|row| (row, owner)));
    }

    pub(crate) fn take_waiters(&mut self) -> Vec<Arc<Waker>> {
        self.waits.drain().map(|(_, wait)| wait.waker).collect()
    }

    pub(crate) fn release(&mut self, owner: Owner) -> (Option<Arc<Waker>>, Vec<Arc<Waker>>) {
        self.rows.retain(|_, holder| *holder != owner);
        let retired = self.waits.remove(&owner).map(|wait| wait.waker);
        let ready = self
            .waits
            .values_mut()
            .filter_map(|wait| wait.blockers.remove(&owner).then(|| wait.waker.clone()))
            .collect();
        (retired, ready)
    }
}
