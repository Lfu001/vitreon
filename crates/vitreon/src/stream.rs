use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::{EncodedParams, EvalRow, StreamError, database::Data};

/// Limits for a batched read.
///
/// The work limit counts table rows examined (including rows rejected by a
/// filter or lookup) and candidate pairs compared by a join. Operators such as
/// sorting, grouping, and duplicate elimination can retain intermediate rows
/// within those limits. These are row counts, independent of scalar payload
/// size. They do not include the database snapshot or application-owned rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamOptions {
    batch_rows: NonZeroUsize,
    work_limit: usize,
}

impl StreamOptions {
    /// Set the maximum rows per batch and the maximum work units for one read.
    ///
    /// A work limit of zero allows a read to finish if it needs to examine no
    /// input rows or join pairs.
    pub const fn new(batch_rows: NonZeroUsize, work_limit: usize) -> Self {
        Self {
            batch_rows,
            work_limit,
        }
    }

    pub(crate) fn batch_rows(self) -> usize {
        self.batch_rows.get()
    }

    pub(crate) fn work(self) -> ScanWork {
        ScanWork {
            limit: Some(self.work_limit),
            examined: 0,
            failed_filter: None,
            canceled: None,
        }
    }
}

#[derive(Default)]
pub(crate) struct ScanWork {
    limit: Option<usize>,
    examined: usize,
    pub(crate) failed_filter: Option<EvalRow>,
    canceled: Option<Arc<AtomicBool>>,
}

impl ScanWork {
    pub(crate) fn migration(limit: usize, canceled: Arc<AtomicBool>) -> Self {
        Self {
            limit: Some(limit),
            canceled: Some(canceled),
            ..Self::default()
        }
    }

    pub(crate) fn is_bounded(&self) -> bool {
        self.limit.is_some()
    }

    pub(crate) fn step(&mut self) -> Result<(), StreamError> {
        if self
            .canceled
            .as_ref()
            .is_some_and(|canceled| canceled.load(Ordering::Acquire))
        {
            return Err(StreamError::Canceled);
        }
        if let Some(limit) = self.limit {
            if self.examined == limit {
                return Err(StreamError::BudgetExceeded { limit });
            }
            self.examined += 1;
        }
        Ok(())
    }
}

pub(crate) type Cursor<R> = Box<
    dyn FnMut(&Data, &EncodedParams, &mut ScanWork) -> Result<Option<R>, StreamError> + Send + Sync,
>;
