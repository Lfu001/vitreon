use std::{any::TypeId, collections::HashSet, marker::PhantomData, sync::Arc};

use crate::{
    BindError, EncodedParams, ExecutionError, ParamLayout, Params, PrepareError, Schema,
    StreamError,
    concurrency::RowId,
    database::Data,
    schema::Invariant,
    stream::{Cursor, ScanWork},
    transaction::IdentitySlot,
};

/// A logical operation and the layout for its bound inputs.
pub struct PipelineDescriptor<O, P> {
    /// The read or write to execute.
    pub operation: O,
    /// The typed inputs required by the operation.
    pub params: ParamLayout<P>,
}

/// A logical operation for schema `S`, with inputs `P` and operation `O`.
///
/// An operation can be prepared separately on databases with the same schema.
pub struct Pipeline<S, P = (), O = ()> {
    pub(crate) operation: Arc<O>,
    types: Invariant<(S, P)>,
}

impl<S: Schema> Pipeline<S> {
    /// Define a pipeline from a typed operation and parameter layout.
    pub fn new<P: Params, O: Operation>(descriptor: PipelineDescriptor<O, P>) -> Pipeline<S, P, O> {
        Pipeline {
            operation: Arc::new(descriptor.operation),
            types: PhantomData,
        }
    }
}

/// A pipeline validated for a particular database.
pub struct Prepared<S, P, O> {
    pub(crate) database: Arc<()>,
    pub(crate) operation: Arc<O>,
    types: Invariant<(S, P)>,
}

impl<S, P: Params, O: Operation> Prepared<S, P, O> {
    pub(crate) fn new(database: Arc<()>, operation: Arc<O>) -> Self {
        Self {
            database,
            operation,
            types: PhantomData,
        }
    }

    /// Capture the parameter values for one use of the pipeline.
    ///
    /// Binding copies the scalar values. The original input is dropped when
    /// binding returns, while the captured values are reused on every attempt.
    pub fn bind(&self, params: P) -> Result<Bound<S, P, O>, BindError> {
        Ok(Bound {
            database: self.database.clone(),
            operation: self.operation.clone(),
            params: params.__encode_params()?,
            types: PhantomData,
        })
    }
}

/// A prepared operation with the parameter values for one execution.
pub struct Bound<S, P, O> {
    pub(crate) database: Arc<()>,
    pub(crate) operation: Arc<O>,
    pub(crate) params: EncodedParams,
    types: Invariant<(S, P)>,
}

/// An operation that can be prepared as a pipeline.
pub trait Operation: sealed::Operation {}

/// A pipeline operation that produces rows.
pub trait ReadOperation: Operation + sealed::Read<Self::Row> {
    /// The type of one projected row.
    type Row: Send + Sync + 'static;
}

/// A pipeline operation that writes and produces a committed output.
pub trait WriteOperation: Operation + sealed::Write<Self::Output> {
    /// The type of the output available after commit.
    type Output: Send + Sync + 'static;
}

#[allow(private_interfaces)]
pub(crate) mod sealed {
    use super::*;

    pub trait Operation: Send + Sync + 'static {
        fn tables(&self) -> Vec<TypeId>;
        fn validate(&self, params: TypeId) -> Result<(), PrepareError>;
        fn migration_fingerprint(&self, _: &crate::persistent::Layout) -> Option<[u8; 32]> {
            None
        }
    }

    pub trait Read<R>: Operation {
        fn locks_rows(&self) -> bool {
            false
        }

        fn execute(
            &self,
            data: &Data,
            params: &EncodedParams,
            locked: &mut Option<HashSet<RowId>>,
            work: &mut ScanWork,
        ) -> Result<Vec<R>, StreamError>;

        fn cursor(self: Arc<Self>) -> Cursor<R>;
    }

    pub trait Write<R>: Operation {
        fn execute(
            &self,
            data: &mut Data,
            params: &EncodedParams,
            identity: &mut IdentitySlot<'_>,
            touched: &mut HashSet<RowId>,
        ) -> Result<R, ExecutionError>;
    }
}
