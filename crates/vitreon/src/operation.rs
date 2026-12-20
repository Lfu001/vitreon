use std::{any::TypeId, collections::HashSet, marker::PhantomData, sync::Arc};

use crate::{
    AccessMode, BindError, EncodedParams, ExecutionError, ParamLayout, Params, PrepareError,
    Schema, StreamError,
    concurrency::RowId,
    database::Data,
    input::{Accepts, InputLayout},
    membership::Within,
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
    ///
    /// Every table contributing to the operation must belong to the schema.
    ///
    /// ```compile_fail,E0277
    /// use vitreon::{InnerJoin, Schema, Table, pipeline, table::TableOperations};
    ///
    /// #[derive(Table)]
    /// struct Item { id: i64 }
    ///
    /// #[derive(Table)]
    /// struct Tag { item: i64 }
    ///
    /// #[derive(Schema)]
    /// struct ItemsOnly { items: Item }
    ///
    /// type Joined = InnerJoin<Item, Tag>;
    /// let joined = Item::query()
    ///     .inner_join(Tag::query(), Joined::left(Item::id).eq(Joined::right(Tag::item)));
    /// let invalid = pipeline! {
    ///     schema: ItemsOnly,
    ///     operation: joined.select(Joined::left(Item::id)),
    /// };
    /// ```
    ///
    /// A selection from a single table requires membership in its schema.
    ///
    /// ```compile_fail,E0277
    /// use vitreon::{Schema, Table, pipeline};
    ///
    /// #[derive(Table)]
    /// struct Item { id: i64 }
    ///
    /// #[derive(Schema)]
    /// struct Empty {}
    ///
    /// let wrong = pipeline! { schema: Empty, operation: Item::select(Item::id) };
    /// ```
    ///
    /// A slot retains its input type even after use in a nested expression or
    /// sorting term. The descriptor must use that exact input layout.
    ///
    /// ```compile_fail,E0277
    /// use vitreon::{Expr, Params, Schema, Table, pipeline};
    ///
    /// #[derive(Table)]
    /// struct Item { count: i64 }
    ///
    /// #[derive(Schema)]
    /// struct Shop { items: Item }
    ///
    /// #[derive(Params)]
    /// struct Filter { below: i64 }
    ///
    /// let threshold = Filter::layout().slots().below;
    /// let order = (Item::count + threshold).asc();
    /// let wrong = pipeline! {
    ///     schema: Shop,
    ///     operation: Item::select(Item::count).order_by(order),
    /// };
    /// ```
    ///
    /// The same layout rule applies when a parameter contributes a result.
    ///
    /// ```compile_fail,E0277
    /// use vitreon::{Params, Schema, Table, pipeline};
    ///
    /// #[derive(Table)]
    /// struct Item { count: i64 }
    ///
    /// #[derive(Schema)]
    /// struct Shop { items: Item }
    ///
    /// #[derive(Params)]
    /// struct Filter { below: i64 }
    ///
    /// let below = Filter::layout().slots().below;
    /// let wrong = pipeline! { schema: Shop, operation: Item::select(below) };
    /// ```
    ///
    /// A filter's slot must come from the declared input type.
    ///
    /// ```compile_fail,E0277
    /// use vitreon::{Params, Schema, Table, pipeline};
    ///
    /// #[derive(Table)]
    /// struct Item { count: i64 }
    ///
    /// #[derive(Schema)]
    /// struct Shop { items: Item }
    ///
    /// #[derive(Params)]
    /// struct Declared { below: i64 }
    ///
    /// #[derive(Params)]
    /// struct Other { below: i64 }
    ///
    /// let below = Other::layout().slots().below;
    /// let wrong = pipeline! {
    ///     schema: Shop,
    ///     params: Declared as _params,
    ///     operation: Item::select(Item::count).filter(Item::count.lt(below)),
    /// };
    /// ```
    ///
    /// A batch input must contain rows of the operation's target table.
    ///
    /// ```compile_fail,E0277
    /// use vitreon::{Batch, Schema, Table, pipeline};
    ///
    /// #[derive(Table)]
    /// struct Item { count: i64 }
    ///
    /// #[derive(Table)]
    /// struct Sale { count: i64 }
    ///
    /// #[derive(Schema)]
    /// struct Shop { items: Item, sales: Sale }
    ///
    /// let wrong = pipeline! {
    ///     schema: Shop,
    ///     params: Batch<Sale> as _sales,
    ///     operation: Item::insert().batch(),
    /// };
    /// ```
    pub fn new<P: Params, O: OperationFor<S, P, I>, I>(
        descriptor: PipelineDescriptor<O, P>,
    ) -> Pipeline<S, P, O> {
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
            params: crate::record::encode_params(&params),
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

/// An operation compatible with schema `S` and parameter layout `P`.
/// The compiler infers the table membership proof `I`.
pub trait OperationFor<S: Schema, P: Params, I>: Operation + sealed::ValidFor<S, P, I> {}

impl<S: Schema, P: Params, O: Operation + sealed::ValidFor<S, P, I>, I> OperationFor<S, P, I>
    for O
{
}

/// A pipeline operation that produces rows.
pub trait ReadOperation: Operation + sealed::Read<Self::Row> {
    /// The type of one projected row.
    type Row: Send + Sync + 'static;
    /// The access needed to execute the read.
    type Access: AccessMode;
}

/// A pipeline operation that writes and produces a committed output.
pub trait WriteOperation: Operation + sealed::Write<Self::Output> {
    /// The type of the output available after commit.
    type Output: Send + Sync + 'static;
}

#[allow(private_interfaces)]
pub(crate) mod sealed {
    use super::*;

    pub trait ValidFor<S: Schema, P: Params, I>: Operation {}

    impl<S: Schema, P: Params, O: Operation, I> ValidFor<S, P, I> for O
    where
        O::Tables: Within<S, I>,
        O::Layout: Accepts<P>,
    {
    }

    pub trait Operation: Send + Sync + 'static {
        type Tables;
        type Layout: InputLayout;
        fn tables(&self) -> Vec<TypeId>;
        fn validate(&self, params: TypeId) -> Result<(), PrepareError>;
        fn migration_fingerprint(&self, _: &crate::persistent::Layout) -> Option<[u8; 32]> {
            None
        }
    }

    pub trait Read<R>: Operation {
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

/// Define a pipeline with the same checks as [`Pipeline::new`].
///
/// The optional `params` section declares an input type and introduces its
/// slots within the operation expression. Without it the inputs are `()`.
///
/// ```
/// use vitreon::{Params, Schema, Table, pipeline};
///
/// #[derive(Table)]
/// struct Item { count: i64 }
///
/// #[derive(Schema)]
/// struct Shop { items: Item }
///
/// #[derive(Params)]
/// struct Filter { minimum: i64 }
///
/// let selection = pipeline! {
///     schema: Shop,
///     params: Filter as p,
///     operation: Item::select(Item::count).filter(Item::count.ge(p.minimum)),
/// };
/// ```
#[macro_export]
macro_rules! pipeline {
    (schema: $schema:ty, params: $params:ty as $slots:ident, operation: $operation:expr $(,)?) => {{
        let layout = $crate::ParamLayout::<$params>::new();
        let $slots = layout.slots();
        $crate::Pipeline::<$schema>::new($crate::PipelineDescriptor {
            operation: $operation,
            params: layout,
        })
    }};
    (schema: $schema:ty, operation: $operation:expr $(,)?) => {{
        $crate::Pipeline::<$schema>::new($crate::PipelineDescriptor {
            operation: $operation,
            params: $crate::ParamLayout::<()>::new(),
        })
    }};
    ($($fields:tt)*) => {
        compile_error!("expected one schema, optional params, and one operation, in that order")
    };
}
