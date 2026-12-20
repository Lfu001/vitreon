use std::{marker::PhantomData, panic::RefUnwindSafe, sync::Arc};

use crate::{EncodedParams, database::Data, schema::Invariant, stream::Cursor};

use super::TransformError;

type Open<R> = dyn Fn() -> Cursor<R> + Send + Sync;
type Apply<P> = dyn Fn(&mut Data, P, usize) -> Result<usize, TransformError> + Send + Sync;

/// An input declaration to pass to [`crate::TransformBuilder::finish`].
pub struct RegisteredTransformInput<R> {
    pub(super) registration: Arc<()>,
    pub(super) bound: Arc<EncodedParams>,
    pub(super) open: Arc<Open<R>>,
}

/// An output declaration to pass to [`crate::TransformBuilder::finish`].
pub struct RegisteredTransformOutput<P> {
    pub(super) registration: Arc<()>,
    pub(super) apply: Arc<Apply<P>>,
}

// The declarations retain immutable engine arguments. Mutable cursor state
// and draft data belong to the invocation and are discarded on unwind.
impl<R> RefUnwindSafe for RegisteredTransformInput<R> {}
impl<P> RefUnwindSafe for RegisteredTransformOutput<P> {}

/// A capability to open one query in its transform invocation.
pub struct TransformInput<'id, R> {
    pub(super) bound: Arc<EncodedParams>,
    pub(super) open: Arc<Open<R>>,
    scope: Invariant<&'id ()>,
}

/// A capability to supply typed writes in its transform invocation.
pub struct TransformOutput<'id, P> {
    pub(super) apply: Arc<Apply<P>>,
    scope: Invariant<&'id ()>,
}

pub struct Invocation<'id>(Invariant<&'id ()>);

impl Invocation<'_> {
    pub(super) fn new() -> Self {
        Self(PhantomData)
    }
}

mod sealed {
    use super::*;

    pub trait Handles: RefUnwindSafe + Send + Sync + 'static {
        type Scoped<'id>;

        fn in_registration(&self, registration: &Arc<()>) -> bool;
        fn scope<'id>(&self, invocation: &Invocation<'id>) -> Self::Scoped<'id>;
    }
}

/// A transform input, output, or tuple of declarations.
///
/// Use `()` for a callback with no declarations. The callback receives one
/// capability for each declaration, in the same tuple shape.
pub trait TransformHandles: sealed::Handles {}

impl<H: sealed::Handles> TransformHandles for H {}

impl sealed::Handles for () {
    type Scoped<'id> = ();

    fn in_registration(&self, _: &Arc<()>) -> bool {
        true
    }

    fn scope<'id>(&self, _: &Invocation<'id>) {}
}

impl<R: 'static> sealed::Handles for RegisteredTransformInput<R> {
    type Scoped<'id> = TransformInput<'id, R>;

    fn in_registration(&self, registration: &Arc<()>) -> bool {
        Arc::ptr_eq(&self.registration, registration)
    }

    fn scope<'id>(&self, _: &Invocation<'id>) -> Self::Scoped<'id> {
        TransformInput {
            bound: self.bound.clone(),
            open: self.open.clone(),
            scope: PhantomData,
        }
    }
}

impl<P: 'static> sealed::Handles for RegisteredTransformOutput<P> {
    type Scoped<'id> = TransformOutput<'id, P>;

    fn in_registration(&self, registration: &Arc<()>) -> bool {
        Arc::ptr_eq(&self.registration, registration)
    }

    fn scope<'id>(&self, _: &Invocation<'id>) -> Self::Scoped<'id> {
        TransformOutput {
            apply: self.apply.clone(),
            scope: PhantomData,
        }
    }
}

macro_rules! tuple_handles {
    ($($handle:ident: $index:tt),+) => {
        impl<$($handle: sealed::Handles),+> sealed::Handles for ($($handle,)+) {
            type Scoped<'id> = ($($handle::Scoped<'id>,)+);

            fn in_registration(&self, registration: &Arc<()>) -> bool {
                $(self.$index.in_registration(registration))&&+
            }

            fn scope<'id>(&self, invocation: &Invocation<'id>) -> Self::Scoped<'id> {
                ($(self.$index.scope(invocation),)+)
            }
        }
    };
}

tuple_handles!(A: 0, B: 1);
tuple_handles!(A: 0, B: 1, C: 2);
tuple_handles!(A: 0, B: 1, C: 2, D: 3);
tuple_handles!(A: 0, B: 1, C: 2, D: 3, E: 4);
tuple_handles!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5);
tuple_handles!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6);
tuple_handles!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6, H: 7);
tuple_handles!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6, H: 7, I: 8);
tuple_handles!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6, H: 7, I: 8, J: 9);
tuple_handles!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6, H: 7, I: 8, J: 9, K: 10);
tuple_handles!(A: 0, B: 1, C: 2, D: 3, E: 4, F: 5, G: 6, H: 7, I: 8, J: 9, K: 10, L: 11);
