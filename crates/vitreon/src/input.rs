//! The layout required by a scalar expression or complete operation.

use crate::{Params, schema::Invariant};

mod sealed {
    pub trait Layout {}
}

/// An expression or operation with no parameter references.
#[doc(hidden)]
pub struct AnyLayout;

/// An expression or operation whose references belong to `P`.
#[doc(hidden)]
pub struct Uses<P>(Invariant<P>);

/// A parameter layout requirement carried through expression and operation types.
#[doc(hidden)]
pub trait InputLayout: sealed::Layout + 'static {}
impl sealed::Layout for AnyLayout {}
impl InputLayout for AnyLayout {}
impl<P: Params> sealed::Layout for Uses<P> {}
impl<P: Params> InputLayout for Uses<P> {}

/// Combine two compatible parameter layout requirements.
#[doc(hidden)]
pub trait MergeLayout<R: InputLayout>: InputLayout {
    /// The requirement shared by both operands.
    type Merged: InputLayout;
}

impl<R: InputLayout> MergeLayout<R> for AnyLayout {
    type Merged = R;
}

impl<P: Params> MergeLayout<AnyLayout> for Uses<P> {
    type Merged = Self;
}

impl<P: Params> MergeLayout<Self> for Uses<P> {
    type Merged = Self;
}

pub type Combined<L, R> = <L as MergeLayout<R>>::Merged;

pub(crate) trait Accepts<P: Params>: InputLayout {}
impl<P: Params> Accepts<P> for AnyLayout {}
impl<P: Params> Accepts<P> for Uses<P> {}

/// Fold the parameter layout requirements of a tuple projection.
#[doc(hidden)]
pub trait MergeLayouts {
    type Merged: InputLayout;
}

impl MergeLayouts for () {
    type Merged = AnyLayout;
}

impl<Head, Tail> MergeLayouts for (Head, Tail)
where
    Tail: MergeLayouts,
    Head: MergeLayout<Tail::Merged>,
{
    type Merged = Combined<Head, Tail::Merged>;
}
