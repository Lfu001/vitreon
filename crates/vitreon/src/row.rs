use std::{
    any::Any,
    hash::{Hash, Hasher},
    sync::Arc,
};

use crate::{
    Group, JoinRow, ScalarValue,
    concurrency::RowId,
    persistent_scalar::{self, Value},
};

trait ErasedScalar: Send + Sync {
    fn as_any(&self) -> &dyn Any;
    fn persistent_value(&self) -> Value;
    fn persistent_type(&self) -> persistent_scalar::ScalarType;
    fn equals(&self, other: &dyn ErasedScalar) -> bool;
    fn hash(&self, state: &mut dyn Hasher);
    fn is_null(&self) -> bool;
}

impl<V: ScalarValue> ErasedScalar for V {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn persistent_value(&self) -> Value {
        persistent_scalar::encode(self)
    }

    fn persistent_type(&self) -> persistent_scalar::ScalarType {
        persistent_scalar::scalar_type::<V>()
    }

    fn equals(&self, other: &dyn ErasedScalar) -> bool {
        other.as_any().downcast_ref::<V>() == Some(self)
    }

    fn hash(&self, mut state: &mut dyn Hasher) {
        Hash::hash(self, &mut state);
    }

    fn is_null(&self) -> bool {
        self.__as_value().is_none()
    }
}

/// An owned scalar encoded by a Vitreon derive.
#[doc(hidden)]
#[derive(Clone)]
pub struct EncodedScalar(Arc<dyn ErasedScalar>);

impl EncodedScalar {
    #[doc(hidden)]
    pub fn new<V: ScalarValue>(value: V) -> Self {
        Self(Arc::new(value))
    }

    pub(crate) fn persistent_value(&self) -> Value {
        self.0.persistent_value()
    }

    pub(crate) fn persistent_type(&self) -> persistent_scalar::ScalarType {
        self.0.persistent_type()
    }

    pub(crate) fn get<V: ScalarValue>(&self) -> &V {
        self.0.as_any().downcast_ref().expect("typed scalar field")
    }

    pub(crate) fn is_null(&self) -> bool {
        self.0.is_null()
    }
}

impl PartialEq for EncodedScalar {
    fn eq(&self, other: &Self) -> bool {
        self.0.equals(&*other.0)
    }
}

impl Eq for EncodedScalar {}

impl Hash for EncodedScalar {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

/// The scalar values of an encoded table row.
#[doc(hidden)]
pub type EncodedRow = Vec<EncodedScalar>;

/// The bind-time representation of application parameters.
#[doc(hidden)]
pub enum EncodedParams {
    Scalars(Vec<EncodedScalar>),
    Batch(Vec<EncodedRow>),
}

impl EncodedParams {
    pub(crate) fn scalar(&self, index: usize) -> &EncodedScalar {
        match self {
            Self::Scalars(values) => &values[index],
            Self::Batch(_) => unreachable!("a batch has no scalar parameters"),
        }
    }
}

/// A row context owned by the evaluator. Its payload is a scalar record, a
/// joined pair, or a group constructed by the query engine.
#[doc(hidden)]
#[derive(Clone)]
pub struct EvalRow(Arc<dyn Any + Send + Sync>, Option<RowId>);

impl EvalRow {
    pub(crate) fn table(fields: EncodedRow) -> Self {
        Self::indexed_table(fields, RowId::new())
    }

    pub(crate) fn indexed_table(fields: EncodedRow, id: RowId) -> Self {
        Self(Arc::new(fields), Some(id))
    }

    pub(crate) fn replacement(&self, fields: EncodedRow) -> Self {
        Self(Arc::new(fields), self.1.clone())
    }

    pub(crate) fn id(&self) -> &RowId {
        self.1.as_ref().expect("a table row has an identity")
    }

    pub(crate) fn join<L: Send + Sync + 'static, R: Send + Sync + 'static>(
        pair: JoinRow<L, R>,
    ) -> Self {
        Self(Arc::new(pair), None)
    }

    pub(crate) fn group<T: 'static, K: Send + Sync + 'static>(group: Group<T, K>) -> Self {
        Self(Arc::new(group), None)
    }

    pub(crate) fn get<T: 'static>(&self) -> &T {
        self.0.downcast_ref().expect("typed row context")
    }
}
