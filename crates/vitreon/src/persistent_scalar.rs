use serde::{Deserialize, Serialize};

use crate::{Date, Decimal, F64, Scalar, ScalarValue, Timestamp, Uuid};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ScalarType {
    kind: Kind,
    nullable: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Kind {
    Bool,
    I32,
    I64,
    Text,
    Bytes,
    Decimal(u32, u32),
    Float,
    Uuid,
    Date,
    Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Value {
    Null,
    Bool(bool),
    I32(i32),
    I64(i64),
    Text(String),
    Bytes(Vec<u8>),
    Decimal(i128),
    Float(u64),
    Uuid([u8; 16]),
    Date(i32),
    Timestamp(i64),
}

#[allow(private_interfaces)]
pub trait Codec: Sized {
    const PERSISTENT_TYPE: ScalarType;

    fn persist_encode(&self) -> Value;
    fn persist_decode(value: Value) -> Option<Self>;
}

pub(crate) fn scalar_type<V: ScalarValue>() -> ScalarType {
    V::PERSISTENT_TYPE
}

pub(crate) fn encode<V: ScalarValue>(value: &V) -> Value {
    value.persist_encode()
}

pub(crate) fn decode<V: ScalarValue>(value: Value) -> Option<V> {
    V::persist_decode(value)
}

macro_rules! scalar_codec {
    ([$($generic:tt)*] $scalar:ty, $kind:expr, $variant:ident, $encode:expr, $decode:expr) => {
        #[allow(private_interfaces)]
        impl<$($generic)*> Codec for $scalar {
            const PERSISTENT_TYPE: ScalarType = ScalarType { kind: $kind, nullable: false };

            fn persist_encode(&self) -> Value {
                Value::$variant($encode(self))
            }

            fn persist_decode(value: Value) -> Option<Self> {
                match value {
                    Value::$variant(value) => $decode(value),
                    _ => None,
                }
            }
        }
    };
}

scalar_codec!([] bool, Kind::Bool, Bool, |v: &bool| *v, Some);
scalar_codec!([] i32, Kind::I32, I32, |v: &i32| *v, Some);
scalar_codec!([] i64, Kind::I64, I64, |v: &i64| *v, Some);
scalar_codec!([] String, Kind::Text, Text, String::clone, Some);
scalar_codec!([] Vec<u8>, Kind::Bytes, Bytes, Vec::clone, Some);
scalar_codec!([] F64, Kind::Float, Float, |v: &F64| v.get().to_bits(), |bits| {
    F64::new(f64::from_bits(bits)).ok()
});
scalar_codec!([] Uuid, Kind::Uuid, Uuid, |v: &Uuid| v.to_bytes(), |v| {
    Some(Uuid::from_bytes(v))
});
scalar_codec!([] Date, Kind::Date, Date, |v: &Date| v.days_since_epoch(), |v| {
    Some(Date::from_days_since_epoch(v))
});
scalar_codec!([] Timestamp, Kind::Timestamp, Timestamp, |v: &Timestamp| v.micros_since_epoch(), |v| {
    Some(Timestamp::from_micros_since_epoch(v))
});
scalar_codec!([const P: u32, const S: u32] Decimal<P, S>, Kind::Decimal(P, S), Decimal,
    |v: &Decimal<P, S>| v.coefficient(), |v| Decimal::from_coefficient(v).ok()
);

#[allow(private_interfaces)]
impl<V: Scalar> Codec for Option<V> {
    const PERSISTENT_TYPE: ScalarType = ScalarType {
        kind: V::PERSISTENT_TYPE.kind,
        nullable: true,
    };

    fn persist_encode(&self) -> Value {
        self.as_ref().map_or(Value::Null, V::persist_encode)
    }

    fn persist_decode(value: Value) -> Option<Self> {
        match value {
            Value::Null => Some(None),
            value => V::persist_decode(value).map(Some),
        }
    }
}
