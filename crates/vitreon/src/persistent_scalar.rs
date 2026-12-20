use serde::{Deserialize, Serialize};

use crate::{
    Date, Decimal, DecimalPrecision, F64, Scalar, ScalarValue, Timestamp, Uuid, ValidDecimalScale,
};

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
    ([$($generic:tt)*] $scalar:ty $(where $bound:ty: $valid:path)?,
      $kind:expr, $variant:ident, $encode:expr, $decode:expr) => {
        #[allow(private_interfaces)]
        impl<$($generic)*> Codec for $scalar $(where $bound: $valid)? {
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
scalar_codec!([const P: u32, const S: u32] Decimal<P, S>
    where DecimalPrecision<P>: ValidDecimalScale<S>, Kind::Decimal(P, S), Decimal,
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

impl ScalarType {
    pub(crate) fn same_kind(self, other: Self) -> bool {
        self.kind == other.kind
    }

    pub(crate) fn valid(self) -> bool {
        match self.kind {
            Kind::Decimal(precision, scale) => (1..=38).contains(&precision) && scale <= precision,
            _ => true,
        }
    }

    pub(crate) fn rust_type(self) -> String {
        let base = match self.kind {
            Kind::Bool => "bool",
            Kind::I32 => "i32",
            Kind::I64 => "i64",
            Kind::Text => "::std::string::String",
            Kind::Bytes => "::std::vec::Vec<u8>",
            Kind::Decimal(precision, scale) => {
                let decimal = format!("::vitreon::Decimal<{precision}, {scale}>");
                return if self.nullable {
                    format!("::core::option::Option<{decimal}>")
                } else {
                    decimal
                };
            }
            Kind::Float => "::vitreon::F64",
            Kind::Uuid => "::vitreon::Uuid",
            Kind::Date => "::vitreon::Date",
            Kind::Timestamp => "::vitreon::Timestamp",
        };
        if self.nullable {
            format!("::core::option::Option<{base}>")
        } else {
            base.to_owned()
        }
    }

    pub(crate) fn encode_history(self, out: &mut crate::migration::Encoding) {
        out.tag(self.nullable.into());
        match self.kind {
            Kind::Bool => out.tag(0),
            Kind::I32 => out.tag(1),
            Kind::I64 => out.tag(2),
            Kind::Text => out.tag(3),
            Kind::Bytes => out.tag(4),
            Kind::Decimal(precision, scale) => {
                out.tag(5);
                out.raw(&precision.to_le_bytes());
                out.raw(&scale.to_le_bytes());
            }
            Kind::Float => out.tag(6),
            Kind::Uuid => out.tag(7),
            Kind::Date => out.tag(8),
            Kind::Timestamp => out.tag(9),
        }
    }
}

impl Value {
    pub(crate) fn encode_history(&self, out: &mut crate::migration::Encoding) {
        match self {
            Self::Null => out.tag(0),
            Self::Bool(value) => {
                out.tag(1);
                out.tag((*value).into());
            }
            Self::I32(value) => {
                out.tag(2);
                out.raw(&value.to_le_bytes());
            }
            Self::I64(value) => {
                out.tag(3);
                out.raw(&value.to_le_bytes());
            }
            Self::Text(value) => {
                out.tag(4);
                out.bytes(value.as_bytes());
            }
            Self::Bytes(value) => {
                out.tag(5);
                out.bytes(value);
            }
            Self::Decimal(value) => {
                out.tag(6);
                out.raw(&value.to_le_bytes());
            }
            Self::Float(value) => {
                out.tag(7);
                out.raw(&value.to_le_bytes());
            }
            Self::Uuid(value) => {
                out.tag(8);
                out.raw(value);
            }
            Self::Date(value) => {
                out.tag(9);
                out.raw(&value.to_le_bytes());
            }
            Self::Timestamp(value) => {
                out.tag(10);
                out.raw(&value.to_le_bytes());
            }
        }
    }
}
