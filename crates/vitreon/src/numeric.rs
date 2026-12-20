use num_bigint::{BigInt, BigUint, Sign};
use num_traits::{ToPrimitive, Zero};

use crate::{
    Decimal, DecimalPrecision, ExecutionError, F64, Scalar, ScalarValue, ValidDecimalScale,
};

use ExecutionError::{
    DecimalOverflow, DivisionByZero, InexactResult, IntegerOverflow, InvalidConversion,
};

/// A non-null numeric scalar supporting checked arithmetic and numeric casts.
pub trait Numeric: Scalar + sealed::Numeric {
    /// The result type of AVG. Integer averages use `Decimal<38, 18>`.
    type Average: Numeric;
}

/// A numeric expression type, including nullable numeric scalars.
pub trait Number: ScalarValue<Value: Numeric> {
    /// Preserve nullability when converting to another numeric scalar.
    type With<N: Numeric>: Number;

    #[doc(hidden)]
    fn __with<N: Numeric>(value: Option<N>) -> Self::With<N>;
    #[doc(hidden)]
    fn __number(value: Option<Self::Value>) -> Self;
}

impl<N: Numeric> Number for N {
    type With<M: Numeric> = M;
    #[doc(hidden)]
    fn __with<M: Numeric>(value: Option<M>) -> M {
        value.expect("non-null operand")
    }
    #[doc(hidden)]
    fn __number(value: Option<N>) -> N {
        value.expect("non-null operand")
    }
}

impl<N: Numeric> Number for Option<N> {
    type With<M: Numeric> = Option<M>;
    fn __with<M: Numeric>(value: Option<M>) -> Option<M> {
        value
    }
    fn __number(value: Option<N>) -> Self {
        value
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Arithmetic {
    Add,
    Sub,
    Mul,
    Div,
}

pub enum NumberValue {
    Fixed(BigInt, u32),
    Float(F64),
}

#[allow(private_interfaces)]
mod sealed {
    use super::*;

    pub trait Numeric: Sized {
        fn encode(self) -> NumberValue;
        fn decode(value: NumberValue) -> Result<Self, ExecutionError>;
    }
}

const FLOAT_UNIT_EXPONENT: u32 = 1074;

fn power_of_ten(scale: u32) -> BigInt {
    BigInt::from(10).pow(scale)
}

fn exact_div(numerator: BigInt, denominator: BigInt) -> Result<BigInt, ExecutionError> {
    if denominator.is_zero() {
        return Err(DivisionByZero);
    }
    if &numerator % &denominator != BigInt::ZERO {
        return Err(InexactResult);
    }
    Ok(numerator / denominator)
}

impl NumberValue {
    fn fraction(self) -> (BigInt, BigInt) {
        match self {
            Self::Fixed(value, scale) => (value, power_of_ten(scale)),
            Self::Float(value) => (float_units(value), BigInt::from(1) << FLOAT_UNIT_EXPONENT),
        }
    }

    fn coefficient(self, scale: u32) -> Result<BigInt, ExecutionError> {
        let (numerator, denominator) = self.fraction();
        exact_div(numerator * power_of_ten(scale), denominator)
    }
}

macro_rules! integer {
    ($ty:ty, $convert:ident) => {
        impl Numeric for $ty {
            type Average = Decimal<38, 18>;
        }
        impl sealed::Numeric for $ty {
            fn encode(self) -> NumberValue {
                NumberValue::Fixed(self.into(), 0)
            }
            fn decode(value: NumberValue) -> Result<Self, ExecutionError> {
                value.coefficient(0)?.$convert().ok_or(IntegerOverflow)
            }
        }
    };
}

integer!(i32, to_i32);
integer!(i64, to_i64);

impl<const P: u32, const S: u32> Numeric for Decimal<P, S>
where
    DecimalPrecision<P>: ValidDecimalScale<S>,
{
    type Average = Self;
}
impl<const P: u32, const S: u32> sealed::Numeric for Decimal<P, S>
where
    DecimalPrecision<P>: ValidDecimalScale<S>,
{
    fn encode(self) -> NumberValue {
        NumberValue::Fixed(self.coefficient().into(), S)
    }

    fn decode(value: NumberValue) -> Result<Self, ExecutionError> {
        Self::from_coefficient(value.coefficient(S)?.to_i128().ok_or(DecimalOverflow)?)
    }
}

impl Numeric for F64 {
    type Average = Self;
}
impl sealed::Numeric for F64 {
    fn encode(self) -> NumberValue {
        NumberValue::Float(self)
    }

    fn decode(value: NumberValue) -> Result<Self, ExecutionError> {
        match value {
            NumberValue::Float(value) => Ok(value),
            NumberValue::Fixed(coefficient, scale) => {
                checked_float(coefficient << FLOAT_UNIT_EXPONENT, power_of_ten(scale))
            }
        }
    }
}

pub(crate) fn cast<A: Numeric, B: Numeric>(from: A) -> Result<B, ExecutionError> {
    B::decode(from.encode()).map_err(|_| InvalidConversion)
}

pub(crate) fn arithmetic<N: Numeric>(
    operation: Arithmetic,
    left: N,
    right: N,
) -> Result<N, ExecutionError> {
    let value = match (left.encode(), right.encode()) {
        (NumberValue::Fixed(left, scale), NumberValue::Fixed(right, _)) => {
            let coefficient = match operation {
                Arithmetic::Add => left + right,
                Arithmetic::Sub => left - right,
                Arithmetic::Mul => exact_div(left * right, power_of_ten(scale))?,
                Arithmetic::Div => exact_div(left * power_of_ten(scale), right)?,
            };
            NumberValue::Fixed(coefficient, scale)
        }
        (NumberValue::Float(left), NumberValue::Float(right)) => {
            let (left, right) = (float_units(left), float_units(right));
            let (numerator, denominator) = match operation {
                Arithmetic::Add => (left + right, 1.into()),
                Arithmetic::Sub => (left - right, 1.into()),
                Arithmetic::Mul => (left * right, BigInt::from(1) << FLOAT_UNIT_EXPONENT),
                Arithmetic::Div => (left << FLOAT_UNIT_EXPONENT, right),
            };
            NumberValue::Float(checked_float(numerator, denominator)?)
        }
        _ => unreachable!("both operands have the same numeric type"),
    };
    N::decode(value)
}

enum AggregateSum {
    Fixed(BigInt, u32),
    Float(BigInt),
}

pub(crate) struct Sum(Option<AggregateSum>);

impl Sum {
    pub(crate) fn new() -> Self {
        Self(None)
    }

    pub(crate) fn push(&mut self, value: impl Numeric) {
        let next = match value.encode() {
            NumberValue::Fixed(next, scale) => AggregateSum::Fixed(next, scale),
            NumberValue::Float(next) => AggregateSum::Float(float_units(next)),
        };
        self.0 = Some(match (self.0.take(), next) {
            (None, next) => next,
            (Some(AggregateSum::Fixed(sum, scale)), AggregateSum::Fixed(next, _)) => {
                AggregateSum::Fixed(sum + next, scale)
            }
            (Some(AggregateSum::Float(sum)), AggregateSum::Float(next)) => {
                AggregateSum::Float(sum + next)
            }
            _ => unreachable!("aggregate input has one numeric type"),
        });
    }

    pub(crate) fn finish<N: Numeric>(self) -> Result<Option<N>, ExecutionError> {
        self.0
            .map(|sum| {
                let value = match sum {
                    AggregateSum::Fixed(sum, scale) => NumberValue::Fixed(sum, scale),
                    AggregateSum::Float(sum) => NumberValue::Float(checked_float(sum, 1.into())?),
                };
                N::decode(value)
            })
            .transpose()
    }

    pub(crate) fn average<N: Numeric>(self, count: u64) -> Result<Option<N>, ExecutionError> {
        let Some(sum) = self.0 else { return Ok(None) };
        let average = match sum {
            AggregateSum::Fixed(sum, scale) => {
                // 38 output digits suffice to represent every supported fixed scale.
                let quotient = exact_div(sum * power_of_ten(38 - scale), count.into())?;
                NumberValue::Fixed(quotient, 38)
            }
            AggregateSum::Float(sum) => NumberValue::Float(checked_float(sum, count.into())?),
        };
        N::decode(average).map(Some)
    }
}

// Every finite binary64 value is an integral multiple of 2^-1074. Accumulate
// these units so SUM and AVG only check the final result.
fn float_units(value: F64) -> BigInt {
    let bits = value.get().to_bits();
    let exponent = ((bits >> 52) & 0x7ff) as usize;
    let fraction = bits & ((1 << 52) - 1);
    let units = if exponent == 0 {
        BigInt::from(fraction)
    } else {
        BigInt::from(fraction | (1 << 52)) << (exponent - 1)
    };
    if bits >> 63 == 0 { units } else { -units }
}

// Convert an exact fraction of the smallest subnormal unit back to binary64.
fn checked_float(numerator: BigInt, denominator: BigInt) -> Result<F64, ExecutionError> {
    if denominator.is_zero() {
        return Err(DivisionByZero);
    }
    // The largest finite value has a 53-bit significand and exponent field 2046.
    let max_units = BigUint::from((1_u64 << 53) - 1) << 2045_u32;
    if numerator.magnitude() > &(max_units * denominator.magnitude()) {
        return Err(ExecutionError::NonFiniteFloat);
    }

    let units = exact_div(numerator, denominator)?;
    let magnitude = units.magnitude();
    // Subnormals use all their unit bits. For normals only 53 bits can be stored.
    let shift = magnitude.bits().saturating_sub(53);
    let significand = (magnitude >> shift).to_u64().expect("at most 53 bits");
    if magnitude != &(BigUint::from(significand) << shift) {
        return Err(InexactResult);
    }
    let exponent = if significand < 1 << 52 { 0 } else { shift + 1 };
    let sign = u64::from(units.sign() == Sign::Minus);
    let fraction = significand & ((1 << 52) - 1);
    F64::new(f64::from_bits((sign << 63) | (exponent << 52) | fraction))
}
