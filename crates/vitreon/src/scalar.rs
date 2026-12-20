use std::{
    cmp::Ordering,
    hash::{Hash, Hasher},
};

use crate::ExecutionError;

mod sealed {
    pub trait ScalarValue: crate::persistent_scalar::Codec {}
}

/// A scalar that can be stored, bound, or returned by an expression.
///
/// `Option<V>` adds SQL NULL to any non-null [`Scalar`].
pub trait ScalarValue: sealed::ScalarValue + Clone + Ord + Hash + Send + Sync + 'static {
    /// The scalar type without NULL.
    type Value: Scalar;
    /// Boolean result with the same nullability as this type.
    type Truth: Predicate;

    #[doc(hidden)]
    fn __value(self) -> Option<Self::Value>;
    #[doc(hidden)]
    fn __as_value(&self) -> Option<&Self::Value>;
    #[doc(hidden)]
    fn __truth(value: Option<bool>) -> Self::Truth;
}

/// A scalar whose Rust type cannot represent SQL NULL.
///
/// The initial types are `bool`, `i32`, `i64`, [`Decimal`], [`F64`],
/// `String` (UTF-8), `Vec<u8>` (bytes), [`Uuid`], [`Date`], and
/// [`Timestamp`].
pub trait Scalar: ScalarValue<Value = Self, Truth = bool> {}

/// A Boolean condition. `None` represents UNKNOWN.
pub trait Predicate: ScalarValue<Truth = Self> {
    #[doc(hidden)]
    fn __into_truth(self) -> Option<bool>;
}

impl Predicate for bool {
    fn __into_truth(self) -> Option<bool> {
        Some(self)
    }
}

impl Predicate for Option<bool> {
    fn __into_truth(self) -> Option<bool> {
        self
    }
}

macro_rules! non_null_scalar {
    ([$($generic:tt)*] $scalar:ty $(where $bound:ty: $valid:path)?) => {
        impl<$($generic)*> sealed::ScalarValue for $scalar $(where $bound: $valid)? {}
        impl<$($generic)*> ScalarValue for $scalar $(where $bound: $valid)? {
            type Value = Self;
            type Truth = bool;
            fn __value(self) -> Option<Self> { Some(self) }
            fn __as_value(&self) -> Option<&Self> { Some(self) }
            fn __truth(value: Option<bool>) -> bool { value.expect("non-null operands") }
        }
        impl<$($generic)*> Scalar for $scalar $(where $bound: $valid)? {}
    };
}

non_null_scalar!([] bool);
non_null_scalar!([] i32);
non_null_scalar!([] i64);
non_null_scalar!([] String);
non_null_scalar!([] Vec<u8>);
non_null_scalar!([] F64);
non_null_scalar!([const P: u32, const S: u32] Decimal<P, S>
    where DecimalPrecision<P>: ValidDecimalScale<S>
);
non_null_scalar!([] Uuid);
non_null_scalar!([] Date);
non_null_scalar!([] Timestamp);

impl<V: Scalar> sealed::ScalarValue for Option<V> {}
impl<V: Scalar> ScalarValue for Option<V> {
    type Value = V;
    type Truth = Option<bool>;
    fn __value(self) -> Option<V> {
        self
    }
    fn __as_value(&self) -> Option<&V> {
        self.as_ref()
    }
    fn __truth(value: Option<bool>) -> Option<bool> {
        value
    }
}

/// A finite IEEE-754 binary64 value with one representation for signed zero.
///
/// Construct it with [`F64::new`] before binding or storing it. Arithmetic
/// requires an exact binary64 result and reports division by zero or overflow.
///
/// ```
/// use vitreon::{ExecutionError, F64, Params};
///
/// #[derive(Params)]
/// struct Input { value: F64 }
///
/// let input = Input { value: F64::new(0.5)? };
/// assert_eq!(input.value.get(), 0.5);
/// assert_eq!(F64::new(f64::NAN), Err(ExecutionError::NonFiniteFloat));
/// # Ok::<(), ExecutionError>(())
/// ```
///
/// A raw `f64` can contain non-finite values, so the following parameter
/// declaration fails to compile.
///
/// ```compile_fail,E0277
/// #[derive(vitreon::Params)]
/// struct Input { value: f64 }
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct F64(f64);

impl F64 {
    /// Reject NaN and either infinity. Canonicalize signed zero.
    pub fn new(value: f64) -> Result<Self, ExecutionError> {
        if !value.is_finite() {
            return Err(ExecutionError::NonFiniteFloat);
        }
        Ok(Self(if value == 0.0 { 0.0 } else { value }))
    }

    /// Return the finite value.
    pub fn get(self) -> f64 {
        self.0
    }
}

impl TryFrom<f64> for F64 {
    type Error = ExecutionError;

    fn try_from(value: f64) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl Eq for F64 {}

impl PartialOrd for F64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for F64 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl Hash for F64 {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.to_bits().hash(state);
    }
}

/// The precision marker used in generic bounds on [`Decimal`].
pub struct DecimalPrecision<const P: u32>;

/// A valid decimal scale `S` for a [`DecimalPrecision`].
///
/// Vitreon implements this trait for every precision in `1..=38` and
/// each scale in `0..=P`.
pub trait ValidDecimalScale<const S: u32> {}

macro_rules! decimal_scales {
    ($precision:literal: $($scale:literal),+) => {
        $(impl ValidDecimalScale<$scale> for DecimalPrecision<$precision> {})+
    };
}

// At each step the descending list's head gives the precision and the
// remaining values give all smaller positive scales.
macro_rules! decimal_precisions {
    () => {};
    ($precision:literal $(, $rest:literal)*) => {
        decimal_scales!($precision: $precision $(, $rest)*, 0);
        decimal_precisions!($($rest),*);
    };
}

decimal_precisions!(
    38, 37, 36, 35, 34, 33, 32, 31, 30, 29, 28, 27, 26, 25, 24, 23, 22, 21, 20, 19, 18, 17, 16, 15,
    14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1
);

/// A fixed-scale decimal with precision `P` and scale `S`.
///
/// Construct it from the signed integer coefficient of `coefficient × 10⁻ˢ`.
/// Precision is in `1..=38` and scale is in `0..=P`.
///
/// Use [`ValidDecimalScale`] when naming the type with generic arguments.
///
/// ```
/// use vitreon::{Decimal, DecimalPrecision, ExecutionError, ValidDecimalScale};
///
/// fn decimal<const P: u32, const S: u32>(value: i128) -> Result<Decimal<P, S>, ExecutionError>
/// where
///     DecimalPrecision<P>: ValidDecimalScale<S>,
/// {
///     Decimal::from_coefficient(value)
/// }
///
/// assert_eq!(decimal::<1, 0>(9)?.coefficient(), 9);
/// assert_eq!(decimal::<38, 38>(-1)?.coefficient(), -1);
/// assert_eq!(decimal::<1, 0>(10), Err(ExecutionError::DecimalOverflow));
/// # Ok::<(), ExecutionError>(())
/// ```
///
/// The same bounds apply when the only value in the program is NULL.
///
/// ```compile_fail,E0277
/// use vitreon::{Decimal, Expr};
///
/// let _ = Expr::<(), Option<Decimal<2, 3>>>::literal(None);
/// ```
///
/// ```compile_fail,E0277
/// use vitreon::Decimal;
///
/// struct Invalid { amount: Decimal<0, 0> }
/// ```
///
/// ```compile_fail,E0277
/// use vitreon::{Decimal, Expr};
///
/// let _ = Expr::<(), i64>::literal(0).cast::<Decimal<39, 0>>();
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Decimal<const P: u32, const S: u32>(i128)
where
    DecimalPrecision<P>: ValidDecimalScale<S>;

impl<const P: u32, const S: u32> Decimal<P, S>
where
    DecimalPrecision<P>: ValidDecimalScale<S>,
{
    /// Reject a coefficient that exceeds the declared precision.
    pub fn from_coefficient(coefficient: i128) -> Result<Self, ExecutionError> {
        if coefficient.unsigned_abs() >= 10_u128.pow(P) {
            return Err(ExecutionError::DecimalOverflow);
        }
        Ok(Self(coefficient))
    }

    /// Return the exact signed coefficient.
    pub fn coefficient(self) -> i128 {
        self.0
    }
}

/// A UUID compared in canonical byte order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Uuid([u8; 16]);

impl Uuid {
    /// Construct from the sixteen UUID bytes in network order.
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// Return the sixteen UUID bytes.
    pub const fn to_bytes(self) -> [u8; 16] {
        self.0
    }
}

/// A Gregorian date represented by signed days since 1970-01-01.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date(i32);

impl Date {
    /// Construct from a day offset from 1970-01-01.
    pub const fn from_days_since_epoch(days: i32) -> Self {
        Self(days)
    }

    /// Return the day offset.
    pub const fn days_since_epoch(self) -> i32 {
        self.0
    }
}

/// A UTC timestamp represented by signed microseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(i64);

impl Timestamp {
    /// Construct from a UTC microsecond offset from the Unix epoch.
    pub const fn from_micros_since_epoch(micros: i64) -> Self {
        Self(micros)
    }

    /// Return the UTC microsecond offset.
    pub const fn micros_since_epoch(self) -> i64 {
        self.0
    }
}
