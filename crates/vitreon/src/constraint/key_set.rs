//! Type-level column sets for matching declared candidate keys.

use std::marker::PhantomData;

use crate::{Here, Next, UniqueKey};

pub trait Positions {
    type Append<Tail>;
}

impl Positions for () {
    type Append<Tail> = Tail;
}

// Each selected column has one bit. Missing columns after the last selected
// column are omitted, so the mask has a canonical representation.
pub struct Present<V = ()>(PhantomData<fn() -> V>);
pub struct Absent;

pub trait Insert<I, V = ()> {
    type Mask;
}

impl<V> Insert<Here, V> for () {
    type Mask = (Present<V>, ());
}

impl<Tail, V> Insert<Here, V> for (Absent, Tail) {
    type Mask = (Present<V>, Tail);
}

// Read beyond the end of a mask as absent while preserving its canonical
// representation. Taking several bits at once keeps insertion shallow.
pub trait Padded {
    type Head;
    type Tail;
}

impl Padded for () {
    type Head = Absent;
    type Tail = ();
}

impl<H, T> Padded for (H, T) {
    type Head = H;
    type Tail = T;
}

macro_rules! pattern {
    ($tail:ty;) => { $tail };
    ($tail:ty; $head:ty $(, $rest:ty)*) => {
        ($head, pattern!($tail; $($rest),*))
    };
}

// Tuple keys can contain many fields. Append whole groups so resolving the
// flattened position list does not consume one solver level per column.
macro_rules! positions {
    ($tail:ty; $($extra:ident),*; $($head:ident),+) => {
        impl<$($extra: Positions,)* $($head),+> Positions for pattern!($tail; $($head),+) {
            type Append<Tail> = pattern!(<$tail as Positions>::Append<Tail>; $($head),+);
        }
    };
}

positions!(() ; ; A);
positions!(() ; ; A, B);
positions!(() ; ; A, B, C);
positions!(() ; ; A, B, C, D);
positions!(() ; ; A, B, C, D, E);
positions!(() ; ; A, B, C, D, E, F);
positions!(() ; ; A, B, C, D, E, F, G);
positions!(Rest; Rest; A, B, C, D, E, F, G, H);

macro_rules! next {
    ($position:ty;) => { $position };
    ($position:ty; $head:ident $(, $rest:ident)*) => {
        Next<next!($position; $($rest),*)>
    };
}

type Step0<M> = M;
type Step1<M> = <Step0<M> as Padded>::Tail;
type Step2<M> = <Step1<M> as Padded>::Tail;
type Step3<M> = <Step2<M> as Padded>::Tail;
type Step4<M> = <Step3<M> as Padded>::Tail;
type Step5<M> = <Step4<M> as Padded>::Tail;
type Step6<M> = <Step5<M> as Padded>::Tail;
type Step7<M> = <Step6<M> as Padded>::Tail;
type Step8<M> = <Step7<M> as Padded>::Tail;

macro_rules! insert {
    ($position:ty; $($extra:ident),*; $last:ident; $($step:ident),+) => {
        impl<M, V, $($extra,)*> Insert<next!($position; $($step),+), V> for M
        where
            $($step<M>: Padded,)+
            $last<M>: Insert<$position, V>,
        {
            type Mask = pattern!(<$last<M> as Insert<$position, V>>::Mask; $(<$step<M> as Padded>::Head),+);
        }
    };
}

insert!(Here; ; Step1; Step0);
insert!(Here; ; Step2; Step0, Step1);
insert!(Here; ; Step3; Step0, Step1, Step2);
insert!(Here; ; Step4; Step0, Step1, Step2, Step3);
insert!(Here; ; Step5; Step0, Step1, Step2, Step3, Step4);
insert!(Here; ; Step6; Step0, Step1, Step2, Step3, Step4, Step5);
insert!(Here; ; Step7; Step0, Step1, Step2, Step3, Step4, Step5, Step6);
insert!(I; I; Step8; Step0, Step1, Step2, Step3, Step4, Step5, Step6, Step7);

/// Convert absolute column positions to a mask. Repeated positions cannot
/// implement this trait because inserting an occupied bit has no implementation.
pub trait DistinctPositions {
    type Mask;
}

impl DistinctPositions for () {
    type Mask = ();
}

// Process a small group of positions before recurring on the remaining list.
// Insertion still rejects duplicate positions within and across groups.
pub trait InsertAll<P> {
    type Mask;
}

impl<M> InsertAll<()> for M {
    type Mask = M;
}

pub trait PositionEntry {
    type Index;
    type Value;
}

impl PositionEntry for Here {
    type Index = Self;
    type Value = ();
}

impl<I> PositionEntry for Next<I> {
    type Index = Self;
    type Value = ();
}

impl<I, V> PositionEntry for (I, V) {
    type Index = I;
    type Value = V;
}

impl<M, I: PositionEntry, Tail> InsertAll<(I, Tail)> for M
where
    M: Insert<I::Index, I::Value>,
    M::Mask: InsertAll<Tail>,
{
    type Mask = <M::Mask as InsertAll<Tail>>::Mask;
}

macro_rules! distinct {
    ($tail:ty; $($extra:ident),*; $($head:ident),+) => {
        impl<$($extra: DistinctPositions,)* $($head),+> DistinctPositions for pattern!($tail; $($head),+)
        where
            <$tail as DistinctPositions>::Mask: InsertAll<pattern!(() ; $($head),+)>,
        {
            type Mask = <<$tail as DistinctPositions>::Mask as InsertAll<pattern!(() ; $($head),+)>>::Mask;
        }
    };
}

distinct!(() ; ; A);
distinct!(() ; ; A, B);
distinct!(() ; ; A, B, C);
distinct!(() ; ; A, B, C, D);
distinct!(() ; ; A, B, C, D, E);
distinct!(() ; ; A, B, C, D, E, F);
distinct!(() ; ; A, B, C, D, E, F, G);
distinct!(Tail; Tail; A, B, C, D, E, F, G, H);

// Pair absolute source and target positions in the order of the key values.
// Converting these entries to a mask uses the source position as the index
// and the corresponding target position as its value, making the result
// independent of the order in which the pairs were listed.
pub trait Paired<Rhs> {
    type Pairs;
}

impl Paired<()> for () {
    type Pairs = ();
}

macro_rules! paired {
    ($left:ty, $right:ty; $($extra:ident),*; $($head:ident:$other:ident),+) => {
        impl<$($extra,)* $($head, $other),+> Paired<pattern!($right; $($other),+)>
            for pattern!($left; $($head),+)
        where
            $left: Paired<$right>,
        {
            type Pairs = pattern!(<$left as Paired<$right>>::Pairs; $(($head, $other)),+);
        }
    };
}

paired!((), (); ; A:U);
paired!((), (); ; A:U, B:V);
paired!((), (); ; A:U, B:V, C:W);
paired!((), (); ; A:U, B:V, C:W, D:X);
paired!((), (); ; A:U, B:V, C:W, D:X, E:Y);
paired!((), (); ; A:U, B:V, C:W, D:X, E:Y, F:Z);
paired!((), (); ; A:U, B:V, C:W, D:X, E:Y, F:Z, G:P);
paired!(Left, Right; Left, Right; A:U, B:V, C:W, D:X, E:Y, F:Z, G:P, H:Q);

// Candidate positions are relative to the columns after their predecessor.
pub trait Prefix<Tail> {
    type Mask;
}

impl<Tail> Prefix<Tail> for Here {
    type Mask = (Present, Tail);
}

macro_rules! absent_prefix {
    ($tail:ty;) => { $tail };
    ($tail:ty; $head:ident $(, $rest:ident)*) => {
        (Absent, absent_prefix!($tail; $($rest),*))
    };
}

macro_rules! prefix {
    ($position:ty; $($extra:ident),*; $($skip:ident),+) => {
        impl<Tail, $($extra,)*> Prefix<Tail> for next!($position; $($skip),+)
        where
            $position: Prefix<Tail>,
        {
            type Mask = absent_prefix!(<$position as Prefix<Tail>>::Mask; $($skip),+);
        }
    };
}

prefix!(Here; ; A);
prefix!(Here; ; A, B);
prefix!(Here; ; A, B, C);
prefix!(Here; ; A, B, C, D);
prefix!(Here; ; A, B, C, D, E);
prefix!(Here; ; A, B, C, D, E, F);
prefix!(Here; ; A, B, C, D, E, F, G);
prefix!(I; I; A, B, C, D, E, F, G, H);

pub trait RelativeMask {
    type Mask;
}

impl RelativeMask for () {
    type Mask = ();
}

pub trait PrefixAll<M> {
    type Mask;
}

impl<M> PrefixAll<M> for () {
    type Mask = M;
}

impl<I, Tail: PrefixAll<M>, M> PrefixAll<M> for (I, Tail)
where
    I: Prefix<Tail::Mask>,
{
    type Mask = I::Mask;
}

macro_rules! relative {
    ($tail:ty; $($extra:ident),*; $($head:ident),+) => {
        impl<$($extra: RelativeMask,)* $($head),+> RelativeMask for pattern!($tail; $($head),+)
        where
            pattern!(() ; $($head),+): PrefixAll<<$tail as RelativeMask>::Mask>,
        {
            type Mask = <pattern!(() ; $($head),+) as PrefixAll<<$tail as RelativeMask>::Mask>>::Mask;
        }
    };
}

relative!(() ; ; A);
relative!(() ; ; A, B);
relative!(() ; ; A, B, C);
relative!(() ; ; A, B, C, D);
relative!(() ; ; A, B, C, D, E);
relative!(() ; ; A, B, C, D, E, F);
relative!(() ; ; A, B, C, D, E, F, G);
relative!(Tail; Tail; A, B, C, D, E, F, G, H);

pub struct Yes;
pub struct No;

pub trait Bit {
    type Or<B: Bit>: Bit;
    type And<B: Bit>: Bit;
}

impl Bit for Yes {
    type Or<B: Bit> = Self;
    type And<B: Bit> = B;
}

impl Bit for No {
    type Or<B: Bit> = B;
    type And<B: Bit> = Self;
}

pub trait Equal<Rhs> {
    type Hit: Bit;
}

impl Equal<()> for () {
    type Hit = Yes;
}

impl<A, B> Equal<(A, B)> for () {
    type Hit = No;
}

impl<A, B> Equal<()> for (A, B) {
    type Hit = No;
}

pub trait SameBit<Rhs> {
    type Hit: Bit;
}

impl SameBit<Present> for Present {
    type Hit = Yes;
}
impl SameBit<Absent> for Absent {
    type Hit = Yes;
}
impl SameBit<Present> for Absent {
    type Hit = No;
}
impl SameBit<Absent> for Present {
    type Hit = No;
}

type Compared<L, R> = <<L as Padded>::Head as SameBit<<R as Padded>::Head>>::Hit;

macro_rules! all_equal {
    ($left:ty, $right:ty; $tail:ty;) => { $tail };
    ($left:ty, $right:ty; $tail:ty; $head:ident $(, $rest:ident)*) => {
        <Compared<$head<$left>, $head<$right>> as Bit>::And<all_equal!($left, $right; $tail; $($rest),*)>
    };
}

// Masks are canonical, so padded blocks compare equally precisely when their
// bits and remaining masks match. Compare eight bits per recursive step.
macro_rules! equal_masks {
    ($last:ident; $($step:ident),+) => {
        impl<A, L, B, R> Equal<(B, R)> for (A, L)
        where
            $($step<(A, L)>: Padded,
            $step<(B, R)>: Padded,
            <$step<(A, L)> as Padded>::Head: SameBit<<$step<(B, R)> as Padded>::Head>,)+
            $last<(A, L)>: Equal<$last<(B, R)>>,
        {
            type Hit = all_equal!((A, L), (B, R); <$last<(A, L)> as Equal<$last<(B, R)>>>::Hit; $($step),+);
        }
    };
}

equal_masks!(Step8; Step0, Step1, Step2, Step3, Step4, Step5, Step6, Step7);

pub trait AnyUnique<Mask> {
    type Hit: Bit;
}

impl<Mask> AnyUnique<Mask> for () {
    type Hit = No;
}

impl<Columns: RelativeMask, Name, Tail: AnyUnique<Mask>, Mask> AnyUnique<Mask>
    for UniqueKey<Columns, Name, Tail>
where
    Columns::Mask: Equal<Mask>,
{
    type Hit = <<Columns::Mask as Equal<Mask>>::Hit as Bit>::Or<Tail::Hit>;
}

pub trait Accepted {}
impl Accepted for Yes {}

pub trait Missing {}
impl Missing for No {}

/// Match the complete set of positions of a primary or UNIQUE candidate key.
/// The primary and UNIQUE proofs come from the same field roles and declarations
/// as point mutations, constraint registration and persistent metadata.
pub trait CandidateOf<Primary, Unique>: DistinctPositions {}

impl<Primary: RelativeMask, Unique, P: DistinctPositions> CandidateOf<Primary, Unique> for P
where
    Primary::Mask: Equal<P::Mask>,
    Unique: AnyUnique<P::Mask>,
    <<Primary::Mask as Equal<P::Mask>>::Hit as Bit>::Or<<Unique as AnyUnique<P::Mask>>::Hit>:
        Accepted,
{
}
