//! Canonical field names are encoded in their types. Only the library can
//! interpret those types as names.

use std::{
    any::TypeId,
    collections::HashMap,
    sync::{Mutex, OnceLock},
};

use crate::schema::Invariant;

mod sealed {
    pub trait Name: 'static {
        fn append(output: &mut String);
    }

    pub trait Text: 'static {
        fn append(output: &mut String);
    }
}

/// A canonical, nonempty field name.
#[doc(hidden)]
pub trait FieldName: sealed::Name {
    fn as_str() -> &'static str;
}

impl<N: sealed::Name> FieldName for N {
    fn as_str() -> &'static str {
        // Name resolution happens while building queries and schema metadata.
        // Intern only once per name type, so even repeated construction of a
        // pipeline does not allocate or retain another copy of a name.
        static NAMES: OnceLock<Mutex<HashMap<TypeId, &'static str>>> = OnceLock::new();
        let mut names = NAMES.get_or_init(Mutex::default).lock().unwrap();
        names.entry(TypeId::of::<N>()).or_insert_with(|| {
            let mut name = String::new();
            N::append(&mut name);
            Box::leak(name.into_boxed_str())
        })
    }
}

pub struct NameOne<const A: char>;
pub struct NameHead<const A: char, const B: char, Tail>(Invariant<Tail>);

impl<const A: char> sealed::Name for NameOne<A> {
    fn append(output: &mut String) {
        output.push(A);
    }
}

impl<const A: char, const B: char, Tail: sealed::Text> sealed::Name for NameHead<A, B, Tail> {
    fn append(output: &mut String) {
        output.extend([A, B]);
        Tail::append(output);
    }
}

impl sealed::Text for () {
    fn append(_: &mut String) {}
}

// Full chunks have eight characters. Only the final chunk may be shorter.
// This makes the representation unique while keeping trait resolution shallow
// for long field names.
macro_rules! name_end {
    ($name:ident, $($letter:ident),+) => {
        pub struct $name<$(const $letter: char),+>;

        impl<$(const $letter: char),+> sealed::Text for $name<$($letter),+> {
            fn append(output: &mut String) {
                output.extend([$($letter),+]);
            }
        }
    };
}

name_end!(NameEnd1, A);
name_end!(NameEnd2, A, B);
name_end!(NameEnd3, A, B, C);
name_end!(NameEnd4, A, B, C, D);
name_end!(NameEnd5, A, B, C, D, E);
name_end!(NameEnd6, A, B, C, D, E, F);
name_end!(NameEnd7, A, B, C, D, E, F, G);

pub struct NameChunk<
    const A: char,
    const B: char,
    const C: char,
    const D: char,
    const E: char,
    const F: char,
    const G: char,
    const H: char,
    Tail,
>(Invariant<Tail>);

impl<
    const A: char,
    const B: char,
    const C: char,
    const D: char,
    const E: char,
    const F: char,
    const G: char,
    const H: char,
    Tail: sealed::Text,
> sealed::Text for NameChunk<A, B, C, D, E, F, G, H, Tail>
{
    fn append(output: &mut String) {
        output.extend([A, B, C, D, E, F, G, H]);
        Tail::append(output);
    }
}

/// A column name that can never occupy a valid record position.
pub struct ReservedName;

/// A name's unique position in a table, input, or schema record.
#[doc(hidden)]
pub trait FieldMember<Name: FieldName, Kind = super::TableFields> {
    type Index;
}

// A raw identifier's spelling must be normalized at declaration. Reserving
// the r# prefix for every owner prevents a handwritten implementation from
// constructing a second spelling of the same logical name.
impl<Owner: ?Sized, Kind, Tail: sealed::Text> FieldMember<NameHead<'r', '#', Tail>, Kind>
    for Owner
{
    type Index = ReservedName;
}
