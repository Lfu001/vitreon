//! Derive macros for Vitreon's typed schemas, tables, and parameters.

use std::{
    collections::{HashSet, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
};

use proc_macro::TokenStream;
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Ident, Span, TokenStream as Tokens, TokenTree};
use quote::{ToTokens, format_ident, quote, quote_spanned};
use syn::{
    Data, DeriveInput, Error, Fields, FieldsNamed, Result, ext::IdentExt, parse_macro_input,
    spanned::Spanned,
};

mod commands;
mod constraints;
use constraints::Rules;

/// Build a command list with named read tickets and write outputs.
///
/// Use `name: read(bound)` or `name: write(bound)`. The other command kinds
/// match the methods on `vitreon::Commands`. Labels must be unique. Bound
/// operations are captured once in source order.
#[proc_macro]
pub fn commands(input: TokenStream) -> TokenStream {
    parse_macro_input!(input as commands::NamedCommands)
        .expand()
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// Define a table from a concrete struct with named scalar fields.
///
/// Mark each component of the primary key with `#[vitreon(primary_key)]`.
/// Primary key fields must have non-nullable scalar types.
/// Use `#[vitreon(unique)]`, `#[vitreon(references(Other::id))]`, and
/// `#[vitreon(check(ge(0)))]` on fields. Use
/// `#[vitreon(unique(tenant, code))]` and
/// `#[vitreon(foreign_key((tenant, parent), (Parent::tenant, Parent::id)))]`
/// on the table to declare composite keys.
/// Use `#[vitreon(check(Self::start.le(Self::end)))]` for a row predicate.
/// CHECK accepts typed row columns, i32 and i64 integer literals, booleans,
/// string literals, and NULL literals. Compose them with comparisons, Boolean
/// operations and checked arithmetic. Arbitrary Rust functions and constants
/// cannot appear in a declaration. See the `vitreon::Table` documentation
/// for the supported CHECK syntax.
/// The derive adds `select`, `insert`, `update`, and `columns` methods.
/// Access a column as `Item::columns().id` or use `Item::id` when its name
/// is distinct from `columns`, `insert`, `layout`, `select`, and `update`.
/// Column references have the same visibility as their fields.
#[proc_macro_derive(Table, attributes(vitreon))]
pub fn table(input: TokenStream) -> TokenStream {
    expand(parse_macro_input!(input), expand_table)
}

/// Declare a database schema on a concrete struct with named table fields.
///
/// Field names identify persistent tables. Each field must have a distinct
/// table type, including after resolving aliases.
/// For a versioned schema, use `#[vitreon(history = history)]` with
/// `fn history() -> &'static SchemaHistory`.
#[proc_macro_derive(Schema, attributes(vitreon))]
pub fn schema(input: TokenStream) -> TokenStream {
    expand(parse_macro_input!(input), expand_schema)
}

/// Define pipeline inputs on a concrete struct with named scalar fields.
///
/// Call `Input::layout()` for the parameter layout of an input type `Input`.
/// Use `layout.slots().field` to refer to a field in an expression and bind
/// an `Input` value to the prepared pipeline. Derive both `Table` and `Params`
/// to insert a row with `Item::insert().values(layout.slots())`.
#[proc_macro_derive(Params)]
pub fn params(input: TokenStream) -> TokenStream {
    expand(parse_macro_input!(input), expand_params)
}

/// Build a canonical field name type from a Rust identifier.
///
/// Use this for handwritten field declarations. A raw identifier and its
/// ordinary spelling denote the same field name.
#[proc_macro]
pub fn field_name(input: TokenStream) -> TokenStream {
    let parser = Ident::parse_any;
    use syn::parse::Parser;
    parser
        .parse(input)
        .and_then(|name| Ok(field_name_type(&name, &vitreon_path(&name)?)))
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn field_name_type(name: &Ident, vitreon: &Tokens) -> Tokens {
    let chars: Vec<_> = name.unraw().to_string().chars().collect();
    let api = quote!(#vitreon::field_names);
    let [first, second, rest @ ..] = chars.as_slice() else {
        let first = chars[0];
        return quote!(#api::NameOne<#first>);
    };
    let (chunks, ending) = rest.as_chunks::<8>();
    let mut tail = if ending.is_empty() {
        quote!(())
    } else {
        let end = format_ident!("NameEnd{}", ending.len());
        quote!(#api::#end<#(#ending),*>)
    };
    for chunk in chunks.iter().rev() {
        tail = quote!(#api::NameChunk<#(#chunk,)* #tail>);
    }
    quote!(#api::NameHead<#first, #second, #tail>)
}

fn expand(
    input: DeriveInput,
    derive: fn(&DeriveInput, &FieldsNamed, &Tokens) -> Result<Tokens>,
) -> TokenStream {
    named_fields(&input)
        .and_then(|fields| {
            let vitreon = vitreon_path(&input.ident)?;
            derive(&input, fields, &vitreon)
        })
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn vitreon_path(at: &Ident) -> Result<Tokens> {
    match crate_name("vitreon").map_err(|error| Error::new(at.span(), error.to_string()))? {
        FoundCrate::Itself => Ok(quote!(::vitreon)),
        FoundCrate::Name(name) => {
            let name = Ident::new_raw(&name, Span::call_site());
            Ok(quote!(::#name))
        }
    }
}

fn named_fields(input: &DeriveInput) -> Result<&FieldsNamed> {
    if !input.generics.params.is_empty() {
        return Err(Error::new_spanned(&input.generics, "use a concrete struct"));
    }
    if let Data::Struct(data) = &input.data
        && let Fields::Named(fields) = &data.fields
    {
        return Ok(fields);
    }
    Err(Error::new_spanned(
        &input.ident,
        "use a struct with named fields",
    ))
}

// Rust treats a parameter name as a constant pattern if a same-named constant
// is in scope. Local functions shadow those constants wherever we bind an
// argument. Keep caller-supplied type expressions outside these blocks.
fn binding_scope(guards: &[&Ident], body: Tokens) -> Tokens {
    quote! {{
        #(#[allow(dead_code)] fn #guards() {})*
        #body
    }}
}

struct HelperNames {
    owner: String,
    fingerprint: u64,
    used: HashSet<String>,
}

impl HelperNames {
    fn new(input: &DeriveInput) -> Self {
        let tokens = input.to_token_stream();
        let mut hasher = DefaultHasher::new();
        tokens.to_string().hash(&mut hasher);
        let mut used = HashSet::new();
        collect_identifiers(tokens, &mut used);
        Self {
            owner: input.ident.unraw().to_string(),
            fingerprint: hasher.finish(),
            used,
        }
    }

    fn fresh(&mut self, purpose: &str) -> Ident {
        // Use input-specific names, including for types emitted into an
        // anonymous const. Reserve names that appear in caller tokens.
        let stem = format!("__Vitreon{}{purpose}{:016x}", self.owner, self.fingerprint);
        let mut name = stem.clone();
        let mut index = 0;
        while !self.used.insert(name.clone()) {
            index += 1;
            name = format!("{stem}N{index}");
        }
        format_ident!("{name}")
    }
}

fn collect_identifiers(tokens: Tokens, identifiers: &mut HashSet<String>) {
    for item in tokens {
        match item {
            TokenTree::Ident(ident) => {
                identifiers.insert(ident.unraw().to_string());
            }
            TokenTree::Group(group) => collect_identifiers(group.stream(), identifiers),
            _ => {}
        }
    }
}

struct FieldTypes {
    name: Ident,
    items: Vec<Ident>,
}

impl FieldTypes {
    fn new(name: Ident, count: usize) -> Self {
        Self {
            name,
            items: (0..count)
                .map(|index| format_ident!("Field{index}"))
                .collect(),
        }
    }

    fn implement(
        &self,
        owner: &Ident,
        fields: &FieldsNamed,
        bounds: impl Iterator<Item = Tokens>,
        visibility: Tokens,
    ) -> Tokens {
        let name = &self.name;
        let items = &self.items;
        let types = fields.named.iter().map(|field| &field.ty);

        // Expand field types as associated types on the original owner. Even
        // a type macro referring to Self then sees the original struct.
        quote! {
            #visibility trait #name {
                #(type #items: #bounds;)*
            }

            impl #name for #owner {
                #(type #items = #types;)*
            }
        }
    }

    fn get(&self, owner: &Ident, index: usize) -> Tokens {
        let name = &self.name;
        let item = &self.items[index];
        quote!(<#owner as #name>::#item)
    }
}

struct RecordFields {
    markers: Vec<Ident>,
}

impl RecordFields {
    fn new(helpers: &mut HelperNames, count: usize) -> Self {
        Self {
            markers: (0..count).map(|_| helpers.fresh("Field")).collect(),
        }
    }

    fn declarations(
        &self,
        owner: &Ident,
        fields: &FieldsNamed,
        kind: Tokens,
        vitreon: &Tokens,
    ) -> Tokens {
        let markers = &self.markers;
        let names: Vec<_> = fields
            .named
            .iter()
            .map(|field| field_name_type(field.ident.as_ref().unwrap(), vitreon))
            .collect();
        let positions = (0..names.len()).map(|index| field_position(index, vitreon));
        quote! {
            #(
                pub struct #markers<V>(::core::marker::PhantomData<V>);
                impl<V: #vitreon::ScalarValue> #vitreon::FieldToken for #markers<V> {
                    type Value = V;
                    type Name = #names;
                }
                impl #vitreon::field_names::FieldMember<#names, #kind> for #owner {
                    type Index = #positions;
                }
            )*
        }
    }

    fn record(&self, fields: &FieldsNamed, primary: &[bool], vitreon: &Tokens) -> Tokens {
        self.markers
            .iter()
            .zip(&fields.named)
            .enumerate()
            .rev()
            .fold(
                quote!(#vitreon::NoFields),
                |tail, (index, (marker, field))| {
                    let ty = &field.ty;
                    if primary.get(index) == Some(&true) {
                        quote!(#vitreon::Field<#marker<#ty>, #tail, #vitreon::PrimaryColumn>)
                    } else {
                        quote!(#vitreon::Field<#marker<#ty>, #tail>)
                    }
                },
            )
    }

    fn accessor(&self, accessor: Tokens, index: usize, vitreon: &Tokens) -> Tokens {
        let position = field_position(index, vitreon);
        let marker = &self.markers[index];
        quote!(#accessor::__field::<#position>(&#marker(::core::marker::PhantomData)))
    }
}

fn field_position(index: usize, vitreon: &Tokens) -> Tokens {
    (0..index).fold(
        quote!(#vitreon::Here),
        |pos, _| quote!(#vitreon::Next<#pos>),
    )
}

fn field_tuple(items: impl DoubleEndedIterator<Item = Tokens>) -> Tokens {
    items
        .rev()
        .fold(quote!(()), |tail, head| quote!((#head, #tail)))
}

struct IdentityRecord {
    values_type: Tokens,
    definition: Tokens,
    alias: Tokens,
}

impl IdentityRecord {
    fn new(
        input: &DeriveInput,
        fields: &FieldsNamed,
        types: &FieldTypes,
        keys: &[usize],
        owner: &Ident,
        vitreon: &Tokens,
    ) -> Self {
        let [key] = keys else {
            return Self {
                values_type: quote!(()),
                definition: quote!(),
                alias: quote!(),
            };
        };
        if fields.named.len() == 1 {
            return Self {
                values_type: quote!(()),
                definition: quote!(),
                alias: quote!(),
            };
        }

        let mut helpers = HelperNames::new(input);
        let params = helpers.fresh("IdentityParams");
        let rest = helpers.fresh("RemainingFields");
        let name = format_ident!("{owner}IdentityValues");
        let visibility = &input.vis;
        let doc = format!("Parameter slots for the non-identity columns of `{owner}`.");
        let mut declarations = Vec::new();
        let mut names = Vec::new();
        let mut slot_types = Vec::new();
        for (index, field) in fields
            .named
            .iter()
            .enumerate()
            .filter(|(index, _)| index != key)
        {
            let field_name = field.ident.as_ref().unwrap();
            let vis = &field.vis;
            let ty = types.get(owner, index);
            let slot = quote!(#vitreon::Param<#ty, #params>);
            let field_doc = format!("The `{field_name}` column's input.");
            declarations.push(quote!(#[doc = #field_doc] #vis #field_name: #slot,));
            names.push(field_name);
            slot_types.push(slot);
        }
        let tuple = field_tuple(names.iter().map(|field| quote!(self.#field)));
        let tuple_type = field_tuple(slot_types.into_iter());
        Self {
            values_type: quote!(#name<P>),
            definition: quote! {
                #[allow(private_interfaces)]
                pub struct #name<#params: #vitreon::Params> {
                    #(#declarations)*
                }

                impl<#rest, #params: #vitreon::Params> #vitreon::IdentityValues<#rest, #params>
                    for #name<#params>
                where
                    #rest: #vitreon::Record<Slots<#params> = #tuple_type>,
                {
                    fn __values(self) -> <#rest as #vitreon::Record>::Slots<#params> {
                        #tuple
                    }
                }
            },
            alias: quote! {
                #[doc = #doc]
                #visibility type #name<#params> = <#owner as #vitreon::Table>::__IdentityValues<#params>;
            },
        }
    }
}

fn expand_table(input: &DeriveInput, fields: &FieldsNamed, vitreon: &Tokens) -> Result<Tokens> {
    let table = &input.ident;
    let columns_type = format_ident!("{table}Columns");
    let visibility = &input.vis;
    let columns_doc = format!("Typed columns of `{table}`.");
    let mut helpers = HelperNames::new(input);
    let types = FieldTypes::new(helpers.fresh("ColumnTypes"), fields.named.len());
    let positioned_type = helpers.fresh("PositionedColumns");
    let rules = Rules::read(input, fields)?;
    let (constraint_types, constraint_impl) = rules.emit(
        table,
        fields,
        &types,
        vitreon,
        &helpers.fresh("Constraints"),
    )?;

    let record = RecordFields::new(&mut helpers, fields.named.len());
    let field_markers = record.declarations(table, fields, quote!(#vitreon::TableFields), vitreon);
    let field_record = record.record(fields, &rules.primary, vitreon);
    let projection = Ident::new("__vitreon_projection", Span::mixed_site());
    let mut shortcuts = Vec::new();
    let mut column_fields = Vec::new();
    let mut column_values = Vec::new();
    let mut positioned_fields = Vec::new();
    let mut positioned_values = Vec::new();
    let mut constraint_columns = Vec::new();
    let mut names = Vec::new();
    let mut key_positions = Vec::new();
    let mut bounds = Vec::new();
    for (index, field) in fields.named.iter().enumerate() {
        let name = field.ident.as_ref().unwrap();
        let vis = &field.vis;
        let field_type = types.get(table, index);
        let column_doc = format!("The `{name}` column.");
        let column = record.accessor(quote!(#vitreon::Column), index, vitreon);
        if rules.primary[index] {
            key_positions.push(index);
            bounds.push(quote!(#vitreon::Scalar));
        } else {
            bounds.push(quote!(#vitreon::ScalarValue));
        }
        names.push(name);
        column_fields.push(quote! {
            #[doc = #column_doc]
            #vis #name: #vitreon::Column<#table, #field_type>,
        });
        column_values.push(quote!(#name: #column,));
        let position = field_position(index, vitreon);
        let positioned = record.accessor(quote!(#vitreon::PositionedColumn), index, vitreon);
        positioned_fields
            .push(quote!(#vis #name: #vitreon::PositionedColumn<#table, #field_type, #position>,));
        positioned_values.push(quote!(#name: #positioned,));
        let scalar = &field.ty;
        constraint_columns.push(quote! {
            impl #vitreon::ConstraintColumn<#index> for #table {
                type Column = #vitreon::PositionedColumn<#table, #scalar, #position>;
                type Index = #position;
            }
        });

        // The explicit columns() form also works for names used by methods.
        if !matches!(
            name.unraw().to_string().as_str(),
            "columns" | "__positioned_columns" | "insert" | "layout" | "select" | "update"
        ) {
            shortcuts.push(quote! {
                #[allow(non_upper_case_globals)]
                #[doc = #column_doc]
                #vis const #name: #vitreon::Column<Self, #field_type> = #column;
            });
        }
    }
    let type_impl = types.implement(table, fields, bounds.into_iter(), quote!(pub));
    let row = field_tuple(names.iter().map(|name| quote!(&self.#name)));
    let IdentityRecord {
        values_type,
        definition,
        alias,
    } = IdentityRecord::new(input, fields, &types, &key_positions, table, vitreon);

    let selection = binding_scope(
        &[&projection],
        quote! {
            impl #table {
                /// Select typed columns from this table.
                pub fn select<P: #vitreon::Projection<Self>>(
                    #projection: P,
                ) -> #vitreon::Select<Self, P::Row, #vitreon::TableSource<Self>, P::Layout> {
                    #vitreon::Select::__new(#projection)
                }
            }
        },
    );
    Ok(quote! {
        #[doc = #columns_doc]
        #visibility type #columns_type = <#table as #vitreon::Table>::Columns;
        #alias

        const _: () = {
            #type_impl
            #field_markers
            #(#constraint_columns)*
            #constraint_types
            #definition

            // The scoped helper trait only resolves the field types. Field
            // visibility still follows the user's declaration.
            #[allow(private_interfaces)]
            pub struct #columns_type {
                #(#column_fields)*
            }

            #[allow(private_interfaces, dead_code)]
            pub struct #positioned_type {
                #(#positioned_fields)*
            }

            impl #vitreon::Table for #table {
                type Columns = #columns_type;
                type __Fields = #field_record;
                type __IdentityValues<P: #vitreon::Params> = #values_type;

                #constraint_impl

                const __PERSISTENT: bool = true;

                fn __clone_row(&self) -> Self {
                    Self { #(#names: ::core::clone::Clone::clone(&self.#names),)* }
                }

                fn __row(&self) -> <Self::__Fields as #vitreon::Record>::Refs<'_> {
                    #row
                }
            }

            #[allow(private_interfaces)]
            impl #table {
                #(#shortcuts)*

                /// Return typed references to all columns of this table.
                pub const fn columns() -> #columns_type {
                    #columns_type { #(#column_values)* }
                }

                #[doc(hidden)]
                pub const fn __positioned_columns() -> #positioned_type {
                    #positioned_type { #(#positioned_values)* }
                }

                /// Start an insert into this table.
                pub fn insert() -> #vitreon::InsertBuilder<Self> {
                    #vitreon::InsertBuilder::__new()
                }

                /// Start an update of this table.
                pub fn update() -> #vitreon::UpdateDraft<Self> {
                    #vitreon::UpdateDraft::__new()
                }
            }

            const _: () = #selection;
        };
    })
}

fn expand_schema(input: &DeriveInput, fields: &FieldsNamed, vitreon: &Tokens) -> Result<Tokens> {
    let name = &input.ident;
    let mut helpers = HelperNames::new(input);
    let types = FieldTypes::new(helpers.fresh("TableTypes"), fields.named.len());
    let bounds = fields.named.iter().map(|_| quote!(#vitreon::Table));
    let type_impl = types.implement(name, fields, bounds, quote!());
    let table_names: Vec<_> = fields
        .named
        .iter()
        .map(|field| field_name_type(field.ident.as_ref().unwrap(), vitreon))
        .collect();
    let membership = fields.named.iter().zip(&table_names).enumerate().map(|(index, (field, table_name))| {
        let ty = types.get(name, index);
        let position = field_position(index, vitreon);
        quote_spanned!(field.ty.span()=>
            impl #vitreon::SchemaMember<#ty> for #name {
                type Index = #position;
            }
            impl #vitreon::field_names::FieldMember<#table_name, #vitreon::SchemaNames> for #name {
                type Index = #position;
            }
        )
    });
    let table_list = fields.named.iter().zip(&table_names).rev().fold(
        quote!(#vitreon::NoTables),
        |tail, (field, name)| {
            let ty = &field.ty;
            quote!(#vitreon::TableList<#ty, #tail, #name>)
        },
    );
    let mut history = None;
    for attr in input
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("vitreon"))
    {
        attr.parse_nested_meta(|meta| {
            if !meta.path.is_ident("history") {
                return Err(meta.error("expected history"));
            }
            if history.is_some() {
                return Err(meta.error("duplicate schema setting"));
            }
            history = Some(meta.value()?.parse::<syn::Path>()?);
            Ok(())
        })?;
    }
    let history = history.map(|path| {
        quote! {
            fn __history() -> ::core::option::Option<&'static #vitreon::SchemaHistory> {
                ::core::option::Option::Some(#path())
            }
        }
    });
    Ok(quote! {
        const _: () = {
            #type_impl
            #(#membership)*

            impl #vitreon::Schema for #name {
                type __Tables = #table_list;

                #history
            }
        };
    })
}

fn expand_params(input: &DeriveInput, fields: &FieldsNamed, vitreon: &Tokens) -> Result<Tokens> {
    let owner = &input.ident;
    let slots = format_ident!("{owner}Slots");
    let vis = &input.vis;
    let mut helpers = HelperNames::new(input);
    let types = FieldTypes::new(helpers.fresh("ParameterTypes"), fields.named.len());
    let bounds = fields.named.iter().map(|_| quote!(#vitreon::ScalarValue));
    let type_impl = types.implement(owner, fields, bounds, quote!());
    let slot_owner = helpers.fresh("SlotOwner");
    let slot_target = helpers.fresh("SlotTarget");
    let record = RecordFields::new(&mut helpers, fields.named.len());
    let field_markers =
        record.declarations(owner, fields, quote!(#vitreon::ParameterFields), vitreon);
    let field_record = record.record(fields, &[], vitreon);
    let mut slot_fields = Vec::new();
    let mut initializers = Vec::new();
    let mut names = Vec::new();
    let mut param_types = Vec::new();

    for (index, field) in fields.named.iter().enumerate() {
        let name = field.ident.as_ref().unwrap();
        let vis = &field.vis;
        let field_type = types.get(owner, index);
        let slot_doc = format!("The `{name}` parameter.");
        slot_fields.push(quote! {
            #[doc = #slot_doc]
            #vis #name: #vitreon::Param<#field_type, #slot_owner>,
        });
        let slot = record.accessor(quote!(#vitreon::Param), index, vitreon);
        initializers.push(quote!(#name: #slot,));
        names.push(name);
        param_types.push(field_type);
    }
    let slots_doc = format!("Typed parameter references for `{owner}`.");
    let row = field_tuple(names.iter().map(|name| quote!(&self.#name)));
    let slot_tuple = field_tuple(names.iter().map(|name| quote!(self.#name)));
    let slot_types = field_tuple(
        param_types
            .iter()
            .map(|ty| quote!(#vitreon::Param<#ty, #slot_owner>)),
    );
    let (slot_generic, slot_arg, scalar_arg) = if fields.named.is_empty() {
        (quote!(), quote!(), quote!())
    } else {
        (
            quote!(<#slot_owner: #vitreon::Params>),
            quote!(<#slot_owner>),
            quote!(<Self>),
        )
    };
    let inserts = quote! {
        impl #vitreon::Params for #owner {
            type Slots = #slots #scalar_arg;
            type __Input = #vitreon::ScalarInput<#field_record>;
            type __SlotsFor<#slot_owner: #vitreon::Params> = #slots #slot_arg;

            fn __slots() -> Self::Slots {
                #slots { #(#initializers)* }
            }

            fn __input(&self) -> <Self::__Input as #vitreon::ParameterInput>::Refs<'_> {
                #row
            }
        }

        impl<#slot_target: #vitreon::Table, #slot_owner: #vitreon::Params>
            #vitreon::InsertSlots<#slot_target, #slot_owner> for #slots #slot_arg
        where
            #slot_target::__Fields: #vitreon::Record<Slots<#slot_owner> = #slot_types>,
        {
            fn __values(&self) -> <#slot_target::__Fields as #vitreon::Record>::Slots<#slot_owner> {
                #slot_tuple
            }
        }
    };
    Ok(quote! {
        #[doc = #slots_doc]
        #vis type #slots<#slot_owner = #owner> = <#owner as #vitreon::Params>::__SlotsFor<#slot_owner>;

        const _: () = {
            #type_impl
            #field_markers

            #[allow(private_interfaces)]
            pub struct #slots #slot_generic {
                #(#slot_fields)*
            }

            impl #owner {
                /// Return the layout for binding this parameter struct.
                pub fn layout() -> #vitreon::ParamLayout<Self> {
                    #vitreon::ParamLayout::new()
                }
            }

            #inserts
        };
    })
}
