//! Derive macros for Vitreon's typed schemas, tables, and parameters.

use std::{
    collections::{HashSet, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
};

use proc_macro::TokenStream;
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Ident, Span, TokenStream as Tokens, TokenTree};
use quote::{ToTokens, format_ident, quote};
use syn::{
    Data, DeriveInput, Error, Field, Fields, FieldsNamed, Result, ext::IdentExt, parse_macro_input,
};

/// Define a table from a concrete struct with named scalar fields.
///
/// Mark each component of the primary key with `#[vitreon(primary_key)]`.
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
/// Field names identify persistent tables. Each persistent table needs a
/// distinct Rust type. Use `#[vitreon(constraints = rules)]` with a function
/// `fn rules() -> Constraints` to declare additional keys and checks.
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

    fn implement(&self, owner: &Ident, fields: &FieldsNamed, vitreon: &Tokens) -> Tokens {
        let name = &self.name;
        let items = &self.items;
        let types = fields.named.iter().map(|field| &field.ty);

        // Expand field types as associated types on the original owner. Even
        // a type macro referring to Self then sees the original struct.
        quote! {
            trait #name {
                #(type #items: #vitreon::ScalarValue;)*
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

fn has_primary_key(field: &Field) -> Result<bool> {
    let mut primary_key = false;
    for attr in field
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("vitreon"))
    {
        attr.parse_nested_meta(|meta| {
            if !meta.path.is_ident("primary_key") {
                return Err(meta.error("expected primary_key"));
            }
            if primary_key {
                return Err(meta.error("duplicate primary_key"));
            }
            primary_key = true;
            Ok(())
        })?;
    }
    Ok(primary_key)
}

fn expand_table(input: &DeriveInput, fields: &FieldsNamed, vitreon: &Tokens) -> Result<Tokens> {
    let table = &input.ident;
    let columns_type = format_ident!("{table}Columns");
    let visibility = &input.vis;
    let columns_doc = format!("Typed columns of `{table}`.");
    let mut helpers = HelperNames::new(input);
    let types = FieldTypes::new(helpers.fresh("ColumnTypes"), fields.named.len());
    let type_impl = types.implement(table, fields, vitreon);

    let projection = Ident::new("__vitreon_projection", Span::mixed_site());
    let mut shortcuts = Vec::new();
    let mut column_fields = Vec::new();
    let mut column_values = Vec::new();
    let mut names = Vec::new();
    let mut key_names = Vec::new();
    let mut key_fields = Vec::new();
    let mut key_positions = Vec::new();
    let mut column_types = Vec::new();
    for (index, field) in fields.named.iter().enumerate() {
        let name = field.ident.as_ref().unwrap();
        let vis = &field.vis;
        let field_type = types.get(table, index);
        let column_doc = format!("The `{name}` column.");
        let column = quote!(#vitreon::Column::__new(::core::stringify!(#name), #index));
        if has_primary_key(field)? {
            key_names.push(name);
            key_fields.push(quote!(#name: #field_type,));
            key_positions.push(index);
        }
        names.push(name);
        column_types.push(field_type.clone());
        column_fields.push(quote! {
            #[doc = #column_doc]
            #vis #name: #vitreon::Column<#table, #field_type>,
        });
        column_values.push(quote!(#name: #column,));
        // The explicit columns() form also works for names used by methods.
        if !matches!(
            name.unraw().to_string().as_str(),
            "columns" | "insert" | "layout" | "select" | "update"
        ) {
            shortcuts.push(quote! {
                #[allow(non_upper_case_globals)]
                #[doc = #column_doc]
                #vis const #name: #vitreon::Column<Self, #field_type> = #column;
            });
        }
    }
    let column_count = names.len();
    let key_name = helpers.fresh("PrimaryKey");
    let (key_definition, key_type, key_value) = if key_names.is_empty() {
        (quote!(), quote!(()), quote!(::core::option::Option::None))
    } else {
        (
            quote! {
                #[derive(::core::cmp::PartialEq, ::core::cmp::Eq, ::core::hash::Hash)]
                pub struct #key_name {
                    #(#key_fields)*
                }
            },
            quote!(#key_name),
            quote! {
                ::core::option::Option::Some(#key_name {
                    #(#key_names: ::core::clone::Clone::clone(&self.#key_names),)*
                })
            },
        )
    };

    let selection = binding_scope(
        &[&projection],
        quote! {
            impl #table {
                /// Select typed columns from this table.
                pub fn select<P: #vitreon::Projection<Self>>(
                    #projection: P,
                ) -> #vitreon::Select<Self, P::Row> {
                    #vitreon::Select::__new(#projection)
                }
            }
        },
    );
    Ok(quote! {
        #[doc = #columns_doc]
        #visibility type #columns_type = <#table as #vitreon::Table>::Columns;

        const _: () = {
            #type_impl
            #key_definition

            // The private trait only resolves the field types. Field
            // visibility still follows the user's declaration.
            #[allow(private_interfaces)]
            pub struct #columns_type {
                #(#column_fields)*
            }

            impl #vitreon::Table for #table {
                type Columns = #columns_type;
                type PrimaryKey = #key_type;
                const __PRIMARY_KEY_POSITIONS: &'static [usize] = &[#(#key_positions,)*];
                const __COLUMN_COUNT: usize = #column_count;

                fn __primary_key(&self) -> ::core::option::Option<Self::PrimaryKey> {
                    #key_value
                }

                fn __primary_key_columns() -> &'static [&'static str] {
                    &[#(::core::stringify!(#key_names),)*]
                }

                fn __primary_key_contains_null(&self) -> bool {
                    false #(|| #vitreon::ScalarValue::__as_value(&self.#key_names).is_none())*
                }

                fn __validate_columns() -> ::core::result::Result<(), #vitreon::SchemaError> {
                    #(
                        if !<#column_types as #vitreon::ScalarValue>::__VALID_TYPE {
                            return ::core::result::Result::Err(#vitreon::SchemaError::InvalidColumnType {
                                table: ::core::any::type_name::<Self>(),
                                column: ::core::stringify!(#names),
                            });
                        }
                    )*
                    ::core::result::Result::Ok(())
                }

                fn __persistent_columns() -> ::core::option::Option<::std::vec::Vec<#vitreon::StoredColumn>> {
                    ::core::option::Option::Some(::std::vec![#(
                        #vitreon::StoredColumn::__new::<#column_types>(::core::stringify!(#names)),
                    )*])
                }

                fn __clone_row(&self) -> Self {
                    Self { #(#names: ::core::clone::Clone::clone(&self.#names),)* }
                }

                fn __encode_row(&self) -> ::core::result::Result<#vitreon::EncodedRow, #vitreon::BindError> {
                    ::core::result::Result::Ok(::std::vec![#(
                        #vitreon::EncodedScalar::new(::core::clone::Clone::clone(&self.#names)),
                    )*])
                }
            }

            #[allow(private_interfaces)]
            impl #table {
                #(#shortcuts)*

                /// Return typed references to all columns of this table.
                pub fn columns() -> #columns_type {
                    #columns_type { #(#column_values)* }
                }

                /// Start an insert into this table.
                pub fn insert() -> #vitreon::InsertBuilder<Self> {
                    #vitreon::InsertBuilder::__new()
                }

                /// Start an update of this table.
                pub fn update() -> #vitreon::Update<Self> {
                    #vitreon::Update::__new()
                }
            }

            const _: () = #selection;
        };
    })
}

fn expand_schema(input: &DeriveInput, fields: &FieldsNamed, vitreon: &Tokens) -> Result<Tokens> {
    let name = &input.ident;
    let tables = fields.named.iter().map(|field| &field.ty);
    let validated = tables.clone();
    let persisted = tables.clone();
    let fields = fields
        .named
        .iter()
        .map(|field| field.ident.as_ref().unwrap());
    let mut constraints = None;
    let mut history = None;
    for attr in input
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("vitreon"))
    {
        attr.parse_nested_meta(|meta| {
            let setting = if meta.path.is_ident("constraints") {
                &mut constraints
            } else if meta.path.is_ident("history") {
                &mut history
            } else {
                return Err(meta.error("expected constraints or history"));
            };
            if setting.is_some() {
                return Err(meta.error("duplicate schema setting"));
            }
            *setting = Some(meta.value()?.parse::<syn::Path>()?);
            Ok(())
        })?;
    }
    let constraints = constraints.map(|path| {
        quote! {
            fn __constraints() -> #vitreon::Constraints { #path() }
        }
    });
    let history = history.map(|path| {
        quote! {
            fn __history() -> ::core::option::Option<&'static #vitreon::SchemaHistory> {
                ::core::option::Option::Some(#path())
            }
        }
    });
    Ok(quote! {
        impl #vitreon::Schema for #name {
            fn __table_ids() -> &'static [::core::any::TypeId] {
                const { &[#(#vitreon::__table_id::<#tables>(),)*] }
            }

            fn __persistent_tables() -> ::core::option::Option<::std::vec::Vec<#vitreon::StoredTable>> {
                ::core::option::Option::Some(::std::vec![#(
                    #vitreon::StoredTable::__new::<#persisted>(::core::stringify!(#fields))?,
                )*])
            }

            fn __validate_columns() -> ::core::result::Result<(), #vitreon::SchemaError> {
                #(<#validated as #vitreon::Table>::__validate_columns()?;)*
                ::core::result::Result::Ok(())
            }

            #constraints
            #history
        }
    })
}

fn expand_params(input: &DeriveInput, fields: &FieldsNamed, vitreon: &Tokens) -> Result<Tokens> {
    let owner = &input.ident;
    let slots = format_ident!("{owner}Slots");
    let vis = &input.vis;
    let mut helpers = HelperNames::new(input);
    let types = FieldTypes::new(helpers.fresh("ParameterTypes"), fields.named.len());
    let type_impl = types.implement(owner, fields, vitreon);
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
            #vis #name: #vitreon::Param<#field_type>,
        });
        initializers.push(quote! {
            #name: #vitreon::Param::__new::<Self>(#index),
        });
        names.push(name);
        param_types.push(field_type);
    }
    let slots_doc = format!("Typed parameter references for `{owner}`.");
    let inserts = quote! {
        impl #vitreon::Params for #owner {
            type Slots = #slots;

            fn __invalid_type() -> ::core::option::Option<&'static str> {
                #(
                    if !<#param_types as #vitreon::ScalarValue>::__VALID_TYPE {
                        return ::core::option::Option::Some(::core::stringify!(#names));
                    }
                )*
                ::core::option::Option::None
            }

            fn __slots() -> Self::Slots {
                #slots { #(#initializers)* }
            }

            fn __migration_fields() -> ::core::option::Option<::std::vec::Vec<#vitreon::StoredColumn>> {
                ::core::option::Option::Some(::std::vec![#(
                    #vitreon::StoredColumn::__new::<#param_types>(::core::stringify!(#names)),
                )*])
            }

            fn __encode_params(&self) -> ::core::result::Result<#vitreon::EncodedParams, #vitreon::BindError> {
                ::core::result::Result::Ok(#vitreon::EncodedParams::Scalars(::std::vec![#(
                    #vitreon::EncodedScalar::new(::core::clone::Clone::clone(&self.#names)),
                )*]))
            }
        }

        impl #vitreon::InsertSlots<#owner> for #slots {
            fn __positions(&self) -> ::std::vec::Vec<(::core::any::TypeId, usize)> {
                ::std::vec![#(self.#names.__slot(),)*]
            }
        }
    };
    Ok(quote! {
        #[doc = #slots_doc]
        #vis type #slots = <#owner as #vitreon::Params>::Slots;

        const _: () = {
            #type_impl

            #[allow(private_interfaces)]
            pub struct #slots {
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
