use std::collections::HashSet;

use proc_macro2::{Ident, TokenStream};
use quote::{ToTokens, format_ident, quote, quote_spanned};
use syn::{
    DeriveInput, Error, Expr, FieldsNamed, Path, Result, Token,
    ext::IdentExt,
    parenthesized,
    parse::{Parse, ParseStream},
    spanned::Spanned,
};

mod check;

pub(super) struct Rules {
    pub(super) primary: Vec<bool>,
    unique: Vec<Vec<Ident>>,
    foreign: Vec<Foreign>,
    checks: Vec<Check>,
    table_checks: Vec<Expr>,
}

struct Foreign {
    local: Vec<Ident>,
    target: Vec<Target>,
}

struct Target {
    owner: Path,
    column: Ident,
}

impl Target {
    fn read(mut path: Path) -> Result<Self> {
        let invalid = || Error::new(path.span(), "expected a table path and column");
        if path.segments.len() < 2 {
            return Err(invalid());
        }
        let column = path.segments.pop().unwrap();
        if !column.arguments.is_empty() {
            return Err(Error::new(column.span(), "expected a column name"));
        }
        path.segments.pop_punct();
        Ok(Self {
            owner: path,
            column: column.ident,
        })
    }

    fn owner(&self, table: &Ident) -> TokenStream {
        if self.owner.is_ident("Self") {
            quote!(#table)
        } else {
            self.owner.to_token_stream()
        }
    }

    fn accessor(&self, table: &Ident) -> TokenStream {
        let owner = self.owner(table);
        let column = &self.column;
        quote_spanned!(column.span()=> <#owner>::columns().#column)
    }

    fn positioned_accessor(&self, table: &Ident) -> TokenStream {
        let owner = self.owner(table);
        let column = &self.column;
        quote_spanned!(column.span()=> <#owner>::__positioned_columns().#column)
    }
}

struct Check {
    field: Ident,
    method: Ident,
    args: Vec<Expr>,
}

impl Check {
    fn read(field: &Ident, comparison: ParseStream) -> Result<Self> {
        let method = comparison.call(Ident::parse_any)?;
        let args;
        parenthesized!(args in comparison);
        let args = args
            .parse_terminated(Expr::parse, Token![,])?
            .into_iter()
            .collect::<Vec<_>>();
        let expected = match method.to_string().as_str() {
            "eq" | "ne" | "lt" | "le" | "gt" | "ge" => 1,
            "is_null" | "is_not_null" => 0,
            _ => return Err(Error::new_spanned(&method, "expected a CHECK comparison")),
        };
        if args.len() != expected || !comparison.is_empty() {
            return Err(Error::new_spanned(
                &method,
                format!("this CHECK comparison requires {expected} operands"),
            ));
        }
        Ok(Self {
            field: field.clone(),
            method,
            args,
        })
    }

    fn predicate(&self) -> Result<Expr> {
        let method = &self.method;
        let field = &self.field;
        let args = &self.args;
        syn::parse2(quote!(Self::#field.#method(#(#args),*)))
    }

    fn comparison(&self) -> TokenStream {
        let method = &self.method;
        let args = &self.args;
        quote!(#method(#(#args),*))
    }
}

impl Rules {
    pub(super) fn read(input: &DeriveInput, fields: &FieldsNamed) -> Result<Self> {
        let mut rules = Self {
            primary: vec![false; fields.named.len()],
            unique: Vec::new(),
            foreign: Vec::new(),
            checks: Vec::new(),
            table_checks: Vec::new(),
        };
        for attr in input
            .attrs
            .iter()
            .filter(|attr| attr.path().is_ident("vitreon"))
        {
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("unique") {
                    let inner;
                    parenthesized!(inner in meta.input);
                    let columns = inner.parse_terminated(Ident::parse_any, Token![,])?;
                    rules.unique.push(columns.into_iter().collect());
                } else if meta.path.is_ident("foreign_key") {
                    let inner;
                    parenthesized!(inner in meta.input);
                    let local;
                    parenthesized!(local in inner);
                    inner.parse::<Token![,]>()?;
                    let target;
                    parenthesized!(target in inner);
                    let local = local
                        .parse_terminated(Ident::parse_any, Token![,])?
                        .into_iter()
                        .collect();
                    let target = target
                        .parse_terminated(Path::parse_mod_style, Token![,])?
                        .into_iter()
                        .map(Target::read)
                        .collect::<Result<_>>()?;
                    if !inner.is_empty() {
                        inner.parse::<Token![,]>()?;
                    }
                    if !inner.is_empty() {
                        return Err(inner.error("expected one local and one target column list"));
                    }
                    rules.foreign.push(Foreign { local, target });
                } else if meta.path.is_ident("check") {
                    let condition;
                    parenthesized!(condition in meta.input);
                    rules.table_checks.push(condition.parse()?);
                    if !condition.is_empty() {
                        return Err(condition.error("expected one CHECK predicate"));
                    }
                } else {
                    return Err(meta.error("expected unique, foreign_key or check"));
                }
                Ok(())
            })?;
        }
        for (index, field) in fields.named.iter().enumerate() {
            let name = field.ident.as_ref().unwrap();
            for attr in field
                .attrs
                .iter()
                .filter(|attr| attr.path().is_ident("vitreon"))
            {
                attr.parse_nested_meta(|meta| {
                    if meta.path.is_ident("primary_key") {
                        if std::mem::replace(&mut rules.primary[index], true) {
                            return Err(meta.error("duplicate primary_key"));
                        }
                    } else if meta.path.is_ident("unique") {
                        rules.unique.push(vec![name.clone()]);
                    } else if meta.path.is_ident("references") {
                        let target;
                        parenthesized!(target in meta.input);
                        let owner = Target::read(target.parse()?)?;
                        if !target.is_empty() {
                            return Err(target.error("expected one target column"));
                        }
                        rules.foreign.push(Foreign {
                            local: vec![name.clone()],
                            target: vec![owner],
                        });
                    } else if meta.path.is_ident("check") {
                        let comparison;
                        parenthesized!(comparison in meta.input);
                        rules.checks.push(Check::read(name, &comparison)?);
                    } else {
                        return Err(meta.error("expected primary_key, unique, references or check"));
                    }
                    Ok(())
                })?;
            }
        }

        let mut shared_unique = HashSet::new();
        for columns in &rules.unique {
            let mut normalized = Self::validate_columns(columns, fields)?;
            normalized.sort_unstable();
            if !shared_unique.insert(normalized) {
                return Err(Error::new_spanned(&columns[0], "duplicate UNIQUE key"));
            }
        }
        for foreign in &rules.foreign {
            Self::validate_columns(&foreign.local, fields)?;
            if foreign.target.len() != foreign.local.len() {
                return Err(Error::new_spanned(
                    &foreign.local[0],
                    "foreign key and target need the same number of columns",
                ));
            }
        }
        Ok(rules)
    }

    fn validate_columns(columns: &[Ident], fields: &FieldsNamed) -> Result<Vec<usize>> {
        if columns.is_empty() {
            return Err(Error::new(fields.span(), "a key needs at least one column"));
        }
        let mut positions = Vec::with_capacity(columns.len());
        for column in columns {
            let position = fields
                .named
                .iter()
                .position(|field| field.ident.as_ref().unwrap().unraw() == column.unraw())
                .ok_or_else(|| Error::new_spanned(column, "unknown key column"))?;
            if positions.contains(&position) {
                return Err(Error::new_spanned(column, "repeated key column"));
            }
            positions.push(position);
        }
        Ok(positions)
    }

    pub(super) fn emit(
        &self,
        table: &Ident,
        fields: &FieldsNamed,
        types: &super::FieldTypes,
        vitreon: &TokenStream,
        registry: &Ident,
    ) -> Result<(TokenStream, TokenStream)> {
        let mut unique_keys = quote!(());
        let mut names = Vec::new();
        for (index, key) in self.unique.iter().enumerate().rev() {
            let mut positions = Self::validate_columns(key, fields)?;
            positions.sort_unstable();
            let mut start = 0;
            let positions = positions
                .into_iter()
                .map(|position| {
                    let relative = super::field_position(position - start, vitreon);
                    start = position + 1;
                    relative
                })
                .collect::<Vec<_>>();
            let columns = super::field_tuple(positions.into_iter());
            let name = format_ident!("{registry}Unique{index}");
            let display = display(table, key);
            names.push(quote! {
                pub struct #name;
                impl #vitreon::ConstraintName for #name {
                    const NAME: &'static str = #display;
                }
            });
            unique_keys = quote!(#vitreon::UniqueKey<#columns, #name, #unique_keys>);
        }
        let mut targets = quote!(());
        for (index, key) in self.foreign.iter().enumerate().rev() {
            let definition = format_ident!("{registry}Foreign{index}");
            let from = tuple(
                key.local
                    .iter()
                    .map(|column| quote!(<#table>::__positioned_columns().#column)),
            );
            let to = tuple(
                key.target
                    .iter()
                    .map(|target| target.positioned_accessor(table)),
            );
            let from_type = tuple(key.local.iter().map(|column| {
                quote!(<#table as #vitreon::ConstraintColumn<{ <#table>::columns().#column.__key_position() }>>::Column)
            }));
            let to_type = tuple(key.target.iter().map(|target| {
                let owner = target.owner(table);
                let accessor = target.accessor(table);
                quote!(<#owner as #vitreon::ConstraintColumn<{ #accessor.__key_position() }>>::Column)
            }));
            let local_display = display(table, &key.local);
            let owner = key.target[0].owner(table);
            let target_columns: Vec<_> = key
                .target
                .iter()
                .map(|target| target.column.clone())
                .collect();
            let remote_display = display(&owner, &target_columns);
            let display = quote!(::core::concat!(#local_display, " -> ", #remote_display));
            let declaration = super::field_position(index, vitreon);
            // Write the canonical pair type explicitly in the membership impl.
            // Coherence can then distinguish different local positions even
            // while the table's own associated types are being checked.
            let positions = Self::validate_columns(&key.local, fields)?;
            let mut paired: Vec<_> = positions.iter().copied().zip(&key.target).collect();
            paired.sort_by_key(|(position, _)| *position);
            let last = paired.last().unwrap().0;
            let identity = (0..=last).rev().fold(quote!(()), |rest, position| {
                if let Some((_, target)) = paired.iter().find(|(source, _)| *source == position) {
                    let owner = target.owner(table);
                    let accessor = target.accessor(table);
                    quote!((#vitreon::ForeignPresent<<#owner as #vitreon::ConstraintColumn<{ #accessor.__key_position() }>>::Index>, #rest))
                } else {
                    quote!((#vitreon::ForeignAbsent, #rest))
                }
            });
            names.push(quote! {
                pub struct #definition;
                impl #vitreon::ForeignDefinition<#table> for #definition {
                    type Target = #owner;
                    type Local = #from_type;
                    type Remote = #to_type;
                    const NAME: &'static str = #display;
                    fn columns() -> (Self::Local, Self::Remote) { (#from, #to) }
                }
                impl #vitreon::ForeignMember<#owner, #identity> for #table {
                    type Index = #declaration;
                }
            });
            targets = quote!(#vitreon::ForeignKey<#definition, #targets>);
        }
        let field_checks = self
            .checks
            .iter()
            .map(|rule| {
                let display = display(table, std::slice::from_ref(&rule.field));
                let comparison = rule.comparison();
                let name = quote!(::core::concat!(#display, " ", ::core::stringify!(#comparison)));
                Ok((rule.predicate()?, name))
            })
            .collect::<Result<Vec<_>>>()?;
        let table_checks = self.table_checks.iter().map(|rule| {
            let name = quote!(::core::concat!(
                ::core::stringify!(#table),
                " ",
                ::core::stringify!(#rule)
            ));
            (rule.clone(), name)
        });
        let syntax = check::Syntax::new(table, fields, types, vitreon, registry);
        let mut checks = quote!(());
        let check_api = quote!(#vitreon::check_declaration);
        let declarations = field_checks
            .into_iter()
            .chain(table_checks)
            .enumerate()
            .collect::<Vec<_>>();
        if !declarations.is_empty() {
            names.push(syntax.normalization());
        }
        for (index, (condition, display)) in declarations.into_iter().rev() {
            let expression = syntax.node(&condition, None)?.expression;
            let expression_name = format_ident!("{registry}CheckExpression{index}");
            let name = format_ident!("{registry}CheckName{index}");
            let position = super::field_position(index, vitreon);
            names.push(quote_spanned! {condition.span()=>
                type #expression_name = #expression;
                pub struct #name;
                impl #vitreon::ConstraintName for #name {
                    const NAME: &'static str = #display;
                }
                impl #check_api::CheckMember<#expression_name> for #table {
                    type Index = #position;
                }
            });
            checks = quote!(#check_api::CheckDeclaration<#expression_name, #name, #checks>);
        }

        Ok((
            quote!(#(#names)*),
            quote! {
                type __UniqueKeys = #unique_keys;
                type __ForeignTargets = #targets;
                type __Checks = #checks;
            },
        ))
    }
}

fn display(table: &impl ToTokens, columns: &[Ident]) -> TokenStream {
    quote! {
        ::core::concat!(
            ::core::stringify!(#table), "(", ::core::stringify!(#(#columns),*), ")"
        )
    }
}

fn tuple(columns: impl Iterator<Item = TokenStream>) -> TokenStream {
    let mut columns: Vec<_> = columns.collect();
    while columns.len() > 12 {
        // Nest the tail of wide keys identically at both ends of the reference.
        let tail = columns.split_off(columns.len() - 12);
        columns.push(quote!((#(#tail),*)));
    }
    if columns.len() == 1 {
        columns.pop().unwrap()
    } else {
        quote!((#(#columns),*))
    }
}
