use proc_macro2::{Ident, TokenStream};
use quote::{ToTokens, format_ident, quote};
use syn::{
    BinOp, Error, Expr, ExprPath, FieldsNamed, GenericArgument, Lit, LitInt, PathArguments, Result,
    UnOp, ext::IdentExt,
};

use crate::FieldTypes;

pub(super) struct Syntax<'a> {
    table: &'a Ident,
    fields: &'a FieldsNamed,
    types: &'a FieldTypes,
    vitreon: &'a TokenStream,
    api: TokenStream,
    integer: Ident,
    literal: Ident,
    some: Ident,
    comparison: Ident,
    scalar: Ident,
}

// Resolve scalar types independently of the table's CHECK declaration list.
// Coherence must be able to normalize every descriptor, including associated
// literal and conversion types, while Table itself is still being checked.
pub(super) struct Node {
    pub(super) expression: TokenStream,
    value: TokenStream,
}

impl Node {
    fn new(expression: TokenStream, value: TokenStream) -> Self {
        Self { expression, value }
    }
}

impl<'a> Syntax<'a> {
    pub(super) fn new(
        table: &'a Ident,
        fields: &'a FieldsNamed,
        types: &'a FieldTypes,
        vitreon: &'a TokenStream,
        registry: &Ident,
    ) -> Self {
        Self {
            table,
            fields,
            types,
            vitreon,
            api: quote!(#vitreon::check_declaration),
            integer: format_ident!("{registry}Integer"),
            literal: format_ident!("{registry}Literal"),
            some: format_ident!("{registry}Some"),
            comparison: format_ident!("{registry}Comparison"),
            scalar: format_ident!("{registry}Scalar"),
        }
    }

    // Rust coherence does not normalize foreign trait projections when
    // establishing that two impl heads are disjoint. Select the canonical
    // descriptor types with local traits; their runtime implementation is
    // still supplied exclusively by Vitreon.
    pub(super) fn normalization(&self) -> TokenStream {
        let api = &self.api;
        let vitreon = self.vitreon;
        let integer = &self.integer;
        let literal = &self.literal;
        let some = &self.some;
        let comparison = &self.comparison;
        let scalar = &self.scalar;
        let literal_types = [
            quote!(bool),
            quote!(i32),
            quote!(i64),
            quote!(::std::string::String),
        ];
        let scalar_types = literal_types.iter().cloned().chain([
            quote!(::std::vec::Vec<u8>),
            quote!(#vitreon::F64),
            quote!(#vitreon::Uuid),
            quote!(#vitreon::Date),
            quote!(#vitreon::Timestamp),
        ]);
        quote! {
            pub trait #integer<Small, Large> { type Expression; }
            impl<Small, Large> #integer<Small, Large> for i32 {
                type Expression = #api::CheckLiteral<Small>;
            }
            impl<Small, Large> #integer<Small, Large> for i64 {
                type Expression = #api::CheckLiteral<Large>;
            }
            impl<Small, Large> #integer<Small, Large> for ::core::option::Option<i32> {
                type Expression = #api::CheckLiteral<#api::CheckSome<Small>>;
            }
            impl<Small, Large> #integer<Small, Large> for ::core::option::Option<i64> {
                type Expression = #api::CheckLiteral<#api::CheckSome<Large>>;
            }

            pub trait #literal<L> { type Expression; }
            #(impl<L> #literal<L> for #literal_types {
                type Expression = #api::CheckLiteral<L>;
            })*
            impl<V: #vitreon::Scalar, L> #literal<L> for ::core::option::Option<V> {
                type Expression = #api::CheckLiteral<#api::CheckSome<L>>;
            }

            pub trait #some { type Expression; }
            impl<L> #some for #api::CheckLiteral<L> {
                type Expression = #api::CheckLiteral<#api::CheckSome<L>>;
            }

            pub trait #scalar { type Value; type Truth; }
            #(impl #scalar for #scalar_types {
                type Value = Self;
                type Truth = bool;
            })*
            impl<const P: u32, const S: u32> #scalar for #vitreon::Decimal<P, S>
            where
                #vitreon::DecimalPrecision<P>: #vitreon::ValidDecimalScale<S>,
            {
                type Value = Self;
                type Truth = bool;
            }
            impl<V: #vitreon::Scalar> #scalar for ::core::option::Option<V> {
                type Value = V;
                type Truth = ::core::option::Option<bool>;
            }

            pub trait #comparison<To, E> { type Expression; }
            impl<V: #vitreon::ScalarValue, E> #comparison<V, E> for V {
                type Expression = E;
            }
            impl<V: #vitreon::Scalar, E> #comparison<::core::option::Option<V>, E> for V {
                type Expression = #api::CheckNullable<E>;
            }
            impl<E> #comparison<i64, E> for i32 {
                type Expression = #api::CheckWiden<E, i32, i64>;
            }
            impl<E> #comparison<::core::option::Option<i64>, E> for i32 {
                type Expression = #api::CheckWiden<E, i32, ::core::option::Option<i64>>;
            }
            impl<E> #comparison<::core::option::Option<i64>, E> for ::core::option::Option<i32> {
                type Expression = #api::CheckWiden<E, ::core::option::Option<i32>, ::core::option::Option<i64>>;
            }
        }
    }

    pub(super) fn node(&self, expr: &Expr, hint: Option<&TokenStream>) -> Result<Node> {
        let api = &self.api;
        let comparison = &self.comparison;
        let scalar = &self.scalar;
        let some = &self.some;
        match ungroup(expr) {
            Expr::Path(path) => self.path(path, hint),
            Expr::Lit(literal) => self.literal(&literal.lit, hint),
            Expr::Unary(unary) => match &unary.op {
                UnOp::Not(_) => {
                    let Node { expression, value } = self.node(&unary.expr, hint)?;
                    Ok(Node::new(quote!(#api::CheckNot<#expression>), value))
                }
                UnOp::Neg(_) => match ungroup(&unary.expr) {
                    Expr::Lit(literal) => match &literal.lit {
                        Lit::Int(integer) => self.integer(integer, true, hint),
                        _ => Err(unsupported(expr)),
                    },
                    _ => Err(unsupported(expr)),
                },
                _ => Err(unsupported(expr)),
            },
            Expr::Binary(binary) => {
                let operator = match binary.op {
                    BinOp::Add(_) => quote!(CheckAdd),
                    BinOp::Sub(_) => quote!(CheckSub),
                    BinOp::Mul(_) => quote!(CheckMul),
                    BinOp::Div(_) => quote!(CheckDiv),
                    _ => return Err(unsupported(expr)),
                };
                let Node {
                    expression: left,
                    value,
                } = self.node(&binary.left, hint)?;
                let right = self.node(&binary.right, Some(&value))?.expression;
                Ok(Node::new(quote!(#api::#operator<#left, #right>), value))
            }
            Expr::MethodCall(method) if method.turbofish.is_none() => {
                if matches!(method.method.to_string().as_str(), "to_owned" | "to_string")
                    && method.args.is_empty()
                    && let Expr::Lit(literal) = ungroup(&method.receiver)
                    && let Lit::Str(value) = &literal.lit
                {
                    return self.literal(&Lit::Str(value.clone()), hint);
                }
                let Node {
                    expression: left,
                    value,
                } = self.node(&method.receiver, None)?;
                let method_name = method.method.to_string();
                let operator = match method_name.as_str() {
                    "eq" => quote!(CheckEq),
                    "ne" => quote!(CheckNe),
                    "lt" => quote!(CheckLt),
                    "le" => quote!(CheckLe),
                    "gt" => quote!(CheckGt),
                    "ge" => quote!(CheckGe),
                    "and" => quote!(CheckAnd),
                    "or" => quote!(CheckOr),
                    "is_null" | "is_not_null" | "nullable" if method.args.is_empty() => {
                        let non_null = self.non_null_type(&value);
                        return Ok(match method_name.as_str() {
                            "is_null" => Node::new(quote!(#api::CheckIsNull<#left>), quote!(bool)),
                            "is_not_null" => Node::new(
                                quote!(#api::CheckNot<#api::CheckIsNull<#left>>),
                                quote!(bool),
                            ),
                            _ => Node::new(
                                quote!(#api::CheckNullable<#left>),
                                quote!(::core::option::Option<#non_null>),
                            ),
                        });
                    }
                    _ => return Err(unsupported(expr)),
                };
                if method.args.len() != 1 {
                    return Err(Error::new_spanned(method, "expected one CHECK operand"));
                }
                let Node {
                    expression: right,
                    value: right_type,
                } = self.node(&method.args[0], Some(&value))?;
                if matches!(method_name.as_str(), "and" | "or") {
                    Ok(Node::new(quote!(#api::#operator<#left, #right>), value))
                } else {
                    let converted =
                        quote!(<#right_type as #comparison<#value, #right>>::Expression);
                    Ok(Node::new(
                        quote!(#api::#operator<#left, #converted>),
                        quote!(<#value as #scalar>::Truth),
                    ))
                }
            }
            Expr::Call(call) if call.args.len() == 1 => {
                let Expr::Path(path) = ungroup(&call.func) else {
                    return Err(unsupported(expr));
                };
                if path.qself.is_some() || !path.path.is_ident("Some") {
                    return Err(unsupported(expr));
                }
                let value = hint.map(|hint| self.non_null_type(hint));
                let Node { expression, value } = self.node(&call.args[0], value.as_ref())?;
                Ok(Node::new(
                    quote!(<#expression as #some>::Expression),
                    quote!(::core::option::Option<#value>),
                ))
            }
            _ => Err(unsupported(expr)),
        }
    }

    fn path(&self, path: &ExprPath, hint: Option<&TokenStream>) -> Result<Node> {
        let api = &self.api;
        let segments = &path.path.segments;
        if path.qself.is_none() && path.path.leading_colon.is_none() {
            if segments.len() == 2
                && segments[0].ident == "Self"
                && segments.iter().all(|segment| segment.arguments.is_empty())
            {
                let identifier = &segments[1].ident;
                let index = self
                    .fields
                    .named
                    .iter()
                    .position(|field| field.ident.as_ref().unwrap().unraw() == identifier.unraw())
                    .ok_or_else(|| Error::new_spanned(identifier, "unknown CHECK column"))?;
                let position = crate::field_position(index, self.vitreon);
                return Ok(Node::new(
                    quote!(#api::CheckColumn<#position>),
                    self.types.get(self.table, index),
                ));
            }
            if segments.len() == 1 && segments[0].ident == "None" {
                let value = match &segments[0].arguments {
                    PathArguments::None => hint.map(|hint| self.non_null_type(hint)),
                    PathArguments::AngleBracketed(args) if args.args.len() == 1 => {
                        match &args.args[0] {
                            GenericArgument::Type(ty) => Some(ty.to_token_stream()),
                            _ => None,
                        }
                    }
                    _ => None,
                }
                .ok_or_else(|| Error::new_spanned(path, "NULL requires a scalar type"))?;
                return Ok(Node::new(
                    quote!(#api::CheckLiteral<#api::CheckNone<#value>>),
                    quote!(::core::option::Option<#value>),
                ));
            }
        }
        Err(unsupported(path))
    }

    fn literal(&self, literal: &Lit, hint: Option<&TokenStream>) -> Result<Node> {
        let api = &self.api;
        let (descriptor, ty) = match literal {
            Lit::Int(integer) => return self.integer(integer, false, hint),
            Lit::Bool(value) => {
                let value = value.value;
                (quote!(#api::CheckBool<#value>), quote!(bool))
            }
            Lit::Str(value) => {
                let text = value.value().chars().rev().fold(
                    quote!(()),
                    |tail, character| quote!(#api::CheckChar<#character, #tail>),
                );
                (
                    quote!(#api::CheckText<#text>),
                    quote!(::std::string::String),
                )
            }
            _ => return Err(unsupported(literal)),
        };
        Ok(self.typed_literal(&descriptor, ty, hint))
    }

    fn integer(&self, lit: &LitInt, negative: bool, hint: Option<&TokenStream>) -> Result<Node> {
        let api = &self.api;
        let mut number = lit.base10_parse::<i128>()?;
        if negative {
            number = -number;
        }
        let i32_value = i32::try_from(number)
            .ok()
            .map(|value| quote!(#api::CheckI32<{#value}>));
        let i64_value = i64::try_from(number)
            .ok()
            .map(|value| quote!(#api::CheckI64<{#value}>));
        if lit.suffix().is_empty()
            && let Some(hint) = hint
        {
            let small = i32_value.unwrap_or_else(|| quote!(()));
            let large = i64_value.unwrap_or_else(|| quote!(()));
            return Ok(Node::new(
                {
                    let integer = &self.integer;
                    quote!(<#hint as #integer<#small, #large>>::Expression)
                },
                hint.clone(),
            ));
        }
        let (descriptor, ty) = match lit.suffix() {
            "" | "i32" => (i32_value, quote!(i32)),
            "i64" => (i64_value, quote!(i64)),
            _ => return Err(Error::new_spanned(lit, "CHECK integers must be i32 or i64")),
        };
        let descriptor =
            descriptor.ok_or_else(|| Error::new_spanned(lit, "CHECK integer is out of range"))?;
        Ok(self.typed_literal(&descriptor, ty, hint))
    }

    fn typed_literal(
        &self,
        descriptor: &TokenStream,
        ty: TokenStream,
        hint: Option<&TokenStream>,
    ) -> Node {
        let api = &self.api;
        if let Some(hint) = hint {
            Node::new(
                {
                    let literal = &self.literal;
                    quote!(<#hint as #literal<#descriptor>>::Expression)
                },
                hint.clone(),
            )
        } else {
            Node::new(quote!(#api::CheckLiteral<#descriptor>), ty)
        }
    }

    fn non_null_type(&self, ty: &TokenStream) -> TokenStream {
        let scalar = &self.scalar;
        quote!(<#ty as #scalar>::Value)
    }
}

fn ungroup(mut expr: &Expr) -> &Expr {
    loop {
        match expr {
            Expr::Paren(paren) => expr = &paren.expr,
            Expr::Group(group) => expr = &group.expr,
            _ => return expr,
        }
    }
}

fn unsupported(tokens: impl ToTokens) -> Error {
    Error::new_spanned(
        tokens,
        "CHECK requires a column, supported literal, or supported CHECK operation",
    )
}
