use std::collections::HashSet;

use proc_macro2::{Ident, Span, TokenStream};
use quote::{format_ident, quote};
use syn::{
    Error, Result, Token,
    ext::IdentExt,
    parenthesized,
    parse::{Parse, ParseStream},
    punctuated::Punctuated,
};

pub(super) struct NamedCommands(Punctuated<NamedCommand, Token![,]>);

impl Parse for NamedCommands {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let commands: Punctuated<NamedCommand, Token![,]> =
            input.parse_terminated(NamedCommand::parse, Token![,])?;
        let mut labels = HashSet::with_capacity(commands.len());
        for command in &commands {
            if !labels.insert(command.label.unraw().to_string()) {
                return Err(Error::new(command.label.span(), "duplicate command label"));
            }
        }
        Ok(Self(commands))
    }
}

struct NamedCommand {
    label: Ident,
    method: Ident,
    arguments: TokenStream,
    kind: Kind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Read,
    Write,
}

impl Parse for NamedCommand {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let label = input.parse()?;
        input.parse::<Token![:]>()?;
        let method: Ident = input.parse()?;
        let kind = match method.to_string().as_str() {
            "read" | "read_batched" | "read_many" => Kind::Read,
            "write" | "write_if" | "write_from" | "write_many" => Kind::Write,
            _ => return Err(Error::new(method.span(), "unknown command kind")),
        };
        let arguments;
        parenthesized!(arguments in input);
        let arguments = arguments.parse()?;
        Ok(Self {
            label,
            method,
            arguments,
            kind,
        })
    }
}

impl NamedCommands {
    pub(super) fn expand(self) -> Result<TokenStream> {
        let anchor = Ident::new("commands", Span::call_site());
        let vitreon = super::vitreon_path(&anchor)?;
        let buffer = Ident::new("__vitreon_commands", Span::mixed_site());
        let operations = self.0.iter().map(|command| {
            let method = &command.method;
            let arguments = &command.arguments;
            quote!(.and(#vitreon::Commands::#method(#arguments)))
        });
        let reads = self.shape(Kind::Read, "Reads");
        let writes = self.shape(Kind::Write, "Writes");
        let read_type = &reads.declaration;
        let write_type = &writes.declaration;
        let read_map = &reads.mapping;
        let write_map = &writes.mapping;
        Ok(quote! {{
            let #buffer = #vitreon::Commands::empty() #(#operations)*;
            {
                #read_type
                #write_type
                #buffer.map_reads(#read_map).map_writes(#write_map)
            }
        }})
    }

    fn shape(&self, kind: Kind, name: &str) -> Shape {
        let shape = format_ident!("__Vitreon{name}");
        let mut fields = Vec::new();
        let mut types = Vec::new();
        let mut bindings = Vec::new();
        let mut pattern = quote!(_);
        for command in &self.0 {
            if command.kind == kind {
                let index = fields.len();
                let binding = format_ident!("__vitreon_{index}", span = Span::mixed_site());
                pattern = quote!((#pattern, #binding));
                fields.push(&command.label);
                types.push(format_ident!("T{index}"));
                bindings.push(binding);
            } else {
                pattern = quote!((#pattern, _));
            }
        }
        if fields.is_empty() {
            return Shape {
                declaration: quote!(),
                mapping: quote!(|_| ()),
            };
        }
        Shape {
            declaration: quote! {
                struct #shape<#(#types),*> {
                    #(pub #fields: #types,)*
                }
            },
            mapping: quote! {
                |#pattern| #shape { #(#fields: #bindings,)* }
            },
        }
    }
}

struct Shape {
    declaration: TokenStream,
    mapping: TokenStream,
}
