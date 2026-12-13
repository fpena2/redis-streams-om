//! Shared internals for the `StreamModel` derive macro.

use proc_macro2::{Span, TokenTree};
use quote::quote;
use syn::Error;

/// Parsed contents of one or more `#[redis(...)]` attributes.
#[derive(Default)]
pub(crate) struct ModelConfig {
    pub key: Option<String>,
    pub dlq_key: Option<String>,
    pub max_retries: Option<usize>,
}

/// Error at the call site with a plain message.
pub(crate) fn err(msg: impl Into<String>) -> Error {
    Error::new(Span::call_site(), msg.into().to_string())
}

fn parse_string(it: &mut impl Iterator<Item = TokenTree>) -> Result<String, Error> {
    let tok = it.next().ok_or_else(|| err("expected a string literal"))?;
    match tok {
        TokenTree::Literal(_) => syn::parse2::<syn::LitStr>(quote! { #tok }).map(|l| l.value()),
        other => Err(err(format!("expected a string, got `{other}`"))),
    }
}

fn parse_usize(it: &mut impl Iterator<Item = TokenTree>) -> Result<usize, Error> {
    let tok = it
        .next()
        .ok_or_else(|| err("expected an integer for `max_retries`"))?;
    match tok {
        TokenTree::Literal(_) => syn::parse2::<syn::LitInt>(quote! { #tok })
            .and_then(|l| l.base10_parse::<usize>())
            .map_err(|_| err("`max_retries` must be a non-negative integer")),
        other => Err(err(format!("expected an integer, got `{other}`"))),
    }
}

/// Parse `#[redis(...)]` tokens leniently (commas optional).
pub(crate) fn parse_redis_attr(tokens: &proc_macro2::TokenStream) -> Result<ModelConfig, Error> {
    let mut cfg = ModelConfig::default();
    let mut it = tokens.clone().into_iter();

    while let Some(tok) = it.next() {
        // skip stray commas between meta items
        if matches!(&tok, TokenTree::Punct(p) if p.as_char() == ',') {
            continue;
        }

        let name = match &tok {
            TokenTree::Ident(i) => i.to_string(),
            _ => return Err(err("#[redis(...)] expects `key`, `dlq_key`, `max_retries`")),
        };

        let eq = it
            .next()
            .ok_or_else(|| err(format!("`{name}` must be written as `{name} = <value>`")))?;
        if !matches!(&eq, TokenTree::Punct(p) if p.as_char() == '=') {
            return Err(err(format!(
                "`{name}` must be written as `{name} = <value>`"
            )));
        }

        match name.as_str() {
            "key" => cfg.key = Some(parse_string(&mut it)?),
            "dlq_key" => cfg.dlq_key = Some(parse_string(&mut it)?),
            "max_retries" => cfg.max_retries = Some(parse_usize(&mut it)?),
            other => {
                return Err(err(format!(
                    "unknown `#[redis({other} = ...)]` (expected `key`, `dlq_key`, `max_retries`)"
                )));
            }
        }
    }

    Ok(cfg)
}
