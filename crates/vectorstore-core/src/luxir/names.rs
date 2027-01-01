//! Reversible wire-name <-> Luxir-name mapping.
//!
//! Luxir collection names are lowercase ASCII letters, digits and
//! underscores (no leading `_`), and field names are ASCII letters, digits
//! and underscores starting with a letter; `__` is reserved in both.
//! Turbopuffer namespaces and attributes are wider (hyphens, dots,
//! uppercase, leading underscores such as `_hevlayer_parent_id`).
//!
//! A name Luxir accepts as-is maps to itself. Every other name, and every
//! name starting with the escape or native wire prefix, maps to `hx_` + lowercase hex
//! of its UTF-8 bytes. Neither form contains `__`, so Layer's own
//! collections (`hevlayer__meta`) and Luxir field variants (`f__fts`)
//! never collide with a customer name.
use super::{invalid, unsupported, Result};

const ESCAPE: &str = "hx_";
const MAX_COLLECTION: usize = 255;
/// Physical field names are limited to 127 bytes; keep room for `__fts`.
const MAX_FIELD: usize = 120;

fn hex(name: &str) -> String {
    let mut out = String::with_capacity(ESCAPE.len() + name.len() * 2);
    out.push_str(ESCAPE);
    for byte in name.bytes() {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}
fn unhex(name: &str) -> Option<String> {
    let digits = name.strip_prefix(ESCAPE)?;
    if digits.is_empty() || digits.len() % 2 != 0 {
        return None;
    }
    let bytes = (0..digits.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&digits[i..i + 2], 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
}

/// Reserved exclusively for the native HTTP API.
pub const NATIVE_PREFIX: &str = "lx_";

pub fn valid_native_name(name: &str) -> bool {
    name.len() <= MAX_COLLECTION - NATIVE_PREFIX.len() && valid_collection(name)
}

fn plain_collection(name: &str) -> bool {
    valid_collection(name) && !name.starts_with(ESCAPE) && !name.starts_with(NATIVE_PREFIX)
}

fn valid_collection(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('_')
        && !name.contains("__")
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}
fn plain_field(name: &str) -> bool {
    name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && !name.contains("__")
        && !name.starts_with(ESCAPE)
        && name != super::schema::ID_UUID_FIELD
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// The Luxir collection for a namespace.
pub fn collection(namespace: &str) -> Result<String> {
    if namespace.is_empty() || namespace.len() > 128 || namespace.contains('/') {
        return Err(unsupported("namespace.name"));
    }
    let name = if plain_collection(namespace) {
        namespace.to_owned()
    } else {
        hex(namespace)
    };
    if name.len() > MAX_COLLECTION {
        return Err(unsupported("namespace.name"));
    }
    Ok(name)
}

/// The namespace a Luxir collection holds; `None` for collections Layer
/// did not name (Luxir's default `main` is a valid namespace name).
pub fn namespace(collection: &str) -> Option<String> {
    if collection.starts_with(ESCAPE) {
        unhex(collection).filter(|ns| !plain_collection(ns) || ns.starts_with(ESCAPE))
    } else if plain_collection(collection) {
        Some(collection.to_owned())
    } else {
        None
    }
}

/// The Luxir field for a wire attribute.
pub fn field(attribute: &str) -> Result<String> {
    if attribute == "id" {
        return Ok("id".into());
    }
    if attribute.is_empty() || attribute.starts_with('$') || attribute.len() > 128 {
        return Err(invalid(&format!("invalid attribute name '{attribute}'")));
    }
    let name = if plain_field(attribute) {
        attribute.to_owned()
    } else {
        hex(attribute)
    };
    if name.len() > MAX_FIELD {
        return Err(unsupported("schema.field_name"));
    }
    Ok(name)
}

/// The wire attribute for a Luxir field; `None` for Luxir-internal fields
/// and variant selectors.
pub fn attribute(field: &str) -> Option<String> {
    if field.contains("__") || field == "_version_" || field == "_score_" {
        return None;
    }
    if field.starts_with(ESCAPE) {
        unhex(field)
    } else {
        Some(field.to_owned())
    }
}
