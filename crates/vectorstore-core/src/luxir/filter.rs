//! Turbopuffer filter expressions -> Luxir structured queries.
//!
//! Every translated node is a non-scoring Luxir query placed in a request's
//! `filter` list. Unsupported operators fail with the capability report's
//! feature id instead of being dropped.
use super::schema::{FieldKind, Scalar, Schema, FUZZY_CI_VARIANT, FUZZY_CS_VARIANT};
use super::{invalid, names, unsupported, Result};
use serde_json::{json, Value};

const MAX_DEPTH: usize = 32;

fn all() -> Value {
    json!({"all": true})
}
fn none() -> Value {
    json!({"boolean":{"filter":[all()],"prohibited":[all()]}})
}
fn not(query: Value) -> Value {
    json!({"boolean":{"filter":[all()],"prohibited":[query]}})
}

pub(super) fn translate(filter: &Value, schema: &Schema) -> Result<Value> {
    node(filter, schema, 0)
}

fn node(filter: &Value, schema: &Schema, depth: usize) -> Result<Value> {
    if depth > MAX_DEPTH {
        return Err(invalid("filters nest too deeply"));
    }
    let parts = filter
        .as_array()
        .ok_or_else(|| invalid("filters must be an array expression"))?;
    match parts.first().and_then(Value::as_str) {
        Some("And") | Some("Or") if parts.len() == 2 => {
            let children = parts[1]
                .as_array()
                .ok_or_else(|| invalid("And/Or takes an array of filters"))?
                .iter()
                .map(|child| node(child, schema, depth + 1))
                .collect::<Result<Vec<_>>>()?;
            Ok(match (parts[0].as_str(), children.is_empty()) {
                (Some("And"), true) => all(),
                (Some("And"), false) => json!({"boolean":{"filter":children}}),
                (_, true) => none(),
                _ => json!({"boolean":{"optional":children,"min_match":1}}),
            })
        }
        Some("Not") if parts.len() == 2 => Ok(not(node(&parts[1], schema, depth + 1)?)),
        _ if parts.len() == 3 => comparison(parts, schema),
        _ if parts.len() == 4 && parts.get(1).and_then(Value::as_str) == Some("Fuzzy") => {
            fuzzy_filter(parts, schema)
        }
        _ => Err(invalid("malformed filter expression")),
    }
}

fn comparison(parts: &[Value], schema: &Schema) -> Result<Value> {
    let field = parts[0]
        .as_str()
        .ok_or_else(|| invalid("filter attribute must be a string"))?;
    let op = parts[1]
        .as_str()
        .ok_or_else(|| invalid("filter operator must be a string"))?;
    let value = &parts[2];
    let kind = if field == "id" {
        None
    } else {
        match schema.fields.get(field) {
            Some(FieldKind::Scalar {
                filterable: false, ..
            }) => {
                return Err(unsupported("schema.filterable"));
            }
            Some(FieldKind::Vector { .. }) => return Err(unsupported("advanced_filters")),
            Some(kind) => Some(kind),
            // Turbopuffer matches no row for an unknown attribute, except
            // through negation and null equality.
            None => {
                let negated = matches!(
                    op,
                    "NotEq" | "NotIn" | "NotContains" | "NotContainsAny" | "NotGlob" | "NotIGlob"
                );
                let everything = (negated && !value.is_null()) || (op == "Eq" && value.is_null());
                return Ok(if everything { all() } else { none() });
            }
        }
    };
    let multi = matches!(kind, Some(FieldKind::Scalar { multi: true, .. }));
    let boolean = matches!(
        kind,
        Some(FieldKind::Scalar {
            scalar: Scalar::Bool,
            ..
        })
    );
    let date = matches!(
        kind,
        Some(FieldKind::Scalar {
            scalar: Scalar::Date,
            ..
        })
    );
    let attribute = field;
    let native = names::field(field)?;
    let field = native.as_str();
    let uuid = matches!(
        kind,
        Some(FieldKind::Scalar {
            scalar: Scalar::Uuid,
            ..
        })
    );
    let literal = |value: &Value| -> Result<Value> {
        if field == "id" {
            if schema.id_uuid {
                return super::wire::uuid_id(value)
                    .and_then(|id| super::wire::row_id(&id).map(Value::String));
            }
            return super::wire::row_id(value).map(Value::String);
        }
        if uuid {
            return value
                .as_str()
                .and_then(super::wire::canonical_uuid)
                .map(Value::String)
                .ok_or_else(|| invalid("uuid filter values must be uuid strings"));
        }
        if boolean {
            return value
                .as_bool()
                .map(|b| json!(i64::from(b)))
                .ok_or_else(|| invalid("boolean filter values must be boolean"));
        }
        match value {
            Value::String(_) | Value::Number(_) => Ok(value.clone()),
            // Bool literals are cast to the stored 0/1 above; against any
            // other type they are a type mismatch, like a non-uuid string
            // against a uuid attribute.
            Value::Bool(_) => Err(invalid(
                "boolean filter values require a bool or []bool attribute",
            )),
            _ => Err(invalid("filter values must be scalars")),
        }
    };
    let any_of = |values: Vec<Value>| json!({"any_of":{"field":field,"values":values}});
    let exists = json!({"exists":{"field":field}});
    // turbopuffer compares a whole array; Luxir indexes its elements, so
    // whole-array equality matches the array's hash field instead.
    let whole_array = |values: &[&Value]| -> Result<Value> {
        let Some(FieldKind::Scalar { scalar, .. }) = kind else {
            return Err(unsupported("array_filters"));
        };
        if !schema.array_eq.contains(attribute) {
            return Err(unsupported("array_filters"));
        }
        let hashes = values
            .iter()
            .map(|value| {
                let items = value
                    .as_array()
                    .ok_or_else(|| unsupported("array_filters"))?;
                Ok(json!(super::schema::array_hash(items, scalar)))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(json!({"any_of":{"field":super::schema::array_eq_field(field),"values":hashes}}))
    };
    match op {
        "Eq" | "NotEq" => {
            let query = if value.is_null() {
                not(exists)
            } else if multi {
                whole_array(&[value])?
            } else {
                any_of(vec![literal(value)?])
            };
            Ok(if op == "Eq" { query } else { not(query) })
        }
        "In" | "NotIn" => {
            let values = value
                .as_array()
                .ok_or_else(|| invalid("In takes an array"))?;
            if multi {
                let query = if values.is_empty() {
                    none()
                } else {
                    whole_array(&values.iter().collect::<Vec<_>>())?
                };
                return Ok(if op == "In" { query } else { not(query) });
            }
            let values = values.iter().map(literal).collect::<Result<Vec<_>>>()?;
            let query = if values.is_empty() {
                none()
            } else {
                any_of(values)
            };
            Ok(if op == "In" { query } else { not(query) })
        }
        "Lt" | "Lte" | "Gt" | "Gte" => {
            if multi {
                return Err(unsupported("array_filters"));
            }
            let bound = match op {
                "Lt" => "lt",
                "Lte" => "lte",
                "Gt" => "gt",
                _ => "gte",
            };
            let value = literal(value)?;
            if date && !value.is_string() && !value.is_number() {
                return Err(invalid("datetime bounds must be strings or numbers"));
            }
            Ok(json!({"range":{"field":field,bound:value}}))
        }
        "Contains" | "NotContains" | "ContainsAny" | "NotContainsAny" => {
            if !multi {
                return Err(unsupported("array_filters"));
            }
            let values = if op.ends_with("Any") {
                value
                    .as_array()
                    .ok_or_else(|| invalid("ContainsAny takes an array"))?
                    .iter()
                    .map(literal)
                    .collect::<Result<Vec<_>>>()?
            } else {
                vec![literal(value)?]
            };
            let query = if values.is_empty() {
                none()
            } else {
                any_of(values)
            };
            Ok(if op.starts_with("Not") {
                not(query)
            } else {
                query
            })
        }
        "Regex" | "IRegex" => {
            // On `[]string`, a row matches when any element matches.
            if !matches!(
                kind,
                Some(FieldKind::Scalar {
                    scalar: Scalar::String,
                    ..
                })
            ) {
                return Err(unsupported("regex_filters"));
            }
            let pattern = value
                .as_str()
                .ok_or_else(|| invalid("Regex takes a string pattern"))?;
            let field = format!("{field}__self");
            let query = if op == "IRegex" {
                json!({"regex":{"field":field,"pattern":case_insensitive_regex(pattern)}})
            } else {
                json!({"regex":{"field":field,"pattern":pattern}})
            };
            Ok(query)
        }
        "Glob" | "NotGlob" | "IGlob" | "NotIGlob" => {
            if !matches!(
                kind,
                Some(FieldKind::Scalar {
                    scalar: Scalar::String,
                    multi: false,
                    ..
                })
            ) {
                return Err(unsupported("advanced_filters"));
            }
            let pattern = value
                .as_str()
                .ok_or_else(|| invalid("Glob takes a string"))?;
            let field = format!("{field}__self");
            let insensitive = matches!(op, "IGlob" | "NotIGlob");
            let query = if pattern.contains(['[', '{']) {
                // Character classes and alternation: an anchored regex.
                let mut regex = json!({"regex":{"field":field,"pattern":glob_regex(pattern)?}});
                if insensitive {
                    regex["regex"]["case_insensitive"] = json!(true);
                }
                regex
            } else if insensitive {
                json!({"regex":{"field":field,"pattern":insensitive_glob(pattern)?}})
            } else {
                json!({"wildcard":{"field":field,"pattern":pattern}})
            };
            Ok(if op.starts_with("Not") {
                not(query)
            } else {
                query
            })
        }
        "ContainsAllTokens" => {
            if !matches!(kind, Some(FieldKind::Scalar { fts: true, .. })) {
                return Err(invalid("ContainsAllTokens requires a full-text attribute"));
            }
            let text = value
                .as_str()
                .ok_or_else(|| invalid("ContainsAllTokens takes a string"))?;
            Ok(
                json!({"match":{"field":format!("{field}__{}", super::schema::FTS_VARIANT),
                "val":text,"operator":"and"}}),
            )
        }
        _ => Err(unsupported("advanced_filters")),
    }
}

fn case_insensitive_regex(pattern: &str) -> String {
    let mut out = String::new();
    let mut chars = pattern.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            if let Some(&escaped) = chars.peek() {
                let lower = escaped.to_lowercase().collect::<Vec<_>>();
                let upper = escaped.to_uppercase().collect::<Vec<_>>();
                if lower.len() == 1 && upper.len() == 1 && lower != upper {
                    out.push_str("[\\");
                    out.push(lower[0]);
                    out.push('\\');
                    out.push(upper[0]);
                    out.push(']');
                    chars.next();
                } else {
                    out.push(ch);
                    out.push(chars.next().unwrap());
                }
            } else {
                out.push(ch);
            }
        } else if ch == '[' {
            out.push(ch);
            while let Some(&inner) = chars.peek() {
                out.push(chars.next().unwrap());
                if inner == ']' {
                    break;
                }
            }
        } else {
            let lower = ch.to_lowercase().collect::<Vec<_>>();
            let upper = ch.to_uppercase().collect::<Vec<_>>();
            if lower.len() == 1 && upper.len() == 1 && lower != upper {
                out.push('[');
                out.push(lower[0]);
                out.push(upper[0]);
                out.push(']');
            } else {
                out.push(ch);
            }
        }
    }
    out
}

/// `["field", "Fuzzy", "query", {"max_edit_distance": [...], "case_sensitive"?: bool}]`
///
/// Tokenizes `query` on whitespace and combines per-token fuzzy clauses with
/// boolean AND. Each token becomes a Luxir fuzzy query against the
/// case-preserving or lowercase variant of the field.
///
/// `max_edit_distance` is resolved once from the full query length (not per
/// token), so multi-word queries containing short words still match.
fn fuzzy_filter(parts: &[Value], schema: &Schema) -> Result<Value> {
    let field = parts[0]
        .as_str()
        .ok_or_else(|| invalid("fuzzy filter attribute must be a string"))?;
    match schema.fields.get(field) {
        Some(FieldKind::Scalar {
            fuzzy: true,
            scalar: Scalar::String,
            filterable: true,
            ..
        }) => {}
        Some(FieldKind::Scalar { fuzzy: false, .. }) => {
            return Err(invalid(&format!(
                "attribute '{field}' has no fuzzy variants"
            )))
        }
        Some(FieldKind::Scalar {
            filterable: false, ..
        }) => return Err(unsupported("schema.filterable")),
        _ => return Err(unsupported("fuzzy")),
    };
    let query_text = parts[2]
        .as_str()
        .ok_or_else(|| invalid("Fuzzy query must be a string"))?;
    let options = parts[3]
        .as_object()
        .ok_or_else(|| invalid("Fuzzy options must be an object"))?;
    for key in options.keys() {
        match key.as_str() {
            "max_edit_distance" | "case_sensitive" => {}
            other => return Err(unsupported(&format!("fuzzy.{other}"))),
        }
    }
    let distance_rules = options
        .get("max_edit_distance")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("max_edit_distance must be an array"))?;
    let case_sensitive = match options.get("case_sensitive") {
        None | Some(Value::Bool(true)) => true,
        Some(Value::Bool(false)) => false,
        Some(_) => return Err(invalid("case_sensitive must be boolean")),
    };
    let variant = if case_sensitive {
        FUZZY_CS_VARIANT
    } else {
        FUZZY_CI_VARIANT
    };
    let native = names::field(field)?;
    let variant_field = format!("{native}__{variant}");
    let max_edits = match resolve_edit_distance(query_text, distance_rules)? {
        Some(d) => d,
        None => return Ok(none()),
    };
    let tokens: Vec<&str> = query_text.split_whitespace().collect();
    if tokens.is_empty() {
        return Ok(none());
    }
    let mut clauses = Vec::with_capacity(tokens.len());
    for token in &tokens {
        let term: String = if case_sensitive {
            (*token).to_owned()
        } else {
            token.to_lowercase()
        };
        clauses.push(
            json!({"fuzzy":{"field":&variant_field,"term":term,"max_edits":max_edits,"prefix_length":0}}),
        );
    }
    if clauses.len() == 1 {
        Ok(clauses.into_iter().next().unwrap())
    } else {
        Ok(json!({"boolean":{"filter":clauses}}))
    }
}

/// Resolve the edit distance from the full query text. Returns `None` when the
/// query is shorter than every rule's `min_query_chars` threshold (the filter
/// should match no rows). Picks the rule with the largest `min_query_chars`
/// that the query meets.
fn resolve_edit_distance(query: &str, rules: &[Value]) -> Result<Option<u64>> {
    let len = query.chars().count() as u64;
    let mut best: Option<(u64, u64)> = None; // (min_query_chars, distance)
    for rule in rules {
        let min_chars = rule
            .get("min_query_chars")
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid("max_edit_distance rule needs min_query_chars"))?;
        let distance = rule
            .get("distance")
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid("max_edit_distance rule needs distance"))?;
        if distance > 2 {
            return Err(invalid("max_edit_distance.distance must be 0, 1, or 2"));
        }
        if min_chars < 3 * (distance + 1) {
            return Err(invalid("min_query_chars must be >= 3 * (distance + 1)"));
        }
        if len >= min_chars {
            match best {
                Some((best_chars, _)) if min_chars <= best_chars => {}
                _ => best = Some((min_chars, distance)),
            }
        }
    }
    Ok(best.map(|(_, d)| d))
}

/// A turbopuffer glob with character classes (`[abc]`, `[a-z]`, `[!a]`) or
/// alternation (`{a,b}`) as a Luxir anchored regex.
pub(super) fn glob_regex(pattern: &str) -> Result<String> {
    let mut regex = String::new();
    let mut chars = pattern.chars().peekable();
    let mut depth = 0usize;
    let literal = |regex: &mut String, ch: char| {
        if ".+*?()|[]{}^$\\".contains(ch) {
            regex.push('\\');
        }
        regex.push(ch);
    };
    while let Some(ch) = chars.next() {
        match ch {
            '*' => regex.push_str(".*"),
            '?' => regex.push('.'),
            '\\' => {
                let escaped = chars
                    .next()
                    .ok_or_else(|| invalid("glob ends in an escape"))?;
                literal(&mut regex, escaped);
            }
            '[' => {
                regex.push('[');
                if matches!(chars.peek(), Some('!' | '^')) {
                    chars.next();
                    regex.push('^');
                }
                let mut first = true;
                loop {
                    let inner = chars
                        .next()
                        .ok_or_else(|| invalid("glob has an unterminated character class"))?;
                    match inner {
                        ']' if !first => break,
                        '\\' => {
                            let escaped = chars
                                .next()
                                .ok_or_else(|| invalid("glob ends in an escape"))?;
                            regex.push('\\');
                            regex.push(escaped);
                        }
                        '-' => regex.push('-'),
                        '[' | ']' | '^' => {
                            regex.push('\\');
                            regex.push(inner);
                        }
                        other => regex.push(other),
                    }
                    first = false;
                }
                regex.push(']');
            }
            '{' => {
                depth += 1;
                regex.push('(');
            }
            ',' if depth > 0 => regex.push('|'),
            '}' if depth > 0 => {
                depth -= 1;
                regex.push(')');
            }
            other => literal(&mut regex, other),
        }
    }
    if depth > 0 {
        return Err(invalid("glob has an unterminated {...} group"));
    }
    Ok(regex)
}

// Luxir 0.1.0's anchored regex supports character classes, while its
// wildcard query has no case-insensitive flag.
fn insensitive_glob(pattern: &str) -> Result<String> {
    let mut chars = pattern.chars();
    let mut regex = String::new();
    while let Some(ch) = chars.next() {
        let literal = match ch {
            '*' => {
                regex.push_str(".*");
                continue;
            }
            '?' => {
                regex.push('.');
                continue;
            }
            '\\' => chars
                .next()
                .ok_or_else(|| invalid("glob ends in an escape"))?,
            other => other,
        };
        let lower = literal.to_lowercase().collect::<Vec<_>>();
        let upper = literal.to_uppercase().collect::<Vec<_>>();
        if lower.len() == 1 && upper.len() == 1 && lower != upper {
            regex.push('[');
            regex.push(lower[0]);
            regex.push(upper[0]);
            if literal != lower[0] && literal != upper[0] {
                regex.push(literal);
            }
            regex.push(']');
        } else {
            if "|().?*+{}[]\\".contains(literal) {
                regex.push('\\');
            }
            regex.push(literal);
        }
    }
    Ok(regex)
}
