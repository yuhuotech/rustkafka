//! Identifier conversion, keyword escaping, and Rust type / default expression mapping.

use crate::spec::{FieldSpec, VersionRange};

/// Converts a Kafka PascalCase/camelCase field or message name into a valid Rust `snake_case` identifier.
pub fn to_snake_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    let chars: Vec<char> = name.chars().collect();
    for (i, &c) in chars.iter().enumerate() {
        if c.is_uppercase() {
            if i > 0 {
                let prev = chars[i - 1];
                let next_lower = chars.get(i + 1).is_some_and(|n| n.is_lowercase());
                if prev.is_lowercase()
                    || prev.is_ascii_digit()
                    || (prev.is_uppercase() && next_lower)
                {
                    out.push('_');
                }
            }
            for lc in c.to_lowercase() {
                out.push(lc);
            }
        } else {
            out.push(c);
        }
    }
    escape_keyword(&out)
}

pub(crate) fn escape_keyword(ident: &str) -> String {
    match ident {
        // These keywords cannot be raw identifiers (`r#self`, etc. are syntax errors in Rust).
        "self" | "super" | "crate" | "Self" => format!("{ident}_"),
        "type" | "match" | "ref" | "move" | "loop" | "in" | "use" | "mod" | "async" | "await"
        | "fn" | "where" | "struct" | "enum" | "impl" | "trait" | "const" | "static" | "mut"
        | "pub" | "let" | "for" | "if" | "else" | "while" | "return" | "break" | "continue"
        | "as" | "dyn" | "extern" | "false" | "true" | "unsafe" | "abstract" | "become" | "box"
        | "do" | "final" | "gen" | "macro" | "override" | "priv" | "try" | "typeof" | "unsized"
        | "virtual" | "yield" => format!("r#{ident}"),
        _ => ident.to_string(),
    }
}

pub(crate) fn is_primitive_type(t: &str) -> bool {
    matches!(
        t,
        "bool"
            | "int8"
            | "int16"
            | "uint16"
            | "int32"
            | "uint32"
            | "int64"
            | "float64"
            | "uuid"
            | "string"
            | "bytes"
            | "records"
    )
}

pub(crate) fn rust_primitive_type(t: &str) -> &'static str {
    match t {
        "bool" => "bool",
        "int8" => "i8",
        "int16" => "i16",
        "uint16" => "u16",
        "int32" => "i32",
        "uint32" => "u32",
        "int64" => "i64",
        "float64" => "f64",
        "uuid" => "uuid::Uuid",
        "string" => "String",
        "bytes" | "records" => "bytes::Bytes",
        _ => unreachable!("non-primitive type {t}"),
    }
}

pub(crate) fn field_is_nullable(field: &FieldSpec) -> bool {
    field
        .nullable_versions
        .as_deref()
        .and_then(|s| VersionRange::parse(s).ok())
        .is_some_and(|r| !r.is_empty())
}

pub(crate) fn field_is_array(field: &FieldSpec) -> Option<&str> {
    field.field_type.strip_prefix("[]")
}

pub(crate) fn field_rust_type(field: &FieldSpec) -> String {
    let nullable = field_is_nullable(field);
    let base = if let Some(elem) = field_is_array(field) {
        let inner = if is_primitive_type(elem) {
            rust_primitive_type(elem).to_string()
        } else {
            elem.to_string()
        };
        format!("Vec<{inner}>")
    } else if is_primitive_type(&field.field_type) {
        rust_primitive_type(&field.field_type).to_string()
    } else {
        field.field_type.clone()
    };
    if nullable {
        format!("Option<{base}>")
    } else {
        base
    }
}

fn parse_int_literal(val: &serde_json::Value) -> Option<i64> {
    if let Some(n) = val.as_i64() {
        return Some(n);
    }
    let s = val.as_str()?.trim();
    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        i64::from_str_radix(hex, 16).ok()
    } else {
        s.parse::<i64>().ok()
    }
}

pub(crate) fn field_default_expr(field: &FieldSpec) -> String {
    let nullable = field_is_nullable(field);
    if let Some(def) = &field.default {
        if def.as_str() == Some("null") && nullable {
            return "None".to_string();
        }
        if field_is_array(field).is_some() {
            return if nullable {
                "None".to_string()
            } else {
                "Vec::new()".to_string()
            };
        }
        match field.field_type.as_str() {
            "bool" => {
                let b = def
                    .as_bool()
                    .or_else(|| def.as_str().and_then(|s| s.parse::<bool>().ok()))
                    .unwrap_or(false);
                return if nullable {
                    format!("Some({b})")
                } else {
                    b.to_string()
                };
            }
            "int8" | "int16" | "uint16" | "int32" | "uint32" | "int64" => {
                let n = parse_int_literal(def).unwrap_or(0);
                let ty = rust_primitive_type(&field.field_type);
                let lit = format!("{n}_{ty}");
                return if nullable {
                    format!("Some({lit})")
                } else {
                    lit
                };
            }
            "float64" => {
                let f = def
                    .as_f64()
                    .or_else(|| def.as_str().and_then(|s| s.parse::<f64>().ok()))
                    .unwrap_or(0.0);
                let lit = format!("{f:?}_f64");
                return if nullable {
                    format!("Some({lit})")
                } else {
                    lit
                };
            }
            "string" => {
                let s = def.as_str().unwrap_or("");
                let lit = format!("String::from({s:?})");
                return if nullable {
                    format!("Some({lit})")
                } else {
                    lit
                };
            }
            "bytes" | "records" => {
                return if nullable {
                    "None".to_string()
                } else {
                    "bytes::Bytes::new()".to_string()
                };
            }
            _ => {}
        }
    }

    if nullable {
        let vers = VersionRange::parse(&field.versions).unwrap_or(VersionRange::NONE);
        let null_all_versions = field
            .nullable_versions
            .as_deref()
            .and_then(|s| VersionRange::parse(s).ok())
            .is_some_and(|r| r.contains(0) && r.min <= vers.min && r.max >= vers.max);
        if null_all_versions {
            return "None".to_string();
        }
        if field_is_array(field).is_some() {
            return "Some(Vec::new())".to_string();
        }
        return match field.field_type.as_str() {
            "string" => "Some(String::new())".to_string(),
            "bytes" | "records" => "Some(bytes::Bytes::new())".to_string(),
            _ => "None".to_string(),
        };
    }
    if field_is_array(field).is_some() {
        return "Vec::new()".to_string();
    }
    match field.field_type.as_str() {
        "bool" => "false".to_string(),
        "int8" => "0_i8".to_string(),
        "int16" => "0_i16".to_string(),
        "uint16" => "0_u16".to_string(),
        "int32" => "0_i32".to_string(),
        "uint32" => "0_u32".to_string(),
        "int64" => "0_i64".to_string(),
        "float64" => "0.0_f64".to_string(),
        "uuid" => "uuid::Uuid::nil()".to_string(),
        "string" => "String::new()".to_string(),
        "bytes" | "records" => "bytes::Bytes::new()".to_string(),
        _ => "Default::default()".to_string(),
    }
}
