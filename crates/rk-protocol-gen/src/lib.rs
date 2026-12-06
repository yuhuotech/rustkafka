use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use serde::Deserialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionRange {
    pub min: i16,
    pub max: i16,
}

impl VersionRange {
    pub const NONE: Self = Self { min: 1, max: 0 };

    pub fn parse(spec: &str) -> Result<Self, String> {
        let s = spec.trim();
        if s.eq_ignore_ascii_case("none") || s.is_empty() {
            return Ok(Self::NONE);
        }
        if let Some(prefix) = s.strip_suffix('+') {
            let min: i16 = prefix
                .trim()
                .parse()
                .map_err(|_| format!("invalid version range: {spec}"))?;
            return Ok(Self { min, max: i16::MAX });
        }
        if let Some((a, b)) = s.split_once('-') {
            let min: i16 = a
                .trim()
                .parse()
                .map_err(|_| format!("invalid version range: {spec}"))?;
            let max: i16 = b
                .trim()
                .parse()
                .map_err(|_| format!("invalid version range: {spec}"))?;
            return Ok(Self { min, max });
        }
        let exact: i16 = s
            .parse()
            .map_err(|_| format!("invalid version range: {spec}"))?;
        Ok(Self {
            min: exact,
            max: exact,
        })
    }

    pub fn is_empty(self) -> bool {
        self.min > self.max
    }

    pub fn contains(self, version: i16) -> bool {
        !self.is_empty() && version >= self.min && version <= self.max
    }

    pub fn intersect(self, other: Self) -> Self {
        Self {
            min: self.min.max(other.min),
            max: self.max.min(other.max),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageSpec {
    #[serde(default, deserialize_with = "de_opt_i16")]
    pub api_key: Option<i16>,
    #[serde(rename = "type")]
    pub msg_type: String,
    pub name: String,
    pub valid_versions: String,
    #[serde(default)]
    pub flexible_versions: Option<String>,
    #[serde(default)]
    pub fields: Vec<FieldSpec>,
    #[serde(default)]
    pub common_structs: Vec<CommonStructSpec>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommonStructSpec {
    pub name: String,
    #[serde(default)]
    pub versions: String,
    #[serde(default)]
    pub fields: Vec<FieldSpec>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldSpec {
    pub name: String,
    #[serde(rename = "type")]
    pub field_type: String,
    pub versions: String,
    #[serde(default)]
    pub nullable_versions: Option<String>,
    #[serde(default)]
    pub tagged_versions: Option<String>,
    #[serde(default, deserialize_with = "de_opt_u32")]
    pub tag: Option<u32>,
    #[serde(default)]
    pub flexible_versions: Option<String>,
    #[serde(default)]
    pub default: Option<serde_json::Value>,
    #[serde(default)]
    pub fields: Vec<FieldSpec>,
}

fn de_opt_u32<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u32>, D::Error> {
    let val: Option<serde_json::Value> = Option::deserialize(d)?;
    match val {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(n)) => n
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid u32: {n}"))),
        Some(serde_json::Value::String(s)) => s
            .trim()
            .parse::<u32>()
            .map(Some)
            .map_err(|e| serde::de::Error::custom(format!("invalid u32 string '{s}': {e}"))),
        Some(other) => Err(serde::de::Error::custom(format!("expected u32, got {other}"))),
    }
}

fn de_opt_i16<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<i16>, D::Error> {
    let val: Option<serde_json::Value> = Option::deserialize(d)?;
    match val {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(n)) => n
            .as_i64()
            .and_then(|v| i16::try_from(v).ok())
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid i16: {n}"))),
        Some(serde_json::Value::String(s)) => s
            .trim()
            .parse::<i16>()
            .map(Some)
            .map_err(|e| serde::de::Error::custom(format!("invalid i16 string '{s}': {e}"))),
        Some(other) => Err(serde::de::Error::custom(format!("expected i16, got {other}"))),
    }
}

/// Strips `//` and `/* ... */` comments from Apache Kafka JSON protocol definitions.
pub fn strip_json_comments(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let mut in_str = false;
    let mut escaped = false;
    while i < bytes.len() {
        let b = bytes[i];
        if in_str {
            out.push(b as char);
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_str = false;
            }
            i += 1;
        } else if b == b'"' {
            in_str = true;
            out.push('"');
            i += 1;
        } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
        } else {
            out.push(b as char);
            i += 1;
        }
    }
    out
}

pub fn to_snake_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    let chars: Vec<char> = name.chars().collect();
    for (i, &c) in chars.iter().enumerate() {
        if c.is_uppercase() {
            if i > 0 {
                let prev = chars[i - 1];
                let next_lower = chars.get(i + 1).is_some_and(|n| n.is_lowercase());
                if prev.is_lowercase() || prev.is_ascii_digit() || (prev.is_uppercase() && next_lower)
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

fn escape_keyword(ident: &str) -> String {
    match ident {
        "type" | "match" | "ref" | "move" | "loop" | "in" | "use" | "mod" | "self" | "super"
        | "crate" | "async" | "await" | "fn" | "where" | "struct" | "enum" | "impl" | "trait"
        | "const" | "static" | "mut" | "pub" | "let" | "for" | "if" | "else" | "while"
        | "return" | "break" | "continue" | "as" | "dyn" | "extern" | "false" | "true"
        | "unsafe" | "abstract" | "become" | "box" | "do" | "final" | "macro" | "override"
        | "priv" | "try" | "typeof" | "unsized" | "virtual" | "yield" => format!("r#{ident}"),
        _ => ident.to_string(),
    }
}

fn is_primitive_type(t: &str) -> bool {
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

fn rust_primitive_type(t: &str) -> &'static str {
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

fn field_is_nullable(field: &FieldSpec) -> bool {
    field
        .nullable_versions
        .as_deref()
        .and_then(|s| VersionRange::parse(s).ok())
        .is_some_and(|r| !r.is_empty())
}

fn field_is_array(field: &FieldSpec) -> Option<&str> {
    field.field_type.strip_prefix("[]")
}

fn field_rust_type(field: &FieldSpec) -> String {
    let nullable = field_is_nullable(field);
    if let Some(elem) = field_is_array(field) {
        let inner = if is_primitive_type(elem) {
            rust_primitive_type(elem).to_string()
        } else {
            elem.to_string()
        };
        let vec_ty = format!("Vec<{inner}>");
        if nullable {
            format!("Option<{vec_ty}>")
        } else {
            vec_ty
        }
    } else if is_primitive_type(&field.field_type) {
        let base = rust_primitive_type(&field.field_type);
        if nullable {
            format!("Option<{base}>")
        } else {
            base.to_string()
        }
    } else {
        let st = field.field_type.clone();
        if nullable {
            format!("Option<{st}>")
        } else {
            st
        }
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

fn field_default_expr(field: &FieldSpec) -> String {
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
                return if nullable { format!("Some({lit})") } else { lit };
            }
            "float64" => {
                let f = def
                    .as_f64()
                    .or_else(|| def.as_str().and_then(|s| s.parse::<f64>().ok()))
                    .unwrap_or(0.0);
                let lit = format!("{f:?}_f64");
                return if nullable { format!("Some({lit})") } else { lit };
            }
            "string" => {
                let s = def.as_str().unwrap_or("");
                let lit = format!("String::from({s:?})");
                return if nullable { format!("Some({lit})") } else { lit };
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

fn collect_inline_structs(
    fields: &[FieldSpec],
    seen: &mut BTreeSet<String>,
    out: &mut Vec<(String, Vec<FieldSpec>)>,
) {
    for f in fields {
        if !f.fields.is_empty() {
            let st_name = field_is_array(f).unwrap_or(&f.field_type).to_string();
            if seen.insert(st_name.clone()) {
                out.push((st_name, f.fields.clone()));
            }
            collect_inline_structs(&f.fields, seen, out);
        }
    }
}

fn gen_struct_def(out: &mut String, name: &str, fields: &[FieldSpec], msg_flex: VersionRange) -> Result<(), String> {
    writeln!(out, "#[derive(Debug, Clone, PartialEq)]").unwrap();
    writeln!(out, "pub struct {name} {{").unwrap();
    for f in fields {
        let fname = to_snake_case(&f.name);
        let fty = field_rust_type(f);
        writeln!(out, "    pub {fname}: {fty},").unwrap();
    }
    if !msg_flex.is_empty() {
        writeln!(out, "    pub unknown_tagged_fields: Vec<(u32, bytes::Bytes)>,").unwrap();
    }
    writeln!(out, "}}").unwrap();

    // Default impl
    writeln!(out, "impl Default for {name} {{").unwrap();
    writeln!(out, "    fn default() -> Self {{").unwrap();
    writeln!(out, "        Self {{").unwrap();
    for f in fields {
        let fname = to_snake_case(&f.name);
        let def = field_default_expr(f);
        writeln!(out, "            {fname}: {def},").unwrap();
    }
    if !msg_flex.is_empty() {
        writeln!(out, "            unknown_tagged_fields: Vec::new(),").unwrap();
    }
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}").unwrap();
    writeln!(out, "}}").unwrap();

    // Encodable / Decodable impl
    writeln!(out, "impl crate::wire::VersionedCodec for {name} {{").unwrap();
    gen_encode_method(out, fields, msg_flex)?;
    gen_decode_method(out, fields, msg_flex)?;
    writeln!(out, "}}").unwrap();
    Ok(())
}

fn version_cond(range: VersionRange) -> String {
    if range.is_empty() {
        "false".to_string()
    } else if range.min == 0 && range.max == i16::MAX {
        "true".to_string()
    } else if range.max == i16::MAX {
        format!("version >= {}", range.min)
    } else if range.min == range.max {
        format!("version == {}", range.min)
    } else {
        format!("(version >= {} && version <= {})", range.min, range.max)
    }
}

fn gen_encode_field_value(
    out: &mut String,
    indent: &str,
    expr: &str,
    field: &FieldSpec,
    compact_expr: &str,
    nullable_cond: &str,
) {
    let field_is_opt = field_is_nullable(field);
    if let Some(elem) = field_is_array(field) {
        if field_is_opt {
            writeln!(out, "{indent}match &{expr} {{").unwrap();
            writeln!(out, "{indent}    None => {{").unwrap();
            writeln!(out, "{indent}        if !({nullable_cond}) {{ return Err(rk_common::RkError::Protocol(format!(\"non-nullable array {} is None at v{{version}}\"))); }}", field.name).unwrap();
            writeln!(out, "{indent}        crate::wire::write_array_null(buf, {compact_expr});").unwrap();
            writeln!(out, "{indent}    }}").unwrap();
            writeln!(out, "{indent}    Some(items) => {{").unwrap();
            writeln!(out, "{indent}        crate::wire::write_array_len(buf, items.len(), {compact_expr})?;").unwrap();
            writeln!(out, "{indent}        for item in items {{").unwrap();
            gen_encode_scalar(out, &format!("{indent}            "), "item", elem, compact_expr);
            writeln!(out, "{indent}        }}").unwrap();
            writeln!(out, "{indent}    }}").unwrap();
            writeln!(out, "{indent}}}").unwrap();
        } else {
            writeln!(out, "{indent}crate::wire::write_array_len(buf, {expr}.len(), {compact_expr})?;").unwrap();
            writeln!(out, "{indent}for item in &{expr} {{").unwrap();
            gen_encode_scalar(out, &format!("{indent}    "), "item", elem, compact_expr);
            writeln!(out, "{indent}}}").unwrap();
        }
    } else if is_primitive_type(&field.field_type) {
        if field_is_opt {
            match field.field_type.as_str() {
                "string" => {
                    writeln!(out, "{indent}crate::wire::write_opt_string(buf, {expr}.as_deref(), {compact_expr}, {nullable_cond})?;").unwrap();
                }
                "bytes" | "records" => {
                    writeln!(out, "{indent}crate::wire::write_opt_bytes(buf, {expr}.as_ref(), {compact_expr}, {nullable_cond})?;").unwrap();
                }
                other => {
                    writeln!(out, "{indent}if let Some(v) = &{expr} {{").unwrap();
                    gen_encode_scalar(out, &format!("{indent}    "), "v", other, compact_expr);
                    writeln!(out, "{indent}}} else {{ return Err(rk_common::RkError::Protocol(\"null primitive\".into())); }}").unwrap();
                }
            }
        } else {
            gen_encode_scalar(out, indent, &format!("(&{expr})"), &field.field_type, compact_expr);
        }
    } else if field_is_opt {
        writeln!(out, "{indent}match &{expr} {{").unwrap();
        writeln!(out, "{indent}    None => buf.put_i8(-1),").unwrap();
        writeln!(out, "{indent}    Some(inner) => {{").unwrap();
        writeln!(out, "{indent}        buf.put_i8(1);").unwrap();
        writeln!(out, "{indent}        inner.encode(buf, version)?;").unwrap();
        writeln!(out, "{indent}    }}").unwrap();
        writeln!(out, "{indent}}}").unwrap();
    } else {
        writeln!(out, "{indent}{expr}.encode(buf, version)?;").unwrap();
    }
}

fn gen_encode_scalar(out: &mut String, indent: &str, expr: &str, ty: &str, compact_expr: &str) {
    match ty {
        "bool" => writeln!(out, "{indent}buf.put_u8(u8::from(*{expr}));").unwrap(),
        "int8" => writeln!(out, "{indent}buf.put_i8(*{expr});").unwrap(),
        "int16" => writeln!(out, "{indent}buf.put_i16(*{expr});").unwrap(),
        "uint16" => writeln!(out, "{indent}buf.put_u16(*{expr});").unwrap(),
        "int32" => writeln!(out, "{indent}buf.put_i32(*{expr});").unwrap(),
        "uint32" => writeln!(out, "{indent}buf.put_u32(*{expr});").unwrap(),
        "int64" => writeln!(out, "{indent}buf.put_i64(*{expr});").unwrap(),
        "float64" => writeln!(out, "{indent}buf.put_f64(*{expr});").unwrap(),
        "uuid" => writeln!(out, "{indent}buf.put_slice({expr}.as_bytes());").unwrap(),
        "string" => writeln!(out, "{indent}crate::wire::write_string(buf, {expr}, {compact_expr})?;").unwrap(),
        "bytes" | "records" => writeln!(out, "{indent}crate::wire::write_bytes(buf, {expr}, {compact_expr})?;").unwrap(),
        _ => writeln!(out, "{indent}{expr}.encode(buf, version)?;").unwrap(),
    }
}

fn gen_encode_method(out: &mut String, fields: &[FieldSpec], msg_flex: VersionRange) -> Result<(), String> {
    writeln!(
        out,
        "    fn encode(&self, buf: &mut crate::wire::EncodeBuf, version: i16) -> rk_common::RkResult<()> {{"
    )
    .unwrap();
    writeln!(out, "        use bytes::BufMut;").unwrap();
    let msg_flex_cond = version_cond(msg_flex);
    writeln!(out, "        let _flexible = {msg_flex_cond};").unwrap();

    // Non-tagged fields in declared order
    for f in fields {
        let fname = to_snake_case(&f.name);
        let vers = VersionRange::parse(&f.versions)?;
        let tagged = f
            .tagged_versions
            .as_deref()
            .map(VersionRange::parse)
            .transpose()?
            .unwrap_or(VersionRange::NONE);
        let nullable = f
            .nullable_versions
            .as_deref()
            .map(VersionRange::parse)
            .transpose()?
            .unwrap_or(VersionRange::NONE);
        let field_flex = match &f.flexible_versions {
            Some(s) => version_cond(VersionRange::parse(s)?),
            None => "_flexible".to_string(),
        };

        let in_ver = version_cond(vers);
        let in_tag = version_cond(tagged);
        let non_tag_cond = if tagged.is_empty() {
            in_ver
        } else {
            format!("({in_ver}) && !({in_tag})")
        };
        let null_cond = version_cond(nullable);

        if non_tag_cond != "false" {
            writeln!(out, "        if {non_tag_cond} {{").unwrap();
            gen_encode_field_value(
                out,
                "            ",
                &format!("self.{fname}"),
                f,
                &field_flex,
                &null_cond,
            );
            writeln!(out, "        }}").unwrap();
        }
    }

    // Tagged fields section for flexible versions
    if !msg_flex.is_empty() {
        writeln!(out, "        if _flexible {{").unwrap();
        writeln!(out, "            let mut tags: Vec<(u32, bytes::Bytes)> = Vec::new();").unwrap();
        let mut tagged_fields: Vec<&FieldSpec> = fields.iter().filter(|f| f.tag.is_some()).collect();
        tagged_fields.sort_by_key(|f| f.tag.unwrap_or(u32::MAX));
        for f in tagged_fields {
            let tag_id = f.tag.unwrap();
            let fname = to_snake_case(&f.name);
            let vers = VersionRange::parse(&f.versions)?;
            let tagged = f
                .tagged_versions
                .as_deref()
                .map(VersionRange::parse)
                .transpose()?
                .unwrap_or(VersionRange::NONE);
            let eff = vers.intersect(tagged);
            if eff.is_empty() {
                continue;
            }
            let nullable = f
                .nullable_versions
                .as_deref()
                .map(VersionRange::parse)
                .transpose()?
                .unwrap_or(VersionRange::NONE);
            let null_cond = version_cond(nullable);
            let eff_cond = version_cond(eff);
            let fty = field_rust_type(f);
            let def_expr = field_default_expr(f);
            writeln!(out, "            if {eff_cond} {{").unwrap();
            writeln!(out, "                let _def: {fty} = {def_expr};").unwrap();
            writeln!(out, "                if self.{fname} != _def {{").unwrap();
            writeln!(out, "                let mut tbuf = crate::wire::EncodeBuf::new();").unwrap();
            writeln!(out, "                {{ let buf = &mut tbuf;").unwrap();
            if !field_is_nullable(f) || field_is_array(f).is_some() || is_primitive_type(&f.field_type) {
                gen_encode_field_value(out, "                    ", &format!("self.{fname}"), f, "true", &null_cond);
            } else {
                // Nullable struct inside a tag: only written when Some, prefixed with uvarint(1) per Kafka spec
                writeln!(out, "                    if let Some(inner) = &self.{fname} {{").unwrap();
                writeln!(out, "                        crate::wire::write_uvarint(buf, 1);").unwrap();
                writeln!(out, "                        inner.encode(buf, version)?;").unwrap();
                writeln!(out, "                    }}").unwrap();
            }
            writeln!(out, "                }}").unwrap();
            writeln!(out, "                tags.push(({tag_id}_u32, tbuf.freeze()));").unwrap();
            writeln!(out, "                }}").unwrap();
            writeln!(out, "            }}").unwrap();
        }
        writeln!(out, "            for (tid, data) in &self.unknown_tagged_fields {{").unwrap();
        writeln!(out, "                tags.push((*tid, data.clone()));").unwrap();
        writeln!(out, "            }}").unwrap();
        writeln!(out, "            tags.sort_by_key(|(tid, _)| *tid);").unwrap();
        writeln!(out, "            crate::wire::write_uvarint(buf, tags.len() as u32);").unwrap();
        writeln!(out, "            for (tid, data) in tags {{").unwrap();
        writeln!(out, "                crate::wire::write_uvarint(buf, tid);").unwrap();
        writeln!(out, "                crate::wire::write_uvarint(buf, data.len() as u32);").unwrap();
        writeln!(out, "                buf.put_slice(&data);").unwrap();
        writeln!(out, "            }}").unwrap();
        writeln!(out, "        }}").unwrap();
    }

    writeln!(out, "        Ok(())").unwrap();
    writeln!(out, "    }}").unwrap();
    Ok(())
}

fn gen_decode_scalar(ty: &str, compact_expr: &str) -> String {
    match ty {
        "bool" => "crate::wire::read_bool(buf)?".to_string(),
        "int8" => "crate::wire::read_i8(buf)?".to_string(),
        "int16" => "crate::wire::read_i16(buf)?".to_string(),
        "uint16" => "crate::wire::read_u16(buf)?".to_string(),
        "int32" => "crate::wire::read_i32(buf)?".to_string(),
        "uint32" => "crate::wire::read_u32(buf)?".to_string(),
        "int64" => "crate::wire::read_i64(buf)?".to_string(),
        "float64" => "crate::wire::read_f64(buf)?".to_string(),
        "uuid" => "crate::wire::read_uuid(buf)?".to_string(),
        "string" => format!("crate::wire::read_string(buf, {compact_expr})?"),
        "bytes" | "records" => format!("crate::wire::read_bytes(buf, {compact_expr})?"),
        st => format!("{st}::decode(buf, version)?"),
    }
}

fn gen_decode_field_stmt(
    out: &mut String,
    indent: &str,
    target: &str,
    field: &FieldSpec,
    compact_expr: &str,
    nullable_cond: &str,
    is_tagged_struct: bool,
) {
    let field_is_opt = field_is_nullable(field);
    if let Some(elem) = field_is_array(field) {
        let elem_read = gen_decode_scalar(elem, compact_expr);
        if field_is_opt {
            writeln!(out, "{indent}{target} = match crate::wire::read_opt_array_len(buf, {compact_expr}, {nullable_cond})? {{").unwrap();
            writeln!(out, "{indent}    None => None,").unwrap();
            writeln!(out, "{indent}    Some(len) => {{").unwrap();
            writeln!(out, "{indent}        let mut items = Vec::with_capacity(len.min(1024));").unwrap();
            writeln!(out, "{indent}        for _ in 0..len {{ items.push({elem_read}); }}").unwrap();
            writeln!(out, "{indent}        Some(items)").unwrap();
            writeln!(out, "{indent}    }}").unwrap();
            writeln!(out, "{indent}}};").unwrap();
        } else {
            writeln!(out, "{indent}{{").unwrap();
            writeln!(out, "{indent}    let len = crate::wire::read_array_len(buf, {compact_expr})?;").unwrap();
            writeln!(out, "{indent}    let mut items = Vec::with_capacity(len.min(1024));").unwrap();
            writeln!(out, "{indent}    for _ in 0..len {{ items.push({elem_read}); }}").unwrap();
            writeln!(out, "{indent}    {target} = items;").unwrap();
            writeln!(out, "{indent}}}").unwrap();
        }
    } else if is_primitive_type(&field.field_type) {
        if field_is_opt {
            match field.field_type.as_str() {
                "string" => {
                    writeln!(out, "{indent}{target} = crate::wire::read_opt_string(buf, {compact_expr}, {nullable_cond})?;").unwrap();
                }
                "bytes" | "records" => {
                    writeln!(out, "{indent}{target} = crate::wire::read_opt_bytes(buf, {compact_expr}, {nullable_cond})?;").unwrap();
                }
                other => {
                    let rd = gen_decode_scalar(other, compact_expr);
                    writeln!(out, "{indent}{target} = Some({rd});").unwrap();
                }
            }
        } else {
            let rd = gen_decode_scalar(&field.field_type, compact_expr);
            writeln!(out, "{indent}{target} = {rd};").unwrap();
        }
    } else if field_is_opt {
        let st = &field.field_type;
        if is_tagged_struct {
            writeln!(out, "{indent}{target} = if crate::wire::read_uvarint(buf)? == 0 {{ None }} else {{ Some({st}::decode(buf, version)?) }};").unwrap();
        } else {
            writeln!(out, "{indent}{target} = if crate::wire::read_i8(buf)? < 0 {{ None }} else {{ Some({st}::decode(buf, version)?) }};").unwrap();
        }
    } else {
        let st = &field.field_type;
        writeln!(out, "{indent}{target} = {st}::decode(buf, version)?;").unwrap();
    }
}

fn gen_decode_method(out: &mut String, fields: &[FieldSpec], msg_flex: VersionRange) -> Result<(), String> {
    writeln!(
        out,
        "    fn decode(buf: &mut bytes::Bytes, version: i16) -> rk_common::RkResult<Self> {{"
    )
    .unwrap();
    let msg_flex_cond = version_cond(msg_flex);
    writeln!(out, "        let _flexible = {msg_flex_cond};").unwrap();
    writeln!(out, "        let mut msg = Self::default();").unwrap();

    for f in fields {
        let fname = to_snake_case(&f.name);
        let vers = VersionRange::parse(&f.versions)?;
        let tagged = f
            .tagged_versions
            .as_deref()
            .map(VersionRange::parse)
            .transpose()?
            .unwrap_or(VersionRange::NONE);
        let nullable = f
            .nullable_versions
            .as_deref()
            .map(VersionRange::parse)
            .transpose()?
            .unwrap_or(VersionRange::NONE);
        let field_flex = match &f.flexible_versions {
            Some(s) => version_cond(VersionRange::parse(s)?),
            None => "_flexible".to_string(),
        };

        let in_ver = version_cond(vers);
        let in_tag = version_cond(tagged);
        let non_tag_cond = if tagged.is_empty() {
            in_ver
        } else {
            format!("({in_ver}) && !({in_tag})")
        };
        let null_cond = version_cond(nullable);

        if non_tag_cond != "false" {
            writeln!(out, "        if {non_tag_cond} {{").unwrap();
            gen_decode_field_stmt(
                out,
                "            ",
                &format!("msg.{fname}"),
                f,
                &field_flex,
                &null_cond,
                false,
            );
            writeln!(out, "        }}").unwrap();
        }
    }

    if !msg_flex.is_empty() {
        writeln!(out, "        if _flexible {{").unwrap();
        writeln!(out, "            let num_tags = crate::wire::read_uvarint(buf)?;").unwrap();
        writeln!(out, "            if (num_tags as usize) > buf.len() {{").unwrap();
        writeln!(out, "                return Err(rk_common::RkError::Protocol(format!(\"tagged field count {{num_tags}} exceeds remaining bytes {{}}\", buf.len())));").unwrap();
        writeln!(out, "            }}").unwrap();
        writeln!(out, "            let mut prev_tag_id: Option<u32> = None;").unwrap();
        writeln!(out, "            for _ in 0..num_tags {{").unwrap();
        writeln!(out, "                let tag_id = crate::wire::read_uvarint(buf)?;").unwrap();
        writeln!(out, "                if let Some(prev) = prev_tag_id && tag_id <= prev {{").unwrap();
        writeln!(out, "                    return Err(rk_common::RkError::Protocol(format!(\"tagged fields out of order or duplicate: {{tag_id}} <= {{prev}}\")));").unwrap();
        writeln!(out, "                }}").unwrap();
        writeln!(out, "                prev_tag_id = Some(tag_id);").unwrap();
        writeln!(out, "                let size = crate::wire::read_uvarint(buf)? as usize;").unwrap();
        writeln!(out, "                let mut tbuf = crate::wire::read_exact_bytes(buf, size)?;").unwrap();
        let mut tagged_fields: Vec<&FieldSpec> = fields.iter().filter(|f| f.tag.is_some()).collect();
        tagged_fields.sort_by_key(|f| f.tag.unwrap_or(u32::MAX));
        writeln!(out, "                match tag_id {{").unwrap();
        for f in tagged_fields {
            let tag_id = f.tag.unwrap();
            let fname = to_snake_case(&f.name);
            let vers = VersionRange::parse(&f.versions)?;
            let tagged = f
                .tagged_versions
                .as_deref()
                .map(VersionRange::parse)
                .transpose()?
                .unwrap_or(VersionRange::NONE);
            let eff = vers.intersect(tagged);
            if eff.is_empty() {
                continue;
            }
            let nullable = f
                .nullable_versions
                .as_deref()
                .map(VersionRange::parse)
                .transpose()?
                .unwrap_or(VersionRange::NONE);
            let null_cond = version_cond(nullable);
            let eff_cond = version_cond(eff);
            writeln!(out, "                    {tag_id} if {eff_cond} => {{").unwrap();
            writeln!(out, "                        let buf = &mut tbuf;").unwrap();
            gen_decode_field_stmt(
                out,
                "                        ",
                &format!("msg.{fname}"),
                f,
                "true",
                &null_cond,
                true,
            );
            writeln!(out, "                        if !buf.is_empty() {{").unwrap();
            writeln!(out, "                            return Err(rk_common::RkError::Protocol(format!(\"trailing {{}} bytes in tagged field {tag_id}\", buf.len())));").unwrap();
            writeln!(out, "                        }}").unwrap();
            writeln!(out, "                    }}").unwrap();
        }
        writeln!(out, "                    _ => msg.unknown_tagged_fields.push((tag_id, tbuf)),").unwrap();
        writeln!(out, "                }}").unwrap();
        writeln!(out, "            }}").unwrap();
        writeln!(out, "        }}").unwrap();
    }

    writeln!(out, "        Ok(msg)").unwrap();
    writeln!(out, "    }}").unwrap();
    Ok(())
}

/// Generates complete Rust Kafka protocol source code from Apache Kafka JSON specs directory.
pub fn generate_from_specs_dir(specs_dir: &Path, out_file: &Path) -> Result<usize, String> {
    let mut entries: Vec<_> = fs::read_dir(specs_dir)
        .map_err(|e| format!("failed to read specs dir {}: {e}", specs_dir.display()))?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("json"))
        .collect();
    entries.sort();

    let mut specs = Vec::with_capacity(entries.len());
    for path in &entries {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
        let cleaned = strip_json_comments(&raw);
        let value: serde_json::Value = serde_json::from_str(&cleaned)
            .map_err(|e| format!("failed to parse JSON {}: {e}", path.display()))?;
        let spec: MessageSpec = serde_json::from_value(value)
            .map_err(|e| format!("failed to parse spec {}: {e}", path.display()))?;
        specs.push(spec);
    }

    let mut out = String::with_capacity(2 * 1024 * 1024);
    writeln!(out, "// @generated by rk-protocol-gen from Apache Kafka 3.9.0 specs. DO NOT EDIT.").unwrap();
    writeln!(out, "pub mod messages {{").unwrap();

    let mut requests: BTreeMap<i16, (String, String, VersionRange, VersionRange)> = BTreeMap::new();
    let mut responses: BTreeMap<i16, (String, String, VersionRange, VersionRange)> = BTreeMap::new();
    let mut all_msgs: Vec<(String, String, VersionRange)> = Vec::new();

    for spec in &specs {
        let mod_name = to_snake_case(&spec.name);
        let valid = VersionRange::parse(&spec.valid_versions)?;
        let flex = spec
            .flexible_versions
            .as_deref()
            .map(VersionRange::parse)
            .transpose()?
            .unwrap_or(VersionRange::NONE);

        if spec.msg_type == "request"
            && let Some(key) = spec.api_key
        {
            requests.insert(key, (spec.name.clone(), mod_name.clone(), valid, flex));
        } else if spec.msg_type == "response"
            && let Some(key) = spec.api_key
        {
            responses.insert(key, (spec.name.clone(), mod_name.clone(), valid, flex));
        }
        all_msgs.push((mod_name.clone(), spec.name.clone(), valid));

        writeln!(out, "pub mod {mod_name} {{").unwrap();
        writeln!(out, "    pub const MIN_VERSION: i16 = {};", valid.min).unwrap();
        writeln!(out, "    pub const MAX_VERSION: i16 = {};", valid.max).unwrap();
        if let Some(key) = spec.api_key {
            writeln!(out, "    pub const API_KEY: i16 = {key};").unwrap();
        }

        let mut seen = BTreeSet::new();
        let mut sub_structs = Vec::new();
        for cs in &spec.common_structs {
            if seen.insert(cs.name.clone()) {
                sub_structs.push((cs.name.clone(), cs.fields.clone()));
            }
            collect_inline_structs(&cs.fields, &mut seen, &mut sub_structs);
        }
        collect_inline_structs(&spec.fields, &mut seen, &mut sub_structs);

        gen_struct_def(&mut out, &spec.name, &spec.fields, flex)?;
        for (sname, sfields) in sub_structs {
            gen_struct_def(&mut out, &sname, &sfields, flex)?;
        }
        writeln!(out, "}}").unwrap();
    }
    writeln!(out, "}}").unwrap();

    // Generate ApiKey enum + metadata methods
    writeln!(out, "#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]").unwrap();
    writeln!(out, "#[repr(i16)]").unwrap();
    writeln!(out, "pub enum ApiKey {{").unwrap();
    for (&key, (req_name, _, _, _)) in &requests {
        let variant = req_name.strip_suffix("Request").unwrap_or(req_name);
        writeln!(out, "    {variant} = {key},").unwrap();
    }
    writeln!(out, "}}").unwrap();

    writeln!(out, "impl ApiKey {{").unwrap();
    writeln!(out, "    pub const fn code(self) -> i16 {{ self as i16 }}").unwrap();
    writeln!(out, "    pub const fn from_code(code: i16) -> Option<Self> {{").unwrap();
    writeln!(out, "        match code {{").unwrap();
    for (&key, (req_name, _, _, _)) in &requests {
        let variant = req_name.strip_suffix("Request").unwrap_or(req_name);
        writeln!(out, "            {key} => Some(Self::{variant}),").unwrap();
    }
    writeln!(out, "            _ => None,").unwrap();
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}").unwrap();

    writeln!(out, "    pub const fn all() -> &'static [ApiKey] {{").unwrap();
    writeln!(out, "        &[").unwrap();
    for (req_name, _, _, _) in requests.values() {
        let variant = req_name.strip_suffix("Request").unwrap_or(req_name);
        writeln!(out, "            Self::{variant},").unwrap();
    }
    writeln!(out, "        ]").unwrap();
    writeln!(out, "    }}").unwrap();

    writeln!(out, "    pub const fn valid_versions(self) -> (i16, i16) {{").unwrap();
    writeln!(out, "        match self {{").unwrap();
    for (req_name, _, valid, _) in requests.values() {
        let variant = req_name.strip_suffix("Request").unwrap_or(req_name);
        writeln!(out, "            Self::{variant} => ({}, {}),", valid.min, valid.max).unwrap();
    }
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}").unwrap();

    // Per Kafka KIP-482: RequestHeader v2 for flexible request versions, v0 for ControlledShutdown v0, v1 otherwise
    writeln!(out, "    pub const fn request_header_version(self, api_version: i16) -> i16 {{").unwrap();
    writeln!(out, "        match self {{").unwrap();
    for (&key, (req_name, _, _, flex)) in &requests {
        let variant = req_name.strip_suffix("Request").unwrap_or(req_name);
        if key == 7 {
            // ControlledShutdown v0 uses RequestHeader v0 (no client_id)
            writeln!(out, "            Self::{variant} if api_version == 0 => 0,").unwrap();
        }
        if !flex.is_empty() {
            writeln!(
                out,
                "            Self::{variant} if api_version >= {} && api_version <= {} => 2,",
                flex.min, flex.max
            )
            .unwrap();
        }
    }
    writeln!(out, "            _ => 1,").unwrap();
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}").unwrap();

    // Per Kafka KIP-482: ApiVersionsResponse ALWAYS uses ResponseHeader v0! Others use v1 when flexible.
    writeln!(out, "    pub const fn response_header_version(self, api_version: i16) -> i16 {{").unwrap();
    writeln!(out, "        match self {{").unwrap();
    for (&key, (resp_name, _, _, flex)) in &responses {
        let variant = resp_name.strip_suffix("Response").unwrap_or(resp_name);
        if key == 18 {
            writeln!(out, "            Self::{variant} => 0,").unwrap();
        } else if !flex.is_empty() {
            writeln!(
                out,
                "            Self::{variant} if api_version >= {} && api_version <= {} => 1,",
                flex.min, flex.max
            )
            .unwrap();
        }
    }
    writeln!(out, "            _ => 0,").unwrap();
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}").unwrap();
    writeln!(out, "}}").unwrap();

    // Generate RequestBody and ResponseBody enums
    writeln!(out, "#[derive(Debug, Clone, PartialEq)]").unwrap();
    writeln!(out, "pub enum RequestBody {{").unwrap();
    for (req_name, mod_name, _, _) in requests.values() {
        let variant = req_name.strip_suffix("Request").unwrap_or(req_name);
        writeln!(out, "    {variant}(messages::{mod_name}::{req_name}),").unwrap();
    }
    writeln!(out, "}}").unwrap();

    writeln!(out, "impl RequestBody {{").unwrap();
    writeln!(out, "    pub fn api_key(&self) -> ApiKey {{").unwrap();
    writeln!(out, "        match self {{").unwrap();
    for (req_name, _, _, _) in requests.values() {
        let variant = req_name.strip_suffix("Request").unwrap_or(req_name);
        writeln!(out, "            Self::{variant}(_) => ApiKey::{variant},").unwrap();
    }
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}").unwrap();

    writeln!(out, "    pub fn decode(api_key: ApiKey, version: i16, buf: &mut bytes::Bytes) -> rk_common::RkResult<Self> {{").unwrap();
    writeln!(out, "        use crate::wire::VersionedCodec;").unwrap();
    writeln!(out, "        match api_key {{").unwrap();
    for (req_name, mod_name, _, _) in requests.values() {
        let variant = req_name.strip_suffix("Request").unwrap_or(req_name);
        writeln!(out, "            ApiKey::{variant} => Ok(Self::{variant}(messages::{mod_name}::{req_name}::decode(buf, version)?)),").unwrap();
    }
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}").unwrap();

    writeln!(out, "    pub fn encode(&self, version: i16, buf: &mut crate::wire::EncodeBuf) -> rk_common::RkResult<()> {{").unwrap();
    writeln!(out, "        use crate::wire::VersionedCodec;").unwrap();
    writeln!(out, "        match self {{").unwrap();
    for (req_name, _, _, _) in requests.values() {
        let variant = req_name.strip_suffix("Request").unwrap_or(req_name);
        writeln!(out, "            Self::{variant}(m) => m.encode(buf, version),").unwrap();
    }
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}").unwrap();
    writeln!(out, "}}").unwrap();

    writeln!(out, "#[derive(Debug, Clone, PartialEq)]").unwrap();
    writeln!(out, "pub enum ResponseBody {{").unwrap();
    for (resp_name, mod_name, _, _) in responses.values() {
        let variant = resp_name.strip_suffix("Response").unwrap_or(resp_name);
        writeln!(out, "    {variant}(messages::{mod_name}::{resp_name}),").unwrap();
    }
    writeln!(out, "}}").unwrap();

    writeln!(out, "impl ResponseBody {{").unwrap();
    writeln!(out, "    pub fn decode(api_key: ApiKey, version: i16, buf: &mut bytes::Bytes) -> rk_common::RkResult<Self> {{").unwrap();
    writeln!(out, "        use crate::wire::VersionedCodec;").unwrap();
    writeln!(out, "        match api_key {{").unwrap();
    for (resp_name, mod_name, _, _) in responses.values() {
        let variant = resp_name.strip_suffix("Response").unwrap_or(resp_name);
        writeln!(out, "            ApiKey::{variant} => Ok(Self::{variant}(messages::{mod_name}::{resp_name}::decode(buf, version)?)),").unwrap();
    }
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}").unwrap();

    writeln!(out, "    pub fn encode(&self, version: i16, buf: &mut crate::wire::EncodeBuf) -> rk_common::RkResult<()> {{").unwrap();
    writeln!(out, "        use crate::wire::VersionedCodec;").unwrap();
    writeln!(out, "        match self {{").unwrap();
    for (resp_name, _, _, _) in responses.values() {
        let variant = resp_name.strip_suffix("Response").unwrap_or(resp_name);
        writeln!(out, "            Self::{variant}(m) => m.encode(buf, version),").unwrap();
    }
    writeln!(out, "        }}").unwrap();
    writeln!(out, "    }}").unwrap();
    writeln!(out, "}}").unwrap();

    // Exhaustive round-trip verification helper covering ALL 186 schemas x ALL valid versions
    writeln!(out, "#[cfg(test)]").unwrap();
    writeln!(out, "pub fn verify_all_generated_schemas_roundtrip() -> usize {{").unwrap();
    writeln!(out, "    use crate::wire::VersionedCodec;").unwrap();
    writeln!(out, "    let mut tested = 0usize;").unwrap();
    for (mod_name, struct_name, valid) in &all_msgs {
        writeln!(out, "    for v in {}..={} {{", valid.min, valid.max).unwrap();
        writeln!(out, "        let orig = messages::{mod_name}::{struct_name}::default();").unwrap();
        writeln!(out, "        let mut buf = crate::wire::EncodeBuf::new();").unwrap();
        writeln!(out, "        orig.encode(&mut buf, v).expect(\"encode {struct_name} v{{v}}\");").unwrap();
        writeln!(out, "        let mut frozen = buf.freeze();").unwrap();
        writeln!(out, "        let decoded = messages::{mod_name}::{struct_name}::decode(&mut frozen, v).expect(\"decode {struct_name} v{{v}}\");").unwrap();
        writeln!(out, "        assert_eq!(frozen.len(), 0, \"trailing bytes for {struct_name} v{{v}}\");").unwrap();
        writeln!(out, "        assert_eq!(orig, decoded, \"roundtrip mismatch for {struct_name} v{{v}}\");").unwrap();
        writeln!(out, "        tested += 1;").unwrap();
        writeln!(out, "    }}").unwrap();
    }
    writeln!(out, "    tested").unwrap();
    writeln!(out, "}}").unwrap();

    if let Some(parent) = out_file.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("failed to create dir: {e}"))?;
    }
    fs::write(out_file, out).map_err(|e| format!("failed to write {}: {e}", out_file.display()))?;
    Ok(specs.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_version_ranges() {
        let r = VersionRange::parse("0+").unwrap();
        assert!(r.contains(0));
        assert!(r.contains(15));

        let r2 = VersionRange::parse("2-5").unwrap();
        assert!(!r2.contains(1));
        assert!(r2.contains(2));
        assert!(r2.contains(5));
        assert!(!r2.contains(6));

        let r3 = VersionRange::parse("3").unwrap();
        assert!(r3.contains(3));
        assert!(!r3.contains(4));

        assert!(VersionRange::parse("none").unwrap().is_empty());
        assert!(VersionRange::parse("bad").is_err());
    }

    #[test]
    fn strips_comments_preserving_strings() {
        let raw = r#"
        // header comment
        { "url": "http://example.com", /* block */ "a": 1 }
        "#;
        let cleaned = strip_json_comments(raw);
        let parsed: serde_json::Value = serde_json::from_str(&cleaned).unwrap();
        assert_eq!(parsed["url"], "http://example.com");
        assert_eq!(parsed["a"], 1);
    }

    #[test]
    fn snake_case_and_keywords() {
        assert_eq!(to_snake_case("ApiVersionsRequest"), "api_versions_request");
        assert_eq!(to_snake_case("ClientId"), "client_id");
        assert_eq!(to_snake_case("Type"), "r#type");
        assert_eq!(to_snake_case("ISR"), "isr");
    }

    #[test]
    fn generates_from_real_specs_dir() {
        let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let specs = manifest.join("../../specs/kafka-3.9");
        let tmp = std::env::temp_dir().join("rk_pgen_test_out.rs");
        let count = generate_from_specs_dir(&specs, &tmp).unwrap();
        assert_eq!(count, 200);
        let generated = std::fs::read_to_string(&tmp).unwrap();
        assert!(generated.contains("pub enum ApiKey"));
        assert!(generated.contains("ApiVersionsRequest"));
        let _ = std::fs::remove_file(&tmp);
    }
}
