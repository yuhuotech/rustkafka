//! Rust struct and `VersionedCodec` encode/decode source emission.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use crate::naming::{
    field_default_expr, field_is_array, field_is_nullable, field_rust_type, is_primitive_type,
    to_snake_case,
};
use crate::spec::{FieldSpec, VersionRange};

/// Pre-resolved version/nullability/flexibility predicates shared between encode and decode codegen.
struct ResolvedField<'a> {
    spec: &'a FieldSpec,
    rust_name: String,
    rust_type: String,
    default_expr: String,
    non_tag_cond: String,
    null_cond: String,
    field_flex: String,
    tagged_effective: Option<(u32, String)>,
}

fn parse_opt_range(spec: Option<&str>) -> Result<VersionRange, String> {
    Ok(spec
        .map(VersionRange::parse)
        .transpose()?
        .unwrap_or(VersionRange::NONE))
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

fn resolve_fields(fields: &[FieldSpec]) -> Result<Vec<ResolvedField<'_>>, String> {
    let mut resolved = Vec::with_capacity(fields.len());
    for f in fields {
        let vers = VersionRange::parse(&f.versions)?;
        let tagged = parse_opt_range(f.tagged_versions.as_deref())?;
        let nullable = parse_opt_range(f.nullable_versions.as_deref())?;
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
        let eff = vers.intersect(tagged);
        let tagged_effective = f.tag.and_then(|tag_id| {
            if eff.is_empty() {
                None
            } else {
                Some((tag_id, version_cond(eff)))
            }
        });
        resolved.push(ResolvedField {
            spec: f,
            rust_name: to_snake_case(&f.name),
            rust_type: field_rust_type(f),
            default_expr: field_default_expr(f),
            non_tag_cond,
            null_cond: version_cond(nullable),
            field_flex,
            tagged_effective,
        });
    }
    Ok(resolved)
}

pub(crate) fn collect_inline_structs(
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

pub(crate) fn gen_struct_def(
    out: &mut String,
    name: &str,
    fields: &[FieldSpec],
    msg_flex: VersionRange,
) -> Result<(), String> {
    let resolved = resolve_fields(fields)?;

    let _ = writeln!(out, "#[derive(Debug, Clone, PartialEq)]");
    let _ = writeln!(out, "pub struct {name} {{");
    for f in &resolved {
        let _ = writeln!(out, "    pub {}: {},", f.rust_name, f.rust_type);
    }
    if !msg_flex.is_empty() {
        let _ = writeln!(
            out,
            "    pub unknown_tagged_fields: Vec<(u32, bytes::Bytes)>,"
        );
    }
    let _ = writeln!(out, "}}");

    let _ = writeln!(out, "impl Default for {name} {{");
    let _ = writeln!(out, "    fn default() -> Self {{");
    let _ = writeln!(out, "        Self {{");
    for f in &resolved {
        let _ = writeln!(out, "            {}: {},", f.rust_name, f.default_expr);
    }
    if !msg_flex.is_empty() {
        let _ = writeln!(out, "            unknown_tagged_fields: Vec::new(),");
    }
    let _ = writeln!(out, "        }}");
    let _ = writeln!(out, "    }}");
    let _ = writeln!(out, "}}");

    let _ = writeln!(out, "impl crate::wire::VersionedCodec for {name} {{");
    gen_encode_method(out, &resolved, msg_flex);
    gen_decode_method(out, &resolved, msg_flex);
    let _ = writeln!(out, "}}");
    Ok(())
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
            let _ = writeln!(out, "{indent}match &{expr} {{");
            let _ = writeln!(out, "{indent}    None => {{");
            let _ = writeln!(
                out,
                "{indent}        if !({nullable_cond}) {{ return Err(rk_common::RkError::Protocol(format!(\"non-nullable array {} is None at v{{version}}\"))); }}",
                field.name
            );
            let _ = writeln!(
                out,
                "{indent}        crate::wire::write_array_null(buf, {compact_expr});"
            );
            let _ = writeln!(out, "{indent}    }}");
            let _ = writeln!(out, "{indent}    Some(items) => {{");
            let _ = writeln!(
                out,
                "{indent}        crate::wire::write_array_len(buf, items.len(), {compact_expr})?;"
            );
            let _ = writeln!(out, "{indent}        for item in items {{");
            gen_encode_scalar(
                out,
                &format!("{indent}            "),
                "item",
                elem,
                compact_expr,
            );
            let _ = writeln!(out, "{indent}        }}");
            let _ = writeln!(out, "{indent}    }}");
            let _ = writeln!(out, "{indent}}}");
        } else {
            let _ = writeln!(
                out,
                "{indent}crate::wire::write_array_len(buf, {expr}.len(), {compact_expr})?;"
            );
            let _ = writeln!(out, "{indent}for item in &{expr} {{");
            gen_encode_scalar(out, &format!("{indent}    "), "item", elem, compact_expr);
            let _ = writeln!(out, "{indent}}}");
        }
    } else if is_primitive_type(&field.field_type) {
        if field_is_opt {
            match field.field_type.as_str() {
                "string" => {
                    let _ = writeln!(
                        out,
                        "{indent}crate::wire::write_opt_string(buf, {expr}.as_deref(), {compact_expr}, {nullable_cond})?;"
                    );
                }
                "bytes" | "records" => {
                    let _ = writeln!(
                        out,
                        "{indent}crate::wire::write_opt_bytes(buf, {expr}.as_ref(), {compact_expr}, {nullable_cond})?;"
                    );
                }
                other => {
                    let _ = writeln!(out, "{indent}if let Some(v) = &{expr} {{");
                    gen_encode_scalar(out, &format!("{indent}    "), "v", other, compact_expr);
                    let _ = writeln!(
                        out,
                        "{indent}}} else {{ return Err(rk_common::RkError::Protocol(\"null primitive\".into())); }}"
                    );
                }
            }
        } else {
            gen_encode_scalar(
                out,
                indent,
                &format!("(&{expr})"),
                &field.field_type,
                compact_expr,
            );
        }
    } else if field_is_opt {
        let _ = writeln!(out, "{indent}match &{expr} {{");
        let _ = writeln!(out, "{indent}    None => buf.put_i8(-1),");
        let _ = writeln!(out, "{indent}    Some(inner) => {{");
        let _ = writeln!(out, "{indent}        buf.put_i8(1);");
        let _ = writeln!(out, "{indent}        inner.encode(buf, version)?;");
        let _ = writeln!(out, "{indent}    }}");
        let _ = writeln!(out, "{indent}}}");
    } else {
        let _ = writeln!(out, "{indent}{expr}.encode(buf, version)?;");
    }
}

fn gen_encode_scalar(out: &mut String, indent: &str, expr: &str, ty: &str, compact_expr: &str) {
    let _ = match ty {
        "bool" => writeln!(out, "{indent}buf.put_u8(u8::from(*{expr}));"),
        "int8" => writeln!(out, "{indent}buf.put_i8(*{expr});"),
        "int16" => writeln!(out, "{indent}buf.put_i16(*{expr});"),
        "uint16" => writeln!(out, "{indent}buf.put_u16(*{expr});"),
        "int32" => writeln!(out, "{indent}buf.put_i32(*{expr});"),
        "uint32" => writeln!(out, "{indent}buf.put_u32(*{expr});"),
        "int64" => writeln!(out, "{indent}buf.put_i64(*{expr});"),
        "float64" => writeln!(out, "{indent}buf.put_f64(*{expr});"),
        "uuid" => writeln!(out, "{indent}buf.put_slice({expr}.as_bytes());"),
        "string" => writeln!(
            out,
            "{indent}crate::wire::write_string(buf, {expr}, {compact_expr})?;"
        ),
        "bytes" | "records" => writeln!(
            out,
            "{indent}crate::wire::write_bytes(buf, {expr}, {compact_expr})?;"
        ),
        _ => writeln!(out, "{indent}{expr}.encode(buf, version)?;"),
    };
}

fn gen_encode_method(out: &mut String, fields: &[ResolvedField<'_>], msg_flex: VersionRange) {
    let _ = writeln!(
        out,
        "    fn encode(&self, buf: &mut crate::wire::EncodeBuf, version: i16) -> rk_common::RkResult<()> {{"
    );
    let _ = writeln!(out, "        use bytes::BufMut;");
    let _ = writeln!(out, "        let _flexible = {};", version_cond(msg_flex));

    for f in fields {
        if f.non_tag_cond != "false" {
            let _ = writeln!(out, "        if {} {{", f.non_tag_cond);
            gen_encode_field_value(
                out,
                "            ",
                &format!("self.{}", f.rust_name),
                f.spec,
                &f.field_flex,
                &f.null_cond,
            );
            let _ = writeln!(out, "        }}");
        }
    }

    if !msg_flex.is_empty() {
        let _ = writeln!(out, "        if _flexible {{");
        let _ = writeln!(
            out,
            "            let mut tags: Vec<(u32, bytes::Bytes)> = Vec::new();"
        );
        let mut tagged: Vec<(&ResolvedField<'_>, u32, &str)> = fields
            .iter()
            .filter_map(|f| {
                f.tagged_effective
                    .as_ref()
                    .map(|(id, cond)| (f, *id, cond.as_str()))
            })
            .collect();
        tagged.sort_by_key(|&(_, id, _)| id);

        for (f, tag_id, eff_cond) in tagged {
            let _ = writeln!(out, "            if {eff_cond} {{");
            let _ = writeln!(
                out,
                "                let _def: {} = {};",
                f.rust_type, f.default_expr
            );
            let _ = writeln!(out, "                if self.{} != _def {{", f.rust_name);
            let _ = writeln!(
                out,
                "                let mut tbuf = crate::wire::EncodeBuf::new();"
            );
            let _ = writeln!(out, "                {{ let buf = &mut tbuf;");
            if !field_is_nullable(f.spec)
                || field_is_array(f.spec).is_some()
                || is_primitive_type(&f.spec.field_type)
            {
                gen_encode_field_value(
                    out,
                    "                    ",
                    &format!("self.{}", f.rust_name),
                    f.spec,
                    "true",
                    &f.null_cond,
                );
            } else {
                // Nullable struct inside a tag: only written when Some, prefixed with uvarint(1) per Kafka spec
                let _ = writeln!(
                    out,
                    "                    if let Some(inner) = &self.{} {{",
                    f.rust_name
                );
                let _ = writeln!(
                    out,
                    "                        crate::wire::write_uvarint(buf, 1);"
                );
                let _ = writeln!(out, "                        inner.encode(buf, version)?;");
                let _ = writeln!(out, "                    }}");
            }
            let _ = writeln!(out, "                }}");
            let _ = writeln!(
                out,
                "                tags.push(({tag_id}_u32, tbuf.freeze()));"
            );
            let _ = writeln!(out, "                }}");
            let _ = writeln!(out, "            }}");
        }
        let _ = writeln!(
            out,
            "            for (tid, data) in &self.unknown_tagged_fields {{"
        );
        let _ = writeln!(out, "                tags.push((*tid, data.clone()));");
        let _ = writeln!(out, "            }}");
        let _ = writeln!(out, "            tags.sort_by_key(|(tid, _)| *tid);");
        let _ = writeln!(
            out,
            "            let tag_count = u32::try_from(tags.len()).map_err(|_| rk_common::RkError::Protocol(\"tagged field count overflow\".into()))?;"
        );
        let _ = writeln!(
            out,
            "            crate::wire::write_uvarint(buf, tag_count);"
        );
        let _ = writeln!(out, "            for (tid, data) in tags {{");
        let _ = writeln!(out, "                crate::wire::write_uvarint(buf, tid);");
        let _ = writeln!(
            out,
            "                let data_len = u32::try_from(data.len()).map_err(|_| rk_common::RkError::Protocol(\"tagged field length overflow\".into()))?;"
        );
        let _ = writeln!(
            out,
            "                crate::wire::write_uvarint(buf, data_len);"
        );
        let _ = writeln!(out, "                buf.put_slice(&data);");
        let _ = writeln!(out, "            }}");
        let _ = writeln!(out, "        }}");
    }

    let _ = writeln!(out, "        Ok(())");
    let _ = writeln!(out, "    }}");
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
            let _ = writeln!(
                out,
                "{indent}{target} = match crate::wire::read_opt_array_len(buf, {compact_expr}, {nullable_cond})? {{"
            );
            let _ = writeln!(out, "{indent}    None => None,");
            let _ = writeln!(out, "{indent}    Some(len) => {{");
            let _ = writeln!(
                out,
                "{indent}        let mut items = Vec::with_capacity(len.min(1024));"
            );
            let _ = writeln!(
                out,
                "{indent}        for _ in 0..len {{ items.push({elem_read}); }}"
            );
            let _ = writeln!(out, "{indent}        Some(items)");
            let _ = writeln!(out, "{indent}    }}");
            let _ = writeln!(out, "{indent}}};");
        } else {
            let _ = writeln!(out, "{indent}{{");
            let _ = writeln!(
                out,
                "{indent}    let len = crate::wire::read_array_len(buf, {compact_expr})?;"
            );
            let _ = writeln!(
                out,
                "{indent}    let mut items = Vec::with_capacity(len.min(1024));"
            );
            let _ = writeln!(
                out,
                "{indent}    for _ in 0..len {{ items.push({elem_read}); }}"
            );
            let _ = writeln!(out, "{indent}    {target} = items;");
            let _ = writeln!(out, "{indent}}}");
        }
    } else if is_primitive_type(&field.field_type) {
        if field_is_opt {
            match field.field_type.as_str() {
                "string" => {
                    let _ = writeln!(
                        out,
                        "{indent}{target} = crate::wire::read_opt_string(buf, {compact_expr}, {nullable_cond})?;"
                    );
                }
                "bytes" | "records" => {
                    let _ = writeln!(
                        out,
                        "{indent}{target} = crate::wire::read_opt_bytes(buf, {compact_expr}, {nullable_cond})?;"
                    );
                }
                other => {
                    let rd = gen_decode_scalar(other, compact_expr);
                    let _ = writeln!(out, "{indent}{target} = Some({rd});");
                }
            }
        } else {
            let rd = gen_decode_scalar(&field.field_type, compact_expr);
            let _ = writeln!(out, "{indent}{target} = {rd};");
        }
    } else if field_is_opt {
        let st = &field.field_type;
        if is_tagged_struct {
            let _ = writeln!(
                out,
                "{indent}{target} = if crate::wire::read_uvarint(buf)? == 0 {{ None }} else {{ Some({st}::decode(buf, version)?) }};"
            );
        } else {
            let _ = writeln!(
                out,
                "{indent}{target} = if crate::wire::read_i8(buf)? < 0 {{ None }} else {{ Some({st}::decode(buf, version)?) }};"
            );
        }
    } else {
        let st = &field.field_type;
        let _ = writeln!(out, "{indent}{target} = {st}::decode(buf, version)?;");
    }
}

fn gen_decode_method(out: &mut String, fields: &[ResolvedField<'_>], msg_flex: VersionRange) {
    let _ = writeln!(
        out,
        "    fn decode(buf: &mut bytes::Bytes, version: i16) -> rk_common::RkResult<Self> {{"
    );
    let _ = writeln!(out, "        let _flexible = {};", version_cond(msg_flex));
    let _ = writeln!(out, "        let mut msg = Self::default();");

    for f in fields {
        if f.non_tag_cond != "false" {
            let _ = writeln!(out, "        if {} {{", f.non_tag_cond);
            gen_decode_field_stmt(
                out,
                "            ",
                &format!("msg.{}", f.rust_name),
                f.spec,
                &f.field_flex,
                &f.null_cond,
                false,
            );
            let _ = writeln!(out, "        }}");
        }
    }

    if !msg_flex.is_empty() {
        let _ = writeln!(out, "        if _flexible {{");
        let _ = writeln!(
            out,
            "            let num_tags = crate::wire::read_uvarint(buf)?;"
        );
        let _ = writeln!(out, "            if (num_tags as usize) > buf.len() {{");
        let _ = writeln!(
            out,
            "                return Err(rk_common::RkError::Protocol(format!(\"tagged field count {{num_tags}} exceeds remaining bytes {{}}\", buf.len())));"
        );
        let _ = writeln!(out, "            }}");
        let _ = writeln!(out, "            let mut prev_tag_id: Option<u32> = None;");
        let _ = writeln!(out, "            for _ in 0..num_tags {{");
        let _ = writeln!(
            out,
            "                let tag_id = crate::wire::read_uvarint(buf)?;"
        );
        let _ = writeln!(
            out,
            "                if let Some(prev) = prev_tag_id && tag_id <= prev {{"
        );
        let _ = writeln!(
            out,
            "                    return Err(rk_common::RkError::Protocol(format!(\"tagged fields out of order or duplicate: {{tag_id}} <= {{prev}}\")));"
        );
        let _ = writeln!(out, "                }}");
        let _ = writeln!(out, "                prev_tag_id = Some(tag_id);");
        let _ = writeln!(
            out,
            "                let size = crate::wire::read_uvarint(buf)? as usize;"
        );
        let _ = writeln!(
            out,
            "                let mut tbuf = crate::wire::read_exact_bytes(buf, size)?;"
        );
        let mut tagged: Vec<(&ResolvedField<'_>, u32, &str)> = fields
            .iter()
            .filter_map(|f| {
                f.tagged_effective
                    .as_ref()
                    .map(|(id, cond)| (f, *id, cond.as_str()))
            })
            .collect();
        tagged.sort_by_key(|&(_, id, _)| id);

        let _ = writeln!(out, "                match tag_id {{");
        for (f, tag_id, eff_cond) in tagged {
            let _ = writeln!(out, "                    {tag_id} if {eff_cond} => {{");
            let _ = writeln!(out, "                        let buf = &mut tbuf;");
            gen_decode_field_stmt(
                out,
                "                        ",
                &format!("msg.{}", f.rust_name),
                f.spec,
                "true",
                &f.null_cond,
                true,
            );
            let _ = writeln!(out, "                        if !buf.is_empty() {{");
            let _ = writeln!(
                out,
                "                            return Err(rk_common::RkError::Protocol(format!(\"trailing {{}} bytes in tagged field {tag_id}\", buf.len())));"
            );
            let _ = writeln!(out, "                        }}");
            let _ = writeln!(out, "                    }}");
        }
        let _ = writeln!(
            out,
            "                    _ => msg.unknown_tagged_fields.push((tag_id, tbuf)),"
        );
        let _ = writeln!(out, "                }}");
        let _ = writeln!(out, "            }}");
        let _ = writeln!(out, "        }}");
    }

    let _ = writeln!(out, "        Ok(msg)");
    let _ = writeln!(out, "    }}");
}
