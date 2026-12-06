//! Kafka JSON protocol schema AST, version-range parsing, and JSONC comment stripping.

use std::fmt::Display;
use std::str::FromStr;

use serde::Deserialize;

/// Inclusive protocol version range (e.g. `"0+"`, `"2-5"`, `"3"`, or `"none"`).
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
            if min < 0 {
                return Err(format!("negative version range bound: {spec}"));
            }
            return Ok(Self { min, max: i16::MAX });
        }
        if let Some((a, b)) = s.split_once('-') {
            if a.trim().is_empty() {
                return Err(format!("invalid version range: {spec}"));
            }
            let min: i16 = a
                .trim()
                .parse()
                .map_err(|_| format!("invalid version range: {spec}"))?;
            let max: i16 = b
                .trim()
                .parse()
                .map_err(|_| format!("invalid version range: {spec}"))?;
            if min < 0 || max < min {
                return Err(format!("invalid version range bounds: {spec}"));
            }
            return Ok(Self { min, max });
        }
        let exact: i16 = s
            .parse()
            .map_err(|_| format!("invalid version range: {spec}"))?;
        if exact < 0 {
            return Err(format!("negative version range: {spec}"));
        }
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
    #[serde(default, deserialize_with = "de_opt_int")]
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
    #[serde(default, deserialize_with = "de_opt_int")]
    pub tag: Option<u32>,
    #[serde(default)]
    pub flexible_versions: Option<String>,
    #[serde(default)]
    pub default: Option<serde_json::Value>,
    #[serde(default)]
    pub fields: Vec<FieldSpec>,
}

fn de_opt_int<'de, T, D>(d: D) -> Result<Option<T>, D::Error>
where
    T: FromStr + TryFrom<i64> + TryFrom<u64>,
    <T as FromStr>::Err: Display,
    D: serde::Deserializer<'de>,
{
    let val: Option<serde_json::Value> = Option::deserialize(d)?;
    match val {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(n)) => {
            if let Some(u) = n.as_u64()
                && let Ok(v) = T::try_from(u)
            {
                return Ok(Some(v));
            }
            if let Some(i) = n.as_i64()
                && let Ok(v) = T::try_from(i)
            {
                return Ok(Some(v));
            }
            Err(serde::de::Error::custom(format!(
                "integer out of range: {n}"
            )))
        }
        Some(serde_json::Value::String(s)) => s
            .trim()
            .parse::<T>()
            .map(Some)
            .map_err(|e| serde::de::Error::custom(format!("invalid integer string '{s}': {e}"))),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected integer, got {other}"
        ))),
    }
}

/// Strips `//` and `/* ... */` comments from Apache Kafka JSON protocol definitions
/// while preserving arbitrary UTF-8 content inside and outside string literals.
pub fn strip_json_comments(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    let mut in_str = false;
    let mut escaped = false;
    while i < bytes.len() {
        let b = bytes[i];
        if in_str {
            out.push(b);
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
            out.push(b'"');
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
            out.push(b);
            i += 1;
        }
    }
    // Input is valid UTF-8 and we only skip ASCII comment tokens outside UTF-8 multi-byte sequences.
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}
