use rk_common::{RkError, RkResult};

/// Parses human-readable duration strings such as "7d", "12h", "30m", "10s", "500ms", or "-1"/"unlimited".
pub fn parse_duration_ms(input: &str) -> RkResult<i64> {
    let s = input.trim().to_ascii_lowercase();
    if s.is_empty() {
        return Err(RkError::Config("empty duration string".into()));
    }
    if s == "unlimited" || s == "-1" || s == "infinite" {
        return Ok(-1);
    }
    if let Some(v) = s.strip_suffix("ms") {
        let n: i64 = v
            .trim()
            .parse()
            .map_err(|_| RkError::Config(format!("invalid duration: {input}")))?;
        if n < 0 {
            return Err(RkError::Config(format!(
                "negative duration not allowed: {input}"
            )));
        }
        return Ok(n);
    }
    let (num_part, mult) = if let Some(v) = s.strip_suffix('d') {
        (v, 86_400_000_i64)
    } else if let Some(v) = s.strip_suffix('h') {
        (v, 3_600_000_i64)
    } else if let Some(v) = s.strip_suffix('m') {
        (v, 60_000_i64)
    } else if let Some(v) = s.strip_suffix('s') {
        (v, 1_000_i64)
    } else {
        (s.as_str(), 1_i64)
    };

    let n: i64 = num_part
        .trim()
        .parse()
        .map_err(|_| RkError::Config(format!("invalid duration: {input}")))?;
    if n < 0 {
        return Err(RkError::Config(format!(
            "negative duration not allowed: {input}"
        )));
    }
    n.checked_mul(mult)
        .ok_or_else(|| RkError::Config(format!("duration overflow: {input}")))
}

/// Parses human-readable byte sizes such as "512MB", "100GB", "64KiB", "4096", or "unlimited"/"-1".
pub fn parse_byte_size(input: &str) -> RkResult<i64> {
    let s = input.trim().to_ascii_uppercase();
    if s.is_empty() {
        return Err(RkError::Config("empty byte size string".into()));
    }
    if s == "UNLIMITED" || s == "-1" {
        return Ok(-1);
    }

    let suffixes: &[(&str, i64)] = &[
        ("TIB", 1024_i64.pow(4)),
        ("TB", 1024_i64.pow(4)),
        ("GIB", 1024_i64.pow(3)),
        ("GB", 1024_i64.pow(3)),
        ("MIB", 1024_i64.pow(2)),
        ("MB", 1024_i64.pow(2)),
        ("KIB", 1024),
        ("KB", 1024),
        ("B", 1),
    ];

    for (suffix, mult) in suffixes {
        if let Some(num_part) = s.strip_suffix(suffix) {
            let n: i64 = num_part
                .trim()
                .parse()
                .map_err(|_| RkError::Config(format!("invalid byte size: {input}")))?;
            if n < 0 {
                return Err(RkError::Config(format!(
                    "negative byte size not allowed: {input}"
                )));
            }
            return n
                .checked_mul(*mult)
                .ok_or_else(|| RkError::Config(format!("byte size overflow: {input}")));
        }
    }

    let n: i64 = s
        .parse()
        .map_err(|_| RkError::Config(format!("invalid byte size: {input}")))?;
    if n < 0 {
        return Err(RkError::Config(format!(
            "negative byte size not allowed: {input}"
        )));
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_durations() {
        assert_eq!(parse_duration_ms("500ms").unwrap(), 500);
        assert_eq!(parse_duration_ms("10s").unwrap(), 10_000);
        assert_eq!(parse_duration_ms("5m").unwrap(), 300_000);
        assert_eq!(parse_duration_ms("2h").unwrap(), 7_200_000);
        assert_eq!(parse_duration_ms("7d").unwrap(), 604_800_000);
        assert_eq!(parse_duration_ms("1234").unwrap(), 1234);
        assert_eq!(parse_duration_ms("unlimited").unwrap(), -1);
        assert_eq!(parse_duration_ms("-1").unwrap(), -1);
        assert!(parse_duration_ms("").is_err());
        assert!(parse_duration_ms("-5s").is_err());
        assert!(parse_duration_ms("-500ms").is_err());
        assert!(parse_duration_ms("abc").is_err());
    }

    #[test]
    fn parse_sizes() {
        assert_eq!(parse_byte_size("512B").unwrap(), 512);
        assert_eq!(parse_byte_size("64KB").unwrap(), 65_536);
        assert_eq!(parse_byte_size("64KiB").unwrap(), 65_536);
        assert_eq!(parse_byte_size("10MB").unwrap(), 10 * 1024 * 1024);
        assert_eq!(parse_byte_size("2GB").unwrap(), 2 * 1024 * 1024 * 1024);
        assert_eq!(parse_byte_size("1TB").unwrap(), 1024_i64.pow(4));
        assert_eq!(parse_byte_size("4096").unwrap(), 4096);
        assert_eq!(parse_byte_size("unlimited").unwrap(), -1);
        assert!(parse_byte_size("").is_err());
        assert!(parse_byte_size("-10MB").is_err());
        assert!(parse_byte_size("xyz").is_err());
    }
}
