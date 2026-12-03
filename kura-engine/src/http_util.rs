//! Pure parsers for untrusted HTTP header values (admin bearer token, `Range`), kept free of
//! axum types so they can be unit-tested and fuzzed directly.

/// Check an `Authorization` header value against the configured admin token.
/// Accepts exactly `Bearer <token>`; the token comparison is constant-time in the token bytes.
#[cfg(any(test, feature = "fuzzing"))]
pub fn check_admin_bearer(
    header_val: Option<&[u8]>,
    expected: &str,
) -> std::result::Result<(), &'static str> {
    // Same acceptance set as `HeaderValue::to_str`: visible ASCII (plus tab) only.
    let provided = header_val
        .filter(|v| v.iter().all(|&b| b == b'\t' || (32..127).contains(&b)))
        .and_then(|v| std::str::from_utf8(v).ok())
        .and_then(|s| s.strip_prefix("Bearer "));
    let Some(token) = provided else {
        return Err("missing admin bearer token");
    };
    let a = token.as_bytes();
    let b = expected.as_bytes();
    let mut diff = a.len() ^ b.len();
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= (x ^ y) as usize;
    }
    if diff != 0 {
        return Err("invalid admin bearer token");
    }
    Ok(())
}

/// Parse a single-range `Range: bytes=...` header into an inclusive `(start, end)` pair.
pub fn parse_byte_range(header_val: &str, total: u64) -> std::result::Result<(u64, u64), ()> {
    if total == 0 {
        return Err(());
    }
    let spec = header_val.trim().strip_prefix("bytes=").ok_or(())?;
    if spec.contains(',') {
        return Err(());
    }
    let (start_s, end_s) = spec.split_once('-').ok_or(())?;
    if start_s.is_empty() {
        let suffix: u64 = end_s.trim().parse().map_err(|_| ())?;
        if suffix == 0 {
            return Err(());
        }
        let start = total.saturating_sub(suffix);
        return Ok((start, total - 1));
    }
    let start: u64 = start_s.trim().parse().map_err(|_| ())?;
    if start >= total {
        return Err(());
    }
    let end = if end_s.trim().is_empty() {
        total - 1
    } else {
        let parsed: u64 = end_s.trim().parse().map_err(|_| ())?;
        if parsed < start {
            return Err(());
        }
        parsed.min(total - 1)
    };
    Ok((start, end))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_check_accepts_only_the_exact_token() {
        assert!(check_admin_bearer(Some(b"Bearer tok-1"), "tok-1").is_ok());
        assert_eq!(check_admin_bearer(None, "tok-1"), Err("missing admin bearer token"));
        for bad in ["bearer tok-1", "Bearer  tok-1", "Bearer tok-1 ", "Bearer tok-", "Bearer tok-12", "Basic tok-1", "Bearer"] {
            assert!(check_admin_bearer(Some(bad.as_bytes()), "tok-1").is_err(), "{bad:?}");
        }
        // Non-ASCII / control bytes are rejected like `HeaderValue::to_str` did.
        assert_eq!(check_admin_bearer(Some(b"Bearer tok-1\xff"), "tok-1"), Err("missing admin bearer token"));
        assert_eq!(check_admin_bearer(Some("Bearer é".as_bytes()), "é"), Err("missing admin bearer token"));
    }

    #[test]
    fn byte_ranges_stay_inside_the_object() {
        assert_eq!(parse_byte_range("bytes=0-99", 1_000), Ok((0, 99)));
        assert_eq!(parse_byte_range(" bytes=100- ", 1_000), Ok((100, 999)));
        assert_eq!(parse_byte_range("bytes=-500", 1_000), Ok((500, 999)));
        assert_eq!(parse_byte_range("bytes=-5000", 1_000), Ok((0, 999)));
        assert_eq!(parse_byte_range("bytes=990-5000", 1_000), Ok((990, 999)));
        for bad in ["bytes=1000-", "bytes=5-4", "bytes=-0", "bytes=0-1,5-6", "items=0-1", "bytes=a-b", "bytes=-", ""] {
            assert!(parse_byte_range(bad, 1_000).is_err(), "{bad:?}");
        }
        assert!(parse_byte_range("bytes=0-0", 0).is_err());
        assert!(parse_byte_range("bytes=18446744073709551616-", u64::MAX).is_err());
    }
}
