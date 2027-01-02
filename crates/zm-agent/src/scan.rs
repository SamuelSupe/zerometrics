//! Hot-path byte scanners shared by the ZeroAgent text ingest parsers (Prometheus Text /
//! OpenMetrics, Graphite, InfluxDB, OpenTSDB) and the Remote Write symbol validator.
//!
//! Every helper is a drop-in, semantics-exact replacement for the `std` routine it documents,
//! routed through the verified `zm-core` Zerolang leaves (`ascii`, `find_delim4`,
//! `parse_u64_digits`) when the `zerolang` feature is active and spans are long enough to pay
//! for the FFI hop. Short spans (`< 16` bytes) stay on lean scalar loops, and every input that
//! is not on the narrow fast path falls back to the exact `std` parser, so error behavior,
//! Unicode handling, and IEEE-754 bit patterns are unchanged.

use std::num::{ParseFloatError, ParseIntError};
use std::str::Utf8Error;
use zm_core::kernel::scan::{MAX_U64_DIGITS, find_delim4, parse_u64_digits};

/// Minimum span length at which SIMD scanning kernels are attempted.
pub(crate) const SIMD_MIN_BYTES: usize = 16;

/// Minimum byte length at which UTF-8 validation routes through the SIMD ASCII leaf.
/// Shorter strings (such as 4–32 byte Remote Write label names/values) stay on inline
/// `std::str::from_utf8` / `<[u8]>::is_ascii` to avoid per-string FFI overhead.
pub(crate) const UTF8_SIMD_MIN_BYTES: usize = 64;

/// Maximum decimal digit count for which every unsigned integer is exactly representable as
/// an IEEE-754 `f64` (`999_999_999_999_999 < 2^53`), making `u64 as f64` bit-identical to
/// `str::parse::<f64>()`.
pub(crate) const MAX_EXACT_F64_DIGITS: usize = 15;

/// ASCII-gated UTF-8 validation: bit-identical to [`std::str::from_utf8`].
///
/// Spans of at least [`UTF8_SIMD_MIN_BYTES`] bytes are first checked with the vectorized
/// [`zm_core::kernel::ascii`] leaf; pure ASCII is trivially valid UTF-8, so no per-codepoint
/// validation is needed. Anything else (short or non-ASCII) goes through `std`.
#[inline]
pub(crate) fn validate_utf8(bytes: &[u8]) -> Result<&str, Utf8Error> {
    if bytes.len() >= UTF8_SIMD_MIN_BYTES && zm_core::kernel::ascii(bytes) {
        debug_assert!(bytes.is_ascii());
        // SAFETY: `zm_core::kernel::ascii` returns `true` only when every byte of `bytes` is
        // `< 0x80` (scalar `<[u8]>::is_ascii` fallback, or verified leaves whose folded OR of
        // all bytes — including tails — is `< 0x80`; parity-tested against `is_ascii` in
        // `zm-core` and here). Every pure-ASCII byte sequence is valid UTF-8.
        return Ok(unsafe { std::str::from_utf8_unchecked(bytes) });
    }
    std::str::from_utf8(bytes)
}

/// Like [`validate_utf8`] but additionally reports whether the span was proven pure ASCII,
/// letting callers select ASCII-only tokenizers (see [`ws_tokens`]) without a second pass.
#[inline]
pub(crate) fn validate_utf8_ascii(bytes: &[u8]) -> Result<(&str, bool), Utf8Error> {
    let ascii = if bytes.len() >= UTF8_SIMD_MIN_BYTES {
        zm_core::kernel::ascii(bytes)
    } else {
        bytes.is_ascii()
    };
    if ascii {
        debug_assert!(bytes.is_ascii());
        // SAFETY: see `validate_utf8` — every byte was proven `< 0x80`, hence valid UTF-8.
        return Ok((unsafe { std::str::from_utf8_unchecked(bytes) }, true));
    }
    std::str::from_utf8(bytes).map(|s| (s, false))
}

/// Returns `true` if every byte of `s` is ASCII (vectorized for long spans).
#[inline]
pub(crate) fn is_ascii(s: &str) -> bool {
    zm_core::kernel::ascii(s.as_bytes())
}

/// Index of the first byte equal to any of `d0..=d3`, or `bytes.len()` when none matches.
#[inline]
pub(crate) fn find4(bytes: &[u8], d0: u8, d1: u8, d2: u8, d3: u8) -> usize {
    if bytes.len() < SIMD_MIN_BYTES {
        return bytes
            .iter()
            .position(|&b| b == d0 || b == d1 || b == d2 || b == d3)
            .unwrap_or(bytes.len());
    }
    find_delim4(bytes, d0, d1, d2, d3)
}

/// Index of the first byte equal to `d`, or `bytes.len()` when absent.
#[inline]
pub(crate) fn find_byte(bytes: &[u8], d: u8) -> usize {
    find4(bytes, d, d, d, d)
}

/// Position of the first `\n` in `bytes`, if any.
#[inline]
pub(crate) fn find_newline(bytes: &[u8]) -> Option<usize> {
    let i = find_byte(bytes, b'\n');
    (i < bytes.len()).then_some(i)
}

/// Index of the first byte that is `extra` or [`u8::is_ascii_whitespace`]
/// (`' '`, `\t`, `\n`, `\x0C`, `\r`), or `bytes.len()`.
#[cfg_attr(not(test), allow(dead_code))]
#[inline]
pub(crate) fn find_ascii_ws_or(bytes: &[u8], extra: u8) -> usize {
    if bytes.len() < SIMD_MIN_BYTES {
        return bytes
            .iter()
            .position(|&b| b == extra || b.is_ascii_whitespace())
            .unwrap_or(bytes.len());
    }
    let first = find_delim4(bytes, extra, b' ', b'\t', b'\r');
    find4(&bytes[..first], b'\n', 0x0C, b'\n', 0x0C)
}

/// Exact replacement for `str::split(delim)` with an ASCII `delim`, using [`find4`].
#[derive(Clone, Debug)]
pub(crate) struct SplitByte<'a> {
    rest: Option<&'a str>,
    delim: u8,
}

impl<'a> Iterator for SplitByte<'a> {
    type Item = &'a str;

    #[inline]
    fn next(&mut self) -> Option<&'a str> {
        let s = self.rest?;
        let i = find_byte(s.as_bytes(), self.delim);
        if i < s.len() {
            // `delim` is ASCII, so `i` and `i + 1` are always char boundaries.
            self.rest = Some(&s[i + 1..]);
            Some(&s[..i])
        } else {
            self.rest = None;
            Some(s)
        }
    }
}

/// `str::split(delim)` for an ASCII `delim` (`delim < 0x80`), yielding identical pieces.
#[inline]
pub(crate) fn split_byte(s: &str, delim: u8) -> SplitByte<'_> {
    debug_assert!(delim.is_ascii());
    SplitByte {
        rest: Some(s),
        delim,
    }
}

/// `str::split('\n')`, yielding identical pieces (including the trailing empty piece).
#[inline]
pub(crate) fn split_lines(s: &str) -> SplitByte<'_> {
    split_byte(s, b'\n')
}

/// Exact replacement for [`str::split_whitespace`].
#[derive(Clone, Debug)]
pub(crate) enum WsTokens<'a> {
    /// Input is pure ASCII without `\n`, `\x0B`, or `\x0C`: separators are `' '`, `\t`, `\r`.
    Ascii(&'a str),
    /// General Unicode input: delegate to `std`.
    Unicode(std::str::SplitWhitespace<'a>),
}

/// Tokenize `s` exactly like [`str::split_whitespace`]. When the caller has proven `s` pure
/// ASCII (`ascii == true`), tokens are found with [`find4`] instead of per-`char` decoding.
#[inline]
pub(crate) fn ws_tokens(s: &str, ascii: bool) -> WsTokens<'_> {
    let b = s.as_bytes();
    if ascii && find4(b, b'\n', 0x0B, 0x0C, b'\n') == b.len() {
        WsTokens::Ascii(s)
    } else {
        WsTokens::Unicode(s.split_whitespace())
    }
}

impl<'a> Iterator for WsTokens<'a> {
    type Item = &'a str;

    #[inline]
    fn next(&mut self) -> Option<&'a str> {
        match self {
            Self::Unicode(it) => it.next(),
            Self::Ascii(rest) => {
                let b = rest.as_bytes();
                let mut i = 0;
                while i < b.len() && matches!(b[i], b' ' | b'\t' | b'\r') {
                    i += 1;
                }
                if i == b.len() {
                    *rest = "";
                    return None;
                }
                // Every split point is an ASCII byte, hence a char boundary even if the
                // caller's ASCII claim were wrong (no panic; `str` slicing stays valid).
                let tail = &rest[i..];
                let end = find4(tail.as_bytes(), b' ', b'\t', b'\r', b' ');
                let (tok, r) = tail.split_at(end);
                *rest = r;
                Some(tok)
            }
        }
    }
}

/// Parses `bytes` as `1..=19` ASCII decimal digits (no sign); `None` for anything else.
#[inline]
pub(crate) fn parse_u64_exact(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() || bytes.len() > MAX_U64_DIGITS {
        return None;
    }
    let (v, n) = parse_u64_digits(bytes);
    (n == bytes.len()).then_some(v)
}

/// Fast `[-]digits` → `i64` with exact `str::parse::<i64>()` results; `None` when the input is
/// outside the fast path (leading `+`, `> 19` digits, non-digits, overflow).
#[inline]
pub(crate) fn parse_i64_fast(bytes: &[u8]) -> Option<i64> {
    let (neg, digits) = match bytes.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, bytes),
    };
    let v = parse_u64_exact(digits)?;
    if neg {
        if v <= i64::MAX as u64 {
            Some(-(v as i64))
        } else if v == i64::MAX as u64 + 1 {
            Some(i64::MIN)
        } else {
            None
        }
    } else {
        i64::try_from(v).ok()
    }
}

/// Bit-identical drop-in for `s.parse::<i64>()`.
#[inline]
pub(crate) fn parse_i64(s: &str) -> Result<i64, ParseIntError> {
    match parse_i64_fast(s.as_bytes()) {
        Some(v) => Ok(v),
        None => s.parse::<i64>(),
    }
}

/// Bit-identical drop-in for `s.parse::<u64>()`.
#[inline]
pub(crate) fn parse_u64(s: &str) -> Result<u64, ParseIntError> {
    match parse_u64_exact(s.as_bytes()) {
        Some(v) => Ok(v),
        None => s.parse::<u64>(),
    }
}

/// Bit-identical (0 ULP) drop-in for `s.parse::<f64>()`.
///
/// `[-]digits` with at most [`MAX_EXACT_F64_DIGITS`] digits is converted via `u64 as f64`,
/// which is exact because every such integer is `< 2^53` (and `-0` still yields `-0.0`).
/// Longer integers (e.g. `9007199254740993 = 2^53 + 1`), decimals, exponents, `+` signs,
/// `NaN`, and `Inf` all go through the correctly rounded `std` parser.
#[inline]
pub(crate) fn parse_f64(s: &str) -> Result<f64, ParseFloatError> {
    let b = s.as_bytes();
    let (neg, digits) = match b.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, b),
    };
    if digits.len() <= MAX_EXACT_F64_DIGITS
        && let Some(v) = parse_u64_exact(digits)
    {
        let f = v as f64;
        return Ok(if neg { -f } else { f });
    }
    s.parse::<f64>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use zm_core::prop::Rng;

    fn utf8_outcome(r: Result<&str, Utf8Error>) -> Result<&str, (usize, Option<usize>)> {
        r.map_err(|e| (e.valid_up_to(), e.error_len()))
    }

    fn assert_utf8_parity(buf: &[u8], ctx: impl Fn() -> String) {
        let expect = utf8_outcome(std::str::from_utf8(buf));
        assert_eq!(utf8_outcome(validate_utf8(buf)), expect, "{}", ctx());
        let with_flag = validate_utf8_ascii(buf).map_err(|e| (e.valid_up_to(), e.error_len()));
        assert_eq!(with_flag.map(|(s, _)| s), expect, "{} (flag)", ctx());
        if let Ok((_, ascii)) = validate_utf8_ascii(buf) {
            assert_eq!(ascii, buf.is_ascii(), "{} (ascii flag)", ctx());
        }
    }

    #[test]
    fn validate_utf8_matches_std_for_every_offset_and_length() {
        const INVALID: &[&[u8]] = &[
            &[0x80],
            &[0xBF],
            &[0xC0, 0x80],
            &[0xC1, 0xBF],
            &[0xC3],
            &[0xE4, 0xB8],
            &[0xED, 0xA0, 0x80],
            &[0xF0, 0x9F, 0x98],
            &[0xF4, 0x90, 0x80, 0x80],
            &[0xF5],
            &[0xFE],
            &[0xFF],
        ];
        const VALID: &[&str] = &["é", "中", "文", "😀", "\u{7f}", "\u{80}", "\u{10FFFF}"];
        for len in 0..=260usize {
            let base = vec![b'a'; len];
            assert_utf8_parity(&base, || format!("ascii len={len}"));
            for off in 0..len.clamp(1, 128) {
                for bad in INVALID {
                    let mut buf = base.clone();
                    buf.splice(off..(off + bad.len()).min(len), bad.iter().copied());
                    assert_utf8_parity(&buf, || format!("invalid len={len} off={off} {bad:?}"));
                }
                for good in VALID {
                    let mut buf = base.clone();
                    let gb = good.as_bytes();
                    buf.splice(off..(off + gb.len()).min(len), gb.iter().copied());
                    assert_utf8_parity(&buf, || format!("valid len={len} off={off} {good:?}"));
                }
            }
        }
        // Long payloads spanning the 4 KiB kernel chunking, with a lone bad byte near the end.
        for len in [4095usize, 4096, 4097, 8191, 8192, 8200, 65_536] {
            let mut buf = vec![b'x'; len];
            assert_utf8_parity(&buf, || format!("long len={len}"));
            for off in [0, 1, 63, 64, 4095, 4096, len / 2, len - 2, len - 1] {
                if off >= len {
                    continue;
                }
                buf[off] = 0xE4;
                assert_utf8_parity(&buf, || format!("long len={len} off={off}"));
                buf[off] = b'x';
            }
        }
    }

    #[test]
    fn validate_utf8_random_mixed_payloads_match_std() {
        let mut rng = Rng::new(Rng::seed_for("zm-agent-validate-utf8"));
        for _ in 0..4_000 {
            let len = rng.next_usize(400);
            let mut buf: Vec<u8> = (0..len).map(|_| (rng.next_u32() & 0x7f) as u8).collect();
            match rng.next_usize(4) {
                0 => {}
                1 => {
                    if len > 0 {
                        let i = rng.next_usize(len);
                        buf[i] = 0x80 | (rng.next_u32() as u8);
                    }
                }
                2 => {
                    let i = rng.next_usize(len + 1);
                    let s = rng.utf8_string(8);
                    buf.splice(i..i, s.bytes());
                }
                _ => {
                    for b in &mut buf {
                        if rng.next_usize(64) == 0 {
                            *b = rng.next_u32() as u8;
                        }
                    }
                }
            }
            assert_utf8_parity(&buf, || format!("random {buf:?}"));
        }
    }

    #[test]
    fn find_helpers_match_scalar_reference() {
        let alphabet = [
            b'a', b' ', b'\t', b'\r', b'\n', 0x0B, 0x0C, b'{', b';', 0xC3,
        ];
        let mut rng = Rng::new(Rng::seed_for("zm-agent-find-helpers"));
        for _ in 0..4_000 {
            let len = rng.next_usize(300);
            let buf: Vec<u8> = (0..len)
                .map(|_| {
                    if rng.next_usize(24) == 0 {
                        *rng.choose(&alphabet)
                    } else {
                        b'a' + (rng.next_usize(26) as u8)
                    }
                })
                .collect();
            let pos = |f: &dyn Fn(u8) -> bool| buf.iter().position(|&b| f(b)).unwrap_or(len);
            assert_eq!(find_byte(&buf, b';'), pos(&|b| b == b';'));
            assert_eq!(find_newline(&buf), buf.iter().position(|&b| b == b'\n'));
            assert_eq!(
                find4(&buf, b' ', b'\t', b'{', b';'),
                pos(&|b| matches!(b, b' ' | b'\t' | b'{' | b';'))
            );
            assert_eq!(
                find_ascii_ws_or(&buf, b'{'),
                pos(&|b| b == b'{' || b.is_ascii_whitespace())
            );
        }
    }

    #[test]
    fn split_and_ws_tokens_match_std() {
        let pieces = [
            "a",
            "bc",
            "metric.path",
            " ",
            "\t",
            "\r",
            "\n",
            "\x0B",
            "\x0C",
            ";",
            "\u{a0}",
            "\u{3000}",
            "\u{2028}",
            "中",
            "😀",
            "  ",
            "=",
        ];
        let mut rng = Rng::new(Rng::seed_for("zm-agent-split-tokens"));
        for _ in 0..6_000 {
            let n = rng.next_usize(40);
            let s: String = (0..n).map(|_| *rng.choose(&pieces)).collect();
            let got: Vec<&str> = split_lines(&s).collect();
            let want: Vec<&str> = s.split('\n').collect();
            assert_eq!(got, want, "{s:?}");
            let got: Vec<&str> = split_byte(&s, b';').collect();
            let want: Vec<&str> = s.split(';').collect();
            assert_eq!(got, want, "{s:?}");
            let want: Vec<&str> = s.split_whitespace().collect();
            let got: Vec<&str> = ws_tokens(&s, s.is_ascii()).collect();
            assert_eq!(got, want, "{s:?}");
            let got: Vec<&str> = ws_tokens(&s, false).collect();
            assert_eq!(got, want, "{s:?}");
        }
        assert_eq!(split_lines("").collect::<Vec<_>>(), vec![""]);
        assert_eq!(split_lines("a\n").collect::<Vec<_>>(), vec!["a", ""]);
    }

    #[test]
    fn integer_parsers_match_std_exactly() {
        let cases = [
            "",
            "-",
            "+",
            "0",
            "-0",
            "+7",
            "007",
            "1700000000",
            "1700000000123",
            "1700000000123456789",
            "9223372036854775807",
            "9223372036854775808",
            "-9223372036854775808",
            "-9223372036854775809",
            "9999999999999999999",
            "18446744073709551615",
            "18446744073709551616",
            "00000000000000000001",
            "00000000000000000000000000042",
            "12a",
            "1.5",
            "1e3",
            " 1",
            "1 ",
            "--1",
            "٣",
        ];
        for c in cases {
            assert_eq!(parse_i64(c), c.parse::<i64>(), "i64 {c:?}");
            assert_eq!(parse_u64(c), c.parse::<u64>(), "u64 {c:?}");
        }
        let mut rng = Rng::new(Rng::seed_for("zm-agent-int-parsers"));
        for _ in 0..20_000 {
            let len = rng.next_usize(23);
            let mut s = String::new();
            match rng.next_usize(6) {
                0 => s.push('-'),
                1 => s.push('+'),
                _ => {}
            }
            for _ in 0..len {
                s.push(char::from(b'0' + rng.next_usize(10) as u8));
            }
            if rng.next_usize(20) == 0 {
                s.push('x');
            }
            assert_eq!(parse_i64(&s), s.parse::<i64>(), "i64 {s:?}");
            assert_eq!(parse_u64(&s), s.parse::<u64>(), "u64 {s:?}");
        }
    }

    #[test]
    fn parse_f64_is_bit_exact_with_std() {
        let cases = [
            "0",
            "-0",
            "-0.0",
            "+0",
            "1",
            "-1",
            "42",
            "007",
            "999999999999999",
            "-999999999999999",
            "1000000000000000",
            "9007199254740992",
            "9007199254740993",
            "-9007199254740993",
            "9007199254740995",
            "18446744073709551615",
            "18446744073709551616",
            "123456789012345678901234567890",
            "1.5",
            "1e308",
            "1e309",
            "-1e309",
            "4.9e-324",
            "NaN",
            "nan",
            "inf",
            "-Inf",
            "+Inf",
            "infinity",
            "",
            "-",
            "1_000",
            "0x10",
        ];
        for c in cases {
            let got = parse_f64(c).map(f64::to_bits);
            let want = c.parse::<f64>().map(f64::to_bits);
            assert_eq!(got, want, "{c:?}");
        }
        assert_eq!(
            parse_f64("9007199254740993").map(f64::to_bits),
            Ok(9_007_199_254_740_992f64.to_bits()),
            "2^53 + 1 must round-to-even via std"
        );
        assert!(parse_f64("-0").is_ok_and(|v| v == 0.0 && v.is_sign_negative()));
        let mut rng = Rng::new(Rng::seed_for("zm-agent-parse-f64"));
        for _ in 0..50_000 {
            let len = 1 + rng.next_usize(22);
            let mut s = String::new();
            if rng.bool() {
                s.push('-');
            }
            for _ in 0..len {
                s.push(char::from(b'0' + rng.next_usize(10) as u8));
            }
            match rng.next_usize(10) {
                0 => s.push_str(".5"),
                1 => s.push_str("e3"),
                _ => {}
            }
            let got = parse_f64(&s).map(f64::to_bits);
            let want = s.parse::<f64>().map(f64::to_bits);
            assert_eq!(got, want, "{s:?}");
        }
    }
}
