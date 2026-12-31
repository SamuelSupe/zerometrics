//! Full PromQL 3.17.0 Lexer supporting unquoted UTF-8 identifiers, quoted names,
//! Go string escapes, hex/underscore numbers, durations, comments, and all operators.
use anyhow::{Result, bail};

#[derive(Clone, Debug, PartialEq)]
pub enum TokenKind {
    Eof,
    Number(f64, String),
    Duration(i64, String),
    String(String, Vec<u8>),
    Ident(String),
    // Punctuation
    LParen,
    RParen,
    LBrace,
    RBrace,
    LBracket,
    RBracket,
    Comma,
    Colon,
    At,
    // Operators
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
    Eq,        // =
    Eql,       // ==
    Neq,       // !=
    Lt,        // <
    Lte,       // <=
    Gt,        // >
    Gte,       // >=
    EqlRegex,  // =~
    NeqRegex,  // !~
    TrimLower, // >/
    TrimUpper, // </
}

#[derive(Clone, Debug)]
pub struct Token {
    pub kind: TokenKind,
    pub pos: usize,
}

pub fn tokenize(input: &str) -> Result<Vec<Token>> {
    let mut lex = Lexer::new(input);
    let mut out = Vec::new();
    loop {
        let tok = lex.next_token()?;
        let done = tok.kind == TokenKind::Eof;
        out.push(tok);
        if done {
            break;
        }
    }
    Ok(out)
}

struct Lexer<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
    in_braces: bool,
    bracket_depth: usize,
}

impl<'a> Lexer<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
            in_braces: false,
            bracket_depth: 0,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn peek_at(&self, offset: usize) -> Option<u8> {
        self.bytes.get(self.pos + offset).copied()
    }

    fn skip_ws_and_comments(&mut self) {
        while let Some(b) = self.peek() {
            // Prometheus `isSpace` strictly accepts ASCII space, tab, LF, CR.
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else if b == b'#' {
                while let Some(c) = self.peek() {
                    self.pos += 1;
                    if c == b'\n' {
                        break;
                    }
                }
            } else {
                break;
            }
        }
    }

    fn next_token(&mut self) -> Result<Token> {
        self.skip_ws_and_comments();
        let start = self.pos;
        let Some(b) = self.peek() else {
            return Ok(Token {
                kind: TokenKind::Eof,
                pos: start,
            });
        };
        match b {
            b'(' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::LParen,
                    pos: start,
                })
            }
            b')' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::RParen,
                    pos: start,
                })
            }
            b'{' => {
                if self.in_braces {
                    bail!("unexpected left brace '{{' at position {start}");
                }
                self.in_braces = true;
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::LBrace,
                    pos: start,
                })
            }
            b'}' => {
                self.in_braces = false;
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::RBrace,
                    pos: start,
                })
            }
            b'[' => {
                self.bracket_depth += 1;
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::LBracket,
                    pos: start,
                })
            }
            b']' => {
                self.bracket_depth = self.bracket_depth.saturating_sub(1);
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::RBracket,
                    pos: start,
                })
            }
            b',' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::Comma,
                    pos: start,
                })
            }
            b'@' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::At,
                    pos: start,
                })
            }
            b'+' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::Add,
                    pos: start,
                })
            }
            b'-' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::Sub,
                    pos: start,
                })
            }
            b'*' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::Mul,
                    pos: start,
                })
            }
            b'/' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::Div,
                    pos: start,
                })
            }
            b'%' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::Mod,
                    pos: start,
                })
            }
            b'^' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::Pow,
                    pos: start,
                })
            }
            b'=' => {
                self.pos += 1;
                match self.peek() {
                    Some(b'=') => {
                        self.pos += 1;
                        Ok(Token {
                            kind: TokenKind::Eql,
                            pos: start,
                        })
                    }
                    Some(b'~') => {
                        self.pos += 1;
                        Ok(Token {
                            kind: TokenKind::EqlRegex,
                            pos: start,
                        })
                    }
                    _ => Ok(Token {
                        kind: TokenKind::Eq,
                        pos: start,
                    }),
                }
            }
            b'!' => {
                self.pos += 1;
                match self.peek() {
                    Some(b'=') => {
                        self.pos += 1;
                        Ok(Token {
                            kind: TokenKind::Neq,
                            pos: start,
                        })
                    }
                    Some(b'~') => {
                        self.pos += 1;
                        Ok(Token {
                            kind: TokenKind::NeqRegex,
                            pos: start,
                        })
                    }
                    _ => bail!("unexpected character '!' at position {start}"),
                }
            }
            b'<' => {
                self.pos += 1;
                match self.peek() {
                    Some(b'=') => {
                        self.pos += 1;
                        Ok(Token {
                            kind: TokenKind::Lte,
                            pos: start,
                        })
                    }
                    Some(b'/') => {
                        self.pos += 1;
                        Ok(Token {
                            kind: TokenKind::TrimUpper,
                            pos: start,
                        })
                    }
                    _ => Ok(Token {
                        kind: TokenKind::Lt,
                        pos: start,
                    }),
                }
            }
            b'>' => {
                self.pos += 1;
                match self.peek() {
                    Some(b'=') => {
                        self.pos += 1;
                        Ok(Token {
                            kind: TokenKind::Gte,
                            pos: start,
                        })
                    }
                    Some(b'/') => {
                        self.pos += 1;
                        Ok(Token {
                            kind: TokenKind::TrimLower,
                            pos: start,
                        })
                    }
                    _ => Ok(Token {
                        kind: TokenKind::Gt,
                        pos: start,
                    }),
                }
            }
            b'"' | b'\'' | b'`' => self.lex_string(),
            b'0'..=b'9' => self.lex_number_or_duration(),
            b'.' if self.peek_at(1).is_some_and(|c| c.is_ascii_digit()) => {
                self.lex_number_or_duration()
            }
            b':' => {
                if self.in_braces {
                    bail!("unexpected character inside braces: ':' at position {start}");
                }
                // Inside `[...]`, `:` is always the subquery separator (e.g. `[1h:min_of(1m, 2m)]`).
                // Outside brackets, start a recording-rule metric identifier if followed by an
                // ASCII letter, '_', or Unicode letter (never a digit).
                if self.bracket_depth == 0
                    && self
                        .peek_at(1)
                        .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_' || c >= 0x80)
                    && self.is_ident_start_no_colon(self.pos + 1)
                {
                    self.lex_ident()
                } else {
                    self.pos += 1;
                    Ok(Token {
                        kind: TokenKind::Colon,
                        pos: start,
                    })
                }
            }
            _ => {
                if self.is_ident_start_at(self.pos) {
                    self.lex_ident()
                } else {
                    let ch = self.src[self.pos..].chars().next().unwrap_or('\0');
                    bail!("unexpected character {ch:?} at position {start}");
                }
            }
        }
    }

    fn is_ident_start_no_colon(&self, pos: usize) -> bool {
        let Some(ch) = self.src[pos..].chars().next() else {
            return false;
        };
        ch.is_ascii_alphabetic() || ch == '_' || is_utf8_ident_char(ch)
    }

    fn is_ident_start_at(&self, pos: usize) -> bool {
        let Some(ch) = self.src[pos..].chars().next() else {
            return false;
        };
        ch.is_ascii_alphabetic()
            || ch == '_'
            || (!self.in_braces && ch == ':')
            || is_utf8_ident_char(ch)
    }

    fn lex_ident(&mut self) -> Result<Token> {
        let start = self.pos;
        let allow_colon = !self.in_braces;
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b < 0x80 {
                if b.is_ascii_alphanumeric()
                    || b == b'_'
                    || (allow_colon && b == b':')
                    || (b == b'.' && self.pos > start)
                {
                    self.pos += 1;
                } else {
                    break;
                }
            } else {
                let ch = self.src[self.pos..].chars().next().unwrap();
                if is_utf8_ident_char(ch) {
                    self.pos += ch.len_utf8();
                } else {
                    break;
                }
            }
        }
        let text = &self.src[start..self.pos];
        // Inside `{...}`, `inf` and `nan` are plain label identifiers (matches `lexInsideBraces`).
        if !self.in_braces && text.is_ascii() {
            if text.eq_ignore_ascii_case("inf") {
                return Ok(Token {
                    kind: TokenKind::Number(f64::INFINITY, text.to_owned()),
                    pos: start,
                });
            }
            if text.eq_ignore_ascii_case("nan") {
                return Ok(Token {
                    kind: TokenKind::Number(f64::NAN, text.to_owned()),
                    pos: start,
                });
            }
        }
        Ok(Token {
            kind: TokenKind::Ident(text.to_owned()),
            pos: start,
        })
    }

    fn lex_number_or_duration(&mut self) -> Result<Token> {
        let start = self.pos;
        // Hex integer literal: 0x... / 0X...
        if self.bytes[self.pos] == b'0' && self.peek_at(1).is_some_and(|c| c == b'x' || c == b'X') {
            self.pos += 2;
            let hex_start = self.pos;
            while let Some(c) = self.peek() {
                if c.is_ascii_hexdigit() || c == b'_' {
                    self.pos += 1;
                } else {
                    break;
                }
            }
            let raw = &self.src[start..self.pos];
            let digits: String = self.src[hex_start..self.pos]
                .chars()
                .filter(|&c| c != '_')
                .collect();
            if digits.is_empty() || raw.ends_with('_') || raw.contains("__") {
                bail!("bad number syntax: {raw:?}");
            }
            // Match Go `strconv.ParseInt(val, 0, 64)`: hex integers must fit in i64.
            let val = i64::from_str_radix(&digits, 16)
                .map(|n| n as f64)
                .map_err(|_| anyhow::anyhow!("error parsing number: {raw:?}"))?;
            return Ok(Token {
                kind: TokenKind::Number(val, raw.to_owned()),
                pos: start,
            });
        }

        // First scan integer digits to see if this is a Prometheus duration (`1h30m`, `5s`, `10ms`, `2y3w4d`).
        let mut p = self.pos;
        if self.bytes[p].is_ascii_digit() {
            while p < self.bytes.len() && self.bytes[p].is_ascii_digit() {
                p += 1;
            }
            if p < self.bytes.len()
                && matches!(self.bytes[p], b'y' | b'w' | b'd' | b'h' | b'm' | b's')
            {
                let mut dp = p;
                while dp < self.bytes.len() && self.bytes[dp].is_ascii_alphanumeric() {
                    dp += 1;
                }
                let candidate = &self.src[start..dp];
                if let Ok(ns) = crate::options::parse_prometheus_duration_ns(candidate) {
                    self.pos = dp;
                    return Ok(Token {
                        kind: TokenKind::Duration(ns / 1_000_000, candidate.to_owned()),
                        pos: start,
                    });
                }
                let after_digits = self.bytes[p];
                if !matches!(after_digits, b'e' | b'E') {
                    bail!("bad number or duration syntax: {candidate:?}");
                }
            }
        }

        // Standard decimal/float literal (matching `lex.go:scanNumber` underscore rules).
        let mut has_dot = false;
        let mut has_exp = false;
        let mut prev_underscore = false;
        let mut prev_dot = false;
        let mut prev_exp_or_sign = false;
        while let Some(c) = self.peek() {
            match c {
                b'0'..=b'9' => {
                    prev_underscore = false;
                    prev_dot = false;
                    prev_exp_or_sign = false;
                    self.pos += 1;
                }
                b'_' => {
                    if prev_underscore || prev_dot || prev_exp_or_sign || self.pos == start {
                        bail!("bad number or duration syntax at position {start}");
                    }
                    prev_underscore = true;
                    self.pos += 1;
                }
                b'.' if !has_dot && !has_exp => {
                    if prev_underscore {
                        bail!("bad number or duration syntax at position {start}");
                    }
                    has_dot = true;
                    prev_dot = true;
                    self.pos += 1;
                }
                b'e' | b'E' if !has_exp => {
                    if prev_underscore {
                        bail!("bad number or duration syntax at position {start}");
                    }
                    has_exp = true;
                    prev_dot = false;
                    prev_exp_or_sign = true;
                    self.pos += 1;
                    if let Some(b'+' | b'-') = self.peek() {
                        self.pos += 1;
                    }
                }
                _ => break,
            }
        }
        if self
            .peek()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
        {
            while self
                .peek()
                .is_some_and(|c| c.is_ascii_alphanumeric() || c == b'_')
            {
                self.pos += 1;
            }
            bail!(
                "bad number or duration syntax: {:?}",
                &self.src[start..self.pos]
            );
        }
        let raw = &self.src[start..self.pos];
        if prev_underscore || prev_exp_or_sign {
            bail!("bad number or duration syntax: {raw:?}");
        }
        let clean: String = raw.chars().filter(|&c| c != '_').collect();
        // Match Go `parse.go:number`: try `ParseInt(val, 0, 64)` first, fallback `ParseFloat`.
        let val = if !has_dot && !has_exp && clean.len() > 1 && clean.starts_with('0') {
            if clean.bytes().all(|b| (b'0'..=b'7').contains(&b))
                && let Ok(n) = i64::from_str_radix(&clean, 8)
            {
                n as f64
            } else {
                parse_finite_float(&clean, raw)?
            }
        } else {
            parse_finite_float(&clean, raw)?
        };
        Ok(Token {
            kind: TokenKind::Number(val, raw.to_owned()),
            pos: start,
        })
    }

    fn lex_string(&mut self) -> Result<Token> {
        let start = self.pos;
        let quote = self.bytes[self.pos];
        self.pos += 1;
        if quote == b'`' {
            let content_start = self.pos;
            while self.pos < self.bytes.len() {
                let b = self.bytes[self.pos];
                if b == b'`' {
                    let s = self.src[content_start..self.pos].to_owned();
                    let raw = s.as_bytes().to_vec();
                    self.pos += 1;
                    return Ok(Token {
                        kind: TokenKind::String(s, raw),
                        pos: start,
                    });
                }
                let ch = self.src[self.pos..].chars().next().unwrap();
                if ch == '\u{FFFD}' {
                    bail!("invalid UTF-8 rune at position {}", self.pos);
                }
                self.pos += ch.len_utf8();
            }
            bail!("unterminated raw string at position {start}");
        }
        let mut out_bytes: Vec<u8> = Vec::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == quote {
                self.pos += 1;
                let s = String::from_utf8(out_bytes.clone())
                    .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned());
                return Ok(Token {
                    kind: TokenKind::String(s, out_bytes),
                    pos: start,
                });
            }
            if b == b'\n' {
                bail!("unterminated string at position {start}");
            }
            if b == b'\\' {
                self.pos += 1;
                let Some(esc) = self.peek() else {
                    bail!("unterminated escape sequence at position {start}");
                };
                self.pos += 1;
                match esc {
                    b'a' => out_bytes.push(0x07),
                    b'b' => out_bytes.push(0x08),
                    b'f' => out_bytes.push(0x0c),
                    b'n' => out_bytes.push(b'\n'),
                    b'r' => out_bytes.push(b'\r'),
                    b't' => out_bytes.push(b'\t'),
                    b'v' => out_bytes.push(0x0b),
                    b'\\' => out_bytes.push(b'\\'),
                    b'"' if quote == b'"' => out_bytes.push(b'"'),
                    b'\'' if quote == b'\'' => out_bytes.push(b'\''),
                    b'x' => {
                        let hex = self.take_hex(2)?;
                        out_bytes.push(hex as u8);
                    }
                    b'u' => {
                        let code = self.take_hex(4)?;
                        let ch = char::from_u32(code).ok_or_else(|| {
                            anyhow::anyhow!("invalid unicode escape \\u{code:04x}")
                        })?;
                        let mut buf = [0u8; 4];
                        out_bytes.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                    }
                    b'U' => {
                        let code = self.take_hex(8)?;
                        let ch = char::from_u32(code).ok_or_else(|| {
                            anyhow::anyhow!("invalid unicode escape \\U{code:08x}")
                        })?;
                        let mut buf = [0u8; 4];
                        out_bytes.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                    }
                    b'0'..=b'7' => {
                        let mut val = (esc - b'0') as u32;
                        for _ in 0..2 {
                            let Some(d) = self.peek() else {
                                bail!("invalid octal escape at position {start}");
                            };
                            if !(b'0'..=b'7').contains(&d) {
                                bail!("invalid octal escape at position {start}");
                            }
                            self.pos += 1;
                            val = val * 8 + (d - b'0') as u32;
                        }
                        if val > 255 {
                            bail!("octal escape value > 255");
                        }
                        out_bytes.push(val as u8);
                    }
                    _ => bail!("unknown escape sequence \\{}", esc as char),
                }
            } else {
                let ch = self.src[self.pos..].chars().next().unwrap();
                if ch == '\u{FFFD}' {
                    bail!("invalid UTF-8 rune at position {}", self.pos);
                }
                let mut buf = [0u8; 4];
                out_bytes.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                self.pos += ch.len_utf8();
            }
        }
        bail!("unterminated string at position {start}");
    }

    fn take_hex(&mut self, n: usize) -> Result<u32> {
        if self.pos + n > self.bytes.len() {
            bail!("incomplete hex escape");
        }
        let s = &self.src[self.pos..self.pos + n];
        let v =
            u32::from_str_radix(s, 16).map_err(|_| anyhow::anyhow!("invalid hex escape {s:?}"))?;
        self.pos += n;
        Ok(v)
    }
}

fn parse_finite_float(clean: &str, raw: &str) -> Result<f64> {
    let v = clean
        .parse::<f64>()
        .map_err(|_| anyhow::anyhow!("error parsing number: {raw:?}"))?;
    if !v.is_finite() {
        bail!("error parsing number: {raw:?}: value out of range");
    }
    Ok(v)
}

/// Non-ASCII Unicode code points where Rust `char::is_alphabetic()` is true
/// (`Other_Alphabetic` / `Nl`), but Go `unicode.IsLetter()` (General Category `L`) is false.
const NON_LETTER_ALPHABETIC: &[(u32, u32)] = &[
    (0x0345, 0x0345),
    (0x0363, 0x036F),
    (0x0558, 0x0558),
    (0x058B, 0x058C),
    (0x05B0, 0x05BD),
    (0x05BF, 0x05BF),
    (0x05C1, 0x05C2),
    (0x05C4, 0x05C5),
    (0x05C7, 0x05C9),
    (0x0610, 0x061A),
    (0x064B, 0x0657),
    (0x0659, 0x065F),
    (0x0670, 0x0670),
    (0x06D6, 0x06DC),
    (0x06E1, 0x06E4),
    (0x06E7, 0x06E8),
    (0x06ED, 0x06ED),
    (0x0711, 0x0711),
    (0x0730, 0x073F),
    (0x07A6, 0x07B0),
    (0x0816, 0x0817),
    (0x081B, 0x0823),
    (0x0825, 0x0827),
    (0x0829, 0x082C),
    (0x0897, 0x0897),
    (0x08D4, 0x08DF),
    (0x08E3, 0x08E9),
    (0x08F0, 0x0903),
    (0x093A, 0x093B),
    (0x093E, 0x094C),
    (0x094E, 0x094F),
    (0x0955, 0x0957),
    (0x0962, 0x0963),
    (0x0981, 0x0983),
    (0x09BE, 0x09C4),
    (0x09C7, 0x09C8),
    (0x09CB, 0x09CC),
    (0x09D7, 0x09D7),
    (0x09E2, 0x09E3),
    (0x0A01, 0x0A03),
    (0x0A3E, 0x0A42),
    (0x0A47, 0x0A48),
    (0x0A4B, 0x0A4C),
    (0x0A51, 0x0A51),
    (0x0A70, 0x0A71),
    (0x0A75, 0x0A75),
    (0x0A81, 0x0A83),
    (0x0ABE, 0x0AC5),
    (0x0AC7, 0x0AC9),
    (0x0ACB, 0x0ACC),
    (0x0AE2, 0x0AE3),
    (0x0AFA, 0x0AFC),
    (0x0B01, 0x0B03),
    (0x0B3E, 0x0B44),
    (0x0B47, 0x0B48),
    (0x0B4B, 0x0B4C),
    (0x0B56, 0x0B57),
    (0x0B62, 0x0B63),
    (0x0B82, 0x0B82),
    (0x0BBE, 0x0BC2),
    (0x0BC6, 0x0BC8),
    (0x0BCA, 0x0BCC),
    (0x0BD7, 0x0BD7),
    (0x0C00, 0x0C04),
    (0x0C3E, 0x0C44),
    (0x0C46, 0x0C48),
    (0x0C4A, 0x0C4C),
    (0x0C55, 0x0C56),
    (0x0C62, 0x0C63),
    (0x0C81, 0x0C83),
    (0x0CBE, 0x0CC4),
    (0x0CC6, 0x0CC8),
    (0x0CCA, 0x0CCC),
    (0x0CD5, 0x0CD6),
    (0x0CE2, 0x0CE3),
    (0x0CF3, 0x0CF3),
    (0x0D00, 0x0D03),
    (0x0D3E, 0x0D44),
    (0x0D46, 0x0D48),
    (0x0D4A, 0x0D4C),
    (0x0D57, 0x0D57),
    (0x0D62, 0x0D63),
    (0x0D81, 0x0D83),
    (0x0DCF, 0x0DD4),
    (0x0DD6, 0x0DD6),
    (0x0DD8, 0x0DDF),
    (0x0DF2, 0x0DF3),
    (0x0E31, 0x0E31),
    (0x0E34, 0x0E3A),
    (0x0E4D, 0x0E4D),
    (0x0EB1, 0x0EB1),
    (0x0EB4, 0x0EB9),
    (0x0EBB, 0x0EBC),
    (0x0ECD, 0x0ECD),
    (0x0F71, 0x0F83),
    (0x0F8D, 0x0F97),
    (0x0F99, 0x0FBC),
    (0x102B, 0x1036),
    (0x1038, 0x1038),
    (0x103B, 0x103E),
    (0x1056, 0x1059),
    (0x105E, 0x1060),
    (0x1062, 0x1064),
    (0x1067, 0x106D),
    (0x1071, 0x1074),
    (0x1082, 0x108D),
    (0x108F, 0x108F),
    (0x109A, 0x109D),
    (0x16EE, 0x16F0),
    (0x1712, 0x1713),
    (0x1732, 0x1733),
    (0x1752, 0x1753),
    (0x1772, 0x1773),
    (0x17B6, 0x17C8),
    (0x1885, 0x1886),
    (0x18A9, 0x18A9),
    (0x1920, 0x192B),
    (0x1930, 0x1938),
    (0x1A17, 0x1A1B),
    (0x1A55, 0x1A5E),
    (0x1A61, 0x1A74),
    (0x1ABF, 0x1AC0),
    (0x1ACC, 0x1ACE),
    (0x1B00, 0x1B04),
    (0x1B35, 0x1B43),
    (0x1B80, 0x1B82),
    (0x1BA1, 0x1BA9),
    (0x1BAC, 0x1BAD),
    (0x1BE7, 0x1BF1),
    (0x1C24, 0x1C36),
    (0x1DD3, 0x1DF4),
    (0x208F, 0x208F),
    (0x209D, 0x209F),
    (0x2160, 0x2182),
    (0x2185, 0x2188),
    (0x24B6, 0x24E9),
    (0x2DE0, 0x2DFF),
    (0x3007, 0x3007),
    (0x3021, 0x3029),
    (0x3038, 0x303A),
    (0xA674, 0xA67B),
    (0xA69E, 0xA69F),
    (0xA6E6, 0xA6EF),
    (0xA7DD, 0xA7DD),
    (0xA7E2, 0xA7E2),
    (0xA802, 0xA802),
    (0xA80B, 0xA80B),
    (0xA823, 0xA827),
    (0xA880, 0xA881),
    (0xA8B4, 0xA8C3),
    (0xA8C5, 0xA8C5),
    (0xA8FF, 0xA8FF),
    (0xA926, 0xA92A),
    (0xA947, 0xA952),
    (0xA980, 0xA983),
    (0xA9B4, 0xA9BF),
    (0xA9E5, 0xA9E5),
    (0xAA29, 0xAA36),
    (0xAA43, 0xAA43),
    (0xAA4C, 0xAA4D),
    (0xAA7B, 0xAA7D),
    (0xAAB0, 0xAAB0),
    (0xAAB2, 0xAAB4),
    (0xAAB7, 0xAAB8),
    (0xAABE, 0xAABE),
    (0xAAEB, 0xAAEF),
    (0xAAF5, 0xAAF5),
    (0xAB6C, 0xAB6D),
    (0xABE3, 0xABEA),
    (0xFB1E, 0xFB1E),
    (0x10140, 0x10174),
    (0x10341, 0x10341),
    (0x1034A, 0x1034A),
    (0x10376, 0x1037A),
    (0x103D1, 0x103D5),
    (0x107BB, 0x107BF),
    (0x10A01, 0x10A03),
    (0x10A05, 0x10A06),
    (0x10A0C, 0x10A0F),
    (0x10D24, 0x10D27),
    (0x10D69, 0x10D69),
    (0x10EAB, 0x10EAC),
    (0x10ECB, 0x10ECD),
    (0x10ED9, 0x10EEE),
    (0x10EF3, 0x10EF3),
    (0x10EF5, 0x10EF5),
    (0x10EF7, 0x10EF8),
    (0x10EFA, 0x10EFC),
    (0x11000, 0x11002),
    (0x11038, 0x11045),
    (0x11073, 0x11074),
    (0x11080, 0x11082),
    (0x110B0, 0x110B8),
    (0x110C2, 0x110C2),
    (0x11100, 0x11102),
    (0x11127, 0x11132),
    (0x11145, 0x11146),
    (0x11180, 0x11182),
    (0x111B3, 0x111BF),
    (0x111CE, 0x111CF),
    (0x1122C, 0x11234),
    (0x11237, 0x11237),
    (0x1123E, 0x1123E),
    (0x11241, 0x11241),
    (0x112DF, 0x112E8),
    (0x11300, 0x11303),
    (0x1133E, 0x11344),
    (0x11347, 0x11348),
    (0x1134B, 0x1134C),
    (0x11357, 0x11357),
    (0x11362, 0x11363),
    (0x113B8, 0x113C0),
    (0x113C2, 0x113C2),
    (0x113C5, 0x113C5),
    (0x113C7, 0x113CA),
    (0x113CC, 0x113CD),
    (0x11435, 0x11441),
    (0x11443, 0x11445),
    (0x114B0, 0x114C1),
    (0x115AF, 0x115B5),
    (0x115B8, 0x115BE),
    (0x115DC, 0x115DD),
    (0x11630, 0x1163E),
    (0x11640, 0x11640),
    (0x116AB, 0x116B5),
    (0x1171D, 0x1172A),
    (0x1182C, 0x11838),
    (0x11930, 0x11935),
    (0x11937, 0x11938),
    (0x1193B, 0x1193C),
    (0x11940, 0x11940),
    (0x11942, 0x11942),
    (0x119D1, 0x119D7),
    (0x119DA, 0x119DF),
    (0x119E4, 0x119E4),
    (0x11A01, 0x11A0A),
    (0x11A35, 0x11A39),
    (0x11A3B, 0x11A3E),
    (0x11A51, 0x11A5B),
    (0x11A8A, 0x11A97),
    (0x11B0A, 0x11B0A),
    (0x11B60, 0x11B67),
    (0x11C2F, 0x11C36),
    (0x11C38, 0x11C3E),
    (0x11C92, 0x11CA7),
    (0x11CA9, 0x11CB6),
    (0x11D31, 0x11D36),
    (0x11D3A, 0x11D3A),
    (0x11D3C, 0x11D3D),
    (0x11D3F, 0x11D41),
    (0x11D43, 0x11D43),
    (0x11D47, 0x11D47),
    (0x11D8A, 0x11D8E),
    (0x11D90, 0x11D91),
    (0x11D93, 0x11D96),
    (0x11DF0, 0x11DF1),
    (0x11EF3, 0x11EF6),
    (0x11F00, 0x11F01),
    (0x11F03, 0x11F03),
    (0x11F34, 0x11F3A),
    (0x11F3E, 0x11F40),
    (0x12400, 0x1246F),
    (0x12475, 0x1247F),
    (0x12550, 0x12686),
    (0x1611E, 0x1612E),
    (0x16F4F, 0x16F4F),
    (0x16F51, 0x16F87),
    (0x16F8F, 0x16F92),
    (0x16FF0, 0x16FF1),
    (0x16FF4, 0x16FF6),
    (0x18CD6, 0x18CDA),
    (0x18D1F, 0x18D20),
    (0x18E00, 0x19191),
    (0x191A0, 0x191D2),
    (0x1B123, 0x1B128),
    (0x1B168, 0x1B168),
    (0x1BC9E, 0x1BC9E),
    (0x1D6A6, 0x1D6A6),
    (0x1DF1F, 0x1DF24),
    (0x1DF2B, 0x1DF81),
    (0x1DF90, 0x1DF96),
    (0x1DFCD, 0x1E006),
    (0x1E008, 0x1E018),
    (0x1E01B, 0x1E021),
    (0x1E023, 0x1E024),
    (0x1E026, 0x1E02A),
    (0x1E08F, 0x1E08F),
    (0x1E6E3, 0x1E6E3),
    (0x1E6E6, 0x1E6E6),
    (0x1E6EE, 0x1E6EF),
    (0x1E6F5, 0x1E6F5),
    (0x1E947, 0x1E947),
    (0x1F130, 0x1F149),
    (0x1F150, 0x1F169),
    (0x1F170, 0x1F189),
    (0x2B81E, 0x2B81E),
    (0x3D000, 0x3FC3F),
];

/// Prometheus 3.17.0 unquoted UTF-8 identifier rule (`lex.go:isNameStart`):
/// strictly non-ASCII Unicode General Category `L` (`unicode.IsLetter`).
pub(crate) fn is_utf8_ident_char(ch: char) -> bool {
    if ch.is_ascii() || !ch.is_alphabetic() {
        return false;
    }
    let cp = ch as u32;
    NON_LETTER_ALPHABETIC
        .binary_search_by(|&(lo, hi)| {
            if cp < lo {
                std::cmp::Ordering::Greater
            } else if cp > hi {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_err()
}
