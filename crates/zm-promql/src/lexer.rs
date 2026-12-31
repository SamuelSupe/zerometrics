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
}

impl<'a> Lexer<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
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
            if b.is_ascii_whitespace() {
                self.pos += 1;
            } else if b == b'#' {
                while let Some(c) = self.peek() {
                    self.pos += 1;
                    if c == b'\n' {
                        break;
                    }
                }
            } else {
                // Skip Unicode whitespace if any (e.g. U+00A0, U+FEFF)
                let rest = &self.src[self.pos..];
                if let Some(ch) = rest.chars().next()
                    && ch.is_whitespace()
                {
                    self.pos += ch.len_utf8();
                } else {
                    break;
                }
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
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::LBrace,
                    pos: start,
                })
            }
            b'}' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::RBrace,
                    pos: start,
                })
            }
            b'[' => {
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::LBracket,
                    pos: start,
                })
            }
            b']' => {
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
                // Only start a recording-rule metric identifier if followed by an ASCII letter, '_', or non-ASCII UTF-8
                // (never a digit — so `[50s:10s]` lexes `:` as Colon followed by `10s` Duration!).
                if self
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
                    let ch = self.src[self.pos..].chars().next().unwrap();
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
        ch.is_ascii_alphabetic() || ch == '_' || ch == ':' || is_utf8_ident_char(ch)
    }

    fn lex_ident(&mut self) -> Result<Token> {
        let start = self.pos;
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b < 0x80 {
                if is_ident_continue_byte(b) || (b == b'.' && self.pos > start) {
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
        let lower = text.to_ascii_lowercase();
        if lower == "inf" {
            return Ok(Token {
                kind: TokenKind::Number(f64::INFINITY, text.to_owned()),
                pos: start,
            });
        }
        if lower == "nan" {
            return Ok(Token {
                kind: TokenKind::Number(f64::NAN, text.to_owned()),
                pos: start,
            });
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
            // Match Go strconv.ParseInt(0) / ParseUint for hex numbers
            let val = u64::from_str_radix(&digits, 16)
                .map(|u| u as f64)
                .or_else(|_| {
                    // Very large hex integers fallback to f64
                    let mut acc = 0.0f64;
                    for b in digits.bytes() {
                        let d = match b {
                            b'0'..=b'9' => (b - b'0') as f64,
                            b'a'..=b'f' => (b - b'a' + 10) as f64,
                            b'A'..=b'F' => (b - b'A' + 10) as f64,
                            _ => return Err(()),
                        };
                        acc = acc * 16.0 + d;
                    }
                    Ok(acc)
                })
                .map_err(|()| anyhow::anyhow!("bad hex number {raw:?}"))?;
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
                // Consume alternating digits + unit letters.
                let mut dp = p;
                while dp < self.bytes.len() && (self.bytes[dp].is_ascii_alphanumeric()) {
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
                // If it starts with digits followed by unit letters (not 'e'/'E' exponent), reject as bad duration/number!
                let after_digits = self.bytes[p];
                if !matches!(after_digits, b'e' | b'E') {
                    bail!("bad number or duration syntax: {candidate:?}");
                }
            }
        }

        // Standard decimal/float literal (supporting underscores like 1_000.5_0)
        let mut has_dot = false;
        let mut has_exp = false;
        let mut prev_underscore = false;
        while let Some(c) = self.peek() {
            match c {
                b'0'..=b'9' => {
                    prev_underscore = false;
                    self.pos += 1;
                }
                b'_' => {
                    if prev_underscore || self.pos == start {
                        bail!("bad number syntax at position {start}");
                    }
                    prev_underscore = true;
                    self.pos += 1;
                }
                b'.' if !has_dot && !has_exp => {
                    if prev_underscore {
                        bail!("bad number syntax at position {start}");
                    }
                    has_dot = true;
                    self.pos += 1;
                }
                b'e' | b'E' if !has_exp => {
                    if prev_underscore {
                        bail!("bad number syntax at position {start}");
                    }
                    has_exp = true;
                    self.pos += 1;
                    if let Some(b'+' | b'-') = self.peek() {
                        self.pos += 1;
                    }
                }
                _ => break,
            }
        }
        // Check if followed immediately by identifier chars (like `123abc` or `0.5s`)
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
        if prev_underscore {
            bail!("bad number syntax: {raw:?}");
        }
        let clean: String = raw.chars().filter(|&c| c != '_').collect();
        // Match Go: octal integers like `0777` (no dot, no exp, starts with 0, len > 1, all octal digits)
        // Wait: in PromQL, `0755` IS parsed by Go strconv.ParseInt(s, 0, 64) as octal in Prometheus!
        // Let's check: does Prometheus parse 0755 as octal or decimal? In Prometheus 2.x/3.x,
        // `number`: if starts with 0 and no dot/exp: `0x` hex, `0` octal (`0755` = 493), `08` falls back to ParseFloat!
        let val = if !has_dot && !has_exp && clean.len() > 1 && clean.starts_with('0') {
            if let Some(oct) = clean
                .strip_prefix("0o")
                .or_else(|| clean.strip_prefix("0O"))
            {
                u64::from_str_radix(oct, 8)
                    .map(|u| u as f64)
                    .map_err(|_| anyhow::anyhow!("bad number syntax: {raw:?}"))?
            } else if clean.bytes().all(|b| (b'0'..=b'7').contains(&b)) {
                u64::from_str_radix(&clean, 8)
                    .map(|u| u as f64)
                    .or_else(|_| clean.parse::<f64>())
                    .map_err(|_| anyhow::anyhow!("bad number syntax: {raw:?}"))?
            } else {
                clean
                    .parse::<f64>()
                    .map_err(|_| anyhow::anyhow!("bad number syntax: {raw:?}"))?
            }
        } else {
            clean
                .parse::<f64>()
                .map_err(|_| anyhow::anyhow!("bad number syntax: {raw:?}"))?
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
            while let Some(b) = self.peek() {
                if b == b'`' {
                    let s = self.src[content_start..self.pos].to_owned();
                    let raw = s.as_bytes().to_vec();
                    self.pos += 1;
                    return Ok(Token {
                        kind: TokenKind::String(s, raw),
                        pos: start,
                    });
                }
                self.pos += 1;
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

fn is_ident_continue_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b':'
}

/// Prometheus 3.17.0 unquoted UTF-8 identifier rule: non-ASCII Unicode letters/digits/marks
/// (anything non-ASCII that is not whitespace and not punctuation reserved by PromQL).
fn is_utf8_ident_char(ch: char) -> bool {
    !ch.is_ascii() && !ch.is_whitespace()
}
