//! Complex text + metadata query parser and 3-valued `(surely, maybe)` bitmap evaluator
//! for `POST /v1/search`.
//!
//! Supported syntax:
//! - Boolean: `AND` (implicit between adjacent clauses), `OR`, `NOT` / `-term`, `( ... )`
//! - Exact words & identifiers: `timeout`, `rate_limit_exceeded`, `claude-opus-4-6`
//! - Quoted exact phrases: `"I cannot help with that"`
//! - Wildcards: `rate_limit*` (FST prefix range scan), `*watchdog*` (explicit infix scan)
//! - Text field scopes: `prompt:`, `completion:`, `tool:`, `error:` (`status:error AND ...`)
//! - Metadata & ranges (`ColsSidecar`): `agent:`, `status:`, `model:`, `provider:`, `tool_name:`,
//!   `span_type:`, `name:`, `duration:>30s`, `start:>now-24h`, `tokens:>4000`, `input_tokens:`,
//!   `output_tokens:`, `cost:>0.05`
//! - Arbitrary JSON leaf equality (`FTS` `b'a'` terms): `attr.customer.tier:enterprise`

use std::collections::HashSet;

use roaring::RoaringBitmap;

use crate::index::{
    fetch_postings_union, lower_like_duckdb, FtsIndex, ALL_TEXT_FIELDS, FIELD_ATTR,
    FIELD_COMPLETION, FIELD_PROMPT, FIELD_TOOL,
};
use crate::model::{Annotation, KuraError, Result, SpanId, TraceId};
use crate::run::{hash_span_id64, ColsSidecar, RoutesSidecar, RunRef};
use crate::store::RunIo;

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum TextScope {
    All,
    Prompt,
    Completion,
    Tool,
}

impl TextScope {
    pub(crate) fn field_bytes(self) -> &'static [u8] {
        match self {
            TextScope::All => &ALL_TEXT_FIELDS,
            TextScope::Prompt => &[FIELD_PROMPT],
            TextScope::Completion => &[FIELD_COMPLETION],
            TextScope::Tool => &[FIELD_TOOL],
        }
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum CmpOp {
    Eq,
    Gt,
    Gte,
    Lt,
    Lte,
}

impl CmpOp {
    #[inline]
    fn eval_i64(self, lhs: i64, rhs: i64) -> bool {
        match self {
            CmpOp::Eq => lhs == rhs,
            CmpOp::Gt => lhs > rhs,
            CmpOp::Gte => lhs >= rhs,
            CmpOp::Lt => lhs < rhs,
            CmpOp::Lte => lhs <= rhs,
        }
    }

    #[inline]
    fn eval_f64(self, lhs: f64, rhs: f64) -> bool {
        match self {
            CmpOp::Eq => (lhs - rhs).abs() < 1e-12,
            CmpOp::Gt => lhs > rhs,
            CmpOp::Gte => lhs >= rhs,
            CmpOp::Lt => lhs < rhs,
            CmpOp::Lte => lhs <= rhs,
        }
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum MetaStrField {
    Agent,
    Status,
    Model,
    Provider,
    ToolName,
    SpanType,
    Name,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum MetaNumField {
    DurationMs,
    StartMs,
    TotalTokens,
    InputTokens,
    OutputTokens,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum TextMatch {
    /// Exact word or compound identifier (`timeout`, `rate_limit_exceeded`).
    Exact(String),
    /// Prefix wildcard (`timeo*`, `rate_limit*`).
    Prefix(String),
    /// Explicit infix wildcard (`*watchdog*`).
    Infix(String),
    /// Exact quoted phrase or multi-token substring (`"I cannot help with that"`).
    Phrase(String),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Expr {
    MatchAll,
    Text {
        scope: TextScope,
        matcher: TextMatch,
    },
    AttrEq {
        path_lower: String,
        val_lower: String,
    },
    MetaStr {
        field: MetaStrField,
        value: String,
    },
    MetaNum {
        field: MetaNumField,
        op: CmpOp,
        value: i64,
    },
    MetaCost {
        op: CmpOp,
        value: f64,
    },
    /// Late-attached evaluator score filter (`score.correctness:<0.5`).
    ScoreCmp {
        key_lower: String,
        op: CmpOp,
        value: f64,
    },
    /// Late-attached annotation label filter (`label:flagged`).
    AnnotationLabel(String),
    /// Key-scoped annotation label filter (`label.cluster:tool-timeout`).
    AnnotationKeyLabel {
        key_lower: String,
        label_lower: String,
    },
    /// Matches any span/trace with at least one attached annotation (`has:annotation`).
    HasAnnotation,
    Not(Box<Expr>),
    And(Vec<Expr>),
    Or(Vec<Expr>),
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    LParen,
    RParen,
    And,
    Or,
    Not,
    Quoted(String),
    Word(String),
}

fn tokenize(input: &str) -> Result<Vec<Tok>> {
    let chars: Vec<char> = input.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if c == '(' {
            out.push(Tok::LParen);
            i += 1;
            continue;
        }
        if c == ')' {
            out.push(Tok::RParen);
            i += 1;
            continue;
        }
        if c == '"' {
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < chars.len() {
                if chars[i] == '\\' && i + 1 < chars.len() {
                    s.push(chars[i + 1]);
                    i += 2;
                } else if chars[i] == '"' {
                    i += 1;
                    closed = true;
                    break;
                } else {
                    s.push(chars[i]);
                    i += 1;
                }
            }
            if !closed {
                return Err(KuraError::InvalidInput("unterminated quoted string in search query".into()));
            }
            out.push(Tok::Quoted(s));
            continue;
        }
        // Scan bare token (preserving field:"quoted phrase" as one token if a quote follows `:`)
        let start = i;
        let mut word = String::new();
        while i < chars.len() && !chars[i].is_whitespace() && chars[i] != '(' && chars[i] != ')' {
            if chars[i] == '"' {
                // Attach inline quoted value right after `field:` (e.g. `completion:"I cannot help"`)
                if word.ends_with(':') {
                    i += 1;
                    let mut q = String::new();
                    let mut closed = false;
                    while i < chars.len() {
                        if chars[i] == '\\' && i + 1 < chars.len() {
                            q.push(chars[i + 1]);
                            i += 2;
                        } else if chars[i] == '"' {
                            i += 1;
                            closed = true;
                            break;
                        } else {
                            q.push(chars[i]);
                            i += 1;
                        }
                    }
                    if !closed {
                        return Err(KuraError::InvalidInput(
                            "unterminated quoted field value in search query".into(),
                        ));
                    }
                    word.push('"');
                    word.push_str(&q);
                    word.push('"');
                    break;
                } else {
                    break;
                }
            }
            word.push(chars[i]);
            i += 1;
        }
        if i == start {
            i += 1;
            continue;
        }
        match word.as_str() {
            "AND" => out.push(Tok::And),
            "OR" => out.push(Tok::Or),
            "NOT" => out.push(Tok::Not),
            "-" => out.push(Tok::Not),
            _ => {
                if let Some(rest) = word.strip_prefix('-') {
                    if !rest.is_empty() {
                        out.push(Tok::Not);
                        out.push(Tok::Word(rest.to_string()));
                        continue;
                    }
                }
                out.push(Tok::Word(word));
            }
        }
    }
    Ok(out)
}

fn parse_duration_ms(s: &str) -> Result<i64> {
    let trimmed = s.trim().to_ascii_lowercase();
    let (num_str, mult): (&str, f64) = if let Some(n) = trimmed.strip_suffix("ms") {
        (n, 1.0)
    } else if let Some(n) = trimmed.strip_suffix('s') {
        (n, 1_000.0)
    } else if let Some(n) = trimmed.strip_suffix('m') {
        (n, 60_000.0)
    } else if let Some(n) = trimmed.strip_suffix('h') {
        (n, 3_600_000.0)
    } else if let Some(n) = trimmed.strip_suffix('d') {
        (n, 86_400_000.0)
    } else {
        (trimmed.as_str(), 1.0)
    };
    let val: f64 = num_str
        .parse()
        .map_err(|_| KuraError::InvalidInput(format!("invalid duration '{s}'")))?;
    if !val.is_finite() || val < 0.0 {
        return Err(KuraError::InvalidInput(format!("invalid duration '{s}'")));
    }
    Ok((val * mult).round() as i64)
}

fn parse_cmp_prefix(s: &str) -> (CmpOp, &str) {
    if let Some(rest) = s.strip_prefix(">=") {
        (CmpOp::Gte, rest)
    } else if let Some(rest) = s.strip_prefix("<=") {
        (CmpOp::Lte, rest)
    } else if let Some(rest) = s.strip_prefix('>') {
        (CmpOp::Gt, rest)
    } else if let Some(rest) = s.strip_prefix('<') {
        (CmpOp::Lt, rest)
    } else if let Some(rest) = s.strip_prefix('=') {
        (CmpOp::Eq, rest)
    } else {
        (CmpOp::Eq, s)
    }
}

fn parse_timestamp_ms(s: &str, now_ms: i64) -> Result<i64> {
    let trimmed = s.trim();
    if let Some(rest) = trimmed
        .strip_prefix("now-")
        .or_else(|| trimmed.strip_prefix("NOW-"))
    {
        let dur = parse_duration_ms(rest)?;
        return Ok(now_ms.saturating_sub(dur));
    }
    if trimmed.eq_ignore_ascii_case("now") {
        return Ok(now_ms);
    }
    trimmed
        .parse::<i64>()
        .map_err(|_| KuraError::InvalidInput(format!("invalid timestamp '{s}'")))
}

fn is_indexed_exact_term(s_lower: &str) -> bool {
    if s_lower.is_empty() || s_lower.len() > 64 {
        return false;
    }
    let bytes = s_lower.as_bytes();
    if bytes.iter().all(|b| b.is_ascii_alphanumeric()) {
        return true;
    }
    let valid_ident = bytes
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b':'));
    let has_alpha = bytes.iter().any(|b| b.is_ascii_alphabetic());
    let has_edge_sep = matches!(bytes.first(), Some(b'_' | b'-' | b'.' | b'/' | b':'))
        || matches!(bytes.last(), Some(b'_' | b'-' | b'.' | b'/' | b':'));
    valid_ident && has_alpha && !has_edge_sep && bytes.len() >= 3
}

const MAX_SEARCH_QUERY_BYTES: usize = 8 * 1024;
const MAX_PARSER_DEPTH: usize = 64;

fn build_text_matcher(raw: &str, force_phrase: bool) -> Result<TextMatch> {
    if raw.is_empty() {
        return Err(KuraError::InvalidInput("empty search term".into()));
    }
    let lower = lower_like_duckdb(raw);
    if force_phrase {
        return Ok(TextMatch::Phrase(lower));
    }
    if lower.starts_with('*') && lower.ends_with('*') && lower.len() >= 3 {
        let inner = &lower[1..lower.len() - 1];
        if !inner.is_empty() && !inner.contains('*') {
            if inner.len() <= 64 && inner.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return Ok(TextMatch::Infix(inner.to_string()));
            }
            // Non-ASCII or separator-containing infix (e.g. `*café*`, `*b&rate*`, >64B):
            // route through phrase candidate+verification for 100% exactness!
            return Ok(TextMatch::Phrase(inner.to_string()));
        }
    }
    if let Some(prefix) = lower.strip_suffix('*') {
        if !prefix.is_empty() && !prefix.contains('*') && prefix.len() <= 64 {
            if prefix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
            {
                return Ok(TextMatch::Prefix(prefix.to_string()));
            }
            return Ok(TextMatch::Phrase(prefix.to_string()));
        }
    }
    if is_indexed_exact_term(&lower) {
        Ok(TextMatch::Exact(lower))
    } else {
        Ok(TextMatch::Phrase(lower))
    }
}

fn unquote_if_wrapped(s: &str) -> (&str, bool) {
    if s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
        (&s[1..s.len() - 1], true)
    } else {
        (s, false)
    }
}

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
    now_ms: i64,
    depth: usize,
}

impl Parser {
    fn enter_depth(&mut self) -> Result<()> {
        self.depth += 1;
        if self.depth > MAX_PARSER_DEPTH {
            return Err(KuraError::InvalidInput(format!(
                "search query nesting exceeds maximum depth {MAX_PARSER_DEPTH}"
            )));
        }
        Ok(())
    }

    fn leave_depth(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }

    fn next(&mut self) -> Option<Tok> {
        if self.pos < self.toks.len() {
            let t = self.toks[self.pos].clone();
            self.pos += 1;
            Some(t)
        } else {
            None
        }
    }

    fn parse_or(&mut self) -> Result<Expr> {
        let mut items = vec![self.parse_and()?];
        while matches!(self.peek(), Some(Tok::Or)) {
            self.next();
            items.push(self.parse_and()?);
        }
        if items.len() == 1 {
            Ok(items.pop().unwrap())
        } else {
            Ok(Expr::Or(items))
        }
    }

    fn parse_and(&mut self) -> Result<Expr> {
        let mut items = vec![self.parse_not()?];
        loop {
            match self.peek() {
                Some(Tok::And) => {
                    self.next();
                    items.push(self.parse_not()?);
                }
                Some(Tok::LParen | Tok::Not | Tok::Quoted(_) | Tok::Word(_)) => {
                    items.push(self.parse_not()?);
                }
                _ => break,
            }
        }
        if items.len() == 1 {
            Ok(items.pop().unwrap())
        } else {
            Ok(Expr::And(items))
        }
    }

    fn parse_not(&mut self) -> Result<Expr> {
        if matches!(self.peek(), Some(Tok::Not)) {
            self.next();
            self.enter_depth()?;
            let inner = self.parse_not()?;
            self.leave_depth();
            return Ok(Expr::Not(Box::new(inner)));
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        match self.next() {
            Some(Tok::LParen) => {
                self.enter_depth()?;
                let inner = self.parse_or()?;
                self.leave_depth();
                if !matches!(self.next(), Some(Tok::RParen)) {
                    return Err(KuraError::InvalidInput("missing closing ')' in search query".into()));
                }
                Ok(inner)
            }
            Some(Tok::Quoted(s)) => Ok(Expr::Text {
                scope: TextScope::All,
                matcher: build_text_matcher(&s, true)?,
            }),
            Some(Tok::Word(w)) => self.parse_word_clause(&w),
            Some(other) => Err(KuraError::InvalidInput(format!(
                "unexpected token {other:?} in search query"
            ))),
            None => Err(KuraError::InvalidInput("unexpected end of search query".into())),
        }
    }

    fn parse_word_clause(&self, word: &str) -> Result<Expr> {
        let lower_prefix = word.get(..6).unwrap_or("");
        let is_annot_prefixed = lower_prefix.eq_ignore_ascii_case("score.")
            || lower_prefix.eq_ignore_ascii_case("label.");
        let split = if is_annot_prefixed {
            // Allow colon-namespaced annotation keys (`label.swarm:user_frustrated:yes`,
            // `score.swarm:user_frustrated:>0.8`) AND quoted values containing colons
            // (`label.category:"billing:refund"`):
            // - If value is quoted (ends with `"`), split at the `:"` boundary.
            // - Otherwise split at the last colon.
            if word.ends_with('"') {
                word.find(":\"")
                    .map(|idx| (&word[..idx], &word[idx + 1..]))
            } else {
                word.rfind(':').map(|idx| (&word[..idx], &word[idx + 1..]))
            }
        } else {
            word.split_once(':')
        };
        if let Some((field_raw, val_raw)) = split {
            if val_raw.is_empty() && is_annot_prefixed {
                return Err(KuraError::InvalidInput(format!(
                    "missing value after ':' in '{word}'"
                )));
            }
            if !val_raw.is_empty() {
                let field_lower = field_raw.to_ascii_lowercase();
                let (val, was_quoted) = unquote_if_wrapped(val_raw);
                match field_lower.as_str() {
                    "prompt" => {
                        return Ok(Expr::Text {
                            scope: TextScope::Prompt,
                            matcher: build_text_matcher(val, was_quoted)?,
                        });
                    }
                    "completion" => {
                        return Ok(Expr::Text {
                            scope: TextScope::Completion,
                            matcher: build_text_matcher(val, was_quoted)?,
                        });
                    }
                    "tool" => {
                        return Ok(Expr::Text {
                            scope: TextScope::Tool,
                            matcher: build_text_matcher(val, was_quoted)?,
                        });
                    }
                    "error" => {
                        return Ok(Expr::And(vec![
                            Expr::MetaStr {
                                field: MetaStrField::Status,
                                value: "error".into(),
                            },
                            Expr::Text {
                                scope: TextScope::All,
                                matcher: build_text_matcher(val, was_quoted)?,
                            },
                        ]));
                    }
                    "agent" => {
                        return Ok(Expr::MetaStr {
                            field: MetaStrField::Agent,
                            value: val.to_string(),
                        });
                    }
                    "status" => {
                        return Ok(Expr::MetaStr {
                            field: MetaStrField::Status,
                            value: val.to_string(),
                        });
                    }
                    "model" => {
                        return Ok(Expr::MetaStr {
                            field: MetaStrField::Model,
                            value: val.to_string(),
                        });
                    }
                    "provider" => {
                        return Ok(Expr::MetaStr {
                            field: MetaStrField::Provider,
                            value: val.to_string(),
                        });
                    }
                    "tool_name" => {
                        return Ok(Expr::MetaStr {
                            field: MetaStrField::ToolName,
                            value: val.to_string(),
                        });
                    }
                    "span_type" => {
                        return Ok(Expr::MetaStr {
                            field: MetaStrField::SpanType,
                            value: val.to_string(),
                        });
                    }
                    "name" => {
                        return Ok(Expr::MetaStr {
                            field: MetaStrField::Name,
                            value: val.to_string(),
                        });
                    }
                    "duration" => {
                        let (op, num) = parse_cmp_prefix(val);
                        let ms = parse_duration_ms(num)?;
                        return Ok(Expr::MetaNum {
                            field: MetaNumField::DurationMs,
                            op,
                            value: ms,
                        });
                    }
                    "start" => {
                        let (op, num) = parse_cmp_prefix(val);
                        let ts = parse_timestamp_ms(num, self.now_ms)?;
                        return Ok(Expr::MetaNum {
                            field: MetaNumField::StartMs,
                            op,
                            value: ts,
                        });
                    }
                    "tokens" => {
                        let (op, num) = parse_cmp_prefix(val);
                        let v: i64 = num
                            .parse()
                            .map_err(|_| KuraError::InvalidInput(format!("invalid tokens '{val}'")))?;
                        return Ok(Expr::MetaNum {
                            field: MetaNumField::TotalTokens,
                            op,
                            value: v,
                        });
                    }
                    "input_tokens" => {
                        let (op, num) = parse_cmp_prefix(val);
                        let v: i64 = num.parse().map_err(|_| {
                            KuraError::InvalidInput(format!("invalid input_tokens '{val}'"))
                        })?;
                        return Ok(Expr::MetaNum {
                            field: MetaNumField::InputTokens,
                            op,
                            value: v,
                        });
                    }
                    "output_tokens" => {
                        let (op, num) = parse_cmp_prefix(val);
                        let v: i64 = num.parse().map_err(|_| {
                            KuraError::InvalidInput(format!("invalid output_tokens '{val}'"))
                        })?;
                        return Ok(Expr::MetaNum {
                            field: MetaNumField::OutputTokens,
                            op,
                            value: v,
                        });
                    }
                    "cost" => {
                        let (op, num) = parse_cmp_prefix(val);
                        let v: f64 = num
                            .parse()
                            .map_err(|_| KuraError::InvalidInput(format!("invalid cost '{val}'")))?;
                        if !v.is_finite() {
                            return Err(KuraError::InvalidInput(format!("invalid cost '{val}'")));
                        }
                        return Ok(Expr::MetaCost { op, value: v });
                    }
                    other if other.starts_with("attr.") && other.len() > 5 => {
                        return Ok(Expr::AttrEq {
                            path_lower: other[5..].to_string(),
                            val_lower: lower_like_duckdb(val),
                        });
                    }
                    other if other.starts_with("score.") && other.len() > 6 => {
                        let (op, num) = parse_cmp_prefix(val);
                        let v: f64 = num.parse().map_err(|_| {
                            KuraError::InvalidInput(format!("invalid score '{val}'"))
                        })?;
                        if !v.is_finite() {
                            return Err(KuraError::InvalidInput(format!("invalid score '{val}'")));
                        }
                        return Ok(Expr::ScoreCmp {
                            key_lower: other[6..].to_string(),
                            op,
                            value: v,
                        });
                    }
                    "label" => {
                        return Ok(Expr::AnnotationLabel(lower_like_duckdb(val)));
                    }
                    other if other.starts_with("label.") && other.len() > 6 => {
                        return Ok(Expr::AnnotationKeyLabel {
                            key_lower: other[6..].to_string(),
                            label_lower: lower_like_duckdb(val),
                        });
                    }
                    "has" if val.eq_ignore_ascii_case("annotation")
                        || val.eq_ignore_ascii_case("annotations")
                        || val.eq_ignore_ascii_case("score") =>
                    {
                        return Ok(Expr::HasAnnotation);
                    }
                    _ => {}
                }
            }
        }
        Ok(Expr::Text {
            scope: TextScope::All,
            matcher: build_text_matcher(word, false)?,
        })
    }
}

/// Parse a search query; errors name the offending token and show a valid form (`mcp_hints.rs`).
pub(crate) fn parse_query(q: &str, now_ms: i64) -> Result<Expr> {
    parse_query_inner(q, now_ms).map_err(|e| crate::mcp_hints::search_hint(q, e))
}

fn parse_query_inner(q: &str, now_ms: i64) -> Result<Expr> {
    if q.len() > MAX_SEARCH_QUERY_BYTES {
        return Err(KuraError::InvalidInput(format!(
            "search query length {} exceeds {MAX_SEARCH_QUERY_BYTES}-byte limit",
            q.len()
        )));
    }
    let trimmed = q.trim();
    if trimmed.is_empty() {
        return Ok(Expr::MatchAll);
    }
    let toks = tokenize(trimmed)?;
    if toks.is_empty() {
        return Ok(Expr::MatchAll);
    }
    let mut parser = Parser {
        toks,
        pos: 0,
        now_ms,
        depth: 0,
    };
    let expr = parser.parse_or()?;
    if parser.pos < parser.toks.len() {
        return Err(KuraError::InvalidInput(format!(
            "unexpected trailing token {:?} in search query",
            parser.toks[parser.pos]
        )));
    }
    Ok(expr)
}

pub(crate) fn validate_group_by(group_by: &str) -> Result<()> {
    match group_by {
        "agent" | "status" | "model" | "provider" | "tool_name" | "tool" | "span_type" => Ok(()),
        other => Err(KuraError::InvalidInput(format!(
            "unsupported group_by '{other}' (expected agent, status, model, provider, tool_name, or span_type)"
        ))),
    }
}

/// True if this query relies on FTS v3 features (field-prefixed terms, JSON `attr.*` terms,
/// or compound identifiers containing separators) that legacy v1/v2 runs cannot answer accurately.
pub(crate) fn expr_requires_v3_fts(expr: &Expr) -> bool {
    match expr {
        Expr::AttrEq { .. } => true,
        Expr::Text { scope, matcher } => {
            if *scope != TextScope::All {
                return true;
            }
            match matcher {
                TextMatch::Exact(s) | TextMatch::Prefix(s) => {
                    !s.bytes().all(|b| b.is_ascii_alphanumeric())
                }
                _ => false,
            }
        }
        Expr::Not(inner) => expr_requires_v3_fts(inner),
        Expr::And(items) | Expr::Or(items) => items.iter().any(expr_requires_v3_fts),
        _ => false,
    }
}

/// Check if a run's `[min_start_ms, max_start_ms]` can possibly match top-level time bounds.
pub(crate) fn run_may_match_time_bounds(expr: &Expr, min_start_ms: i64, max_start_ms: i64) -> bool {
    match expr {
        Expr::MetaNum {
            field: MetaNumField::StartMs,
            op,
            value,
        } => match op {
            CmpOp::Eq => min_start_ms <= *value && *value <= max_start_ms,
            CmpOp::Gt => max_start_ms > *value,
            CmpOp::Gte => max_start_ms >= *value,
            CmpOp::Lt => min_start_ms < *value,
            CmpOp::Lte => min_start_ms <= *value,
        },
        Expr::And(items) => items
            .iter()
            .all(|e| run_may_match_time_bounds(e, min_start_ms, max_start_ms)),
        _ => true,
    }
}

pub(crate) fn expr_needs_cols(expr: &Expr) -> bool {
    match expr {
        Expr::MetaStr { .. }
        | Expr::MetaNum { .. }
        | Expr::MetaCost { .. }
        | Expr::ScoreCmp { .. }
        | Expr::AnnotationLabel(_)
        | Expr::AnnotationKeyLabel { .. }
        | Expr::HasAnnotation => true,
        Expr::Not(inner) => expr_needs_cols(inner),
        Expr::And(items) | Expr::Or(items) => items.iter().any(expr_needs_cols),
        _ => false,
    }
}

pub(crate) fn expr_needs_annotations(expr: &Expr) -> bool {
    match expr {
        Expr::ScoreCmp { .. }
        | Expr::AnnotationLabel(_)
        | Expr::AnnotationKeyLabel { .. }
        | Expr::HasAnnotation => true,
        Expr::Not(inner) => expr_needs_annotations(inner),
        Expr::And(items) | Expr::Or(items) => items.iter().any(expr_needs_annotations),
        _ => false,
    }
}

/// Which wide text columns must be projected if any `maybe` (phrase) rows require text verification.
pub(crate) fn expr_verify_columns(expr: &Expr) -> (bool, bool, bool) {
    match expr {
        Expr::Text {
            scope,
            matcher: TextMatch::Phrase(_),
        } => match scope {
            TextScope::All => (true, true, true),
            TextScope::Prompt => (true, false, false),
            TextScope::Completion => (false, true, false),
            TextScope::Tool => (false, false, true),
        },
        Expr::Not(inner) => expr_verify_columns(inner),
        Expr::And(items) | Expr::Or(items) => {
            let mut acc = (false, false, false);
            for item in items {
                let (p, c, t) = expr_verify_columns(item);
                acc.0 |= p;
                acc.1 |= c;
                acc.2 |= t;
            }
            acc
        }
        _ => (false, false, false),
    }
}

/// Extract the best positive text needle for centering snippets in returned search hits.
pub(crate) fn primary_snippet_needle(expr: &Expr) -> String {
    match expr {
        Expr::Text { matcher, .. } => match matcher {
            TextMatch::Phrase(s)
            | TextMatch::Exact(s)
            | TextMatch::Prefix(s)
            | TextMatch::Infix(s) => s.clone(),
        },
        Expr::And(items) | Expr::Or(items) => {
            for item in items {
                let s = primary_snippet_needle(item);
                if !s.is_empty() {
                    return s;
                }
            }
            String::new()
        }
        _ => String::new(),
    }
}

/// 3-valued bitmap evaluation result for one run:
/// - `surely`: rows guaranteed to match without touching Parquet text.
/// - `maybe`: rows that MIGHT match (disjoint from `surely`) and require exact text verification.
/// - `resolved`: exact residual AST where every non-phrase leaf is already collapsed to its exact
///   `RoaringBitmap`, so verifying a `maybe` row ONLY ever needs the Parquet text column(s) of
///   the `Phrase` leaves!
pub(crate) struct EvalBits {
    pub surely: RoaringBitmap,
    pub maybe: RoaringBitmap,
    pub resolved: ResolvedExpr,
}

pub(crate) enum ResolvedExpr {
    Exact(RoaringBitmap),
    Phrase {
        scope: TextScope,
        phrase_lower: String,
    },
    Not(Box<ResolvedExpr>),
    And(Vec<ResolvedExpr>),
    Or(Vec<ResolvedExpr>),
}

/// Classify phrase fragments so interior words (bounded by non-alnum on both sides inside the
/// phrase, e.g. `"cannot"`, `"help"`, `"with"` in `"I cannot help with that"`) use O(len) exact
/// FST lookups and the trailing word uses an O(matches) prefix lookup — 100% sound (zero false
/// negatives) while avoiding full-dictionary scans on 100k-word corpora!
enum PhraseFragKind {
    Exact(String),
    Prefix(String),
    Infix(String),
}

fn classify_phrase_fragments(phrase_lower: &str) -> Vec<PhraseFragKind> {
    let bytes = phrase_lower.as_bytes();
    let mut raw: Vec<(usize, usize)> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && !bytes[i].is_ascii_alphanumeric() {
            i += 1;
        }
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphanumeric() {
            i += 1;
        }
        if i > start {
            raw.push((start, i));
        }
    }
    let has_long = raw.iter().any(|&(s, e)| e - s >= 2);
    let mut out = Vec::new();
    for (s, e) in raw {
        let tok = &phrase_lower[s..e];
        if has_long && tok.len() < 2 {
            continue;
        }
        if tok.len() > 64 {
            out.push(PhraseFragKind::Infix(tok[..64].to_string()));
            continue;
        }
        let left_bounded = s > 0;
        let right_bounded = e < bytes.len();
        if left_bounded && right_bounded {
            out.push(PhraseFragKind::Exact(tok.to_string()));
        } else if left_bounded {
            out.push(PhraseFragKind::Prefix(tok.to_string()));
        } else {
            out.push(PhraseFragKind::Infix(tok.to_string()));
        }
    }
    // Evaluate cheap exact lookups first, then prefix, then infix (skip infix if we already have >= 2 exact/prefix!).
    out.sort_by_key(|k| match k {
        PhraseFragKind::Exact(s) => (0u8, usize::MAX - s.len()),
        PhraseFragKind::Prefix(s) => (1u8, usize::MAX - s.len()),
        PhraseFragKind::Infix(s) => (2u8, usize::MAX - s.len()),
    });
    let cheap_count = out
        .iter()
        .filter(|k| matches!(k, PhraseFragKind::Exact(_) | PhraseFragKind::Prefix(_)))
        .count();
    if cheap_count >= 2 {
        out.retain(|k| !matches!(k, PhraseFragKind::Infix(_)));
    }
    out
}

fn expr_cost_rank(expr: &Expr) -> u8 {
    match expr {
        Expr::MetaStr { .. } | Expr::MetaNum { .. } | Expr::MetaCost { .. } => 0,
        Expr::AttrEq { .. } => 1,
        Expr::Text {
            matcher: TextMatch::Exact(_),
            ..
        } => 2,
        Expr::Text {
            matcher: TextMatch::Prefix(_),
            ..
        } => 3,
        Expr::Text {
            matcher: TextMatch::Phrase(_),
            ..
        } => 4,
        Expr::Text {
            matcher: TextMatch::Infix(_),
            ..
        } => 5,
        _ => 4,
    }
}

fn universe_bitmap(row_count: u32) -> RoaringBitmap {
    let mut u = RoaringBitmap::new();
    u.insert_range(0..row_count);
    u
}

fn eval_meta_str(cols: &ColsSidecar, field: MetaStrField, value: &str) -> RoaringBitmap {
    let val_lower = value.to_ascii_lowercase();
    let mut bm = RoaringBitmap::new();
    match field {
        MetaStrField::Agent => {
            let matches: HashSet<u16> = cols
                .agent_dict
                .iter()
                .enumerate()
                .filter(|(_, s)| s.to_ascii_lowercase() == val_lower)
                .map(|(i, _)| i as u16)
                .collect();
            for (ord, &id) in cols.agent_ids.iter().enumerate() {
                if matches.contains(&id) {
                    bm.insert(ord as u32);
                }
            }
        }
        MetaStrField::Status => {
            let matches: HashSet<u16> = cols
                .status_dict
                .iter()
                .enumerate()
                .filter(|(_, s)| s.to_ascii_lowercase() == val_lower)
                .map(|(i, _)| i as u16)
                .collect();
            for (ord, &id) in cols.status_ids.iter().enumerate() {
                if matches.contains(&id) {
                    bm.insert(ord as u32);
                }
            }
        }
        MetaStrField::Model => {
            let matches: HashSet<u16> = cols
                .model_dict
                .iter()
                .enumerate()
                .filter(|(_, s)| !s.is_empty() && s.to_ascii_lowercase() == val_lower)
                .map(|(i, _)| i as u16)
                .collect();
            for (ord, &id) in cols.model_ids.iter().enumerate() {
                if matches.contains(&id) {
                    bm.insert(ord as u32);
                }
            }
        }
        MetaStrField::Provider => {
            let matches: HashSet<u16> = cols
                .provider_dict
                .iter()
                .enumerate()
                .filter(|(_, s)| !s.is_empty() && s.to_ascii_lowercase() == val_lower)
                .map(|(i, _)| i as u16)
                .collect();
            for (ord, &id) in cols.provider_ids.iter().enumerate() {
                if matches.contains(&id) {
                    bm.insert(ord as u32);
                }
            }
        }
        MetaStrField::ToolName => {
            let matches: HashSet<u16> = cols
                .tool_dict
                .iter()
                .enumerate()
                .filter(|(_, s)| !s.is_empty() && s.to_ascii_lowercase() == val_lower)
                .map(|(i, _)| i as u16)
                .collect();
            for (ord, &id) in cols.tool_ids.iter().enumerate() {
                if matches.contains(&id) {
                    bm.insert(ord as u32);
                }
            }
        }
        MetaStrField::SpanType => {
            let matches: HashSet<u16> = cols
                .span_type_dict
                .iter()
                .enumerate()
                .filter(|(_, s)| s.to_ascii_lowercase() == val_lower)
                .map(|(i, _)| i as u16)
                .collect();
            for (ord, &id) in cols.span_type_ids.iter().enumerate() {
                if matches.contains(&id) {
                    bm.insert(ord as u32);
                }
            }
        }
        MetaStrField::Name => {
            let matches: HashSet<u32> = cols
                .name_dict
                .iter()
                .enumerate()
                .filter(|(_, s)| s.to_ascii_lowercase() == val_lower)
                .map(|(i, _)| i as u32)
                .collect();
            for (ord, &id) in cols.name_ids.iter().enumerate() {
                if matches.contains(&id) {
                    bm.insert(ord as u32);
                }
            }
        }
    }
    bm
}

fn eval_meta_num(cols: &ColsSidecar, field: MetaNumField, op: CmpOp, value: i64) -> RoaringBitmap {
    let mut bm = RoaringBitmap::new();
    match field {
        MetaNumField::DurationMs => {
            for (ord, &d) in cols.duration_ms.iter().enumerate() {
                if op.eval_i64(d, value) {
                    bm.insert(ord as u32);
                }
            }
        }
        MetaNumField::StartMs => {
            for (ord, &t) in cols.start_time_ms.iter().enumerate() {
                if op.eval_i64(t, value) {
                    bm.insert(ord as u32);
                }
            }
        }
        MetaNumField::TotalTokens => {
            for ord in 0..cols.input_tokens.len() {
                let tot = i64::from(cols.input_tokens[ord]) + i64::from(cols.output_tokens[ord]);
                if op.eval_i64(tot, value) {
                    bm.insert(ord as u32);
                }
            }
        }
        MetaNumField::InputTokens => {
            for (ord, &t) in cols.input_tokens.iter().enumerate() {
                if op.eval_i64(i64::from(t), value) {
                    bm.insert(ord as u32);
                }
            }
        }
        MetaNumField::OutputTokens => {
            for (ord, &t) in cols.output_tokens.iter().enumerate() {
                if op.eval_i64(i64::from(t), value) {
                    bm.insert(ord as u32);
                }
            }
        }
    }
    bm
}

fn eval_meta_cost(cols: &ColsSidecar, op: CmpOp, value: f64) -> RoaringBitmap {
    let mut bm = RoaringBitmap::new();
    for (ord, &c) in cols.cost_usd.iter().enumerate() {
        if op.eval_f64(c, value) {
            bm.insert(ord as u32);
        }
    }
    bm
}

/// Pre-parsed annotation record built once per search query so ULIDs and lowercased keys/labels
/// are not re-parsed on every run x predicate evaluation. Supports trace, span, and thread targets.
#[derive(Clone, Debug)]
pub(crate) struct ParsedAnnotation {
    pub trace_id: Option<TraceId>,
    pub span_hash: Option<u64>,
    pub thread_id: Option<String>,
    pub key_lower: String,
    pub score: Option<f64>,
    pub label_lower: Option<String>,
}

pub(crate) fn parse_annotations_once(anns: &[Annotation]) -> Vec<ParsedAnnotation> {
    let mut out = Vec::with_capacity(anns.len());
    for a in anns {
        let trace_id = a
            .trace_id
            .as_deref()
            .and_then(|s| TraceId::parse(s).ok());
        let thread_id = a
            .thread_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        if trace_id.is_none() && thread_id.is_none() {
            continue;
        }
        let span_hash = a
            .span_id
            .as_deref()
            .and_then(|s| SpanId::parse(s).ok())
            .map(hash_span_id64);
        out.push(ParsedAnnotation {
            trace_id,
            span_hash,
            thread_id,
            key_lower: a.key.to_ascii_lowercase(),
            score: a.score,
            label_lower: a.label.as_deref().map(lower_like_duckdb),
        });
    }
    out
}

fn eval_annotation_predicate(
    routes: Option<&RoutesSidecar>,
    cols: Option<&ColsSidecar>,
    annotations: &[ParsedAnnotation],
    pred: impl Fn(&ParsedAnnotation) -> bool,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    let Some(routes) = routes else {
        return Ok(bm);
    };
    let mut trace_wide: HashSet<TraceId> = HashSet::new();
    let mut thread_wide: HashSet<&str> = HashSet::new();
    let mut span_specific: std::collections::HashMap<TraceId, HashSet<u64>> =
        std::collections::HashMap::new();
    for a in annotations {
        if !pred(a) {
            continue;
        }
        if let (Some(tid), Some(sh)) = (a.trace_id, a.span_hash) {
            span_specific.entry(tid).or_default().insert(sh);
        } else if let Some(tid) = a.trace_id {
            // Most-specific scope wins: a trace annotation carrying `thread_id` as metadata
            // must NOT leak onto unrelated traces in that thread.
            trace_wide.insert(tid);
        } else if let Some(ref th) = a.thread_id {
            thread_wide.insert(th.as_str());
        }
    }
    for tid in &trace_wide {
        if let Ok(pos) = routes.traces.binary_search_by_key(tid, |(t, _)| *t) {
            for &(lo, hi) in &routes.traces[pos].1 {
                for ord in lo..hi {
                    bm.insert(ord);
                }
            }
        }
    }
    for th in &thread_wide {
        if let Ok(pos) = routes
            .threads
            .binary_search_by(|(t, _, _)| t.as_str().cmp(*th))
        {
            let (_, lo, hi) = &routes.threads[pos];
            for ord in *lo..*hi {
                bm.insert(ord);
            }
        }
    }
    if !span_specific.is_empty() {
        let Some(cols) = cols.filter(|c| c.has_tree_cols) else {
            return Err(KuraError::InvalidInput(
                "legacy runs require POST /v1/compact before running span-level annotation search".into(),
            ));
        };
        for (tid, hashes) in &span_specific {
            if let Ok(pos) = routes.traces.binary_search_by_key(tid, |(t, _)| *t) {
                for &(lo, hi) in &routes.traces[pos].1 {
                    for ord in lo..hi {
                        if let Some(&sh) = cols.span_hash.get(ord as usize) {
                            if hashes.contains(&sh) {
                                bm.insert(ord);
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(bm)
}

/// Evaluate `expr` over one run using FTS v3 bitmaps, `ColsSidecar`, and optional annotations,
/// returning exact `(surely, maybe)` row bitmaps with zero Parquet reads.
pub(crate) async fn eval_expr_in_run(
    io: &RunIo,
    run: &RunRef,
    fts: &FtsIndex,
    cols: Option<&ColsSidecar>,
    routes: Option<&RoutesSidecar>,
    annotations: &[ParsedAnnotation],
    expr: &Expr,
) -> Result<EvalBits> {
    Box::pin(async move {
        let row_count = fts.row_count();
        match expr {
            Expr::MatchAll => {
                let all = universe_bitmap(row_count);
                Ok(EvalBits {
                    resolved: ResolvedExpr::Exact(all.clone()),
                    surely: all,
                    maybe: RoaringBitmap::new(),
                })
            }
            Expr::Text { scope, matcher } => {
                let fields = scope.field_bytes();
                let need_field_verify = !fts.is_field_prefixed() && *scope != TextScope::All;
                match matcher {
                    TextMatch::Exact(term) => {
                        let refs = fts.lookup_exact_refs(fields, term)?;
                        let bm = fetch_postings_union(io, run, fts, &refs).await?;
                        if need_field_verify {
                            Ok(EvalBits {
                                surely: RoaringBitmap::new(),
                                maybe: bm,
                                resolved: ResolvedExpr::Phrase {
                                    scope: *scope,
                                    phrase_lower: term.clone(),
                                },
                            })
                        } else {
                            Ok(EvalBits {
                                resolved: ResolvedExpr::Exact(bm.clone()),
                                surely: bm,
                                maybe: RoaringBitmap::new(),
                            })
                        }
                    }
                    TextMatch::Prefix(prefix) => {
                        let refs = fts.lookup_prefix_refs(fields, prefix)?;
                        let bm = fetch_postings_union(io, run, fts, &refs).await?;
                        if need_field_verify {
                            Ok(EvalBits {
                                surely: RoaringBitmap::new(),
                                maybe: bm,
                                resolved: ResolvedExpr::Phrase {
                                    scope: *scope,
                                    phrase_lower: prefix.clone(),
                                },
                            })
                        } else {
                            Ok(EvalBits {
                                resolved: ResolvedExpr::Exact(bm.clone()),
                                surely: bm,
                                maybe: RoaringBitmap::new(),
                            })
                        }
                    }
                    TextMatch::Infix(needle) => {
                        let refs = fts.lookup_infix_refs(fields, needle)?;
                        let bm = fetch_postings_union(io, run, fts, &refs).await?;
                        if need_field_verify {
                            Ok(EvalBits {
                                surely: RoaringBitmap::new(),
                                maybe: bm,
                                resolved: ResolvedExpr::Phrase {
                                    scope: *scope,
                                    phrase_lower: needle.clone(),
                                },
                            })
                        } else {
                            Ok(EvalBits {
                                resolved: ResolvedExpr::Exact(bm.clone()),
                                surely: bm,
                                maybe: RoaringBitmap::new(),
                            })
                        }
                    }
                    TextMatch::Phrase(phrase) => {
                        let frags = classify_phrase_fragments(phrase);
                        let mut iter = frags.iter();
                        let Some(first) = iter.next() else {
                            return Ok(EvalBits {
                                surely: RoaringBitmap::new(),
                                maybe: universe_bitmap(row_count),
                                resolved: ResolvedExpr::Phrase {
                                    scope: *scope,
                                    phrase_lower: phrase.clone(),
                                },
                            });
                        };
                        let lookup_frag = |f: &PhraseFragKind| -> Result<Vec<_>> {
                            match f {
                                PhraseFragKind::Exact(t) => fts.lookup_exact_refs(fields, t),
                                PhraseFragKind::Prefix(p) => fts.lookup_prefix_refs(fields, p),
                                PhraseFragKind::Infix(n) => fts.lookup_infix_refs(fields, n),
                            }
                        };
                        let refs = lookup_frag(first)?;
                        let mut acc = fetch_postings_union(io, run, fts, &refs).await?;
                        for frag in iter {
                            if acc.is_empty() {
                                break;
                            }
                            let next_refs = lookup_frag(frag)?;
                            let next = fetch_postings_union(io, run, fts, &next_refs).await?;
                            acc &= next;
                        }
                        Ok(EvalBits {
                            surely: RoaringBitmap::new(),
                            maybe: acc,
                            resolved: ResolvedExpr::Phrase {
                                scope: *scope,
                                phrase_lower: phrase.clone(),
                            },
                        })
                    }
                }
            }
            Expr::AttrEq {
                path_lower,
                val_lower,
            } => {
                if !fts.is_field_prefixed() {
                    return Ok(EvalBits {
                        surely: RoaringBitmap::new(),
                        maybe: RoaringBitmap::new(),
                        resolved: ResolvedExpr::Exact(RoaringBitmap::new()),
                    });
                }
                let term = format!("{path_lower}={val_lower}");
                let refs = fts.lookup_exact_refs(&[FIELD_ATTR], &term)?;
                let bm = fetch_postings_union(io, run, fts, &refs).await?;
                Ok(EvalBits {
                    resolved: ResolvedExpr::Exact(bm.clone()),
                    surely: bm,
                    maybe: RoaringBitmap::new(),
                })
            }
            Expr::MetaStr { field, value } => {
                let bm = cols
                    .map(|c| eval_meta_str(c, *field, value))
                    .unwrap_or_default();
                Ok(EvalBits {
                    resolved: ResolvedExpr::Exact(bm.clone()),
                    surely: bm,
                    maybe: RoaringBitmap::new(),
                })
            }
            Expr::MetaNum { field, op, value } => {
                let bm = cols
                    .map(|c| eval_meta_num(c, *field, *op, *value))
                    .unwrap_or_default();
                Ok(EvalBits {
                    resolved: ResolvedExpr::Exact(bm.clone()),
                    surely: bm,
                    maybe: RoaringBitmap::new(),
                })
            }
            Expr::MetaCost { op, value } => {
                let bm = cols
                    .map(|c| eval_meta_cost(c, *op, *value))
                    .unwrap_or_default();
                Ok(EvalBits {
                    resolved: ResolvedExpr::Exact(bm.clone()),
                    surely: bm,
                    maybe: RoaringBitmap::new(),
                })
            }
            Expr::ScoreCmp {
                key_lower,
                op,
                value,
            } => {
                let target = *value;
                let cmp = *op;
                let bm = eval_annotation_predicate(routes, cols, annotations, |a| {
                    if a.key_lower != *key_lower {
                        return false;
                    }
                    let Some(s) = a.score else {
                        return false;
                    };
                    match cmp {
                        CmpOp::Eq => (s - target).abs() < 1e-9,
                        CmpOp::Gt => s > target,
                        CmpOp::Gte => s >= target,
                        CmpOp::Lt => s < target,
                        CmpOp::Lte => s <= target,
                    }
                })?;
                Ok(EvalBits {
                    resolved: ResolvedExpr::Exact(bm.clone()),
                    surely: bm,
                    maybe: RoaringBitmap::new(),
                })
            }
            Expr::AnnotationLabel(lbl) => {
                let bm = eval_annotation_predicate(routes, cols, annotations, |a| {
                    a.label_lower.as_deref() == Some(lbl.as_str())
                })?;
                Ok(EvalBits {
                    resolved: ResolvedExpr::Exact(bm.clone()),
                    surely: bm,
                    maybe: RoaringBitmap::new(),
                })
            }
            Expr::AnnotationKeyLabel {
                key_lower,
                label_lower,
            } => {
                let bm = eval_annotation_predicate(routes, cols, annotations, |a| {
                    a.key_lower == *key_lower
                        && a.label_lower.as_deref() == Some(label_lower.as_str())
                })?;
                Ok(EvalBits {
                    resolved: ResolvedExpr::Exact(bm.clone()),
                    surely: bm,
                    maybe: RoaringBitmap::new(),
                })
            }
            Expr::HasAnnotation => {
                let bm = eval_annotation_predicate(routes, cols, annotations, |_| true)?;
                Ok(EvalBits {
                    resolved: ResolvedExpr::Exact(bm.clone()),
                    surely: bm,
                    maybe: RoaringBitmap::new(),
                })
            }
            Expr::Not(inner) => {
                let sub = eval_expr_in_run(io, run, fts, cols, routes, annotations, inner).await?;
                let mut surely = universe_bitmap(row_count);
                surely -= &sub.surely;
                surely -= &sub.maybe;
                Ok(EvalBits {
                    surely,
                    maybe: sub.maybe,
                    resolved: ResolvedExpr::Not(Box::new(sub.resolved)),
                })
            }
            Expr::And(items) => {
                // Evaluate cheapest exact/metadata/attr leaves first so empty intersections
                // short-circuit before running expensive phrase or infix scans.
                let mut order: Vec<usize> = (0..items.len()).collect();
                order.sort_by_key(|&idx| expr_cost_rank(&items[idx]));

                let mut surely = universe_bitmap(row_count);
                let mut maybe = RoaringBitmap::new();
                let mut resolved_items = Vec::with_capacity(items.len());
                for idx in order {
                    let sub =
                        eval_expr_in_run(io, run, fts, cols, routes, annotations, &items[idx])
                            .await?;
                    let cur_all = &surely | &maybe;
                    let sub_all = &sub.surely | &sub.maybe;
                    let next_surely = &surely & &sub.surely;
                    let mut next_maybe = cur_all & sub_all;
                    next_maybe -= &next_surely;
                    surely = next_surely;
                    maybe = next_maybe;
                    resolved_items.push(sub.resolved);
                    if surely.is_empty() && maybe.is_empty() {
                        break;
                    }
                }
                Ok(EvalBits {
                    surely,
                    maybe,
                    resolved: ResolvedExpr::And(resolved_items),
                })
            }
            Expr::Or(items) => {
                let mut surely = RoaringBitmap::new();
                let mut maybe = RoaringBitmap::new();
                let mut resolved_items = Vec::with_capacity(items.len());
                for item in items {
                    let sub =
                        eval_expr_in_run(io, run, fts, cols, routes, annotations, item).await?;
                    surely |= &sub.surely;
                    maybe |= &sub.maybe;
                    resolved_items.push(sub.resolved);
                }
                maybe -= &surely;
                Ok(EvalBits {
                    surely,
                    maybe,
                    resolved: ResolvedExpr::Or(resolved_items),
                })
            }
        }
    })
    .await
}

/// Evaluate exact residual AST on ONE `maybe` row ordinal. Every non-phrase leaf (`attr.*`,
/// metadata, exact terms, prefixes) is already resolved to an O(1) `RoaringBitmap` lookup!
pub(crate) fn verify_row_resolved(
    expr: &ResolvedExpr,
    row_ord: u32,
    prompt_lower: Option<&str>,
    comp_lower: Option<&str>,
    tool_lower: Option<&str>,
) -> bool {
    match expr {
        ResolvedExpr::Exact(bm) => bm.contains(row_ord),
        ResolvedExpr::Phrase {
            scope,
            phrase_lower,
        } => match scope {
            TextScope::Prompt => prompt_lower.is_some_and(|h| h.contains(phrase_lower.as_str())),
            TextScope::Completion => comp_lower.is_some_and(|h| h.contains(phrase_lower.as_str())),
            TextScope::Tool => tool_lower.is_some_and(|h| h.contains(phrase_lower.as_str())),
            TextScope::All => {
                prompt_lower.is_some_and(|h| h.contains(phrase_lower.as_str()))
                    || comp_lower.is_some_and(|h| h.contains(phrase_lower.as_str()))
                    || tool_lower.is_some_and(|h| h.contains(phrase_lower.as_str()))
            }
        },
        ResolvedExpr::Not(inner) => {
            !verify_row_resolved(inner, row_ord, prompt_lower, comp_lower, tool_lower)
        }
        ResolvedExpr::And(items) => items
            .iter()
            .all(|e| verify_row_resolved(e, row_ord, prompt_lower, comp_lower, tool_lower)),
        ResolvedExpr::Or(items) => items
            .iter()
            .any(|e| verify_row_resolved(e, row_ord, prompt_lower, comp_lower, tool_lower)),
    }
}

/// Group-by value for a row ordinal from `ColsSidecar` (defaults to `agent`).
pub(crate) fn row_group_key(cols: Option<&ColsSidecar>, group_by: &str, row_ord: u32) -> Option<String> {
    let c = cols?;
    let ord = row_ord as usize;
    let s = match group_by {
        "agent" => c.agent_dict.get(c.agent_ids[ord] as usize)?.as_str(),
        "status" => c.status_dict.get(c.status_ids[ord] as usize)?.as_str(),
        "model" => c.model_dict.get(c.model_ids[ord] as usize)?.as_str(),
        "provider" => c.provider_dict.get(c.provider_ids[ord] as usize)?.as_str(),
        "tool_name" | "tool" => c.tool_dict.get(c.tool_ids[ord] as usize)?.as_str(),
        "span_type" => c.span_type_dict.get(c.span_type_ids[ord] as usize)?.as_str(),
        _ => c.agent_dict.get(c.agent_ids[ord] as usize)?.as_str(),
    };
    if s.is_empty() {
        Some("(none)".into())
    } else {
        Some(s.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_boolean_phrases_wildcards_ranges_and_json_attrs() {
        let now = 1_800_000_000_000i64;
        let q = r#"completion:"I cannot help with that" AND (rate_limit_exceeded OR timeo*) AND NOT status:ok AND duration:>30s AND start:>now-24h AND attr.customer.tier:enterprise"#;
        let expr = parse_query(q, now).unwrap();
        assert!(expr_needs_cols(&expr));
        assert_eq!(expr_verify_columns(&expr), (false, true, false));
        assert_eq!(primary_snippet_needle(&expr), "i cannot help with that");
        assert!(run_may_match_time_bounds(&expr, now - 10_000, now));
        assert!(!run_may_match_time_bounds(
            &expr,
            now - 10 * 86_400_000,
            now - 2 * 86_400_000
        ));
    }
}
