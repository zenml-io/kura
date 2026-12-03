//! Read-only single-`SELECT` check for `POST /v1/sql` and `kura_sql`, run BEFORE planning.
//!
//! The text is parsed with DataFusion's own parser in the DuckDB dialect (the dialect the query
//! is later planned with). It must be exactly one statement, and that statement must be a
//! `SELECT` (`WITH ... SELECT` and `UNION` / `INTERSECT` / `EXCEPT` of `SELECT`s included; a bare
//! `VALUES (...)` or `TABLE t` is not a `SELECT`). Everything else is a `400` with the statement
//! kind named: `INSERT`, `UPDATE`, `DELETE`, `DROP`, `CREATE`, `ALTER`, `COPY`, `SET`, `SHOW`,
//! `EXPLAIN`, `PREPARE`, `EXECUTE`, `ATTACH`, `CREATE EXTERNAL TABLE`, ...
//!
//! Inside the query a visitor also rejects `SELECT ... INTO` (creates a table), data-changing
//! subqueries, relations written as file paths or URLs (`FROM '/etc/passwd'`), and table
//! functions other than `generate_series` / `range` / `unnest` (`read_parquet(...)`).
//!
//! **Size limits, so no query can overflow a thread's stack.** The parser builds `1 + 1 + ... + 1`
//! and `SELECT 1 UNION ALL SELECT 1 ...` in a loop, but the result is a tree as deep as the chain
//! is long, and everything after the parser (this visitor, DataFusion's planner, evaluating the
//! expression, even freeing the tree) walks it recursively, one stack frame per level. 32,000
//! terms crashed the whole process with a stack overflow. So, in this order:
//! 1. The text is tokenized (a loop, no recursion) and may hold at most [`MAX_SQL_TOKENS`] tokens,
//!    which caps how deep any tree parsed from it can be.
//! 2. The parser's own nesting limit (50) caps parentheses, subqueries and function arguments.
//! 3. The visitor measures each operator chain with an explicit stack before descending into it:
//!    at most [`MAX_EXPR_DEPTH`] chained operators, and at most [`MAX_SET_OPERANDS`] `SELECT`s
//!    joined by `UNION` / `INTERSECT` / `EXCEPT`.
//! 4. The check runs on the `kura-sql` threads, which have a large stack (`sql_cancel.rs`), and
//!    DataFusion's planner grows its stack on demand (`recursive_protection`).
//!
//! It also counts calls to the functions that build large values from small inputs (`repeat`,
//! `lpad`, `range`, ...; `sql_limits.rs` caps each call): at most
//! [`crate::sql_limits::MAX_GENERATOR_CALLS`] per query, so the caps add up to a bounded total.
//!
//! This is the first of two locks. The second is the session itself (`sql_views.rs`): it plans
//! with DDL, DML and statements disabled, registers no file or URL tables, and its only object
//! store is the pinned snapshot store, so a query that slipped past this check still could not
//! read or write anything else.

use std::ops::ControlFlow;

use datafusion::sql::parser::{DFParser, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{Expr, Query, SetExpr, Statement, TableFactor, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::DuckDbDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

use crate::model::{KuraError, Result};
use crate::sql_limits::{is_generator, MAX_GENERATOR_CALLS};

/// Longest accepted SQL text.
pub(crate) const MAX_SQL_TEXT_BYTES: usize = 64 * 1024;
/// Most tokens (words, numbers, operators, punctuation; not spaces or comments) in one query.
pub(crate) const MAX_SQL_TOKENS: usize = 4096;
/// Longest chain of operators applied to one another (`a + b + c` is 2), counted across
/// parentheses. Use `IN (...)` instead of long `OR` chains.
pub(crate) const MAX_EXPR_DEPTH: usize = 256;
/// Most `SELECT`s one `UNION` / `INTERSECT` / `EXCEPT` chain may join.
pub(crate) const MAX_SET_OPERANDS: usize = 128;

/// Table functions a query may call (they generate rows; none reads storage).
const ALLOWED_TABLE_FUNCTIONS: [&str; 3] = ["generate_series", "range", "unnest"];

fn bad(msg: impl Into<String>) -> KuraError {
    KuraError::InvalidInput(msg.into())
}

/// First keyword(s) of a statement, for error messages (`INSERT`, `CREATE TABLE`, ...).
fn kind(stmt: &impl std::fmt::Display) -> String {
    let text = stmt.to_string();
    let words: Vec<&str> = text.split_whitespace().take(2).collect();
    match words.as_slice() {
        [a, b] if matches!(a.to_ascii_uppercase().as_str(), "CREATE" | "DROP" | "ALTER") => format!("{a} {b}").to_ascii_uppercase(),
        [a, ..] => a.to_ascii_uppercase(),
        [] => "empty".into(),
    }
}

const EMPTY: &str = "sql is empty; send one SELECT statement, e.g. {\"sql\": \"SELECT count(*) FROM kura_spans\"}";

/// Count the tokens of `sql` that are neither whitespace, comments nor `;` (step 1 of the module
/// docs). Stops counting just past the cap.
fn count_tokens(sql: &str) -> Result<usize> {
    let tokens = Tokenizer::new(&DuckDbDialect {}, sql).tokenize().map_err(|e| bad(format!("SQL parse error: {e}")))?;
    Ok(tokens.iter().filter(|t| !matches!(t, Token::Whitespace(_) | Token::SemiColon | Token::EOF)).take(MAX_SQL_TOKENS + 1).count())
}

/// Reject `sql` unless it is exactly one read-only query (see the module docs).
pub(crate) fn check_select(sql: &str) -> Result<()> {
    if sql.len() > MAX_SQL_TEXT_BYTES {
        return Err(bad(format!("sql is {} bytes; the limit is {MAX_SQL_TEXT_BYTES}", sql.len())));
    }
    match count_tokens(sql)? {
        0 => return Err(bad(EMPTY)),
        n if n > MAX_SQL_TOKENS => {
            return Err(bad(format!(
                "sql has more than {MAX_SQL_TOKENS} tokens; shorten the query (use IN (...) instead of long OR chains, or fewer UNION branches)"
            )))
        }
        _ => {}
    }
    let mut stmts = DFParser::parse_sql_with_dialect(sql, &DuckDbDialect {}).map_err(|e| bad(format!("SQL parse error: {e}")))?;
    if stmts.len() != 1 {
        return Err(bad(format!("send exactly one SQL statement (got {}); remove the extra `;`-separated statements", stmts.len())));
    }
    let only_select = |what: String| bad(format!("only read-only SELECT queries are allowed (got {what})"));
    match stmts.pop_front() {
        Some(DfStatement::Statement(stmt)) => match *stmt {
            Statement::Query(q) => {
                if let Some(what) = not_a_select(&q.body) {
                    return Err(only_select(what.into()));
                }
                check_query_tree(&q)
            }
            other => Err(only_select(kind(&other))),
        },
        Some(DfStatement::CreateExternalTable(_)) => Err(only_select("CREATE EXTERNAL TABLE".into())),
        Some(DfStatement::CopyTo(_)) => Err(only_select("COPY".into())),
        Some(DfStatement::Explain(_)) => Err(only_select("EXPLAIN".into())),
        None => Err(bad(EMPTY)),
    }
}

/// The top-level query body is a `SELECT` or a set operation of `SELECT`s; anything else is
/// named (`VALUES`, `TABLE`). Walks set operations with an explicit stack.
fn not_a_select(body: &SetExpr) -> Option<&'static str> {
    let mut stack = vec![body];
    while let Some(b) = stack.pop() {
        match b {
            SetExpr::Select(_) => {}
            SetExpr::Query(q) => stack.push(&q.body),
            SetExpr::SetOperation { left, right, .. } => stack.extend([left.as_ref(), right.as_ref()]),
            SetExpr::Values(_) => return Some("VALUES"),
            SetExpr::Table(_) => return Some("TABLE"),
            SetExpr::Insert(_) | SetExpr::Update(_) => return Some("a data-changing statement"),
        }
    }
    None
}

#[derive(Default)]
struct ReadOnly {
    generator_calls: usize,
}

impl Visitor for ReadOnly {
    type Break = String;

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<String> {
        check_set_expr(&q.body)
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<String> {
        if chain_depth_exceeds(e, MAX_EXPR_DEPTH) {
            return ControlFlow::Break(format!(
                "expression nests more than {MAX_EXPR_DEPTH} operators deep; use IN (...) instead of long OR chains, or split the computation"
            ));
        }
        if let Expr::Function(f) = e {
            let name = f.name.0.last().map(|p| p.to_string().trim_matches('"').to_ascii_lowercase()).unwrap_or_default();
            if is_generator(&name) {
                self.generator_calls += 1;
                if self.generator_calls > MAX_GENERATOR_CALLS {
                    return ControlFlow::Break(format!(
                        "at most {MAX_GENERATOR_CALLS} calls to value-building functions (repeat, lpad, rpad, range, generate_series, array_repeat, array_resize) per query"
                    ));
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<String> {
        let TableFactor::Table { name, args, .. } = t else {
            return ControlFlow::Continue(());
        };
        let parts: Vec<String> = name.0.iter().map(|p| p.to_string()).collect();
        let joined = parts.join(".");
        if parts.iter().any(|p| p.starts_with('\'') || p.contains('/') || p.contains('\\') || p.contains(':')) {
            return ControlFlow::Break(format!(
                "file and URL reads are not allowed ({joined}); query the kura_spans, kura_traces, kura_threads and kura_annotations tables"
            ));
        }
        if args.is_some() {
            let func = parts.last().map(|p| p.trim_matches('"').to_ascii_lowercase()).unwrap_or_default();
            if !ALLOWED_TABLE_FUNCTIONS.contains(&func.as_str()) {
                return ControlFlow::Break(format!(
                    "table function {joined}(...) is not available; allowed table functions: {}",
                    ALLOWED_TABLE_FUNCTIONS.join(", ")
                ));
            }
        }
        ControlFlow::Continue(())
    }
}

/// True when `e` holds a chain of more than `limit` operators applied to one another. Walks only
/// the operator forms the parser builds in a loop (binary, unary, `IS ...`, `LIKE`, `BETWEEN`,
/// `IN (list)`, `::` casts, `[...]` access, `COLLATE`, `AT TIME ZONE`, parentheses) with an
/// explicit stack, so measuring a deep chain never recurses. Other expressions (function calls,
/// `CASE`, subqueries) end the chain; the visitor measures what is inside them separately.
fn chain_depth_exceeds(e: &Expr, limit: usize) -> bool {
    let mut stack = vec![(e, 0usize)];
    while let Some((e, d)) = stack.pop() {
        if d > limit {
            return true;
        }
        stack.extend(chain_children(e).into_iter().map(|c| (c, d + 1)));
    }
    false
}

/// The operands of `e` when it is one of the chain-building operator forms, else nothing.
fn chain_children(e: &Expr) -> Vec<&Expr> {
    match e {
        Expr::BinaryOp { left, right, .. } | Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => vec![left, right],
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => vec![a, b],
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } | Expr::SimilarTo { expr, pattern, .. } | Expr::RLike { expr, pattern, .. } => {
            vec![expr, pattern]
        }
        Expr::Between { expr, low, high, .. } => vec![expr, low, high],
        Expr::InList { expr, list, .. } => std::iter::once(expr.as_ref()).chain(list).collect(),
        Expr::AtTimeZone { timestamp, time_zone } => vec![timestamp, time_zone],
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::IsNormalized { expr, .. }
        | Expr::InSubquery { expr, .. }
        | Expr::CompoundFieldAccess { root: expr, .. }
        | Expr::JsonAccess { value: expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr) => vec![expr],
        _ => Vec::new(),
    }
}

/// Check one query body: no `SELECT ... INTO`, no data-changing parts, and at most
/// [`MAX_SET_OPERANDS`] operands in its set-operation chain. An explicit stack, not recursion:
/// `SELECT 1 UNION ALL SELECT 1 ...` is a left-deep tree as long as the chain.
fn check_set_expr(body: &SetExpr) -> ControlFlow<String> {
    let (mut stack, mut operands) = (vec![body], 0usize);
    while let Some(b) = stack.pop() {
        match b {
            SetExpr::Select(s) if s.into.is_some() => return ControlFlow::Break("SELECT ... INTO creates a table and is not allowed".into()),
            SetExpr::Insert(_) | SetExpr::Update(_) => return ControlFlow::Break("data-changing subqueries are not allowed".into()),
            SetExpr::SetOperation { left, right, .. } => stack.extend([left.as_ref(), right.as_ref()]),
            _ => {
                operands += 1;
                if operands > MAX_SET_OPERANDS {
                    return ControlFlow::Break(format!(
                        "more than {MAX_SET_OPERANDS} SELECTs joined by UNION / INTERSECT / EXCEPT; use fewer branches (e.g. one SELECT with IN (...) or CASE)"
                    ));
                }
            }
        }
    }
    ControlFlow::Continue(())
}

fn check_query_tree(q: &Query) -> Result<()> {
    match q.visit(&mut ReadOnly::default()) {
        ControlFlow::Break(msg) => Err(bad(msg)),
        ControlFlow::Continue(()) => Ok(()),
    }
}
