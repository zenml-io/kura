//! Read-only single-`SELECT` check for `POST /v1/sql` and `kura_sql`, run BEFORE planning.
//!
//! The text is parsed with DataFusion's own parser in the DuckDB dialect (the dialect the query
//! is later planned with). It must be exactly one statement, and that statement must be a query
//! (`SELECT`, `WITH ... SELECT`, `VALUES`, set operations). Everything else is a `400` with the
//! statement kind named: `INSERT`, `UPDATE`, `DELETE`, `DROP`, `CREATE`, `ALTER`, `COPY`, `SET`,
//! `SHOW`, `EXPLAIN`, `PREPARE`, `EXECUTE`, `ATTACH`, `CREATE EXTERNAL TABLE`, ...
//!
//! Inside the query a visitor also rejects `SELECT ... INTO` (creates a table), data-changing
//! subqueries, relations written as file paths or URLs (`FROM '/etc/passwd'`), and table
//! functions other than `generate_series` / `range` / `unnest` (`read_parquet(...)`).
//!
//! This is the first of two locks. The second is the session itself (`sql_views.rs`): it plans
//! with DDL, DML and statements disabled, registers no file or URL tables, and its only object
//! store is the pinned snapshot store, so a query that slipped past this check still could not
//! read or write anything else.

use std::ops::ControlFlow;

use datafusion::sql::parser::{DFParser, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{Query, SetExpr, Statement, TableFactor, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::DuckDbDialect;

use crate::model::{KuraError, Result};

/// Longest accepted SQL text.
pub(crate) const MAX_SQL_TEXT_BYTES: usize = 64 * 1024;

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

/// Reject `sql` unless it is exactly one read-only query (see the module docs).
pub(crate) fn check_select(sql: &str) -> Result<()> {
    if sql.trim().trim_matches(';').trim().is_empty() {
        return Err(bad("sql is empty; send one SELECT statement, e.g. {\"sql\": \"SELECT count(*) FROM kura_spans\"}"));
    }
    if sql.len() > MAX_SQL_TEXT_BYTES {
        return Err(bad(format!("sql is {} bytes; the limit is {MAX_SQL_TEXT_BYTES}", sql.len())));
    }
    let mut stmts = DFParser::parse_sql_with_dialect(sql, &DuckDbDialect {}).map_err(|e| bad(format!("SQL parse error: {e}")))?;
    if stmts.len() != 1 {
        return Err(bad(format!("send exactly one SQL statement (got {}); remove the extra `;`-separated statements", stmts.len())));
    }
    let only_select = |what: String| bad(format!("only read-only SELECT queries are allowed (got {what})"));
    match stmts.pop_front() {
        Some(DfStatement::Statement(stmt)) => match *stmt {
            Statement::Query(q) => check_query_tree(&q),
            other => Err(only_select(kind(&other))),
        },
        Some(DfStatement::CreateExternalTable(_)) => Err(only_select("CREATE EXTERNAL TABLE".into())),
        Some(DfStatement::CopyTo(_)) => Err(only_select("COPY".into())),
        Some(DfStatement::Explain(_)) => Err(only_select("EXPLAIN".into())),
        None => Err(bad("sql is empty")),
    }
}

struct ReadOnly;

impl Visitor for ReadOnly {
    type Break = String;

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<String> {
        check_set_expr(&q.body)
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

fn check_set_expr(body: &SetExpr) -> ControlFlow<String> {
    match body {
        SetExpr::Select(s) if s.into.is_some() => ControlFlow::Break("SELECT ... INTO creates a table and is not allowed".into()),
        SetExpr::Insert(_) | SetExpr::Update(_) => ControlFlow::Break("data-changing subqueries are not allowed".into()),
        SetExpr::SetOperation { left, right, .. } => {
            check_set_expr(left)?;
            check_set_expr(right)
        }
        _ => ControlFlow::Continue(()),
    }
}

fn check_query_tree(q: &Query) -> Result<()> {
    match q.visit(&mut ReadOnly) {
        ControlFlow::Break(msg) => Err(bad(msg)),
        ControlFlow::Continue(()) => Ok(()),
    }
}
