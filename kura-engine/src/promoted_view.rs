//! Promoted attribute columns in the generated DuckDB `kura_spans` view
//! (`GET /v1/duckdb/view.sql`).
//!
//! Each promoted attribute becomes one typed view column named `attr.<path>`. Runs written with
//! the attribute promoted carry a real Parquet column; older runs (or runs written with another
//! promoted list) do not, so the view reads all runs with `union_by_name = true` (missing columns
//! read as NULL) and fills those rows from `attributes_json`:
//!
//! `COALESCE(TRY_CAST("attr.p" AS DOUBLE), <value of p in attributes_json, when it is a number>)`
//!
//! The DuckDB fallback matches the exact (lowercase) key spelling in nested (`$."a"."b"`) or flat
//! (`$."a.b"`) form; Kura's own lookup also ignores key case. With no promoted attributes
//! configured and none in any live run, the view SQL is exactly the pre-promotion SQL.

use futures::{stream, StreamExt, TryStreamExt};

use crate::dedup::duckdb_spans_select_with;
use crate::model::Result;
use crate::promoted_attrs::{PromotedAttr, PromotedAttrs, PromotedType};
use crate::run::{load_cols, RunRef};
use crate::store::RunIo;

fn sql_type(ty: PromotedType) -> &'static str {
    match ty {
        PromotedType::F64 => "DOUBLE",
        PromotedType::I64 => "BIGINT",
        PromotedType::Bool => "BOOLEAN",
        PromotedType::String => "VARCHAR",
    }
}

/// DuckDB expression reading attribute `path` of the declared type from `attributes_json`, with
/// the same typing rule as the promoted Parquet column (wrong JSON type or invalid JSON -> NULL).
pub(crate) fn json_fallback(path: &str, ty: PromotedType) -> String {
    let one = |p: &str| {
        let (types, value) = match ty {
            PromotedType::F64 => ("'BIGINT', 'UBIGINT', 'DOUBLE'", format!("CAST(json_extract(attributes_json, {p}) AS DOUBLE)")),
            PromotedType::I64 => ("'BIGINT', 'UBIGINT'", format!("TRY_CAST(json_extract(attributes_json, {p}) AS BIGINT)")),
            PromotedType::Bool => ("'BOOLEAN'", format!("CAST(json_extract(attributes_json, {p}) AS BOOLEAN)")),
            PromotedType::String => ("'VARCHAR'", format!("json_extract_string(attributes_json, {p})")),
        };
        format!("CASE WHEN json_type(attributes_json, {p}) IN ({types}) THEN {value} END")
    };
    let flat = one(&format!("'$.\"{path}\"'"));
    let inner = if path.contains('.') {
        let nested: Vec<String> = path.split('.').map(|s| format!("\"{s}\"")).collect();
        format!("COALESCE({}, {flat})", one(&format!("'$.{}'", nested.join("."))))
    } else {
        flat
    };
    format!("CASE WHEN json_valid(attributes_json) THEN {inner} END")
}

/// `,\n  CAST(NULL AS <type>) AS "attr.<path>"` for each configured attribute (empty-view SQL).
pub(crate) fn empty_columns(configured: &PromotedAttrs) -> String {
    configured
        .iter()
        .map(|a| format!(",\n  CAST(NULL AS {}) AS \"{}\"", sql_type(a.ty), a.column_name()))
        .collect()
}

/// The `SELECT` body of the spans view over `uris` (see `dedup::duckdb_spans_select_with`), adding one
/// typed column per promoted attribute: the configured list first, then attributes that only
/// older live runs promoted (typed as the run that promoted them).
pub(crate) async fn spans_select(
    io: &RunIo,
    live_runs: &[RunRef],
    configured: &PromotedAttrs,
    uris: &[String],
    repeats: bool,
) -> Result<String> {
    // One `cols` sidecar per live run (RAM-cached after the first query that read it).
    let futs: Vec<_> = live_runs.iter().map(|r| load_cols(io, r)).collect();
    let loaded: Vec<_> = stream::iter(futs).buffered(16).try_collect().await?;
    let mut in_runs: Vec<PromotedAttr> = Vec::new();
    for cols in loaded.iter().flatten() {
        for a in cols.promoted.attrs() {
            if !in_runs.iter().any(|b| b.path == a.path) {
                in_runs.push(a.clone());
            }
        }
    }
    let mut attrs: Vec<PromotedAttr> = configured.iter().cloned().collect();
    attrs.extend(in_runs.iter().filter(|a| !attrs.iter().any(|b| b.path == a.path)).cloned().collect::<Vec<_>>());
    let mut exclude = Vec::new();
    let mut extra = Vec::new();
    for a in &attrs {
        let col = a.column_name();
        let fallback = json_fallback(&a.path, a.ty);
        if in_runs.iter().any(|b| b.path == a.path) {
            exclude.push(format!("\"{col}\""));
            extra.push(format!("COALESCE(TRY_CAST(\"{col}\" AS {}), {fallback}) AS \"{col}\"", sql_type(a.ty)));
        } else {
            extra.push(format!("{fallback} AS \"{col}\""));
        }
    }
    Ok(duckdb_spans_select_with(uris, repeats, !exclude.is_empty(), &exclude, &extra))
}
