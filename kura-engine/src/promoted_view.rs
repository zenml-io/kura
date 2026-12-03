//! Promoted attribute columns in the generated DuckDB `kura_spans` view
//! (`GET /v1/duckdb/view.sql`).
//!
//! Each promoted attribute becomes one typed view column named `attr.<path>`. Runs written with
//! the attribute promoted carry a real Parquet column; older runs (or runs written with another
//! promoted list) do not, so the view reads all runs with `union_by_name = true` (missing columns
//! read as NULL) and fills those rows from `attributes_json`:
//!
//! `COALESCE("attr.p", <value of p in attributes_json, typed like the column>)`
//!
//! The JSON fallback ([`json_fallback`]) replays `promoted_attrs::lookup` in DuckDB SQL: keys
//! match ASCII case-insensitively, flat (`"a.b"`), nested (`{"a": {"b": ...}}`), and partly
//! dotted key chains all resolve, `_events` is skipped, and when several key chains reach the
//! path the first scalar in sorted key order wins. One known difference: DuckDB cannot read an
//! object with a repeated key (`{"a": 1, "a": 2}`, possible only in raw `attributes_json` sent to
//! `POST /v1/ingest`) as a map, so the view returns NULL where `lookup` takes the last copy. If live runs promoted one path with different
//! types (an `f64` run next to an `i64` run), `union_by_name` would coerce the Parquet columns to
//! one type and lose values (`1.5` -> `2`, `9007199254740993` -> a nearby double), so the view
//! then ignores the stored columns for that path and reads every row through the fallback. With
//! no promoted attributes configured and none in any live run, the view SQL is exactly the
//! pre-promotion SQL.

use futures::{stream, StreamExt, TryStreamExt};

use crate::dedup::{duckdb_spans_select_with, runs_by_commit_order};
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

/// JSON types that are never a resolved value (`lookup` only returns numbers, strings, bools).
const NOT_SCALAR: &str = "('NULL', 'ARRAY', 'OBJECT')";

/// DuckDB expression for the raw JSON value `promoted_attrs::lookup` finds at `path` in
/// `attributes_json` (NULL when none). It walks one key level per path segment, carrying a list
/// of candidate states `{o: key positions so far, v: JSON value, r: rest of the path, d: done}`;
/// at each level the object's keys are sorted (byte order, like `serde_json`'s map), and a key
/// that equals the rest of the path (ASCII case-insensitively) on a scalar finishes a candidate,
/// while a key equal to a dotted prefix of it descends. The winner is the finished candidate with
/// the smallest key positions, which is exactly the depth-first order `lookup` searches in.
fn json_walker(path: &str) -> String {
    let mut states = format!("[{{'o': []::INTEGER[], 'v': attributes_json::JSON, 'r': '{path}', 'd': false}}]");
    for k in 0..path.split('.').count() {
        let (s, e, i, x) = (format!("s{k}"), format!("e{k}"), format!("i{k}"), format!("x{k}"));
        // Non-ASCII keys (`strlen` bytes != `length` chars) never match an ASCII path, and must
        // not reach `lower()`, whose Unicode rules map some of them to ASCII (the Kelvin sign).
        let child = format!(
            "CASE WHEN {e}.key = '_events' OR strlen({e}.key) <> length({e}.key) THEN NULL \
             WHEN lower({e}.key) = {s}.r THEN CASE WHEN json_type({e}.value) NOT IN {NOT_SCALAR} THEN \
             {{'o': list_append({s}.o, {i}), 'v': {e}.value, 'r': '', 'd': true}} END \
             WHEN starts_with({s}.r, lower({e}.key) || '.') THEN \
             {{'o': list_append({s}.o, {i}), 'v': {e}.value, 'r': {s}.r[length({e}.key) + 2:], 'd': false}} END"
        );
        let expand = format!(
            "list_filter(list_transform(list_sort(map_entries(TRY_CAST({s}.v AS MAP(VARCHAR, JSON)))), \
             lambda {e}, {i}: {child}), lambda {x}: {x} IS NOT NULL)"
        );
        states = format!("flatten(list_transform({states}, lambda {s}: CASE WHEN {s}.d THEN [{s}] ELSE {expand} END))");
    }
    format!("list_sort(list_filter({states}, lambda f: f.d))[1].v")
}

/// DuckDB expression reading attribute `path` of the declared type from `attributes_json`, with
/// the same typing rule as the promoted Parquet column (wrong JSON type or invalid JSON -> NULL).
pub(crate) fn json_fallback(path: &str, ty: PromotedType) -> String {
    let (types, value) = match ty {
        PromotedType::F64 => ("'BIGINT', 'UBIGINT', 'DOUBLE'", "CAST(v AS DOUBLE)"),
        PromotedType::I64 => ("'BIGINT', 'UBIGINT'", "TRY_CAST(v AS BIGINT)"),
        PromotedType::Bool => ("'BOOLEAN'", "CAST(v AS BOOLEAN)"),
        PromotedType::String => ("'VARCHAR'", "json_extract_string(v, '$')"),
    };
    // `list_transform([x], lambda v: ...)[1]` binds the walker's result to `v` so it runs once.
    format!(
        "CASE WHEN json_valid(attributes_json) THEN list_transform([{}], \
         lambda v: CASE WHEN json_type(v) IN ({types}) THEN {value} END)[1] END",
        json_walker(path)
    )
}

/// `,\n  CAST(NULL AS <type>) AS "attr.<path>"` for each configured attribute (empty-view SQL).
pub(crate) fn empty_columns(configured: &PromotedAttrs) -> String {
    configured
        .iter()
        .map(|a| format!(",\n  CAST(NULL AS {}) AS \"{}\"", sql_type(a.ty), a.column_name()))
        .collect()
}

/// One promoted column of a spans view: the attribute, whether any live run stored a Parquet
/// column for its path, and whether those stored columns can be read (every run that stored the
/// path stored it with the view's type; otherwise every row reads the JSON fallback).
pub(crate) struct ViewAttr {
    pub attr: PromotedAttr,
    pub stored_any: bool,
    pub use_stored: bool,
}

/// The promoted columns of a spans view over `live_runs`: the configured list first, then
/// attributes that only live runs promoted (typed as the newest run that promoted them). Shared by
/// the DuckDB view SQL below and the embedded SQL `kura_spans` table (`sql_views.rs`).
pub(crate) async fn view_attrs(io: &RunIo, live_runs: &[RunRef], configured: &PromotedAttrs) -> Result<Vec<ViewAttr>> {
    // One `cols` sidecar per live run (RAM-cached after the first query that read it), newest
    // commit first so an attribute no one configured takes the newest run's type.
    let futs: Vec<_> = runs_by_commit_order(live_runs).into_iter().rev().map(|r| load_cols(io, r)).collect();
    let loaded: Vec<_> = stream::iter(futs).buffered(16).try_collect().await?;
    // Every (path, type) pair any live run stored, in first-seen (newest-run-first) order.
    let mut in_runs: Vec<PromotedAttr> = Vec::new();
    for cols in loaded.iter().flatten() {
        for a in cols.promoted.attrs() {
            if !in_runs.contains(a) {
                in_runs.push(a.clone());
            }
        }
    }
    let mut attrs: Vec<PromotedAttr> = configured.iter().cloned().collect();
    for a in &in_runs {
        if !attrs.iter().any(|b| b.path == a.path) {
            attrs.push(a.clone());
        }
    }
    Ok(attrs
        .into_iter()
        .map(|attr| {
            let stored: Vec<PromotedType> = in_runs.iter().filter(|b| b.path == attr.path).map(|b| b.ty).collect();
            let use_stored = !stored.is_empty() && stored.iter().all(|&t| t == attr.ty);
            ViewAttr { stored_any: !stored.is_empty(), use_stored, attr }
        })
        .collect())
}

/// The `SELECT` body of the spans view over `uris` (see `dedup::duckdb_spans_select_with`), adding one
/// typed column per promoted attribute (see [`view_attrs`]).
pub(crate) async fn spans_select(
    io: &RunIo,
    live_runs: &[RunRef],
    configured: &PromotedAttrs,
    uris: &[String],
    repeats: bool,
) -> Result<String> {
    let mut exclude = Vec::new();
    let mut extra = Vec::new();
    for v in view_attrs(io, live_runs, configured).await? {
        let col = v.attr.column_name();
        let fallback = json_fallback(&v.attr.path, v.attr.ty);
        if v.stored_any {
            // Stored columns are dropped from `*` either way; the view re-adds the column below.
            exclude.push(format!("\"{col}\""));
        }
        if v.use_stored {
            extra.push(format!("COALESCE(\"{col}\", {fallback}) AS \"{col}\""));
        } else {
            extra.push(format!("{fallback} AS \"{col}\""));
        }
    }
    Ok(duckdb_spans_select_with(uris, repeats, !exclude.is_empty(), &exclude, &extra))
}
