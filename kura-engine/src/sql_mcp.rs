//! MCP `kura_sql` (`--features sql`): `POST /v1/sql` for agents, within `max_bytes`.
//!
//! The answer is a list of rows, so it uses the same rules as the other list tools
//! (`mcp_lists::list_page`): it stops at the last row that fits `max_bytes` and returns a
//! `next_cursor` that resumes right after that row. JSON pages carry `columns` and one array per
//! row; compact pages are a tab-separated table whose cells are escaped (`mcp_budget::cell`) and
//! whose NULLs are written `\N` (a literal `\N` string escapes to `\\N`), so only lines starting
//! with the answer's marker are structure. The tool is registered only in `sql` builds, so an
//! agent talking to a default build never sees a tool it cannot use.

use serde_json::{json, Value};

use crate::engine::Kura;
use crate::mcp_budget::{cell, compact_banner, Budget, Format};
use crate::mcp_hints::parse_args;
use crate::mcp_lists::{cols_line, end_line, list_page, nonce_for, Keep};
use crate::mcp_spans::{json_foot, json_head};
use crate::sql::sql_cursor;
use crate::sql_http::SqlRequest;

/// `kura_sql` tool definition.
pub(crate) fn tool_definition() -> Value {
    json!({
        "name": "kura_sql",
        "description": "Run ONE read-only SQL SELECT (DataFusion, DuckDB-like dialect) over the tables kura_spans (one row per span: trace_id, span_id, parent_span_id, thread_id, turn_index, agent, name, span_type, status, model, provider, tool_name, start_time_ms, end_time_ms, arrival_time_ms, input_tokens, output_tokens, cost_usd, prompt, completion, tool_io_text, attributes_json, plus typed attr.<path> columns for promoted attributes), kura_traces, kura_threads and kura_annotations (effective latest-wins scores and labels: id, trace_id, span_id, thread_id, key, score, label, comment, source, created_at_ms). Use it for joins, window functions, HAVING, CASE buckets and computed metrics that the typed tools cannot express. kura_attr_f64/kura_attr_i64/kura_attr_bool/kura_attr_str(attributes_json, 'path') read one attribute. Quote dotted column names: \"attr.retrieval.latency_ms\". Rows stop at `limit` or `max_bytes`; resend the same sql with next_cursor for more (add ORDER BY for stable pages).",
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "sql": { "type": "string", "description": "One SELECT statement, e.g. SELECT agent, count(*) AS n FROM kura_spans WHERE status = 'error' GROUP BY agent ORDER BY n DESC" },
                "limit": { "type": "integer", "minimum": 1, "maximum": 1000, "default": 100 },
                "cursor": { "type": "string", "description": "next_cursor from the previous page; resend the same sql with it." }
            },
            "required": ["sql"]
        }
    })
}

/// One compact row: strings escaped by `mcp_budget::cell`, NULL as a bare `\N` (never produced by
/// escaping, which turns a literal backslash into `\\`), everything else as JSON text.
fn compact_row(r: &[Value]) -> String {
    let cells: Vec<String> = r
        .iter()
        .map(|v| match v {
            Value::Null => "\\N".into(),
            Value::String(s) => cell(s),
            other => cell(&other.to_string()),
        })
        .collect();
    format!("{}\n", cells.join("\t"))
}

/// `kura_sql` within the budget.
pub(crate) async fn tool(engine: &Kura, args: Value, b: Budget) -> Result<String, String> {
    let req: SqlRequest = parse_args("kura_sql", args)?;
    let resp = engine.sql_with_cap(&req, b.max_bytes, true).await.map_err(|e| e.to_string())?;
    let nonce = nonce_for(&resp);
    let next = |k: usize| -> Option<String> {
        if k < resp.rows.len() { sql_cursor(&req.sql, resp.row_offset + k).ok() } else { resp.next_cursor.clone() }
    };
    let head_text = match b.format {
        Format::Json => json_head(
            json!({"columns": resp.columns, "row_offset": resp.row_offset, "manifest_generation": resp.manifest_generation, "marker_nonce": nonce}),
            &[],
            "rows",
        ),
        Format::Compact => {
            let names: Vec<String> = resp.columns.iter().map(|c| cell(&c.name)).collect();
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            format!(
                "{}#{nonce} sql row_offset={} manifest_generation={}\n{}",
                compact_banner(&nonce),
                resp.row_offset,
                resp.manifest_generation,
                cols_line(&nonce, &names)
            )
        }
    };
    let items: Vec<String> = resp
        .rows
        .iter()
        .map(|r| match b.format {
            Format::Json => Value::Array(r.clone()).to_string(),
            Format::Compact => compact_row(r),
        })
        .collect();
    let foot = |k: usize| match b.format {
        Format::Json => {
            let n = next(k);
            json_foot(json!({"row_count": k, "has_more": n.is_some(), "next_cursor": n}))
        }
        Format::Compact => end_line(&nonce, "rows", k, &next(k)),
    };
    list_page(b, &nonce, &head_text, items, Keep { fields: &[], cells: 0 }, &foot)
}
