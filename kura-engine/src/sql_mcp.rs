//! MCP `kura_sql` (`--features sql`): `POST /v1/sql` for agents, within `max_bytes`.
//!
//! The answer is a list of rows, so it uses the same rules as the other list tools
//! (`mcp_lists::list_page`): it stops at the last row that fits `max_bytes` and returns a
//! `next_cursor` that resumes right after that row. JSON pages carry `columns` and one array per
//! row; compact pages are a tab-separated table whose cells are escaped (`mcp_budget::cell`) and
//! whose NULLs are written `\N` (a literal `\N` string escapes to `\\N`), so only lines starting
//! with the answer's marker are structure. A row is never shown with fewer cells than `columns`:
//! when one row alone does not fit, its text cells are cut (each cut marked with the answer's
//! marker), and when even that does not fit the answer is an error naming the ways out. When the
//! next offset would pass the SQL paging cap, the page has no cursor but says so (`notice`, or a
//! `paging_capped` end line). The tool is registered only in `sql` builds, so an
//! agent talking to a default build never sees a tool it cannot use.

use serde_json::{json, Value};

use crate::engine::Kura;
use crate::mcp_budget::{cell, compact_banner, head, Budget, Format};
use crate::mcp_hints::parse_args;
use crate::mcp_lists::{cols_line, end_line, list_page, nonce_for, Keep};
use crate::mcp_spans::{json_foot, json_head};
use crate::sql::{page_cursor, PAGING_CAP_NOTICE};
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

/// JSON row `r` within `room` bytes with every cell kept: text cells are cut to shorter and shorter
/// heads, each ending in a marked notice. `None` when even empty heads do not fit.
fn fit_json_row(r: &[Value], room: usize, nonce: &str) -> Option<String> {
    [4096, 1024, 256, 64, 16, 0].into_iter().find_map(|max| {
        let cut: Vec<Value> = r
            .iter()
            .map(|v| match v {
                Value::String(s) if s.len() > max.max(format!("[#{nonce} omitted {} bytes]", s.len()).len()) => {
                    let h = head(s, max);
                    Value::String(format!("{h}[#{nonce} omitted {} bytes]", s.len() - h.len()))
                }
                other => other.clone(),
            })
            .collect();
        let text = Value::Array(cut).to_string();
        (text.len() <= room).then_some(text)
    })
}

/// `kura_sql` within the budget.
pub(crate) async fn tool(engine: &Kura, args: Value, b: Budget) -> Result<String, String> {
    let req: SqlRequest = parse_args("kura_sql", args)?;
    let resp = engine.sql_with_cap(&req, b.max_bytes, true).await.map_err(|e| e.to_string())?;
    let nonce = nonce_for(&resp);
    let next = |k: usize| -> Option<String> {
        if k < resp.rows.len() { page_cursor(&req.sql, resp.row_offset + k) } else { resp.next_cursor.clone() }
    };
    // More rows exist, but the next offset is past the paging cap, so there is no cursor.
    let capped = |k: usize| (k < resp.rows.len() || resp.has_more) && next(k).is_none();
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
    let mut items: Vec<String> = resp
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
            let mut foot = json!({"row_count": k, "has_more": n.is_some() || capped(k), "next_cursor": n});
            if capped(k) {
                foot["notice"] = json!(PAGING_CAP_NOTICE);
            }
            json_foot(foot)
        }
        Format::Compact if capped(k) => format!("#{nonce} end rows={k} paging_capped (no next_cursor: {PAGING_CAP_NOTICE})\n"),
        Format::Compact => end_line(&nonce, "rows", k, &next(k)),
    };
    if b.format == Format::Json && !items.is_empty() {
        let room = b.max_bytes.saturating_sub(head_text.len() + foot(1).len());
        if items[0].len() > room {
            items[0] = fit_json_row(&resp.rows[0], room, &nonce).ok_or_else(|| {
                format!(
                    "max_bytes {} is too small to show one row of {} columns, even with every text cell cut; use format \"compact\", select fewer columns, or raise max_bytes",
                    b.max_bytes,
                    resp.columns.len()
                )
            })?;
        }
    }
    list_page(b, &nonce, &head_text, items, Keep { fields: &[], cells: 0 }, &foot)
}
