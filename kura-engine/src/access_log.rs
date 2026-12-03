//! Structured access log: one JSON line per request to a token-protected route, written to the
//! `kura::access` tracing target (on by default at `info`).
//!
//! A line records when, which token name, which route, the response status, and identifiers
//! picked from the path, query string and (for read routes) the JSON body: trace ids, thread
//! id, run id, the search expression, agent filter, annotation key, and MCP method/tool. Only
//! those named fields are copied; prompts, completions, tool I/O, attributes and any other
//! span payload are never read into the log. A value taken from the URL path always wins: a
//! query-string or body field with the same name never replaces it.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use axum::body::{Body, Bytes};
use axum::extract::{Query, Request};
use axum::http::{header, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use serde_json::{Map, Value};

use crate::auth::{Caller, Denial, Role};

/// tracing target for access-log lines.
pub const ACCESS_LOG_TARGET: &str = "kura::access";
const MAX_FIELD_BYTES: usize = 512;
const MAX_LOGGED_TRACE_IDS: usize = 50;
/// Request bodies larger than this are passed through without being parsed for log fields.
const MAX_INSPECTED_BODY_BYTES: usize = 1024 * 1024;

/// Extra destination for access-log lines (tests use it to capture exactly one server's lines,
/// independent of the process-wide tracing subscriber).
pub type AccessSink = Arc<Mutex<Vec<String>>>;

/// Request fields copied into the log, mapped to the log key they land under. Anything not
/// listed here is never logged.
const LOGGED_FIELDS: &[(&str, &str)] = &[
    ("q", "query"),
    ("trace_id", "trace_ids"),
    ("trace_a", "trace_ids"),
    ("trace_b", "trace_ids"),
    ("trace_ids", "trace_ids"),
    ("thread_id", "thread_id"),
    ("run_file", "run_id"),
    ("agent", "agent"),
    ("key", "annotation_key"),
    ("after", "feed_position"),
];

fn truncate(s: &str) -> String {
    if s.len() <= MAX_FIELD_BYTES {
        return s.to_owned();
    }
    let mut end = MAX_FIELD_BYTES;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

/// Identifiers gathered from one request.
#[derive(Default, Debug)]
pub struct Details {
    fields: Map<String, Value>,
    /// Log keys filled from the URL path; later sources may not touch them.
    from_path: HashSet<&'static str>,
}

impl Details {
    fn record_path(&mut self, field: &str, value: &str) {
        let Some((_, key)) = LOGGED_FIELDS.iter().find(|(f, _)| *f == field) else { return };
        self.record(field, &Value::String(value.to_owned()));
        self.from_path.insert(key);
    }

    fn record(&mut self, field: &str, value: &Value) {
        let Some((_, key)) = LOGGED_FIELDS.iter().find(|(f, _)| *f == field) else { return };
        if self.from_path.contains(key) {
            return;
        }
        let strings: Vec<&str> = match value {
            Value::String(s) => vec![s.as_str()],
            Value::Array(items) => items.iter().filter_map(Value::as_str).collect(),
            _ => return,
        };
        // A feed position is logged only once it parses, so arbitrary text never reaches the log.
        if *key == "feed_position" && !strings.first().is_some_and(|p| crate::changes::decode_position(Some(p)).is_ok()) {
            return;
        }
        if *key == "trace_ids" {
            let ids = self.fields.entry("trace_ids").or_insert_with(|| Value::Array(Vec::new()));
            if let Value::Array(ids) = ids {
                for s in strings {
                    if ids.len() < MAX_LOGGED_TRACE_IDS {
                        ids.push(Value::String(truncate(s)));
                    }
                }
            }
        } else if let Some(s) = strings.first() {
            self.fields.insert((*key).to_owned(), Value::String(truncate(s)));
        }
    }

    fn record_object(&mut self, obj: &Map<String, Value>) {
        for (k, v) in obj {
            self.record(k, v);
        }
    }

    fn record_body(&mut self, route: &str, body: &Value) {
        let Some(obj) = body.as_object() else { return };
        if route != "/mcp" {
            self.record_object(obj);
            return;
        }
        if let Some(m) = obj.get("method").and_then(Value::as_str) {
            self.fields.insert("mcp_method".into(), Value::String(truncate(m)));
        }
        let params = obj.get("params").and_then(Value::as_object);
        if let Some(tool) = params.and_then(|p| p.get("name")).and_then(Value::as_str) {
            self.fields.insert("mcp_tool".into(), Value::String(truncate(tool)));
        }
        if let Some(args) = params.and_then(|p| p.get("arguments")).and_then(Value::as_object) {
            self.record_object(args);
        }
    }
}

/// Pair `{name}` segments of the route template with the request path segments.
fn path_params<'a>(route: &'a str, path: &'a str) -> Vec<(&'a str, &'a str)> {
    route
        .split('/')
        .zip(path.split('/'))
        .filter_map(|(tpl, seg)| {
            let name = tpl.strip_prefix('{')?.strip_suffix('}')?;
            Some((name, seg))
        })
        .collect()
}

/// Gather log identifiers. For `POST` read routes the JSON body is read incrementally up to
/// [`MAX_INSPECTED_BODY_BYTES`] bytes and scanned for the fields in [`LOGGED_FIELDS`]. Bodies with
/// a `Content-Length` over that cap are passed through unread; chunked bodies that cross the cap
/// stop buffering immediately and stream the buffered prefix plus remaining body untouched.
pub async fn collect_details(
    req: Request,
    route: &str,
    needed: Role,
) -> Result<(Request, Details), (StatusCode, Details, Response)> {
    let mut details = Details::default();
    for (name, value) in path_params(route, req.uri().path()) {
        details.record_path(name, value);
    }
    if let Ok(Query(params)) = Query::<HashMap<String, String>>::try_from_uri(req.uri()) {
        for (k, v) in &params {
            details.record(k, &Value::String(v.clone()));
        }
    }
    if needed != Role::Read || req.method() != Method::POST {
        return Ok((req, details));
    }
    let declared_len = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if declared_len.is_some_and(|n| n > MAX_INSPECTED_BODY_BYTES as u64) {
        return Ok((req, details));
    }
    let (parts, body) = req.into_parts();
    let mut stream = body.into_data_stream();
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut total = 0usize;
    let mut exceeded = false;
    while let Some(item) = stream.next().await {
        match item {
            Ok(chunk) => {
                total = total.saturating_add(chunk.len());
                chunks.push(chunk);
                if total > MAX_INSPECTED_BODY_BYTES {
                    exceeded = true;
                    break;
                }
            }
            Err(err) => {
                let status = if err.to_string().contains("length limit exceeded") {
                    StatusCode::PAYLOAD_TOO_LARGE
                } else {
                    StatusCode::BAD_REQUEST
                };
                return Err((status, details, (status, "failed to read request body").into_response()));
            }
        }
    }
    if exceeded {
        let prefix = futures::stream::iter(chunks.into_iter().map(Ok::<Bytes, axum::Error>));
        let restored = Body::from_stream(prefix.chain(stream));
        return Ok((Request::from_parts(parts, restored), details));
    }
    let mut full = Vec::with_capacity(total);
    for c in chunks {
        full.extend_from_slice(&c);
    }
    if let Ok(json) = serde_json::from_slice::<Value>(&full) {
        details.record_body(route, &json);
    }
    Ok((Request::from_parts(parts, Body::from(full)), details))
}

fn base_line(token: Option<&str>, role: Option<Role>, method: &Method, route: &str, status: StatusCode, outcome: &str) -> Map<String, Value> {
    let mut m = Map::new();
    let ts = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    m.insert("ts".into(), Value::String(ts));
    m.insert("token".into(), token.map_or(Value::Null, |t| Value::String(t.to_owned())));
    m.insert("role".into(), role.map_or(Value::Null, |r| Value::String(r.as_str().into())));
    m.insert("method".into(), Value::String(method.as_str().to_owned()));
    m.insert("route".into(), Value::String(route.to_owned()));
    m.insert("status".into(), Value::from(status.as_u16()));
    m.insert("outcome".into(), Value::String(outcome.to_owned()));
    m
}

fn write(sink: Option<&AccessSink>, line: Map<String, Value>) {
    let text = Value::Object(line).to_string();
    tracing::info!(target: ACCESS_LOG_TARGET, "{text}");
    if let Some(sink) = sink {
        sink.lock().unwrap_or_else(|e| e.into_inner()).push(text);
    }
}

/// Log a request that passed the token check.
pub fn emit_allowed(sink: Option<&AccessSink>, caller: &Caller, method: &Method, route: &str, status: StatusCode, details: Details) {
    let mut line = base_line(Some(&caller.name), Some(caller.role), method, route, status, "allowed");
    line.extend(details.fields);
    write(sink, line);
}

/// Log a request refused by the token check. Nothing from the request body is read.
pub fn emit_denied(sink: Option<&AccessSink>, method: &Method, route: &str, denial: &Denial) {
    let role = match denial {
        Denial::Forbidden { role, .. } => Some(*role),
        _ => None,
    };
    write(sink, base_line(denial.token_name(), role, method, route, denial.status(), "denied"));
}
