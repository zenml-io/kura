//! Boundary-only wire decoders: OTLP/protobuf, OTLP/JSON, and canonical bulk JSON.
//! Wire structs never leave this module; everything parses into validated `SpanBatch`.

use std::collections::BTreeMap;
use std::io::Read;
use std::time::{SystemTime, UNIX_EPOCH};

use flate2::read::MultiGzDecoder;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoAnyVal;
use prost::Message;
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::model::{KuraError, Result, Span, SpanBatch, SpanId, ThreadId, TraceId};

const MAX_THREAD_ID_BYTES: usize = 256;
const MAX_AGENT_BYTES: usize = 128;
const MAX_NAME_BYTES: usize = 256;
const MAX_LABEL_BYTES: usize = 64;

fn validate_label_len(field: &str, val: &str, max_bytes: usize) -> Result<()> {
    if val.len() > max_bytes {
        return Err(KuraError::InvalidInput(format!(
            "{field} length {} exceeds {max_bytes}-byte limit",
            val.len()
        )));
    }
    Ok(())
}

fn server_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Safely decompress an optional HTTP `Content-Encoding` (`gzip`, `zstd`, or `identity`)
/// with a strict output byte ceiling to defend against decompression bombs.
pub fn decompress_http_body(body: &[u8], content_encoding: Option<&str>, max_bytes: usize) -> Result<Vec<u8>> {
    let enc = content_encoding
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    if enc.is_empty() || enc == "identity" {
        return Ok(body.to_vec());
    }
    let limit = (max_bytes as u64).saturating_add(1);
    let mut out = Vec::new();
    match enc.as_str() {
        "gzip" | "x-gzip" => {
            // MultiGzDecoder handles concatenated multi-member gzip streams under one aggregate cap.
            let mut dec = MultiGzDecoder::new(body).take(limit);
            dec.read_to_end(&mut out)
                .map_err(|e| KuraError::InvalidInput(format!("gzip decode failed: {e}")))?;
        }
        "zstd" => {
            let dec = zstd::stream::read::Decoder::new(body)
                .map_err(|e| KuraError::InvalidInput(format!("zstd decoder init failed: {e}")))?;
            dec.take(limit)
                .read_to_end(&mut out)
                .map_err(|e| KuraError::InvalidInput(format!("zstd decode failed: {e}")))?;
        }
        other => {
            return Err(KuraError::InvalidInput(format!(
                "unsupported Content-Encoding '{other}'"
            )));
        }
    }
    if out.len() > max_bytes {
        return Err(KuraError::InvalidInput(format!(
            "decompressed body exceeds {max_bytes} byte limit"
        )));
    }
    Ok(out)
}

/// Shared extracted GenAI & agent attributes from a single canonical mapping table.
#[derive(Default)]
struct MappedAttrs {
    provider: Option<String>,
    model: Option<(u8, String)>,
    tool_name: Option<String>,
    prompt: Option<String>,
    completion: Option<String>,
    indexed_prompts: Vec<(usize, String)>,
    indexed_completions: Vec<(usize, String)>,
    tool_io_text: Option<String>,
    agent: Option<(u8, String)>,
    thread_id: Option<(u8, String)>,
    turn_index: Option<i32>,
    span_type: Option<String>,
    status: Option<String>,
    input_tokens: i32,
    output_tokens: i32,
    cost_usd: f64,
    raw_map: Map<String, Value>,
    other_events: Vec<Value>,
}

fn set_with_priority(slot: &mut Option<(u8, String)>, prio: u8, val: String) {
    if val.is_empty() {
        return;
    }
    match slot {
        Some((cur_prio, _)) if *cur_prio > prio => {}
        _ => *slot = Some((prio, val)),
    }
}

fn parse_indexed_key(key: &str, prefix: &str, suffix: &str) -> Option<usize> {
    let rest = key.strip_prefix(prefix)?;
    let idx_part = rest.strip_suffix(suffix)?;
    if idx_part.is_empty() || !idx_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    idx_part.parse::<usize>().ok()
}

fn value_as_text(val: &Value) -> Option<String> {
    match val {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Array(_) | Value::Object(_) => serde_json::to_string(val).ok(),
        _ => None,
    }
}

fn append_text(slot: &mut Option<String>, piece: String) {
    if piece.is_empty() {
        return;
    }
    match slot {
        Some(existing) if !existing.is_empty() => {
            existing.push('\n');
            existing.push_str(&piece);
        }
        _ => *slot = Some(piece),
    }
}

impl MappedAttrs {
    fn insert_kv(&mut self, key: &str, val: Value) -> Result<()> {
        let as_str = || val.as_str().map(str::to_string);
        let as_i64 = || {
            val.as_i64()
                .or_else(|| val.as_str().and_then(|s| s.parse::<i64>().ok()))
        };
        let as_f64 = || {
            val.as_f64()
                .or_else(|| val.as_str().and_then(|s| s.parse::<f64>().ok()))
        };

        let mut is_wide_payload = false;
        match key {
            "gen_ai.provider.name" | "gen_ai.system" | "llm.provider" | "provider" => {
                if let Some(s) = as_str() {
                    self.provider = Some(s);
                }
            }
            "gen_ai.response.model" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.model, 4, s);
                }
            }
            "gen_ai.request.model" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.model, 3, s);
                }
            }
            "llm.model_name" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.model, 2, s);
                }
            }
            "model" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.model, 1, s);
                }
            }
            "gen_ai.tool.name" | "tool_name" | "tool.name" | "openinference.tool.name" => {
                if let Some(s) = as_str() {
                    self.tool_name = Some(s);
                }
            }
            "gen_ai.prompt"
            | "gen_ai.input.messages"
            | "input.value"
            | "traceloop.entity.input"
            | "prompt" => {
                if let Some(s) = value_as_text(&val) {
                    self.prompt = Some(s);
                }
                is_wide_payload = true;
            }
            "gen_ai.completion"
            | "gen_ai.output.messages"
            | "output.value"
            | "traceloop.entity.output"
            | "completion" => {
                if let Some(s) = value_as_text(&val) {
                    self.completion = Some(s);
                }
                is_wide_payload = true;
            }
            "tool_io_text"
            | "gen_ai.tool.io"
            | "gen_ai.tool.output"
            | "gen_ai.tool.call.arguments"
            | "gen_ai.tool.call.result" => {
                if let Some(s) = value_as_text(&val) {
                    if key == "gen_ai.tool.call.arguments" || key == "gen_ai.tool.call.result" {
                        let label = if key.ends_with("arguments") { "args" } else { "result" };
                        append_text(&mut self.tool_io_text, format!("{label}: {s}"));
                    } else {
                        self.tool_io_text = Some(s);
                    }
                }
                is_wide_payload = true;
            }
            "gen_ai.agent.name" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.agent, 3, s);
                }
            }
            "agent.name" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.agent, 2, s);
                }
            }
            "agent" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.agent, 1, s);
                }
            }
            "gen_ai.conversation.id" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.thread_id, 4, s);
                }
            }
            "openinference.session.id" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.thread_id, 3, s);
                }
            }
            "session.id" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.thread_id, 2, s);
                }
            }
            "thread_id" => {
                if let Some(s) = as_str() {
                    set_with_priority(&mut self.thread_id, 1, s);
                }
            }
            "turn_index" => {
                if let Some(v) = as_i64() {
                    let v32 = i32::try_from(v).map_err(|_| {
                        KuraError::InvalidInput(format!("turn_index out of i32 range: {v}"))
                    })?;
                    self.turn_index = Some(v32);
                }
            }
            "span_type" | "openinference.span.kind" => {
                if let Some(s) = as_str() {
                    self.span_type = Some(s.to_ascii_lowercase());
                }
            }
            "status" => {
                if let Some(s) = as_str() {
                    self.status = Some(s);
                }
            }
            "gen_ai.usage.prompt_tokens"
            | "gen_ai.usage.input_tokens"
            | "llm.token_count.prompt" => {
                if let Some(v) = as_i64() {
                    self.input_tokens = i32::try_from(v).map_err(|_| {
                        KuraError::InvalidInput(format!("input_tokens out of i32 range: {v}"))
                    })?;
                }
            }
            "gen_ai.usage.completion_tokens"
            | "gen_ai.usage.output_tokens"
            | "llm.token_count.completion" => {
                if let Some(v) = as_i64() {
                    self.output_tokens = i32::try_from(v).map_err(|_| {
                        KuraError::InvalidInput(format!("output_tokens out of i32 range: {v}"))
                    })?;
                }
            }
            "gen_ai.usage.cost_usd" | "gen_ai.cost.usd" | "cost_usd" => {
                if let Some(v) = as_f64() {
                    if !v.is_finite() {
                        return Err(KuraError::InvalidInput(format!(
                            "cost_usd must be finite, got {v}"
                        )));
                    }
                    self.cost_usd = v;
                }
            }
            other => {
                // Support flattened indexed OpenInference / Traceloop / GenAI message attributes,
                // sorted numerically in `finish_span` so index 2 always precedes index 10.
                if let Some(idx) = parse_indexed_key(other, "gen_ai.prompt.", ".content")
                    .or_else(|| parse_indexed_key(other, "llm.input_messages.", ".message.content"))
                {
                    if let Some(s) = value_as_text(&val) {
                        self.indexed_prompts.push((idx, s));
                    }
                    is_wide_payload = true;
                } else if let Some(idx) = parse_indexed_key(other, "gen_ai.completion.", ".content")
                    .or_else(|| {
                        parse_indexed_key(other, "llm.output_messages.", ".message.content")
                    })
                {
                    if let Some(s) = value_as_text(&val) {
                        self.indexed_completions.push((idx, s));
                    }
                    is_wide_payload = true;
                }
            }
        }
        // Avoid duplicating large prompt/completion/tool payloads into `attributes_json`.
        if !is_wide_payload {
            self.raw_map.insert(key.to_string(), val);
        }
        Ok(())
    }

    /// Extract OpenTelemetry GenAI span events (`gen_ai.user.message`, `gen_ai.choice`, etc.)
    /// into `prompt`/`completion`/`tool_io_text` and preserve non-GenAI events (e.g. `exception`).
    fn ingest_event(&mut self, event_name: &str, attrs: &[(String, Value)]) {
        let mut content: Option<String> = None;
        for (k, v) in attrs {
            if k == "content"
                || k == "message"
                || k == "gen_ai.prompt"
                || k == "gen_ai.completion"
                || k == "exception.message"
            {
                content = value_as_text(v);
                break;
            }
        }
        match event_name {
            "gen_ai.system.message" | "gen_ai.user.message" | "gen_ai.content.prompt" => {
                if let Some(text) = content {
                    append_text(&mut self.prompt, text);
                }
            }
            "gen_ai.assistant.message" | "gen_ai.choice" | "gen_ai.content.completion" => {
                if let Some(text) = content {
                    append_text(&mut self.completion, text);
                }
            }
            "gen_ai.tool.message" => {
                if let Some(text) = content {
                    append_text(&mut self.tool_io_text, text);
                }
            }
            _ => {
                if event_name == "exception" {
                    if let Some(text) = content {
                        append_text(&mut self.tool_io_text, format!("exception: {text}"));
                    }
                }
                let mut ev_obj = Map::new();
                ev_obj.insert("name".into(), Value::String(event_name.to_string()));
                let mut attr_obj = Map::new();
                for (k, v) in attrs {
                    attr_obj.insert(k.clone(), v.clone());
                }
                ev_obj.insert("attributes".into(), Value::Object(attr_obj));
                self.other_events.push(Value::Object(ev_obj));
            }
        }
    }

    fn finish_span(
        mut self,
        trace_id: TraceId,
        span_id: SpanId,
        parent_span_id: Option<SpanId>,
        name: String,
        start_time_ms: i64,
        end_time_ms: i64,
        otel_status_code: i32,
        resource_service: Option<&str>,
    ) -> Result<Span> {
        if !self.indexed_prompts.is_empty() {
            self.indexed_prompts.sort_by_key(|(idx, _)| *idx);
            for (_, piece) in self.indexed_prompts {
                append_text(&mut self.prompt, piece);
            }
        }
        if !self.indexed_completions.is_empty() {
            self.indexed_completions.sort_by_key(|(idx, _)| *idx);
            for (_, piece) in self.indexed_completions {
                append_text(&mut self.completion, piece);
            }
        }

        let model = self.model.map(|(_, v)| v);
        let status = self.status.unwrap_or_else(|| match otel_status_code {
            2 => "error".into(),
            _ => "ok".into(),
        });
        let span_type = self.span_type.unwrap_or_else(|| {
            if model.is_some() {
                "llm".into()
            } else if self.tool_name.is_some() {
                "tool".into()
            } else {
                "agent".into()
            }
        });
        let provider = self
            .provider
            .or_else(|| resource_service.map(str::to_string));
        let agent = self
            .agent
            .map(|(_, v)| v)
            .or_else(|| resource_service.map(str::to_string))
            .unwrap_or_else(|| "unknown-agent".into());
        let thread_id_str = self
            .thread_id
            .map(|(_, v)| v)
            .unwrap_or_else(|| format!("thread-{}", trace_id.to_ulid_string()));

        validate_label_len("thread_id", &thread_id_str, MAX_THREAD_ID_BYTES)?;
        validate_label_len("agent", &agent, MAX_AGENT_BYTES)?;
        validate_label_len("name", &name, MAX_NAME_BYTES)?;
        validate_label_len("span_type", &span_type, MAX_LABEL_BYTES)?;
        validate_label_len("status", &status, MAX_LABEL_BYTES)?;

        if !self.other_events.is_empty() {
            self.raw_map
                .insert("_events".into(), Value::Array(self.other_events));
        }
        let attributes_json =
            serde_json::to_string(&Value::Object(self.raw_map)).unwrap_or_else(|_| "{}".into());

        Ok(Span {
            trace_id,
            span_id,
            parent_span_id,
            thread_id: ThreadId(thread_id_str),
            turn_index: self.turn_index.unwrap_or(0),
            agent,
            name,
            span_type,
            status,
            model,
            provider,
            tool_name: self.tool_name,
            start_time_ms,
            end_time_ms,
            // Record server wall-clock arrival time on OTLP ingest so skewed client clocks cannot
            // defeat retention policies.
            arrival_time_ms: server_now_ms(),
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            cost_usd: self.cost_usd,
            prompt: self.prompt,
            completion: self.completion,
            tool_io_text: self.tool_io_text,
            attributes_json,
            feed_ms: None,
        })
    }
}

fn bytes_to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn proto_any_to_json(val: Option<ProtoAnyVal>) -> Value {
    match val {
        Some(ProtoAnyVal::StringValue(s)) => Value::String(s),
        Some(ProtoAnyVal::BoolValue(b)) => Value::Bool(b),
        Some(ProtoAnyVal::IntValue(i)) => Value::from(i),
        Some(ProtoAnyVal::DoubleValue(d)) => Value::from(d),
        Some(ProtoAnyVal::BytesValue(b)) => Value::String(bytes_to_hex(&b)),
        Some(ProtoAnyVal::ArrayValue(arr)) => Value::Array(
            arr.values
                .into_iter()
                .map(|v| proto_any_to_json(v.value))
                .collect(),
        ),
        Some(ProtoAnyVal::KvlistValue(kvl)) => {
            let mut m = Map::new();
            for kv in kvl.values {
                m.insert(kv.key, proto_any_to_json(kv.value.and_then(|v| v.value)));
            }
            Value::Object(m)
        }
        None => Value::Null,
    }
}

fn validate_nonzero_fixed<const N: usize>(field: &str, bytes: &[u8]) -> Result<[u8; N]> {
    let arr: [u8; N] = bytes.try_into().map_err(|_| {
        KuraError::InvalidInput(format!(
            "otlp {field} must be exactly {N} bytes, got {}",
            bytes.len()
        ))
    })?;
    if arr.iter().all(|&b| b == 0) {
        return Err(KuraError::InvalidInput(format!(
            "otlp {field} must not be all-zero"
        )));
    }
    Ok(arr)
}

/// Decode standard binary OTLP/protobuf (`application/x-protobuf`) into a validated `SpanBatch`.
pub fn decode_otlp_protobuf(body: &[u8]) -> Result<SpanBatch> {
    let req = ExportTraceServiceRequest::decode(body)
        .map_err(|e| KuraError::InvalidInput(format!("otlp protobuf decode: {e}")))?;
    let mut spans = Vec::new();
    for rs in req.resource_spans {
        let mut service_name: Option<String> = None;
        if let Some(res) = rs.resource {
            for kv in res.attributes {
                if kv.key == "service.name" {
                    if let Some(ProtoAnyVal::StringValue(s)) = kv.value.and_then(|v| v.value) {
                        service_name = Some(s);
                    }
                }
            }
        }
        for ss in rs.scope_spans {
            for sp in ss.spans {
                let tid_bytes = validate_nonzero_fixed::<16>("trace_id", &sp.trace_id)?;
                let trace_id = TraceId::from_bytes(tid_bytes);
                let sid_bytes = validate_nonzero_fixed::<8>("span_id", &sp.span_id)?;
                let span_id = SpanId::from_otlp_8(&sid_bytes);
                let parent_span_id = if sp.parent_span_id.is_empty() {
                    None
                } else {
                    let pid_bytes =
                        validate_nonzero_fixed::<8>("parent_span_id", &sp.parent_span_id)?;
                    Some(SpanId::from_otlp_8(&pid_bytes))
                };
                let start_ms = i64::try_from(sp.start_time_unix_nano / 1_000_000).map_err(|_| {
                    KuraError::InvalidInput("otlp start_time_unix_nano overflow".into())
                })?;
                let end_ms = i64::try_from(sp.end_time_unix_nano / 1_000_000).map_err(|_| {
                    KuraError::InvalidInput("otlp end_time_unix_nano overflow".into())
                })?;
                let status_code = sp.status.as_ref().map_or(0, |s| s.code);

                let mut mapped = MappedAttrs::default();
                for kv in sp.attributes {
                    mapped.insert_kv(&kv.key, proto_any_to_json(kv.value.and_then(|v| v.value)))?;
                }
                for ev in sp.events {
                    let ev_attrs: Vec<(String, Value)> = ev
                        .attributes
                        .into_iter()
                        .map(|kv| (kv.key, proto_any_to_json(kv.value.and_then(|v| v.value))))
                        .collect();
                    mapped.ingest_event(&ev.name, &ev_attrs);
                }
                spans.push(mapped.finish_span(
                    trace_id,
                    span_id,
                    parent_span_id,
                    sp.name,
                    start_ms,
                    end_ms,
                    status_code,
                    service_name.as_deref(),
                )?);
            }
        }
    }
    Ok(SpanBatch {
        batch_id: None,
        spans,
    })
}

#[derive(Deserialize)]
struct OtlpJsonReq {
    #[serde(rename = "resourceSpans", default)]
    resource_spans: Vec<OtlpJsonResourceSpans>,
}

#[derive(Deserialize)]
struct OtlpJsonResourceSpans {
    #[serde(default)]
    resource: Option<OtlpJsonResource>,
    #[serde(rename = "scopeSpans", default)]
    scope_spans: Vec<OtlpJsonScopeSpans>,
}

#[derive(Deserialize)]
struct OtlpJsonResource {
    #[serde(default)]
    attributes: Vec<OtlpJsonKv>,
}

#[derive(Deserialize)]
struct OtlpJsonScopeSpans {
    #[serde(default)]
    spans: Vec<OtlpJsonSpan>,
}

#[derive(Deserialize)]
struct OtlpJsonSpan {
    #[serde(rename = "traceId", default)]
    trace_id: String,
    #[serde(rename = "spanId", default)]
    span_id: String,
    #[serde(rename = "parentSpanId", default)]
    parent_span_id: String,
    #[serde(default)]
    name: String,
    #[serde(rename = "startTimeUnixNano", default)]
    start_time_unix_nano: Value,
    #[serde(rename = "endTimeUnixNano", default)]
    end_time_unix_nano: Value,
    #[serde(default)]
    attributes: Vec<OtlpJsonKv>,
    #[serde(default)]
    events: Vec<OtlpJsonEvent>,
    #[serde(default)]
    status: Option<OtlpJsonStatus>,
}

#[derive(Deserialize)]
struct OtlpJsonEvent {
    #[serde(default)]
    name: String,
    #[serde(default)]
    attributes: Vec<OtlpJsonKv>,
}

#[derive(Deserialize)]
struct OtlpJsonKv {
    key: String,
    value: Value,
}

#[derive(Deserialize)]
struct OtlpJsonStatus {
    #[serde(default)]
    code: i32,
}

fn otlp_json_val(v: &Value) -> Value {
    if let Some(s) = v.get("stringValue") {
        return s.clone();
    }
    if let Some(i) = v.get("intValue") {
        if let Some(n) = i.as_i64() {
            return Value::from(n);
        }
        if let Some(s) = i.as_str().and_then(|s| s.parse::<i64>().ok()) {
            return Value::from(s);
        }
    }
    if let Some(d) = v.get("doubleValue") {
        return d.clone();
    }
    if let Some(b) = v.get("boolValue") {
        return b.clone();
    }
    if let Some(b) = v.get("bytesValue") {
        return b.clone();
    }
    if let Some(arr) = v.get("arrayValue") {
        let items = arr
            .get("values")
            .and_then(Value::as_array)
            .map(|vals| vals.iter().map(otlp_json_val).collect())
            .unwrap_or_default();
        return Value::Array(items);
    }
    if let Some(kvl) = v.get("kvlistValue") {
        let mut m = Map::new();
        if let Some(entries) = kvl.get("values").and_then(Value::as_array) {
            for entry in entries {
                if let Some(k) = entry.get("key").and_then(Value::as_str) {
                    let val = entry.get("value").map_or(Value::Null, otlp_json_val);
                    m.insert(k.to_string(), val);
                }
            }
        }
        return Value::Object(m);
    }
    Value::Null
}

fn parse_nano_val(field: &str, v: &Value) -> Result<i64> {
    let nanos = match v {
        Value::Null => 0u64,
        Value::Number(n) => n.as_u64().ok_or_else(|| {
            KuraError::InvalidInput(format!("otlp {field} must be an unsigned integer"))
        })?,
        Value::String(s) if s.is_empty() => 0u64,
        Value::String(s) => s.parse::<u64>().map_err(|_| {
            KuraError::InvalidInput(format!("otlp {field} is not a valid u64 timestamp: '{s}'"))
        })?,
        _ => {
            return Err(KuraError::InvalidInput(format!(
                "otlp {field} has unsupported JSON type"
            )))
        }
    };
    i64::try_from(nanos / 1_000_000)
        .map_err(|_| KuraError::InvalidInput(format!("otlp {field} overflows i64 milliseconds")))
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn decode_hex_nonzero<const N: usize>(field: &str, s: &str) -> Result<[u8; N]> {
    let bytes = s.as_bytes();
    if bytes.len() != N * 2 {
        return Err(KuraError::InvalidInput(format!(
            "otlp {field} must be {} hex chars, got {}",
            N * 2,
            bytes.len()
        )));
    }
    let mut out = [0u8; N];
    for i in 0..N {
        let hi = hex_nibble(bytes[i * 2]).ok_or_else(|| {
            KuraError::InvalidInput(format!("otlp {field} contains invalid hex in '{s}'"))
        })?;
        let lo = hex_nibble(bytes[i * 2 + 1]).ok_or_else(|| {
            KuraError::InvalidInput(format!("otlp {field} contains invalid hex in '{s}'"))
        })?;
        out[i] = (hi << 4) | lo;
    }
    if out.iter().all(|&b| b == 0) {
        return Err(KuraError::InvalidInput(format!(
            "otlp {field} must not be all-zero"
        )));
    }
    Ok(out)
}

/// Decode standard OTLP/JSON (`application/json`) into a validated `SpanBatch`.
pub fn decode_otlp_json(body: &[u8]) -> Result<SpanBatch> {
    let req: OtlpJsonReq = serde_json::from_slice(body)
        .map_err(|e| KuraError::InvalidInput(format!("otlp json decode: {e}")))?;
    let mut spans = Vec::new();
    for rs in req.resource_spans {
        let mut service_name: Option<String> = None;
        if let Some(res) = rs.resource {
            for kv in res.attributes {
                if kv.key == "service.name" {
                    service_name = otlp_json_val(&kv.value).as_str().map(str::to_string);
                }
            }
        }
        for ss in rs.scope_spans {
            for sp in ss.spans {
                let tid_bytes = decode_hex_nonzero::<16>("traceId", &sp.trace_id)?;
                let trace_id = TraceId::from_bytes(tid_bytes);

                let sid_bytes = decode_hex_nonzero::<8>("spanId", &sp.span_id)?;
                let span_id = SpanId::from_otlp_8(&sid_bytes);
                let parent_span_id = if sp.parent_span_id.is_empty() {
                    None
                } else {
                    let pid_bytes = decode_hex_nonzero::<8>("parentSpanId", &sp.parent_span_id)?;
                    Some(SpanId::from_otlp_8(&pid_bytes))
                };
                let start_ms = parse_nano_val("startTimeUnixNano", &sp.start_time_unix_nano)?;
                let end_ms = parse_nano_val("endTimeUnixNano", &sp.end_time_unix_nano)?;
                let status_code = sp.status.as_ref().map_or(0, |s| s.code);

                let mut mapped = MappedAttrs::default();
                for kv in sp.attributes {
                    mapped.insert_kv(&kv.key, otlp_json_val(&kv.value))?;
                }
                for ev in sp.events {
                    let ev_attrs: Vec<(String, Value)> = ev
                        .attributes
                        .into_iter()
                        .map(|kv| (kv.key, otlp_json_val(&kv.value)))
                        .collect();
                    mapped.ingest_event(&ev.name, &ev_attrs);
                }
                spans.push(mapped.finish_span(
                    trace_id,
                    span_id,
                    parent_span_id,
                    sp.name,
                    start_ms,
                    end_ms,
                    status_code,
                    service_name.as_deref(),
                )?);
            }
        }
    }
    Ok(SpanBatch {
        batch_id: None,
        spans,
    })
}

#[derive(Deserialize)]
struct JsonIngestReq {
    #[serde(default)]
    batch_id: Option<String>,
    spans: Vec<JsonSpanIn>,
}

#[derive(Deserialize)]
struct JsonSpanIn {
    trace_id: String,
    span_id: String,
    #[serde(default)]
    parent_span_id: Option<String>,
    thread_id: String,
    #[serde(default)]
    turn_index: i32,
    agent: String,
    name: String,
    #[serde(default = "default_span_type")]
    span_type: String,
    #[serde(default = "default_status")]
    status: String,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    tool_name: Option<String>,
    start_time_ms: i64,
    end_time_ms: i64,
    #[serde(default)]
    arrival_time_ms: Option<i64>,
    #[serde(default)]
    input_tokens: i32,
    #[serde(default)]
    output_tokens: i32,
    #[serde(default)]
    cost_usd: f64,
    #[serde(default)]
    prompt: Option<String>,
    #[serde(default)]
    completion: Option<String>,
    #[serde(default)]
    tool_io_text: Option<String>,
    #[serde(default)]
    attributes_json: Option<String>,
    #[serde(default)]
    attributes: Option<BTreeMap<String, Value>>,
}

fn default_span_type() -> String {
    "agent".into()
}

fn default_status() -> String {
    "ok".into()
}

/// Decode canonical JSON span batch (`POST /v1/ingest`).
pub fn decode_json_batch(body: &[u8]) -> Result<SpanBatch> {
    let req: JsonIngestReq = serde_json::from_slice(body)
        .map_err(|e| KuraError::InvalidInput(format!("json batch decode: {e}")))?;
    let mut spans = Vec::with_capacity(req.spans.len());
    for s in req.spans {
        validate_label_len("thread_id", &s.thread_id, MAX_THREAD_ID_BYTES)?;
        validate_label_len("agent", &s.agent, MAX_AGENT_BYTES)?;
        validate_label_len("name", &s.name, MAX_NAME_BYTES)?;
        validate_label_len("span_type", &s.span_type, MAX_LABEL_BYTES)?;
        validate_label_len("status", &s.status, MAX_LABEL_BYTES)?;
        let parent_span_id = match s.parent_span_id.as_deref() {
            None | Some("") => None,
            Some(p) => Some(SpanId::parse(p)?),
        };
        let attributes_json = match (s.attributes_json, s.attributes) {
            (Some(raw), _) => raw,
            (None, Some(map)) => serde_json::to_string(&map).unwrap_or_else(|_| "{}".into()),
            (None, None) => "{}".into(),
        };
        spans.push(Span {
            trace_id: TraceId::parse(&s.trace_id)?,
            span_id: SpanId::parse(&s.span_id)?,
            parent_span_id,
            thread_id: ThreadId(s.thread_id),
            turn_index: s.turn_index,
            agent: s.agent,
            name: s.name,
            span_type: s.span_type,
            status: s.status,
            model: s.model,
            provider: s.provider,
            tool_name: s.tool_name,
            start_time_ms: s.start_time_ms,
            end_time_ms: s.end_time_ms,
            arrival_time_ms: s.arrival_time_ms.unwrap_or(s.end_time_ms),
            input_tokens: s.input_tokens,
            output_tokens: s.output_tokens,
            cost_usd: s.cost_usd,
            prompt: s.prompt,
            completion: s.completion,
            tool_io_text: s.tool_io_text,
            attributes_json,
            feed_ms: None,
        });
    }
    Ok(SpanBatch {
        batch_id: req.batch_id,
        spans,
    })
}
