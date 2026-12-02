//! Boundary-only wire decoders: OTLP/protobuf, OTLP/JSON, and canonical bulk JSON.
//! Wire structs never leave this module; everything parses into validated `SpanBatch`.

use std::collections::BTreeMap;

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoAnyVal;
use prost::Message;
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::model::{KuraError, Result, Span, SpanBatch, SpanId, ThreadId, TraceId};

/// Shared extracted GenAI & agent attributes from a single canonical mapping table.
#[derive(Default)]
struct MappedAttrs {
    provider: Option<String>,
    model: Option<String>,
    tool_name: Option<String>,
    prompt: Option<String>,
    completion: Option<String>,
    tool_io_text: Option<String>,
    agent: Option<String>,
    thread_id: Option<String>,
    turn_index: Option<i32>,
    span_type: Option<String>,
    status: Option<String>,
    input_tokens: i32,
    output_tokens: i32,
    cost_usd: f64,
    raw_map: Map<String, Value>,
}

impl MappedAttrs {
    fn insert_kv(&mut self, key: &str, val: Value) -> Result<()> {
        let as_str = || val.as_str().map(str::to_string);
        let as_i64 = || {
            val.as_i64()
                .or_else(|| val.as_str().and_then(|s| s.parse::<i64>().ok()))
        };
        let as_f64 = || val.as_f64();

        match key {
            "gen_ai.system" | "provider" => {
                if let Some(s) = as_str() {
                    self.provider = Some(s);
                }
            }
            "gen_ai.request.model" | "gen_ai.response.model" | "model" => {
                if let Some(s) = as_str() {
                    self.model = Some(s);
                }
            }
            "gen_ai.tool.name" | "tool_name" | "tool.name" => {
                if let Some(s) = as_str() {
                    self.tool_name = Some(s);
                }
            }
            "gen_ai.prompt" | "prompt" => {
                if let Some(s) = as_str() {
                    self.prompt = Some(s);
                }
            }
            "gen_ai.completion" | "completion" => {
                if let Some(s) = as_str() {
                    self.completion = Some(s);
                }
            }
            "tool_io_text" | "gen_ai.tool.io" | "gen_ai.tool.output" => {
                if let Some(s) = as_str() {
                    self.tool_io_text = Some(s);
                }
            }
            "user.id" | "agent" | "gen_ai.agent.name" => {
                if let Some(s) = as_str() {
                    self.agent = Some(s);
                }
            }
            "session.id" | "thread_id" | "gen_ai.conversation.id" => {
                if let Some(s) = as_str() {
                    self.thread_id = Some(s);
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
            "span_type" => {
                if let Some(s) = as_str() {
                    self.span_type = Some(s);
                }
            }
            "status" => {
                if let Some(s) = as_str() {
                    self.status = Some(s);
                }
            }
            "gen_ai.usage.prompt_tokens" | "gen_ai.usage.input_tokens" => {
                if let Some(v) = as_i64() {
                    self.input_tokens = i32::try_from(v).map_err(|_| {
                        KuraError::InvalidInput(format!("input_tokens out of i32 range: {v}"))
                    })?;
                }
            }
            "gen_ai.usage.completion_tokens" | "gen_ai.usage.output_tokens" => {
                if let Some(v) = as_i64() {
                    self.output_tokens = i32::try_from(v).map_err(|_| {
                        KuraError::InvalidInput(format!("output_tokens out of i32 range: {v}"))
                    })?;
                }
            }
            "gen_ai.usage.cost_usd" | "cost_usd" => {
                if let Some(v) = as_f64() {
                    self.cost_usd = v;
                }
            }
            _ => {}
        }
        self.raw_map.insert(key.to_string(), val);
        Ok(())
    }

    fn finish_span(
        self,
        trace_id: TraceId,
        span_id: SpanId,
        parent_span_id: Option<SpanId>,
        name: String,
        start_time_ms: i64,
        end_time_ms: i64,
        otel_status_code: i32,
        resource_service: Option<&str>,
    ) -> Span {
        let status = self.status.unwrap_or_else(|| match otel_status_code {
            2 => "error".into(),
            _ => "ok".into(),
        });
        let span_type = self.span_type.unwrap_or_else(|| {
            if self.model.is_some() {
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
            .or_else(|| resource_service.map(str::to_string))
            .unwrap_or_else(|| "unknown-agent".into());
        let thread_id = ThreadId(
            self.thread_id
                .unwrap_or_else(|| format!("thread-{}", trace_id.to_ulid_string())),
        );
        let attributes_json =
            serde_json::to_string(&Value::Object(self.raw_map)).unwrap_or_else(|_| "{}".into());

        Span {
            trace_id,
            span_id,
            parent_span_id,
            thread_id,
            turn_index: self.turn_index.unwrap_or(0),
            agent,
            name,
            span_type,
            status,
            model: self.model,
            provider,
            tool_name: self.tool_name,
            start_time_ms,
            end_time_ms,
            arrival_time_ms: end_time_ms,
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            cost_usd: self.cost_usd,
            prompt: self.prompt,
            completion: self.completion,
            tool_io_text: self.tool_io_text,
            attributes_json,
        }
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
                spans.push(mapped.finish_span(
                    trace_id,
                    span_id,
                    parent_span_id,
                    sp.name,
                    start_ms,
                    end_ms,
                    status_code,
                    service_name.as_deref(),
                ));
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
    status: Option<OtlpJsonStatus>,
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
                spans.push(mapped.finish_span(
                    trace_id,
                    span_id,
                    parent_span_id,
                    sp.name,
                    start_ms,
                    end_ms,
                    status_code,
                    service_name.as_deref(),
                ));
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
        });
    }
    Ok(SpanBatch {
        batch_id: req.batch_id,
        spans,
    })
}
