# Send traces to Kura

Kura accepts traces over three HTTP formats:

- Binary OTLP/protobuf on `POST /v1/traces` (`Content-Type: application/x-protobuf`, optional `Content-Encoding: gzip` or `zstd`).
- OTLP/JSON on `POST /v1/traces` (`Content-Type: application/json`, optional `gzip` or `zstd`).
- Canonical JSON batches on `POST /v1/ingest` (`Content-Type: application/json`, optional `gzip` or `zstd`).

All three endpoints return HTTP `200` only after Kura writes the `.krun` object and commits it to the `CURRENT` manifest. Every request body (after decompression) must stay within 256 MiB.

## Send traces with the OpenTelemetry Python SDK

Install the standard OpenTelemetry HTTP protobuf exporter (`opentelemetry-api`, `opentelemetry-sdk`, and `opentelemetry-exporter-otlp-proto-http`) and point it at `/v1/traces`. Enable gzip compression to cut wire traffic on large prompts and tool outputs.

```python
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
    Compression,
    OTLPSpanExporter,
)
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Status, StatusCode

provider = TracerProvider(
    resource=Resource.create({"service.name": "support-agent"})
)
exporter = OTLPSpanExporter(
    endpoint="http://127.0.0.1:18095/v1/traces",
    compression=Compression.Gzip,
    timeout=10,
)
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)
tracer = trace.get_tracer("my-app")

with tracer.start_as_current_span("agent.run") as root:
    root.set_attribute("gen_ai.conversation.id", "conv-42")
    root.set_attribute("gen_ai.agent.name", "support-agent")
    root.set_attribute("turn_index", 0)
    root.set_attribute("span_type", "agent")

    with tracer.start_as_current_span("llm.answer") as llm:
        llm.set_attribute("gen_ai.conversation.id", "conv-42")
        llm.set_attribute("gen_ai.agent.name", "support-agent")
        llm.set_attribute("turn_index", 0)
        llm.set_attribute("gen_ai.provider.name", "anthropic")
        llm.set_attribute("gen_ai.request.model", "claude-sonnet-4-6")
        llm.set_attribute("gen_ai.usage.input_tokens", 1200)
        llm.set_attribute("gen_ai.usage.output_tokens", 180)
        llm.set_attribute("gen_ai.usage.cost_usd", 0.0063)
        llm.add_event("gen_ai.user.message", {"content": "Where is my invoice?"})
        llm.add_event("gen_ai.choice", {"content": "I will look up invoice #881."})

    with tracer.start_as_current_span("tool.billing_lookup") as tool:
        tool.set_attribute("gen_ai.conversation.id", "conv-42")
        tool.set_attribute("gen_ai.agent.name", "support-agent")
        tool.set_attribute("turn_index", 0)
        tool.set_attribute("gen_ai.tool.name", "billing_lookup")
        tool.set_attribute("gen_ai.tool.call.arguments", '{"invoice_id": 881}')
        tool.set_attribute("gen_ai.tool.call.result", "HTTP 504 upstream timeout")
        tool.set_status(Status(StatusCode.ERROR, "billing API timed out"))

provider.force_flush()
```

See [examples/otel_agent_demo.py](../examples/otel_agent_demo.py) for a complete standalone runnable script.

### Using OpenTelemetry environment variables

If your agent framework already uses OpenTelemetry auto-instrumentation (such as OpenLLMetry, OpenInference, PydanticAI, or CrewAI), point the standard OTLP HTTP environment variables at Kura:

```bash
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="http://127.0.0.1:18095/v1/traces"
export OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"
export OTEL_EXPORTER_OTLP_COMPRESSION="gzip"
```

If Kura enforces tokens (it listens off loopback, or any token is configured), send an `ingest` or `admin` token with every export. The standard header variable is:

```bash
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20${KURA_INGEST_TOKEN}"
```

The `%20` is a URL-encoded space: the OpenTelemetry spec defines the values in this variable as URL-encoded, so SDKs decode `%20` into the space that `Bearer <token>` needs. A literal space is not portable across SDKs. Use `OTEL_EXPORTER_OTLP_TRACES_HEADERS` instead to send the header only to the traces endpoint. In code, pass `headers={"Authorization": f"Bearer {token}"}` to `OTLPSpanExporter`.

Without a valid token, Kura answers `401 Unauthorized`; with a `read`-only token, `403 Forbidden`. See [Lock down authentication](operations.md#lock-down-authentication).

When Kura receives a protobuf request, it returns a standard `ExportTraceServiceResponse` with `Content-Type: application/x-protobuf` plus two response headers: `x-kura-run-id` and `x-kura-spans-accepted`.

## Map OpenTelemetry attributes into Kura columns

Kura extracts known OpenTelemetry GenAI, OpenInference, Traceloop, and Kura attributes into typed columns and full-text indexes. When multiple aliases appear on the same span, higher-priority keys win (listed left to right in the table below).

| Kura column | Recognized OTLP attribute keys (highest priority first) | Fallback behavior |
| :--- | :--- | :--- |
| `thread_id` | `gen_ai.conversation.id`, `openinference.session.id`, `session.id`, `thread_id` | `thread-<trace_ulid>` (see [Spans without a thread or agent](#spans-without-a-thread-or-agent)) |
| `agent` | `gen_ai.agent.name`, `agent.name`, `agent` | Resource `service.name`, then `"unknown-agent"` |
| `model` | `gen_ai.response.model`, `gen_ai.request.model`, `llm.model_name`, `model` | `null` |
| `provider` | `gen_ai.provider.name`, `gen_ai.system`, `llm.provider`, `provider` | Resource `service.name` |
| `tool_name` | `gen_ai.tool.name`, `tool_name`, `tool.name`, `openinference.tool.name` | `null` |
| `turn_index` | `turn_index` | `0` |
| `span_type` | `span_type`, `openinference.span.kind` (lowercased) | `"llm"` if `model` is set, `"tool"` if `tool_name` is set, else `"agent"` |
| `status` | `status` | `"error"` if OTel status code is `2` (`ERROR`), else `"ok"` |
| `input_tokens` | `gen_ai.usage.prompt_tokens`, `gen_ai.usage.input_tokens`, `llm.token_count.prompt` | `0` |
| `output_tokens` | `gen_ai.usage.completion_tokens`, `gen_ai.usage.output_tokens`, `llm.token_count.completion` | `0` |
| `cost_usd` | `gen_ai.usage.cost_usd`, `gen_ai.cost.usd`, `cost_usd` | `0.0` |
| `prompt` | `gen_ai.prompt`, `gen_ai.input.messages`, `input.value`, `traceloop.entity.input`, `prompt`, or indexed `gen_ai.prompt.<n>.content` / `llm.input_messages.<n>.message.content` | `null` |
| `completion` | `gen_ai.completion`, `gen_ai.output.messages`, `output.value`, `traceloop.entity.output`, `completion`, or indexed `gen_ai.completion.<n>.content` / `llm.output_messages.<n>.message.content` | `null` |
| `tool_io_text` | `tool_io_text`, `gen_ai.tool.io`, `gen_ai.tool.output`, `gen_ai.tool.call.arguments` (prefixed `args: `), `gen_ai.tool.call.result` (prefixed `result: `) | `null` |

### Span events

Kura also extracts OpenTelemetry span events into searchable text columns:

- `gen_ai.system.message`, `gen_ai.user.message`, and `gen_ai.content.prompt` append to `prompt`.
- `gen_ai.assistant.message`, `gen_ai.choice`, and `gen_ai.content.completion` append to `completion`.
- `gen_ai.tool.message` appends to `tool_io_text`.
- `exception` appends `exception: <exception.message>` to `tool_io_text` and also stores the full event under `_events` in `attributes_json`.

### Spans without a thread or agent

When an OTLP span carries none of the keys in the table above, `wire.rs` fills in `thread_id` and `agent`, so OTLP spans never lack them (a key that is present but set to an empty string is stored as an empty string):

- **No thread key:** `thread_id` becomes `thread-<trace_ulid>`, where `<trace_ulid>` is the span's `trace_id` as a 26-character ULID. Every trace is then its own one-trace "thread": `GET /v1/threads/{thread_id}` returns that trace's spans, `kura_threads` has one row per trace, and thread queries such as `min_traces` or `min_repeated_prompts` across turns find nothing that spans more than one trace. Nothing else changes; search, aggregates, and trace loads work as usual. Set `gen_ai.conversation.id` (or `session.id`) on every span to group traces into real conversations.
- **No agent key:** `agent` becomes the resource `service.name`, or `"unknown-agent"` when the resource has none.

`POST /v1/ingest` has no fallback: `thread_id` and `agent` are required fields there (send the trace id as `thread_id` if your application has no conversations).

### Custom attributes

Every non-payload attribute stays in `attributes_json` and gets indexed into Kura's full-text index under `attr.<path>:<value>`. For example, setting `customer.tier = "enterprise"` on a span makes `attr.customer.tier:enterprise` searchable in `POST /v1/search` and groupable in `POST /v1/aggregate`.

Numeric attributes also support comparisons: `attr.retrieval.latency_ms:>500` matches spans whose `retrieval.latency_ms` is a JSON number above 500 (operators `>`, `>=`, `<`, `<=`, `=`, `!=`), and `POST /v1/aggregate` `attr_metrics` computes count, sum, average, min, max, and p50/p95/p99 of such an attribute per group. Both work on every attribute without configuration; promoting the attribute (below) makes them read numbers from a sidecar instead of parsing `attributes_json`.

A path matches both the flat OpenTelemetry form (`{"retrieval.latency_ms": 640}`) and nested objects (`{"retrieval": {"latency_ms": 640}}`), and keys compare ASCII case-insensitively. Only a JSON number counts as a number: `"640"` (a string), `true`, `null`, and arrays never match a comparison, and a span without the attribute matches neither `attr.x:>5` nor `attr.x:!=5` (use `NOT attr.x:=5` to include it). Numbers compare as 64-bit floats, so integers above 2^53 lose precision.

Kura does not copy wide payload attributes (`prompt`, `completion`, `tool_io_text`, and their aliases) into `attributes_json`, so large prompts are never stored twice.

### Promote attributes to typed columns

Name the attributes your team queries most with `--promote-attr` (or `KURA_PROMOTE_ATTRS`), each with a type:

```bash
kura --data-dir ./traces --promote-attr retrieval.latency_ms:f64,customer.id:string,config.version:i64
```

Types are `f64`, `i64`, `bool`, and `string`; you can list up to 32 attributes, comma-separated or with the flag repeated. Every run written afterwards (new ingests, compaction output, retention and GDPR rewrites) stores each promoted attribute twice, both copies derived from `attributes_json`:

- **A real nullable Parquet column named `attr.<path>`** after the 22 fixed columns, with the declared type. A row holds a value only when the JSON value has that type: `f64` takes any JSON number, `i64` an integer that fits in 64 bits, `bool` a JSON boolean, `string` a JSON string; anything else is `NULL`. DuckDB (`kura_spans`), PyArrow, and Polars read it as a typed column with no JSON parsing.
- **Per-row numbers in the run's `cols` sidecar** (`f64` and `i64` attributes), which `attr.<path>:<cmp><number>` and `attr_metrics` read with zero Parquet reads.

Promotion never changes an answer, only how fast Kura computes it. Search and aggregate always compare the JSON number at the path, whatever the declared type, so a run written before you promoted an attribute (or with a different list) answers through `attributes_json` and returns exactly the same rows. The `kura_spans` DuckDB view fills such runs from `attributes_json` too (see [Query live runs directly](querying.md#query-live-runs-directly-with-duckdb-pyarrow-or-polars)).

To change the list, restart the writer with new `--promote-attr` values. Kura does not rewrite old files: runs keep the columns they were written with until compaction merges them, and compaction writes the writer's current list. Readers and `--read-only` replicas need no flag; they use whatever each run holds. Upgrade readers and replicas before a writer starts promoting, because older Kura versions reject the `cols` v4 sidecar these runs carry.

## Group multi-turn conversations

To reconstruct a multi-turn conversation with `GET /v1/threads/{thread_id}` or `POST /v1/threads/query`:

1. Set `gen_ai.conversation.id` (or `session.id`) to the same conversation identifier on every span in the conversation, not just the root span.
2. Increment `turn_index` (`0`, `1`, `2`, ...) on each user turn.

Kura sorts Parquet row groups by `(thread_id, turn_index, trace_id, start_time_ms, span_id)`. Setting `gen_ai.conversation.id` consistently keeps all turns of a conversation together in one contiguous row group after compaction.

## Send canonical JSON batches directly

If you are not using an OpenTelemetry SDK, post canonical JSON directly to `POST /v1/ingest`. Provide an optional `batch_id` to make retries idempotent (Kura tracks the last 1,000 committed `batch_id` values in `CURRENT`). When Kura enforces tokens, add `-H "Authorization: Bearer $KURA_INGEST_TOKEN"`.

```bash
curl -s http://127.0.0.1:18095/v1/ingest \
  -H 'content-type: application/json' \
  -d '{
    "batch_id": "batch-2026-12-03-001",
    "spans": [
      {
        "trace_id": "01950000000070008000000000000001",
        "span_id": "0195000000007001",
        "parent_span_id": null,
        "thread_id": "conv-42",
        "turn_index": 0,
        "agent": "support-agent",
        "name": "agent.run",
        "span_type": "agent",
        "status": "ok",
        "model": "claude-sonnet-4-6",
        "provider": "anthropic",
        "start_time_ms": 1764740000000,
        "end_time_ms": 1764740001250,
        "input_tokens": 1200,
        "output_tokens": 180,
        "cost_usd": 0.0063,
        "prompt": "Where is my invoice?",
        "completion": "Invoice #881 is paid.",
        "attributes": {
          "customer": { "tier": "enterprise" }
        }
      }
    ]
  }'
```

`POST /v1/ingest` accepts both 26-character ULIDs and standard OpenTelemetry hex IDs (32 hex chars for `trace_id`, 16 hex chars for `span_id` and `parent_span_id`). You can pass custom attributes either as a JSON object in `attributes` or as a pre-serialized string in `attributes_json`.

## Handle retries and validation limits

- **Field length caps:** `thread_id` and `name` must be 256 bytes or shorter, `agent` 128 bytes or shorter, and `span_type` and `status` 64 bytes or shorter. Oversized fields fail with HTTP `400 Bad Request`.
- **Non-zero OTLP IDs:** Kura rejects all-zero `trace_id`, `span_id`, and `parent_span_id` values with HTTP `400`.
- **Custom statuses:** `status` accepts any string up to 64 bytes, such as `"timeout"` or `"cancelled"`. Both `"error"` and `"timeout"` count as errors in rollups and `--retention-keep-errors`.
- **Repeated spans:** Kura identifies a span by `(trace_id, span_id)` and keeps one copy of it, however often it arrives. A collector that re-sends spans regrouped into different batches, a retry that arrives after its `batch_id` has left the last-1,000 window, or an SDK that exports the same spans again after a restart therefore never double-counts anything. When two copies differ, the **later arrival wins**: the copy with the larger `arrival_time_ms` (the server receive time for OTLP; the field you send, or `end_time_ms` when omitted, for `POST /v1/ingest`). On equal `arrival_time_ms` the larger `end_time_ms` wins, so you can send a span when it starts and again when it ends. On a full tie the later commit wins. Kura drops repeats inside one batch before writing it, drops superseded copies during compaction, and hides any that remain in older runs from every query, count, rollup, export and DuckDB view.
- **Failover retries:** If a writer loses a manifest compare-and-swap during a failover, `/v1/traces` and `/v1/ingest` return HTTP `503 Service Unavailable` so OpenTelemetry exporters retry instead of dropping spans.
- **Read-only instances:** Posting to a `--read-only` replica returns HTTP `405 Method Not Allowed`.
