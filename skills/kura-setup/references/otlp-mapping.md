# Kura OTLP mapping, ingest schema, and MCP configs

## Recognized OTLP attributes (highest priority first)

| Kura column | Attribute keys | Fallback |
| :--- | :--- | :--- |
| `thread_id` | `gen_ai.conversation.id`, `openinference.session.id`, `session.id`, `thread_id` | `thread-<trace_ulid>` |
| `agent` | `gen_ai.agent.name`, `agent.name`, `agent` | Resource `service.name`, then `"unknown-agent"` |
| `model` | `gen_ai.response.model`, `gen_ai.request.model`, `llm.model_name`, `model` | `null` |
| `provider` | `gen_ai.provider.name`, `gen_ai.system`, `llm.provider`, `provider` | Resource `service.name` |
| `tool_name` | `gen_ai.tool.name`, `tool_name`, `tool.name`, `openinference.tool.name` | `null` |
| `turn_index` | `turn_index` | `0` |
| `span_type` | `span_type`, `openinference.span.kind` (lowercased) | `"llm"` if `model`, `"tool"` if `tool_name`, else `"agent"` |
| `status` | `status` | `"error"` if OTel status code is `2`, else `"ok"` |
| `input_tokens` | `gen_ai.usage.prompt_tokens`, `gen_ai.usage.input_tokens`, `llm.token_count.prompt` | `0` |
| `output_tokens` | `gen_ai.usage.completion_tokens`, `gen_ai.usage.output_tokens`, `llm.token_count.completion` | `0` |
| `cost_usd` | `gen_ai.usage.cost_usd`, `gen_ai.cost.usd`, `cost_usd` | `0.0` |
| `prompt` | `gen_ai.prompt`, `gen_ai.input.messages`, `input.value`, `traceloop.entity.input`, `prompt`, or `gen_ai.prompt.<n>.content` / `llm.input_messages.<n>.message.content` | `null` |
| `completion` | `gen_ai.completion`, `gen_ai.output.messages`, `output.value`, `traceloop.entity.output`, `completion`, or `gen_ai.completion.<n>.content` / `llm.output_messages.<n>.message.content` | `null` |
| `tool_io_text` | `tool_io_text`, `gen_ai.tool.io`, `gen_ai.tool.output`, `gen_ai.tool.call.arguments` (`args: `), `gen_ai.tool.call.result` (`result: `) | `null` |

### Span events extracted into text columns

- `gen_ai.system.message`, `gen_ai.user.message`, `gen_ai.content.prompt` -> `prompt`
- `gen_ai.assistant.message`, `gen_ai.choice`, `gen_ai.content.completion` -> `completion`
- `gen_ai.tool.message` -> `tool_io_text`
- `exception` -> appends `exception: <exception.message>` to `tool_io_text` and keeps the event under `_events` in `attributes_json`

All other attributes stay in `attributes_json` and become queryable via `attr.<path>:<value>`.

## Canonical `POST /v1/ingest` JSON shape

Accepts `Content-Encoding: gzip` or `zstd` (256 MiB decompressed cap), plus ULID (26 chars) or OTel hex IDs (32 hex for `trace_id`, 16 hex for `span_id`/`parent_span_id`).

```json
{
  "batch_id": "optional-idempotency-key",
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
      "tool_name": null,
      "start_time_ms": 1764740000000,
      "end_time_ms": 1764740001250,
      "input_tokens": 1200,
      "output_tokens": 180,
      "cost_usd": 0.0063,
      "prompt": "Where is my invoice?",
      "completion": "Invoice #881 is paid.",
      "tool_io_text": null,
      "attributes": { "customer": { "tier": "enterprise" } }
    }
  ]
}
```

### Validation caps

- `thread_id`, `name`: max 256 bytes
- `agent`: max 128 bytes
- `span_type`, `status`: max 64 bytes (`"error"` and `"timeout"` count as errors in aggregates and retention)
- All-zero `trace_id`, `span_id`, or `parent_span_id` returns `400 Bad Request`

## MCP configuration snippets

### Claude Code (`.mcp.json` or `~/.claude.json`) / Cursor (`.cursor/mcp.json`)

Local `--data-dir` (always include `--read-only` if an HTTP server writes to the same folder):

```json
{
  "mcpServers": {
    "kura": {
      "command": "/absolute/path/to/kura",
      "args": ["--mcp-stdio", "--read-only", "--data-dir", "/absolute/path/to/traces"]
    }
  }
}
```

S3 bucket with local NVMe cache:

```json
{
  "mcpServers": {
    "kura": {
      "command": "/absolute/path/to/kura",
      "args": [
        "--mcp-stdio",
        "--read-only",
        "--s3-endpoint", "https://s3.us-east-1.amazonaws.com",
        "--s3-bucket", "my-kura-traces",
        "--s3-prefix", "prod",
        "--disk-cache-dir", "/tmp/kura-mcp-cache"
      ],
      "env": {
        "KURA_S3_REGION": "us-east-1",
        "KURA_S3_ACCESS_KEY": "...",
        "KURA_S3_SECRET_KEY": "..."
      }
    }
  }
}
```

### Codex (`~/.codex/config.toml`)

```toml
[mcp_servers.kura]
command = "/absolute/path/to/kura"
args = ["--mcp-stdio", "--read-only", "--data-dir", "/absolute/path/to/traces"]
```

### Quick stdio smoke test

```bash
printf '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}\n{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"kura_stats","arguments":{}}}\n' \
  | /absolute/path/to/kura --mcp-stdio --read-only --data-dir /absolute/path/to/traces
```
