# Quickstart

In this tutorial, you will build Kura, start it in local disk mode with no Docker or S3, send two multi-turn AI agent conversations over OpenTelemetry, inspect them in the web UI, find a hidden tool failure, label threads with an external classifier, and compute a grouped cost and error rollup.

## Prerequisites

- Rust 1.85 or newer (`kura-engine` uses Rust edition 2024).
- [`uv`](https://docs.astral.sh/uv/) for running the standalone Python demo scripts.
- `curl` for HTTP queries.

## 1. Build and start Kura locally

Clone the repository, run the Rust test suite, and build the release binary.

```bash
cd kura-engine
cargo test --locked
cargo build --release
cd ..
```

Start Kura using `--data-dir` so it writes traces to a local folder on disk. By default, Kura listens on `127.0.0.1:18095`.

```bash
./kura-engine/target/release/kura --data-dir ./kura-demo-data
```

In a second terminal, check that the server is ready.

```bash
curl -s http://127.0.0.1:18095/v1/readyz
```

You should see:

```json
{"generation":0,"status":"ready"}
```

## 2. Send OpenTelemetry agent traces

Run the demo script in `examples/otel_agent_demo.py`. It uses the official OpenTelemetry Python SDK to send gzipped binary OTLP/protobuf traces for two multi-turn conversations: a `code-reviewer` thread that hits an upstream HTTP 503 error on turn 0 and recovers on turn 1, and a healthy `sql-analyst` thread.

```bash
uv run examples/otel_agent_demo.py
```

You should see:

```text
Exported 2 multi-turn agent threads (gzipped OTLP/protobuf) to http://127.0.0.1:18095/v1/traces
```

Check engine stats to confirm the spans committed.

```bash
curl -s http://127.0.0.1:18095/v1/stats
```

The response reports `total_rows: 9`, `live_runs: 1`, and `generation: 1`.

## 3. Open the built-in explorer

Open [http://127.0.0.1:18095/](http://127.0.0.1:18095/) in your browser. Kura serves an embedded trace explorer with no external frontend build step. You can browse both threads (`thread-pr-review-482` and `thread-latency-audit-91`), inspect span trees, read full prompts and tool outputs, and run search queries.

## 4. Run a text and metadata search

Search for spans where a tool output mentions `errratelimitx` and the span status is `error`.

```bash
curl -s http://127.0.0.1:18095/v1/search \
  -H 'content-type: application/json' \
  -d '{"q": "tool:errratelimitx AND status:error"}'
```

Kura returns `total_matches: 1`, a group count for `code-reviewer`, and one hit showing the `tool.github_pr_diff` span with a snippet centered on `errratelimitx`.

## 5. Catch a hidden tool failure

In the demo traces, the turn-0 `agent.run` root span finished with status `ok`, even though its child `tool.github_pr_diff` span failed with status `error`. Run a trajectory pattern query on `POST /v1/traces/query` to catch traces with that exact shape without reading Parquet payloads.

```bash
curl -s http://127.0.0.1:18095/v1/traces/query \
  -H 'content-type: application/json' \
  -d '{"root": {"status": "ok"}, "any_child": {"span_type": "tool", "status": "error"}}'
```

Kura returns `total_matched_traces: 1` and identifies the turn-0 trace of `thread-pr-review-482`, along with `matched_reasons` explaining why it matched.

## 6. Label threads and roll up metrics

Kura keeps model evaluation outside the storage binary so you can run any heuristic or LLM judge you want and write results back as annotations. Run `examples/kura_swarm.py` to classify both demo threads (it uses a local heuristic when `OPENAI_API_KEY` is unset), save thread-level annotations via `POST /v1/annotations`, and run a grouped rollup via `POST /v1/aggregate`.

```bash
uv run examples/kura_swarm.py
```

The script prints a JSON summary showing:

- `mode`: `"heuristic"`
- `threads_classified`: `2`
- `annotation_receipt`: the new immutable `.kannot` run ID and manifest generation
- `aggregate`: a thread-level rollup grouped by `label.swarm:user_frustrated`, with counts, error rates, p50/p95/p99 latency, token and cost totals, and average scores

Now query the new label directly from `POST /v1/search`:

```bash
curl -s http://127.0.0.1:18095/v1/search \
  -H 'content-type: application/json' \
  -d '{"q": "label.swarm:user_frustrated:no", "return": "traces"}'
```

You can also run a sidecar rollup across all spans grouped by `agent` and `model`:

```bash
curl -s http://127.0.0.1:18095/v1/aggregate \
  -H 'content-type: application/json' \
  -d '{"grain": "spans", "group_by": ["agent", "model"]}'
```

## 7. Query the same files with DuckDB (optional)

Every `.krun` file that Kura writes is a valid Parquet file. If you have the `duckdb` CLI installed, load all four live views (`kura_spans`, `kura_traces`, `kura_threads`, and `kura_annotations`) directly from the running server with no export step.

```bash
duckdb -c "$(curl -s http://127.0.0.1:18095/v1/duckdb/view.sql)" \
       -c "SELECT agent, count(*) AS spans, round(sum(cost_usd), 4) AS cost_usd FROM kura_spans GROUP BY 1"
```

## Clean up

Stop the Kura server with `Ctrl-C` and remove the temporary local data folder when you are done:

```bash
rm -rf ./kura-demo-data
```

## Next steps

- [Send traces to Kura](instrumentation.md) to instrument your own agent with OpenTelemetry or canonical JSON.
- [Query, analyze, and export traces](querying.md) for the full search language, trajectory queries, live SSE tailing, and DuckDB views.
- [Connect coding agents over MCP](mcp.md) to let Claude Code, Cursor, or Codex query Kura directly.
- [Operate Kura in production](operations.md) to deploy on S3 with `--read-only` replicas, NVMe cache, auth, and retention.
