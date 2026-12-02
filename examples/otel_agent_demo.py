#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = [
#   "opentelemetry-api>=1.28",
#   "opentelemetry-sdk>=1.28",
#   "opentelemetry-exporter-otlp-proto-http>=1.28",
# ]
# ///
"""Send realistic multi-turn AI agent traces to Kura using the official OpenTelemetry Python SDK.

Uses binary OTLP/protobuf with gzip compression enabled (the default production OTel setup).

Usage:
    uv run examples/otel_agent_demo.py --endpoint http://127.0.0.1:18095/v1/traces
"""

from __future__ import annotations

import argparse
import json
import time

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
    Compression,
    OTLPSpanExporter,
)
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Status, StatusCode


def emit_demo_traces(endpoint: str) -> None:
    provider = TracerProvider(resource=Resource.create({"service.name": "kura-agent-demo"}))
    exporter = OTLPSpanExporter(
        endpoint=endpoint,
        compression=Compression.Gzip,
        timeout=10,
    )
    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    tracer = trace.get_tracer("kura.demo", "0.1.0")

    # Thread 1: 2-turn code-reviewer thread with a tool error on Turn 1 and recovery on Turn 2
    thread_1 = "thread-pr-review-482"
    with tracer.start_as_current_span("agent.run") as root:
        root.set_attribute("gen_ai.conversation.id", thread_1)
        root.set_attribute("gen_ai.agent.name", "code-reviewer")
        root.set_attribute("turn_index", 0)
        root.set_attribute("span_type", "agent")

        with tracer.start_as_current_span("llm.plan_review") as llm:
            llm.set_attribute("gen_ai.conversation.id", thread_1)
            llm.set_attribute("gen_ai.agent.name", "code-reviewer")
            llm.set_attribute("turn_index", 0)
            llm.set_attribute("gen_ai.provider.name", "anthropic")
            llm.set_attribute("gen_ai.request.model", "claude-sonnet-4-6")
            llm.set_attribute("gen_ai.usage.input_tokens", 4280)
            llm.set_attribute("gen_ai.usage.output_tokens", 312)
            llm.set_attribute("gen_ai.usage.cost_usd", 0.0175)
            llm.add_event(
                "gen_ai.user.message",
                {"content": "Review PR #482 (S3 manifest reconciliation) for data-loss races on dropped PUT responses."},
            )
            llm.add_event(
                "gen_ai.choice",
                {"content": "I will fetch the git diff for catalog.rs and engine.rs and trace the HTTP 412 path."},
            )
            time.sleep(0.03)

        with tracer.start_as_current_span("tool.github_pr_diff") as tool:
            tool.set_attribute("gen_ai.conversation.id", thread_1)
            tool.set_attribute("gen_ai.agent.name", "code-reviewer")
            tool.set_attribute("turn_index", 0)
            tool.set_attribute("gen_ai.tool.name", "github_pr_diff")
            tool.set_attribute("gen_ai.tool.call.arguments", json.dumps({"repo": "zenml-io/kura", "pr": 482}))
            tool.set_attribute(
                "gen_ai.tool.call.result",
                "HTTP 503 Service Unavailable: upstream rate limit exceeded (errratelimitx). Retrying with backoff.",
            )
            tool.set_status(Status(StatusCode.ERROR, "GitHub API 503"))
            time.sleep(0.04)

    # Turn 2 of the same thread: retry succeeds and returns the full code review
    with tracer.start_as_current_span("agent.run") as root2:
        root2.set_attribute("gen_ai.conversation.id", thread_1)
        root2.set_attribute("gen_ai.agent.name", "code-reviewer")
        root2.set_attribute("turn_index", 1)
        root2.set_attribute("span_type", "agent")

        with tracer.start_as_current_span("tool.github_pr_diff") as tool2:
            tool2.set_attribute("gen_ai.conversation.id", thread_1)
            tool2.set_attribute("gen_ai.agent.name", "code-reviewer")
            tool2.set_attribute("turn_index", 1)
            tool2.set_attribute("gen_ai.tool.name", "github_pr_diff")
            tool2.set_attribute(
                "tool_io_text",
                "diff --git a/kura-engine/src/catalog.rs b/kura-engine/src/catalog.rs\n"
                "+ match self.reconcile_current(&our_nonce, &[run_id.as_str()]).await {\n"
                "+     Ok(Some((live_etag, live_manifest))) => { /* commit succeeded on S3! */ }\n",
            )
            time.sleep(0.02)

        with tracer.start_as_current_span("llm.synthesize_review") as llm2:
            llm2.set_attribute("gen_ai.conversation.id", thread_1)
            llm2.set_attribute("gen_ai.agent.name", "code-reviewer")
            llm2.set_attribute("turn_index", 1)
            llm2.set_attribute("gen_ai.provider.name", "anthropic")
            llm2.set_attribute("gen_ai.request.model", "claude-sonnet-4-6")
            llm2.set_attribute("gen_ai.usage.input_tokens", 6140)
            llm2.set_attribute("gen_ai.usage.output_tokens", 540)
            llm2.set_attribute("gen_ai.usage.cost_usd", 0.0265)
            llm2.set_attribute(
                "gen_ai.prompt",
                "Analyze the reconciled CURRENT CAS path and check whether an ambiguous S3 timeout can orphan or delete live WAL runs.",
            )
            llm2.set_attribute(
                "gen_ai.completion",
                "Verified safe: on an ambiguous 412 or timeout, Catalog::reconcile_current reads live CURRENT before deciding whether to reclaim the WAL.",
            )
            time.sleep(0.03)

    # Thread 2: Healthy sql-analyst thread
    thread_2 = "thread-latency-audit-91"
    with tracer.start_as_current_span("agent.run") as root3:
        root3.set_attribute("gen_ai.conversation.id", thread_2)
        root3.set_attribute("gen_ai.agent.name", "sql-analyst")
        root3.set_attribute("turn_index", 0)
        root3.set_attribute("span_type", "agent")

        with tracer.start_as_current_span("tool.sql_query") as sql:
            sql.set_attribute("gen_ai.conversation.id", thread_2)
            sql.set_attribute("gen_ai.agent.name", "sql-analyst")
            sql.set_attribute("turn_index", 0)
            sql.set_attribute("gen_ai.tool.name", "sql_query")
            sql.set_attribute("gen_ai.tool.call.arguments", "SELECT agent, p95(latency_ms) FROM spans GROUP BY 1")
            sql.set_attribute(
                "gen_ai.tool.call.result",
                "code-reviewer: 61.1ms | sql-analyst: 36.2ms | research-agent: 55.4ms",
            )
            time.sleep(0.02)

        with tracer.start_as_current_span("llm.answer_summary") as llm3:
            llm3.set_attribute("gen_ai.conversation.id", thread_2)
            llm3.set_attribute("gen_ai.agent.name", "sql-analyst")
            llm3.set_attribute("turn_index", 0)
            llm3.set_attribute("gen_ai.provider.name", "openai")
            llm3.set_attribute("gen_ai.request.model", "gpt-5.4")
            llm3.set_attribute("gen_ai.usage.input_tokens", 1850)
            llm3.set_attribute("gen_ai.usage.output_tokens", 190)
            llm3.set_attribute("gen_ai.usage.cost_usd", 0.0082)
            llm3.set_attribute("gen_ai.prompt", "Summarize cold S3 p95 latency across all agents.")
            llm3.set_attribute(
                "gen_ai.completion",
                "All agents remain under 75ms cold S3 p95 with 1-2 range GETs per query.",
            )
            time.sleep(0.02)

    provider.force_flush(timeout_millis=10_000)
    provider.shutdown()
    print(f"Exported 2 multi-turn agent threads (gzipped OTLP/protobuf) to {endpoint}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Send real OpenTelemetry Python SDK traces to Kura.")
    parser.add_argument("--endpoint", default="http://127.0.0.1:18095/v1/traces")
    args = parser.parse_args()
    emit_demo_traces(args.endpoint)


if __name__ == "__main__":
    main()
