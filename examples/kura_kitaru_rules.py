# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx>=0.28"]
# ///
"""Export Kitaru structural checks as Kura saved rules.

Part 2 of issue #24. A Kitaru "check" is an evaluator config
(`{"evaluator", "version", "params"}`, Kitaru's `EvaluatorConfig`). The two
built-in evaluators that judge only which tools ran and in what order,
`kitaru/tool-policy` and `kitaru/workflow-conformance`, translate exactly into
Kura `RuleSpec` JSON, so Kura can apply the check to every new trace, including
traces that were never shared with Kitaru. Every other check is refused with
the reason, never approximated.

    # Translate checks from a file (or a Kitaru experiment) and print the rules.
    uv run examples/kura_kitaru_rules.py export --checks-file checks.json --out rules.json
    uv run examples/kura_kitaru_rules.py export --kitaru-experiment "$EXPERIMENT_ID"
    # What each rule would decide over existing traces (writes nothing).
    uv run examples/kura_kitaru_rules.py dry-run --rules-file rules.json
    # Save the rules in Kura (PUT /v1/rules/{name}); optionally judge existing traces too.
    uv run examples/kura_kitaru_rules.py apply --rules-file rules.json --backfill

URLs come only from `--kura-url` / `KURA_URL` and `--kitaru-url` / `KITARU_API_URL`;
tokens only from `KURA_RULES_TOKEN` (else `KURA_TOKEN`, else `KURA_ADMIN_TOKEN`) and
`KITARU_API_KEY` (or `KITARU_API_TOKEN`). The mapping is written down in `docs/kitaru-writeback.md`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from kura_kitaru_http import (  # noqa: E402
    HTTPFailure,
    Service,
    env_token,
    kitaru_path_id,
    resolve_base_url,
)

KURA_URL_ENV, DEFAULT_KURA_URL = "KURA_URL", "http://127.0.0.1:18095"
# A least-privilege `rules` token first; `KURA_ADMIN_TOKEN` still works for older setups.
KURA_TOKEN_ENVS = ("KURA_RULES_TOKEN", "KURA_TOKEN", "KURA_ADMIN_TOKEN")
KITARU_URL_ENV = "KITARU_API_URL"
KITARU_TOKEN_ENVS = ("KITARU_API_KEY", "KITARU_API_TOKEN")
RULES_FORMAT = "kura-rules-from-kitaru/v1"

TOOL_POLICY = "kitaru/tool-policy"
WORKFLOW = "kitaru/workflow-conformance"
WORKFLOW_MODES = ("exact_order", "in_order", "contains_all", "exact_set")
# Kura limits (kura-engine/src/rules.rs, step_pattern.rs).
MAX_RULE_NAME = 64
MAX_DESCRIPTION = 1_024  # bytes of UTF-8
RESERVED_RULE_NAMES = frozenset({"dry-run"})
MAX_PATTERN_ELEMENTS = 32
MAX_PATTERN_STATES = 512
# An unanchored pattern costs a leading gap (2 states), the element (`min + 1`) and a trailing
# gap (2), so `min = maximum + 1` fits 512 states up to a maximum of 506 calls.
MAX_CALL_LIMIT = MAX_PATTERN_STATES - 6
TOOL_CALL = {"span_type": "tool"}  # the importer maps Kura span_type `tool` to a Kitaru tool_call node
# Every parameter each translated evaluator accepts (its function signature in `kitaru-evaluator`).
PARAMS = {TOOL_POLICY: frozenset({"required_tools", "forbidden_tools", "max_calls_per_tool", "numeric_rules"}),
          WORKFLOW: frozenset({"expected_tools", "mode"})}
CASE_REASON = ("tool names {names} contain uppercase letters. Kura matches tool_name ignoring ASCII case, while "
               "Kitaru matches it exactly, so the Kura rule would also judge calls to tools that differ only in "
               "case. Pass --allow-case-insensitive to accept that")

# Kitaru built-ins that are deterministic but not expressible as a Kura rule, and why.
NOT_STRUCTURAL = {
    "kitaru/model-policy": "allowed_models / allowed_providers are allowlists; a Kura span predicate matches "
                           "one value and has no 'not in this set', and Kura does not store requested_model",
    "kitaru/trajectory-signals": "reports findings without a pass/fail verdict, and identifies a repeated call by "
                                 "tool name plus canonical inputs, while Kura's min_repeat_tool_loop compares a "
                                 "hash of the combined tool input and output text",
    "kitaru/tool-call-patterns": "reports a count without a pass/fail verdict",
    "kitaru/llm-call-signals": "reports findings without a pass/fail verdict, and compares LLM inputs",
    "kitaru/tool-health": "reports findings without a pass/fail verdict, and reads tool results",
    "kitaru/session-diagnostics": "reports session consistency findings without a pass/fail verdict",
    "kitaru/timing-profile": "reports timing without a pass/fail verdict",
    "kitaru/output-contract": "judges the content of the session output, which Kura rules never read",
    "kitaru/resource-budget": "totals cost and tokens with Kitaru's own node-selection rules, which Kura's "
                              "per-span sums do not reproduce exactly",
    "kitaru/cost": "reports a number without a pass/fail verdict",
    "kitaru/latency": "reports a number without a pass/fail verdict",
}
JUDGE_REASON = ("is not one of Kitaru's structural checks: it runs evaluator code or a model (an LLM judge) "
                "that Kura cannot run. Keep it in Kitaru, or, if the check is really about which tools ran "
                f"and in what order, express it with {TOOL_POLICY} or {WORKFLOW}")
_NAME_CHARS = re.compile(r"[^a-z0-9_.-]+")
_RULE_NAME = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,63}$")  # kura-engine/src/rules.rs `validate_name`


class CheckError(ValueError):
    """A check (or rules file) is malformed."""


@dataclass
class ExportedRule:
    """One Kura rule plus the Kitaru check result it mirrors."""

    spec: dict[str, Any]
    check: str
    evaluator: str
    version: int | None
    result: str

    def as_json(self) -> dict[str, Any]:
        return {"name": self.spec["name"], "spec": self.spec,
                "kitaru": {"check": self.check, "evaluator": self.evaluator, "version": self.version,
                           "result": self.result}}


@dataclass
class Export:
    rules: list[ExportedRule] = field(default_factory=list)
    refused: list[dict[str, str]] = field(default_factory=list)

    def as_json(self) -> dict[str, Any]:
        return {"format": RULES_FORMAT, "rules": [r.as_json() for r in self.rules], "refused": self.refused}


# ------------------------------------------------------------------- validation


def _string_list(params: dict[str, Any], key: str, *, unique: bool = True) -> list[str] | None:
    """Kitaru's own list validation: a non-empty list of non-empty strings (unique unless noted)."""
    value = params.get(key)
    if value is None:
        return None
    if not isinstance(value, list) or not value or any(not isinstance(v, str) or not v for v in value):
        raise CheckError(f"{key} must be a non-empty list of non-empty strings")
    if unique and len(set(value)) != len(value):
        raise CheckError(f"{key} contains a duplicate value")
    return value


def _maximums(params: dict[str, Any]) -> dict[str, int] | None:
    value = params.get("max_calls_per_tool")
    if value is None:
        return None
    if not isinstance(value, dict) or not value:
        raise CheckError("max_calls_per_tool must be a non-empty object")
    for name, maximum in value.items():
        if not isinstance(name, str) or not name:
            raise CheckError("max_calls_per_tool keys must be non-empty strings")
        if isinstance(maximum, bool) or not isinstance(maximum, int) or maximum < 0:
            raise CheckError("max_calls_per_tool values must be non-negative integers")
    return dict(sorted(value.items()))


def validate_rule_name(name: object) -> str:
    """Kura's rule-name rule: 1-64 of `a-z 0-9 - _ .`, starting with a letter or digit, not reserved.

    Checked before a name goes into `PUT /v1/rules/{name}`, so a crafted rules file
    cannot point the request at another endpoint (a name of `..`, say).

    Raises:
        CheckError: The name breaks that rule.
    """
    if not isinstance(name, str) or not _RULE_NAME.match(name) or name in RESERVED_RULE_NAMES:
        raise CheckError(f"rule name {name!r} must be 1..{MAX_RULE_NAME} characters of a-z, 0-9, '-', '_', '.' "
                         f"starting with a letter or digit, and not {sorted(RESERVED_RULE_NAMES)}")
    return name


def _cut_utf8(text: str, limit: int) -> str:
    """`text` cut to at most `limit` UTF-8 bytes without splitting a character."""
    return text.encode("utf-8")[:limit].decode("utf-8", errors="ignore")


def _slug(text: str, limit: int) -> str:
    """Rule-name-safe form of `text` of at most `limit` (>= 8) characters.

    Adds `-<6 hex>` of the original text when characters had to change or be cut,
    so two tools that slug alike still get different names.
    """
    assert limit >= 8, limit
    slug = _NAME_CHARS.sub("-", text.lower()).strip("-_.") or "x"
    if slug != text or len(slug) > limit:
        tag = hashlib.sha256(text.encode()).hexdigest()[:6]
        slug = f"{slug[:limit - 7].rstrip('-_.')}-{tag}"
    return slug


# ------------------------------------------------------------------ translation


def _tool(name: str) -> dict[str, str]:
    return {**TOOL_CALL, "tool_name": name}


class _Builder:
    """Collects the rules and refusals of one check."""

    def __init__(self, export: Export, base: str, check: str, evaluator: str, version: int | None,
                 extras: dict[str, Any]) -> None:
        self.export, self.base, self.check = export, base, check
        self.evaluator, self.version, self.extras = evaluator, version, extras

    def rule(self, part: str, detail: str, result: str, traces: dict[str, Any], match_means: str,
             tool: str | None = None) -> None:
        """Add one rule named `<base>.<part>`, or `<base>.<part>.<slug of tool>` sized to fit 64 characters."""
        if tool is not None:
            part = f"{part}.{_slug(tool, MAX_RULE_NAME - len(self.base) - len(part) - 2)}"
        name = validate_rule_name(f"{self.base}.{part}")
        version = "latest" if self.version is None else self.version
        description = _cut_utf8(f"From Kitaru check '{self.check}' ({self.evaluator}@{version}): {detail}. "
                                f"Mirrors the Kitaru result '{result}'.", MAX_DESCRIPTION)
        spec = {"name": name, "description": description, "traces": traces, "match_means": match_means,
                **self.extras}
        self.export.rules.append(ExportedRule(spec, self.check, self.evaluator, self.version, result))

    def refuse(self, part: str, reason: str) -> None:
        self.export.refused.append({"check": self.check, "evaluator": self.evaluator, "part": part,
                                    "reason": reason})


def _tool_policy(b: _Builder, params: dict[str, Any]) -> None:
    required, forbidden = _string_list(params, "required_tools"), _string_list(params, "forbidden_tools")
    maximums = _maximums(params)
    if required and forbidden and set(required) & set(forbidden):
        raise CheckError("required_tools and forbidden_tools conflict")
    if required and maximums and any(maximums.get(t) == 0 for t in required):
        raise CheckError("a required tool cannot have a maximum of zero calls")
    if not (required or forbidden or maximums or params.get("numeric_rules") is not None):
        raise CheckError("at least one tool policy rule is required")
    for tool in sorted(required or []):
        b.rule("required", f"a tool call to '{tool}' must happen", "required_tools",
               {"no_node": _tool(tool)}, "violation", tool)
    for tool in sorted(forbidden or []):
        b.rule("forbidden", f"no tool call to '{tool}' may happen", "forbidden_tools",
               {"any_node": _tool(tool)}, "violation", tool)
    for tool, maximum in (maximums or {}).items():
        if maximum > MAX_CALL_LIMIT:
            b.refuse(f"max_calls_per_tool.{tool}", f"a maximum above {MAX_CALL_LIMIT} needs more than "
                                                   f"Kura's {MAX_PATTERN_STATES} step-pattern states")
            continue
        # `among` keeps only this tool's calls, so `maximum + 1` consecutive steps = that many calls.
        pattern = {"among": _tool(tool), "sequence": [{"step": {}, "min": maximum + 1, "or_more": True}]}
        b.rule("max", f"at most {maximum} tool calls to '{tool}'", "per_tool_maximums",
               {"step_pattern": pattern}, "violation", tool)
    if params.get("numeric_rules") is not None:
        b.refuse("numeric_rules", "numeric_rules compare numbers inside tool inputs and outputs; Kura rules "
                                  "see only span metadata (tool name, type, status, timing), never payloads")


def _workflow(b: _Builder, params: dict[str, Any]) -> None:
    expected = _string_list(params, "expected_tools", unique=False)
    if expected is None:
        raise CheckError("expected_tools must be a non-empty list of non-empty strings")
    mode = params.get("mode", "exact_order")
    if mode not in WORKFLOW_MODES:
        raise CheckError(f"mode must be one of {list(WORKFLOW_MODES)}")
    path = " -> ".join(expected)
    if mode == "in_order":
        # Kura's `sequence` is a greedy in-order subsequence match, Kitaru's `_is_subsequence`.
        b.rule("in-order", f"tool calls must include {path} in this order", "workflow_match",
               {"sequence": [_tool(t) for t in expected]}, "pass")
    elif mode == "exact_order":
        if len(expected) > MAX_PATTERN_ELEMENTS:
            b.refuse("expected_tools", f"exact_order with more than {MAX_PATTERN_ELEMENTS} tools exceeds "
                                       f"Kura's step-pattern element limit")
            return
        pattern = {"among": TOOL_CALL, "anchor_start": True, "anchor_end": True,
                   "sequence": [{"step": {"tool_name": t}} for t in expected]}
        b.rule("exact-order", f"the tool calls must be exactly {path}", "workflow_match",
               {"step_pattern": pattern}, "pass")
    elif mode == "contains_all":
        for tool in sorted(set(expected)):
            b.rule("contains", f"a tool call to '{tool}' must happen", "workflow_match",
                   {"no_node": _tool(tool)}, "violation", tool)
    else:
        b.refuse("mode", "exact_set also fails a session that calls any tool outside the set; Kura span "
                         "predicates match one value and have no 'not in this set'")


TRANSLATORS = {TOOL_POLICY: _tool_policy, WORKFLOW: _workflow}


def _tool_names(params: dict[str, Any]) -> list[str]:
    """Every tool name a check mentions (malformed values are left to the translator's validation)."""
    lists = [params.get(k) for k in ("required_tools", "forbidden_tools", "expected_tools")]
    names = [n for v in lists if isinstance(v, list) for n in v]
    maximums = params.get("max_calls_per_tool")
    return [n for n in [*names, *(maximums if isinstance(maximums, dict) else [])] if isinstance(n, str)]


def translate(checks: list[Any], *, prefix: str = "kitaru", extras: dict[str, Any] | None = None,
              allow_case_insensitive: bool = False) -> Export:
    """Translate Kitaru checks (evaluator configs) into Kura rule specs plus a refusal report.

    Each check is `{"evaluator", "version"?, "params"?, "name"?}`. A check whose
    Kitaru result has several parts becomes several rules: the Kitaru result
    fails when any of its rules finds a violation. A check naming a tool with an
    uppercase ASCII letter is refused unless `allow_case_insensitive` (Kura
    ignores case in tool names, Kitaru does not).
    """
    export, bases = Export(), set()
    for index, check in enumerate(checks):
        if not isinstance(check, dict) or not isinstance(check.get("evaluator"), str) or not check["evaluator"]:
            export.refused.append({"check": f"#{index}", "evaluator": "", "part": "",
                                   "reason": "a check needs an 'evaluator' name"})
            continue
        evaluator = check["evaluator"]
        params = {} if check.get("params") is None else check["params"]
        label = str(check.get("name") or evaluator)
        version = check.get("version")
        short = str(check.get("name") or evaluator.removeprefix("kitaru/")).replace("/", "-")
        base = _slug(f"{prefix}-{short}" if prefix else short, 36)
        while base in bases:
            base = _slug(f"{base}-{index}", 36)
        bases.add(base)
        builder = _Builder(export, base, label, evaluator, version if isinstance(version, int) else None,
                           extras or {})
        translator = TRANSLATORS.get(evaluator)
        if translator is None:
            builder.refuse("", f"{evaluator} " + NOT_STRUCTURAL.get(evaluator, JUDGE_REASON))
            continue
        if version is not None and (isinstance(version, bool) or not isinstance(version, int)):
            builder.refuse("version", "version must be an integer or null")
            continue
        if not isinstance(params, dict):
            builder.refuse("params", "params must be an object")
            continue
        unknown = sorted(str(k) for k in params if k not in PARAMS[evaluator])
        if unknown:
            builder.refuse("params", f"unknown {evaluator} params {unknown}; supported: {sorted(PARAMS[evaluator])}. "
                                     "Remove or fix them (Kitaru would reject them too)")
            continue
        upper = sorted({n for n in _tool_names(params) if n != n.lower()})
        if upper and not allow_case_insensitive:
            builder.refuse("params", CASE_REASON.format(names=upper))
            continue
        start = len(export.rules)
        try:
            translator(builder, params)
        except CheckError as exc:
            del export.rules[start:]
            builder.refuse("params", f"invalid {evaluator} params (Kitaru would reject them too): {exc}")
    names = [r.spec["name"] for r in export.rules]
    if len(names) != len(set(names)):
        raise CheckError("two rules got the same name; give the checks distinct 'name' values")
    return export


def load_checks(data: Any) -> list[Any]:
    """A checks file is a list of checks, `{"checks": [...]}`, or a Kitaru experiment (`evaluators`)."""
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for key in ("checks", "evaluators"):
            if isinstance(data.get(key), list):
                return data[key]
    raise CheckError("expected a list of checks, {\"checks\": [...]}, or an object with 'evaluators'")


def load_rules(data: Any) -> list[dict[str, Any]]:
    """Read back the rule specs of an `export` file."""
    if not isinstance(data, dict) or data.get("format") != RULES_FORMAT or not isinstance(data.get("rules"), list):
        raise CheckError(f"expected a rules file written by `export` (format {RULES_FORMAT})")
    specs = [r.get("spec") for r in data["rules"] if isinstance(r, dict)]
    if len(specs) != len(data["rules"]) or not all(isinstance(s, dict) for s in specs):
        raise CheckError("every rule needs a 'spec' object")
    for spec in specs:
        validate_rule_name(spec.get("name"))  # type: ignore[union-attr]
    return specs  # type: ignore[return-value]


# ----------------------------------------------------------------------- Kura


def kura_service(url: str | None) -> Service:
    name, token = env_token(KURA_TOKEN_ENVS)
    return Service("Kura", resolve_base_url(url, KURA_URL_ENV, DEFAULT_KURA_URL, "--kura-url"), token,
                   name or KURA_TOKEN_ENVS[0], "rules or admin role (PUT /v1/rules needs it; dry-run needs read)")


def fetch_experiment_checks(url: str | None, experiment_id: str) -> list[Any]:
    """The evaluator configs of one Kitaru experiment (`GET /api/v1/experiments/{id}`)."""
    name, token = env_token(KITARU_TOKEN_ENVS)
    if token.startswith("ZENPROKEY_"):
        raise HTTPFailure(f"{name} holds a ZenML Pro control-plane key; use a Kitaru server API key or a "
                          "session token in KITARU_API_TOKEN")
    service = Service("Kitaru", resolve_base_url(url, KITARU_URL_ENV, None, "--kitaru-url"), token,
                      name or KITARU_TOKEN_ENVS[0], "permission to read experiments")
    with service.client() as client:
        path = f"/api/v1/experiments/{kitaru_path_id(experiment_id, 'experiment id')}"
        experiment = service.json(client, "GET", path)
    return load_checks(experiment)


def dry_run(service: Service, specs: list[dict[str, Any]], window: dict[str, int], limit: int) -> list[dict[str, Any]]:
    """`POST /v1/rules/dry-run` for each unsaved rule; returns counts and violating targets."""
    out = []
    with service.client() as client:
        for spec in specs:
            body = {"rule": spec, "limit": limit, **window}
            answer = service.json(client, "POST", "/v1/rules/dry-run", json=body)
            out.append({"name": spec["name"], "judged": answer.get("judged"), "violations": answer.get("violations"),
                        "passes": answer.get("passes"), "truncated": answer.get("truncated"),
                        "violating": sorted(v.get("trace_id") or v.get("thread_id") or ""
                                            for v in answer.get("verdicts", []) if v.get("verdict") == "violation")})
    return out


def apply(service: Service, specs: list[dict[str, Any]], *, backfill: bool, window: dict[str, int],
          max_targets: int | None) -> list[dict[str, Any]]:
    """`PUT /v1/rules/{name}` for each rule, then optionally backfill it over existing traces.

    Every name is checked before the first request, so a bad name saves nothing.
    """
    for spec in specs:
        validate_rule_name(spec.get("name"))
    out = []
    with service.client() as client:
        for spec in specs:
            path = f"/v1/rules/{spec['name']}"
            saved = service.json(client, "PUT", path, json=spec, retry_statuses=frozenset({409, 429, 503}))
            row: dict[str, Any] = {"name": spec["name"], "version": saved.get("version")}
            if backfill:
                body: dict[str, Any] = {**window, **({"max_targets": max_targets} if max_targets else {})}
                totals, seen = {"judged": 0, "violations": 0, "passes": 0, "written": 0}, set()
                while True:
                    page = service.json(client, "POST", f"{path}/backfill", json=body)
                    for key in totals:
                        totals[key] += int(page.get(key) or 0)
                    cursor = page.get("next_cursor")
                    if not cursor:
                        break
                    if cursor in seen:
                        raise HTTPFailure(f"Kura returned the same backfill cursor twice for {spec['name']}")
                    seen.add(cursor)
                    body["cursor"] = cursor
                row["backfill"] = totals
            out.append(row)
    return out


# ------------------------------------------------------------------------ CLI


def _cli() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(description="Export Kitaru structural checks as Kura saved rules.")
    sub = cli.add_subparsers(dest="command", required=True)
    for command in ("export", "dry-run", "apply"):
        p = sub.add_parser(command)
        src = p.add_mutually_exclusive_group(required=True)
        src.add_argument("--checks-file", help="JSON list of Kitaru checks (evaluator configs)")
        src.add_argument("--kitaru-experiment", help="Read the checks of this Kitaru experiment")
        if command != "export":
            src.add_argument("--rules-file", help="Rules written by `export` (applied exactly as reviewed)")
            p.add_argument("--kura-url", help=f"Kura URL (default: ${KURA_URL_ENV}, else {DEFAULT_KURA_URL})")
            p.add_argument("--window-start-ms", type=int)
            p.add_argument("--window-end-ms", type=int)
        p.add_argument("--kitaru-url", help=f"Kitaru server URL (default: ${KITARU_URL_ENV})")
        p.add_argument("--prefix", default="kitaru", help="Rule name prefix (default: kitaru)")
        p.add_argument("--q", help="Kura search expression limiting which traces the rules judge")
        p.add_argument("--settled-for-ms", type=int, help="Idle time before Kura judges a trace")
        p.add_argument("--disabled", action="store_true", help="Save the rules disabled")
        p.add_argument("--allow-case-insensitive", action="store_true",
                       help="Export checks whose tool names have uppercase letters, accepting that Kura matches "
                            "tool names ignoring case while Kitaru matches them exactly")
        if command == "export":
            p.add_argument("--out", help="Write the rules file here instead of stdout")
        if command == "dry-run":
            p.add_argument("--limit", type=int, default=1000, help="Verdicts listed per rule (max 1000)")
        if command == "apply":
            p.add_argument("--backfill", action="store_true", help="Also judge existing traces")
            p.add_argument("--max-targets", type=int, help="Traces judged per backfill call")
    return cli


def main(argv: list[str] | None = None) -> int:
    args = _cli().parse_args(argv)
    extras: dict[str, Any] = {k: v for k, v in (("q", args.q), ("settled_for_ms", args.settled_for_ms))
                              if v is not None}
    if args.disabled:
        extras["enabled"] = False
    try:
        refused: list[dict[str, str]] = []
        if getattr(args, "rules_file", None):
            specs = load_rules(json.loads(Path(args.rules_file).read_text(encoding="utf-8")))
        else:
            checks = (load_checks(json.loads(Path(args.checks_file).read_text(encoding="utf-8")))
                      if args.checks_file else fetch_experiment_checks(args.kitaru_url, args.kitaru_experiment))
            export = translate(checks, prefix=args.prefix, extras=extras,
                               allow_case_insensitive=args.allow_case_insensitive)
            refused, specs = export.refused, [r.spec for r in export.rules]
            if args.command == "export":
                text = json.dumps(export.as_json(), indent=2, ensure_ascii=False)
                if args.out:
                    Path(args.out).write_text(text + "\n", encoding="utf-8")
                else:
                    print(text)
        for item in refused:
            print(f"refused: check {item['check']!r} ({item['evaluator']}) {item['part']}: {item['reason']}",
                  file=sys.stderr)
        if args.command != "export":
            window = {k: v for k, v in (("window_start_ms", args.window_start_ms),
                                        ("window_end_ms", args.window_end_ms)) if v is not None}
            service = kura_service(args.kura_url)
            result = (dry_run(service, specs, window, args.limit) if args.command == "dry-run"
                      else apply(service, specs, backfill=args.backfill, window=window, max_targets=args.max_targets))
            print(json.dumps({"rules": result, "refused": refused}, indent=2, ensure_ascii=False))
    except (HTTPFailure, CheckError, OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 2 if refused else 0


if __name__ == "__main__":
    sys.exit(main())
