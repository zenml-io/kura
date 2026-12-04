# Send Kitaru results back to Kura

Importing traces into Kitaru ([kitaru-importer.md](kitaru-importer.md)) moves data one way. These two scripts move results back, so Kura and Kitaru never disagree about which traces were judged bad (issue #24):

- [`examples/kura_kitaru_writeback.py`](../examples/kura_kitaru_writeback.py) copies **Kitaru evaluation scores** into Kura as annotations. Afterwards `score.required_tools:>=1` in `POST /v1/search` and `score_keys` in `POST /v1/aggregate` see them, and so do your own agents that sweep Kura.
- [`examples/kura_kitaru_rules.py`](../examples/kura_kitaru_rules.py) turns **Kitaru checks about tool order and presence** into Kura saved rules. Kura then applies the check to every new trace, including the traces you never shared with Kitaru, inside your own network.

Both are standalone PEP 723 scripts that need only `httpx` (they share [`examples/kura_kitaru_http.py`](../examples/kura_kitaru_http.py), so keep the three files together). Nothing changes in Kitaru itself.

**Why a script, and where it runs.** A hosted Kitaru usually cannot reach a Kura inside a private network. So the script runs inside that network: it reads from Kitaru's API (outbound), and writes to Kura (local). This is the same shape as `examples/kura_swarm.py`. A Kitaru worker running on premises could make the same calls itself, but that is a change to Kitaru's core and needs its own decision.

## Try it locally

```bash
export KURA_URL=http://127.0.0.1:18095 KURA_ANNOTATE_TOKEN=...   # Kura: scores (annotate role)
export KURA_RULES_TOKEN=...                                       # Kura: saved rules (rules role)
export KITARU_API_URL=https://kitaru.example KITARU_API_KEY=...   # Kitaru

# Scores: fetch one evaluation run, look at it, then write it.
uv run examples/kura_kitaru_writeback.py fetch --job "$JOB_ID" --out evals.json
uv run examples/kura_kitaru_writeback.py write --from-file evals.json --dry-run
uv run examples/kura_kitaru_writeback.py write --from-file evals.json

# Checks: translate, see what Kura would flag, then save the rules.
uv run examples/kura_kitaru_rules.py export --checks-file checks.json --out rules.json
uv run examples/kura_kitaru_rules.py dry-run --rules-file rules.json
uv run examples/kura_kitaru_rules.py apply --rules-file rules.json --backfill
```

`--job` is the id of the job that `POST /api/v1/evaluations` (or `kitaru session evaluate`) returned: one Kitaru evaluation run. `write --job` fetches and writes in one step; `export --kitaru-experiment ID` reads the checks of a Kitaru experiment instead of a file.

Tests: `tests/test_kura_kitaru_writeback.py` (no binary needed) and `tests/test_kura_kitaru_writeback_live.py` (runs against `.cache/.bin/kura` or `KURA_BIN`, skips otherwise). Both use a shared fixture of eight traces and score it with Kitaru's real evaluators from the `kitaru-evaluator` package.

## Part 1: scores to annotations

### What gets written

One Kitaru evaluation (an `EvaluationResponse`) becomes one Kura annotation:

| Kura field | From Kitaru | Example |
|---|---|---|
| `trace_id` or `thread_id` | The session's `external_id`, read the way the importer wrote it (below) | `01JF40…0002` |
| `span_id` (+ `trace_id`) | Only when a file record names a node (below) | |
| `key` | The evaluation `name` (the result name) | `required_tools` |
| `score` | `score`: a number as is, `true`/`false` as `1`/`0` | `1.0` |
| `label` | `value` if it fits Kura's 128 bytes, else `pass`/`fail` from `passed` | `fail` |
| `comment` | First line names the Kitaru evaluation; the explanation follows | `kitaru evaluation 3f2a… \| evaluator kitaru/tool-policy@3 \| run 6f1c… \| passed=false` |
| `source` | `kitaru:<evaluator>`, or `kitaru:<evaluator>@<version>` with `--source-mode versioned` | `kitaru:kitaru/tool-policy` |
| `idempotency_key` | `kitaru:<run id>:b<batch>:<digest>` | `kitaru:6f1c…:b0:f91a3e70ff6c8f64` |

**Why `key` is the result name, not the evaluator name.** One Kitaru evaluator writes several results. `kitaru/tool-policy` writes `required_tools`, `forbidden_tools`, `per_tool_maximums` and `tool_name_coverage` for every session. If all four had the key `kitaru/tool-policy`, they would share one Kura identity and each would erase the one before it: only the last would survive. With the result name as the key and the evaluator in `source`, every result keeps its own annotation, and the search reads naturally (`score.correctness:<0.5`). For a custom evaluator that writes one result named after itself, the two choices give the same key.

A value longer than 128 bytes goes into the comment (`value: ...`) instead of the label. A comment longer than Kura's 4 KiB is cut and marked `...(truncated; full text in Kitaru)`; the first line with the evaluation id always survives.

### Finding the Kura target

The importer stores the Kura id as the session `external_id` and records how it grouped the session in `metadata["kura.grouping"]`:

- `kura.grouping: "thread"` (the default) → the annotation targets `thread_id`. Kura applies a thread annotation to every trace of the thread in search and aggregates.
- `kura.grouping: "trace"` → the annotation targets `trace_id`.
- `kura.external_id_mode: "snapshot"` → the id ends in `@<16 hex digits>`; the script drops that suffix.

A session without that metadata (imported some other way) is skipped unless you pass `--target thread` or `--target trace`. The script never guesses from the shape of the id, and `--target` never overrides metadata that says otherwise. A session whose `imported_from` is not `kura` (`--imported-from` to change it) is skipped.

**Span-level results.** Kitaru 0.28's evaluations have no node field (checked in `kitaru/api_models/v1/evaluation.py`), so every evaluation fetched live is about a whole session. A file record may add `"node": {"external_id", "trace_id"?, "metadata"?}` (the fields of Kitaru's `SessionNodeResponse`) for an evaluator that judged one step; the annotation then targets that `span_id`. The importer sets a node's `external_id` to the Kura `span_id`, or to `trace_id/span_id` when two traces of one session share a span id; both forms work.

### Re-running is safe

Run the same file twice and the second run writes nothing:

1. The script sorts annotations the same way every time, so the same input always gives the same batches.
2. Kura accepts at most 1,000 annotations per request and requires every item in one request to share one `idempotency_key`. Each batch gets `kitaru:<run id>:b<index>:<digest>`, where the digest covers that batch's content.
3. Kura remembers recent keys and answers a repeated key with `annotations_added: 0`.

Why the digest is in the key: if the evaluation file itself changes (a score was edited, an evaluation was added), the changed batch gets a new key and is written, instead of being mistaken for a retry of the old batch and dropped.

Why erased targets do not move batch boundaries: the script cuts the full plan into batches and computes every key *first*, and only then removes annotations whose target was erased in Kura (a batch left empty is not sent). Here is what goes wrong the other way round. Run 1 writes score `1.0` for trace A in batch `b0`. Run 2 writes `2.0` for trace A. Then trace B, which sat in the same batch, is erased, and someone re-runs run 1's file. If B were removed before batching, `b0` would hold different items, get a new digest and a new key, and Kura would write A's old `1.0` over the newer `2.0`. Because B is removed after batching, `b0` keeps run 1's key, Kura recognises it, and A keeps `2.0`. The live test `test_rerunning_an_old_run_after_an_erasure_never_reverts_newer_scores` checks exactly this.

Kura keeps the last 256 operation keys. If more than 256 other writes happened since, a re-run writes the batch again. Nothing is duplicated even then: each annotation has the same identity as before, so the new copy replaces the old one.

When two evaluations of one run land on the same Kura identity (two snapshot-mode sessions of one thread, say), only the one Kitaru created last is written; the report lists the other under `skipped`.

### Safety

- Kura's URL comes only from `--kura-url` or `KURA_URL`, Kitaru's only from `--kitaru-url` or `KITARU_API_URL`. URLs inside the evaluation file are ignored. Whoever controls the URL receives the token, so the data must never choose it. URLs with embedded credentials, query strings or non-HTTP schemes are refused.
- Tokens come only from environment variables, never from flags. The write-back reads `KURA_ANNOTATE_TOKEN`, else `KURA_TOKEN`, else `KURA_ADMIN_TOKEN`; the rules script reads `KURA_RULES_TOKEN`, else `KURA_TOKEN`, else `KURA_ADMIN_TOKEN`; both read `KITARU_API_KEY`, else `KITARU_API_TOKEN`. Flags are never used for tokens so they stay out of shell history and `ps`. A ZenML Pro control-plane key (`ZENPROKEY_...`) is refused, because the script does not exchange it for a session token.
- Redirects are never followed; a `3xx` stops the run and names the target, so the token is never sent there.
- Any status outside `2xx` stops the run. `429` and `503` (and `409`, a manifest conflict, on writes that carry an idempotency key) are retried at most 5 times after `Retry-After` seconds (1 when the header is missing or not a finite number, at most 60).
- Error messages quote at most 300 characters of the response, with control characters replaced and every token (and any `Bearer ...` value) redacted.
- `--dry-run` prints the exact request bodies and contacts neither Kura nor (with `--from-file`) Kitaru.

## Part 2: checks to saved rules

### Which checks translate

A Kitaru check is an evaluator config: `{"evaluator", "version", "params"}` (Kitaru's `EvaluatorConfig`, as stored in experiments). A checks file is a list of them; each may also carry a `name`, which becomes part of the rule names. Two of Kitaru's built-in evaluators judge only which tools ran and in what order, and those translate exactly. A "tool call" is a Kura span with `span_type: "tool"`, because that is what the importer turns into a Kitaru `tool_call` node.

| Kitaru check | Kura rule (`traces` body) | `match_means` | Mirrors Kitaru result |
|---|---|---|---|
| `kitaru/tool-policy` `required_tools: [A]` | `{"no_node": {"span_type": "tool", "tool_name": "A"}}` | `violation` | `required_tools` |
| `kitaru/tool-policy` `forbidden_tools: [A]` | `{"any_node": {"span_type": "tool", "tool_name": "A"}}` | `violation` | `forbidden_tools` |
| `kitaru/tool-policy` `max_calls_per_tool: {A: n}` | `{"step_pattern": {"among": {"span_type": "tool", "tool_name": "A"}, "sequence": [{"step": {}, "min": n+1, "or_more": true}]}}` | `violation` | `per_tool_maximums` |
| `kitaru/workflow-conformance` `mode: in_order` | `{"sequence": [{"span_type": "tool", "tool_name": "A"}, ...]}` | `pass` | `workflow_match` |
| `kitaru/workflow-conformance` `mode: exact_order` (default) | `{"step_pattern": {"among": {"span_type": "tool"}, "anchor_start": true, "anchor_end": true, "sequence": [{"step": {"tool_name": "A"}}, ...]}}` | `pass` | `workflow_match` |
| `kitaru/workflow-conformance` `mode: contains_all` | one `no_node` rule per tool, as for `required_tools` | `violation` | `workflow_match` |

A list becomes one rule per entry, because a Kura rule has one pattern and Kura predicates cannot say "A or B". The Kitaru result fails when **any** of its rules finds a violation. The export file records, for every rule, which check and which Kitaru result it mirrors (`"kitaru": {"check", "evaluator", "version", "result"}`), and the rule's `description` says the same in words.

Why `max_calls_per_tool` uses a step pattern rather than `tool_count`: Kura's `tool_count` counts every span with that `tool_name`, including an LLM span that merely carries a tool name. Kitaru counts only tool calls. The step pattern keeps only tool calls (`among`), and `n+1` consecutive matching steps among them means more than `n` calls. Trace 8 of the shared fixture checks exactly this case.

Rule names are `<prefix>-<check name>.<part>.<tool>` (prefix `kitaru` by default, `--prefix` to change). They always fit Kura's 64-character limit and its `a-z 0-9 - _ .` alphabet: the script shortens the check name and the tool name *before* joining them, and whenever it had to change or cut a name it appends `-<6 hex digits>` of the original. So two long tool names that share a prefix (`super_long_tool_name_version_one` and `..._two`) still get two different rule names. A description longer than Kura's 1,024 bytes is cut at a UTF-8 character boundary. A rules file passed to `dry-run` or `apply` is checked against Kura's rule-name rule before any request, so a hand-edited name such as `..` can never turn `PUT /v1/rules/{name}` into a request to a different endpoint. `--q` limits the rules to traces matching a Kura search, `--settled-for-ms` sets how long Kura waits for a trace to go quiet, and `--disabled` saves the rules switched off.

### Which checks are refused

The script never approximates. Everything below is listed under `refused` with the reason, printed to stderr, and the command exits with status `2` (other rules are still exported):

| Check | Why Kura cannot apply it |
|---|---|
| Any evaluator that is not a Kitaru built-in (an LLM judge, a custom evaluator) | It runs code or a model that Kura cannot run. Keep it in Kitaru. |
| `kitaru/workflow-conformance` `mode: exact_set` | It also fails a session that calls any tool outside the set; Kura predicates have no "not in this set". |
| `kitaru/tool-policy` `numeric_rules` | They compare numbers inside tool inputs and outputs; Kura rules never read payloads. (The rest of the same check is still exported.) |
| `kitaru/model-policy` | Allowlists need "not in this set"; Kura does not store `requested_model`. |
| `kitaru/trajectory-signals` | No pass/fail verdict, and it compares tool inputs, while Kura's `min_repeat_tool_loop` compares a hash of the combined input and output text. |
| `kitaru/resource-budget` | Kitaru totals cost and tokens with its own node-selection rules, which Kura's per-span sums do not reproduce. |
| The other built-ins (`cost`, `latency`, `tool-call-patterns`, `tool-health`, `timing-profile`, `session-diagnostics`, `llm-call-signals`, `output-contract`) | They report numbers or findings without a pass/fail verdict, or read payloads. |
| `max_calls_per_tool` above 506, `exact_order` with more than 32 tools | Beyond Kura's step-pattern limits (512 states, 32 elements). |
| Params Kitaru itself would reject (conflicting lists, duplicates, empty lists, `params` that is not an object, an unknown parameter such as a misspelt `forbiden_tools`) | The check is invalid in Kitaru too. An unknown parameter is never silently dropped: a typo would otherwise export a weaker rule than the check you wrote. |
| Any tool name with an uppercase ASCII letter (unless `--allow-case-insensitive`) | Kura matches `tool_name` ignoring ASCII case; Kitaru matches it exactly. See "Case" below. |

Kura constructs with no Kitaru counterpart today (`ordering` with `within_ms`, `min_repeat_tool_loop`, `any_child`, thread rules) are not produced; write those as Kura rules directly ([querying.md](querying.md#check-every-new-trace-with-saved-rules)).

### When the two agree exactly, and the small differences

The shared fixture checks it end to end: Kitaru's real `tool_policy` and `workflow_conformance` fail exactly the traces that Kura's dry-run and backfill flag. Three differences remain, and none of them shows up unless your data has the case:

- **Sessions are traces.** A Kura rule judges each trace. That equals the Kitaru check for sessions imported with `group_by: trace`. For thread sessions (the importer default), a forbidden-tool rule still agrees at thread level (the thread breaks the rule exactly when one of its traces does), but required tools, order and call limits are judged per turn in Kura and per whole thread in Kitaru.
- **Case.** Kura compares tool names ignoring ASCII case; Kitaru compares them exactly. Concretely: a Kitaru check forbidding `Send_Email` does not fail a session that called `send_email`, but the Kura rule would. So by default the exporter refuses any check whose tool names contain an uppercase ASCII letter, with that reason. Pass `--allow-case-insensitive` (or `allow_case_insensitive=True` to `translate`) if your agent never has two tools whose names differ only in case and you accept Kura's matching. All-lowercase check names export as before; they still differ from Kitaru only if your traces record a tool under a name with uppercase letters.
- **Same-millisecond calls and unnamed calls.** Both order steps by start time. For two tool calls that start in the same millisecond, Kura breaks the tie by tree depth and a hash of the span id, Kitaru by its own node id. And Kitaru withholds a verdict (`passed: null`) while a tool call has no recorded name, where Kura's rule still judges.

## Things to settle

### 1. Permissions

Kura has a least-privilege role for each script (`ROUTE_POLICY` in `kura-engine/src/auth.rs`). Each also covers everything `read` covers, because the scripts read before they write (the write-back checks that each trace or thread still exists, and reviewing rules uses `dry-run` and `GET /v1/rules`):

| Role | Adds on top of `read` | Still cannot |
|---|---|---|
| `annotate` | `POST /v1/annotations`, MCP `kura_annotate` | delete, retention, GC, compact, ingest, change rules |
| `rules` | `POST /v1/rules`, `PUT /v1/rules/{name}`, `DELETE /v1/rules/{name}`, `POST /v1/rules/{name}/backfill` (backfill writes only `rule:<name>` verdicts), and the matching MCP tools | delete, retention, GC, compact, ingest, write other annotations |

`admin` keeps covering both. Concretely: if the machine that runs the write-back is compromised, or the script is pointed at the wrong Kura, its `annotate` token can add or overwrite scores, but `POST /v1/admin/delete` answers `403`, so it cannot erase a customer's history.

Setup:

- Give each script its own named token in `--tokens-file`, with the narrow role: `{"name": "kitaru-writeback", "role": "annotate", ...}` and `{"name": "kitaru-rules", "role": "rules", ...}` (or `--annotate-token` / `--rules-token`). The access log then names every request each script makes, and nothing else shares the secret.
- Export the token as `KURA_ANNOTATE_TOKEN` for the write-back and `KURA_RULES_TOKEN` for the rules script. Setups that still export `KURA_TOKEN` or `KURA_ADMIN_TOKEN` keep working: each script falls back to them in that order. Neither script ever reads the other's variable.
- Hand the token only to the job that runs the script, not to a long-running service, and remove the entry from the tokens file (Kura drops it within a second) when the integration is switched off.
- The Kura token never leaves your network: the script reads from Kitaru and writes to Kura, and Kitaru never sees the Kura token.
- `dry-run` only needs the `read` role; use a read token for reviewing rules.

Checked against the binary in `tests/test_kura_kitaru_writeback_live.py`: with only `KURA_ANNOTATE_TOKEN` and `KURA_RULES_TOKEN` set, the write-back writes all 32 scores and the rules script saves and backfills, while each token gets `403` from delete, retention, GC, compact, ingest and the other script's write route.

### 2. Re-evaluation

Kura decides which annotation is current by identity: `(target, lowercase key, lowercase source)`, where the target is `(trace_id, span_id, thread_id)`. Within one identity, the annotation committed last wins (commit order, never writer clocks; #19). Different identities never replace each other. So the `source` string decides what a re-evaluation does:

- **`kitaru:<evaluator>` (the default).** Version 3 and version 4 of `kitaru/tool-policy` write the same identity. When Kitaru re-scores a session, the new score replaces the old one in Kura. `score.required_tools:>=1` and `POST /v1/aggregate` show the current judgment only. The evaluator version and the run id stay visible in the first line of the comment.
- **`kitaru:<evaluator>@<version>` (`--source-mode versioned`).** Each version is its own identity, so the version 3 and version 4 scores sit side by side and `GET /v1/annotations` returns both. But search matches if *any* source matches, so a trace that version 3 failed keeps matching `score.required_tools:>=1` after version 4 passed it. And aggregates take the most recently committed score across sources.

**Default: `kitaru:<evaluator>`.** The issue's requirement is that a re-score replaces the old score, and Kura's search, aggregates and rule-scanning agents all read "the current judgment". With versioned sources, a stale failing score from an old evaluator version would keep a trace in every search for failures forever. Kitaru keeps the full history of every version anyway; Kura only needs the latest. Use `versioned` deliberately, for example while comparing two evaluator versions side by side, then go back.

One consequence to know: "latest" means *written* last, not *evaluated* last. If you write back today's run and then re-run the write-back of last week's run (after Kura has forgotten its idempotency keys), last week's scores win again. Write back runs in the order Kitaru produced them.

### 3. Deleted data

**What Kura does.** `POST /v1/admin/delete` erases the matching spans and, in the same commit, every annotation whose target is gone (the receipt reports `annotations_deleted`): a trace annotation when the whole trace was erased, a span annotation when its span was erased, a thread annotation when the whole thread was erased. Kitaru's scores for that trace disappear from Kura with it. After the erasure `GET /v1/traces/{id}` answers `200` with an empty body.

**Partial erasures.** A delete can remove only part of a trace or thread, and then the rest survives:

- *Some spans of a trace* (`trace_id` plus `attr_path`/`attr_value`). The trace and its trace-level annotations survive; only annotations on the erased spans go.
- *One turn of a thread* (`trace_id` of one turn). The thread and its thread-level annotations survive, because other turns still exist; the erased turn's trace and span annotations go.

**What Kura does not do by default.** A plain `POST /v1/annotations` does not check that an annotation's target exists (annotations may arrive before their spans). Checked against the binary: after erasing a trace, `POST /v1/annotations` for that trace id still succeeds and stores the annotation. The write-back comment can quote the evaluator's explanation, which may quote the erased conversation. So a naive write-back after an erasure would put data about an erased trace back into Kura. `POST /v1/annotations?skip_missing=true` does check (below).

**What the script does.** Before writing, it reads `GET /v1/traces/{id}` or `GET /v1/threads/{id}` for every target. A thread or trace that answers `404` or an empty body is not written. A span target is written only if its own `span_id` is among the spans that `GET /v1/traces/{id}` still returns; another surviving span of the same trace is not enough. The report lists each skipped annotation under `erased_in_kura` with the Kitaru evaluation id (and the `span` for span targets). Ids go into those URLs percent-encoded, with a thread literally named `.` or `..` sent as `%2E` / `%2E%2E`, so it is looked up as itself instead of `httpx` turning `GET /v1/threads/..` into `GET /v1`.

**What Kura does with `?skip_missing=true`.** The script sends every batch to `POST /v1/annotations?skip_missing=true`. Kura then drops each item whose target has no live span when the batch commits (same rules as the check above: the exact span for a span target, any span for a trace or thread), writes the rest, and reports the dropped count as `annotations_skipped` (the script sums it into the report's `annotations_skipped`). Kura runs that check and the commit while holding the same lock `POST /v1/admin/delete` holds for its whole run. So the old window is closed. Concretely: trace B passes the script's check, then an erasure of B starts. Either the erasure finishes first, and Kura skips B's annotation (`annotations_skipped: 1`); or the annotation commits first, and the erasure removes it together with B's spans. No annotation of an erased target is left either way. A batch whose every item is skipped writes nothing. A batch whose `idempotency_key` Kura already committed is answered as a retry (`annotations_added: 0`, nothing skipped) before any target is checked, so the key rule above still holds. Kura checks targets on the newest `CURRENT` it knows, and publishes the batch only if `CURRENT` has not moved since; if it has (for example, an erasure landed whose answer was lost), it checks again on the newer one. If `CURRENT` keeps moving, or the Kura process lost ownership to another writer, the answer is `409` with nothing written, and the script retries the batch. The script keeps its own check too: it is what fills `erased_in_kura` with evaluation ids. Older Kura binaries ignore the unknown query parameter and behave as a plain `POST /v1/annotations` (no `annotations_skipped` in the receipt, and the old window).

**What Kitaru should do with its copy.** Delete it. An erasure in Kura is usually a data subject request; the customer's obligation covers every copy, and Kitaru's imported session is a copy. Leaving it there means the customer's erasure is incomplete and the score in Kitaru now describes a trace nobody can look up. Concretely: whoever runs the erasure in Kura also deletes the Kitaru sessions that hold a copy (`DELETE /api/v1/sessions/{id}`), and treats any `erased_in_kura` entry in a write-back report as a reminder that a copy is still in Kitaru. Find those sessions by their metadata, not only by `external_id`:

- A **thread import** (the default) stores the thread id as `external_id`, so a session about an erased *trace* does not carry that trace id there. Its `metadata["kura.trace_ids"]` lists every trace it contains.
- A **snapshot import** (`kura.external_id_mode: "snapshot"`) adds `@<16 hex digits>` to the id, and every re-import makes another session; there may be several copies of one thread or trace.
- After a *partial* erasure the Kitaru session still holds the erased spans as nodes (`metadata["kura.span_id"]` on each node). Re-import the thread or trace, or delete the session.

Kitaru's delete can answer `409 Conflict` when a cohort version, investigation or replay still references the session. Remove that reference first (or ask the team that owns it); the copy is not gone until the delete succeeds. This repo does not automate the Kitaru deletion: deleting Kitaru data is a decision for the team that owns the Kitaru workspace.

## Known gaps and follow-ups

- A thread whose id has leading or trailing whitespace (`"case "`) cannot be scored: with `?skip_missing=true` Kura answers `400` for it, because `POST /v1/annotations` trims thread ids and the score would land on thread `"case"`. The run stops at that batch. Kura could accept the exact id instead of trimming it.
- Live write-back is session level only until Kitaru evaluations can name a node.
- Thread sessions and per-trace rules differ for order, presence and count checks (see "When the two agree exactly").
- Once Kura is public, both scripts can move next to the Kitaru importer package.
