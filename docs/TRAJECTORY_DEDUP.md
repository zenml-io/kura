# Resent chat history: what it costs Kura today, and what to do about it

Status: the first step has shipped as an opt-in flag, `--split-items` (see
[What `--split-items` does today](#what---split-items-does-today)). It needs no on-disk format
change. Global (cross-session) dedup and a native item table are still open; a native format
would be an on-disk change and needs its own design doc first.

## The problem in one paragraph

An agent resends its whole chat history on every LLM call, and OTel GenAI instrumentation stores
that history on every span. In the dataset below, 97% of the bytes sent are repeats. Judgment
Labs' TrajectoryStore post (December 2026) argues for storing each message, tool call and tool
result once as its own "item", with each call keeping the ordered list of item hashes it was
given. This document measures how Kura behaves on that kind of data, using the engine as it is.

## What was measured

`uv run scripts/bench_trajectory_dedup.py --sessions 150 --seed 7` generates 150 coding-agent
sessions (7,419 LLM calls, longest session 307 calls). Long sessions compact their history into a
summary (467 times) and sometimes edit an old tool result. The same sessions are loaded into
four separate local Kura stores:

| Layout | What is stored |
| --- | --- |
| `full` | What OTel sends today: every LLM span carries the whole history. |
| `delta` | Every LLM span carries only the messages that are new since the previous call. |
| `items` | Each distinct item is one row, once per session. Each call is a small row with a list of item hashes. |
| `items-global` | As `items`, but an item is stored once across all sessions. |

`items` and `items-global` use today's engine unchanged: the reshaping happens in the client.

Dataset: 1,566 MB of history sent across all calls, 45.5 MB of distinct items, 11.6 MB when the
distinct items are compressed with Zstd level 3 (the practical floor).

## Results

Local `--data-dir`, 4 vCPU VM, engine at `c095502`. Stored bytes and match counts are
deterministic for the seed. Times are from one run on a shared machine: indicative only.

| | `full` | `delta` | `items` | `items-global` |
| --- | ---: | ---: | ---: | ---: |
| Bytes sent to Kura | 1,775 MB | 389 MB | 189 MB | 50 MB |
| **Stored** | **210.3 MB** | 132.0 MB | 69.2 MB | **23.9 MB** |
| of which Parquet | 98.0 MB | 85.8 MB | 42.7 MB | 12.0 MB |
| of which search index | 112.0 MB | 45.8 MB | 25.9 MB | 11.5 MB |
| Stored vs the 11.6 MB floor | 18.1× | 11.4× | 6.0× | 2.1× |
| Ingest + compaction time | 178 s | 63 s | 36 s | 17 s |
| Matches for one user message (truth: 1) | 10 | 1 | 1 | 1 |
| Matches for an ordinary word (truth: about 112 items) | 3,294 | 938 | 458 | 121 |
| Exact count latency (warm) | 0.7–0.9 ms | 0.8 ms | 0.7–0.8 ms | 0.8–0.9 ms |
| Count + newest 20 hits | 34–99 ms | 50–89 ms | 20–27 ms | 5–9 ms |
| Load the longest session | 298 ms, 77.9 MB | 90 ms, 16.6 MB | 49 ms, 6.6 MB | 7 ms, 1.75 MB (incomplete, see below) |

## What `--split-items` does today

Start Kura with `--split-items` (or `KURA_SPLIT_ITEMS=true`) and send exactly what you send now.
When a span's `prompt` is a JSON array of message objects (the OTel `gen_ai.input.messages`
shape), Kura:

1. stores each message once per thread as an **item row** (`span_type: kura.item`, `name` = the
   message's role). Its `span_id` is a hash of the message text, so a message resent by a later
   call is the same row, and the existing repeated-span handling keeps one copy;
2. replaces the span's `prompt` with the ordered list of item ids;
3. on `GET /v1/traces/{id}` and `GET /v1/threads/{id}` (and the MCP tools built on them), hides
   item rows and rebuilds every prompt, so readers see the same JSON array they sent. Each
   message is byte-for-byte identical; only whitespace between messages is not kept.

Same benchmark, same plain input as `full`, measured on the build in this PR:

| | `full` | `full` + `--split-items` | `items` (client reshaped, ideal per session) |
| --- | ---: | ---: | ---: |
| Bytes sent to Kura | 1,775 MB | 1,775 MB | 189 MB |
| **Stored** | **210.3 MB** | **102.7 MB** | 69.2 MB |
| of which Parquet | 98.0 MB | 58.5 MB | 42.7 MB |
| of which search index | 112.0 MB | 43.1 MB | 25.9 MB |
| Stored before compaction (WAL) | 336.5 MB | 180.7 MB | 99.5 MB |
| Ingest + compaction time | 150 s | 64 s | 31 s |
| Matches for one user message (truth: 1) | 10 | 1 | 1 |
| Matches for an ordinary word (truth: about 112 items) | 3,294 | 930 | 458 |
| Count + newest 20 hits | 34–93 ms | 18–34 ms | 21–22 ms |

Half the storage and less than half the ingest work, with no client change. The remaining gap
to `items` is tool output and assistant replies, which are still stored twice: once on their own
span and once as a message in the next call's history (the ordinary-word count of 930 shows the
same thing).

How to use it in search:

- A text search now returns the message once, as an item row. `prompt:`, `completion:` and
  `tool:` scopes follow the message's role (`user`/`system`, `assistant`, `tool`).
- To list the calls that were given a message, search for the item's `span_id`:
  `prompt:<item span_id> AND span_type:llm`.
- To leave items out of a query, add `NOT span_type:kura.item`.

Known limits of this first step (it is opt-in for these reasons):

- **Counts include item rows.** `/v1/aggregate`, thread summaries, thread-level pattern queries
  and `spans_accepted` in ingest receipts count item rows unless you filter them out. Each
  thread also gets one extra synthetic trace that holds its items.
- **Deleting one trace does not delete the thread's shared messages.** Delete by `thread_id` or
  by attribute removes them (items carry the attributes of the first call that sent them).
  Delete by `trace_id` removes the calls but leaves messages other traces of the thread may use.
- **Retention is not item-aware.** If an item expires while a later call still refers to it,
  that message is shown as a placeholder (`[kura: item ... is no longer stored]`).
- **DuckDB and Parquet exports show the stored form**: item rows and reference lists, not
  rebuilt prompts.
- **Thread and trace loads return rebuilt prompts**, so a long session is as large over the
  wire as before. A compact "items once + references" response is not exposed yet.
- Dedup is per thread (per trace when a span has no `thread_id`). Nothing is shared across
  sessions. Only prompts that are a JSON array of objects are split.

Found while testing, not caused by this change: a word that directly follows a line break
inside a JSON-encoded prompt is indexed with a leading `n` (from the `\n` escape), so searching
for that word misses it. This affects any JSON-encoded prompt today and deserves its own fix.

## What the numbers say

1. **Zstd already removes most repeats from the Parquet data.** 1,775 MB sent becomes 98 MB of
   Parquet, only 14% more than `delta`. Sorting by session keeps the copies next to each other.
2. **The search index is where the copies hurt.** It indexes every copy, so it is 112 MB in
   `full` against 26 MB in `items`. The index is now bigger than the data.
3. **Counting is not slower.** Kura answers counts from the index in under 1 ms in every layout.
   The "10× faster queries" claim is about engines that scan; it does not transfer to Kura.
4. **The answers are wrong in a different way: they are inflated.** An ordinary word matches
   3,294 spans when about 112 distinct items contain it. A user cannot tell copies from
   occurrences, and `delta` does not fix it because tool results still appear twice.
5. **Reading a session back is 6× slower and 12× larger** in `full` than in `items`.
6. **Ingest and compaction cost 5× more** in `full` than in `items`, and 9× more bytes cross
   the network.
7. **Most of the remaining gain is across sessions.** `items` stores 184 MB of item text because
   the same file is read in many sessions; storing items once globally cuts stored bytes from
   69 MB to 24 MB. How large this effect is depends on the workload: this generator has every
   session working in one 400-file repository.
8. **Per-call hash lists are small if encoded well.** As plain lists they are 4.4 MB here. Stored
   as "same as the previous call up to position k, then these new hashes" they are 0.7 MB.

Overall: against today's default, storing items once is **3× smaller per session and 8.8×
smaller globally**, not 63×. Kura starts from a much better place than a ClickHouse span table,
but the gap is real.

## What today's engine cannot do, even with the `items` reshaping

- Items pretend to be spans (`span_type: "item"`), so trace views and span counts are polluted.
- Rebuilding "exactly what call 37 was given" is a client-side join of the hash list to items.
- With global scope, an item lives under the session that saw it first, so loading another
  session by `thread_id` misses it (the 1.75 MB above is incomplete). There is no fetch by hash.
- `prompt:foo` on an LLM span no longer matches, because the span no longer holds the prompt.
- Only clients that reshape their data benefit. Plain OTel senders get none of it.

## Options

**A. Convention only.** Document the `items` reshaping and ship it in the SDK examples.
No engine work, 3× smaller, but all five limits above remain.

**B. Split on ingest, store as rows.** The OTLP endpoint splits `gen_ai.input.messages` into
item rows itself. Plain OTel senders benefit and no format changes, but items are still fake
spans and reconstruction is still a join.

**C. Native items.** Each run gets an item table (content-addressed inside the run) and each
LLM span keeps a prefix-encoded list of item references. The search index covers each item
once. Reads rebuild `prompt` on the fly, so the HTTP API, MCP tools and the DuckDB view keep
working, and search gains "return items" with "seen by N calls, first in call X". Dedup scope is
the run: compaction already sorts by session and merges runs, so cross-session repeats inside a
run are removed too. This is a new on-disk layout.

## Recommendation

Do C, in two steps. First B behind a flag (**done: `--split-items`**), because it needs no format
change and tells us what real senders' message arrays look like (roles, tool call shapes,
images, edits). Next: make counts and deletes item-aware, stop storing tool output and replies
twice, and add a compact session response. Then a design
doc for C that covers the run layout, the read-side reconstruction, DuckDB visibility, GDPR
delete of a single item, and backward compatibility with existing runs.

## Limits of this measurement

- Synthetic text (Zipf-like word frequencies over a 45k vocabulary). Real prose and code compress
  differently, which moves the Parquet and index numbers.
- One repository shared by all sessions, which favours global dedup.
- 150 sessions on one machine with local disk. No S3, no concurrent ingest.
- Not compared against TrajectoryStore itself; their figures come from their own data.
