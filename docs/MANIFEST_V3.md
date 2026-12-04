# Design: Manifest v3 (segmented `CURRENT`)

Status: **proposal, nothing implemented.** This is an on-disk and protocol change, so it needs
review, a TLA+ update checked with `everystate 0.4.2`, and only then code.
Scope: `kura-engine/src/{catalog.rs, engine.rs, store.rs, local_store.rs}` and `formal/`.

Update (issue #17): the Bloom half of this problem is solved without a segmented manifest. New
runs keep their Bloom filters in their own `.krun` object, so a `RunRef` costs ~0.8 KB of
`CURRENT` instead of ~10 KB (measured before/after in [`MANIFEST_SCALING.md`](MANIFEST_SCALING.md)).
The numbers below describe the state before #17. `CURRENT` is still O(live runs), so the
segmented design stays the next step if run counts grow another order of magnitude.

## 1. Problem

`CURRENT` is one JSON object holding every live `RunRef`, and each `RunRef` carries two base64
Bloom filters. Every commit (WAL ingest, compaction, retention, delete, annotation publish, and
the GC fencing no-op CAS) clones, re-encodes and re-uploads all of it, and every replica
re-downloads all of it when the ETag changes.

Measured numbers, quoted from [`MANIFEST_SCALING.md`](MANIFEST_SCALING.md) (local `--data-dir`,
no network, 3,000 traces per run):

| Live runs | `CURRENT` size | Bytes / run | 1-span commit p50 |
| ---: | ---: | ---: | ---: |
| 6 | 0.01 MB | 1.8 KB | 4.6 ms |
| 205 | 1.97 MB | 9.6 KB | 14.1 ms |
| 805 | 8.37 MB | 10.4 KB | 47–52 ms |
| 1,205 | 12.61 MB | 10.5 KB | 66 ms |

That is about 5 ms per MB locally, before any S3 transfer. The same document estimates (from the
Bloom sizing formula, not measured) 20–25 KB per full 55k-span run, so ~20–25 MB at 55M retained
spans and ~200–250 MB at 550M. Trace lookup (1.4–2.0 ms) and warm exact-count search (3.6–5.9 ms
at 1,205 runs) are not the problem; the commit path and replica bandwidth are.

**Goals.** Commit cost independent of retained run count; replicas fetch only what changed; v2
data readable in place; old binaries cannot corrupt a v3 prefix; no weakening of the five
invariants in [`FORMAL_VERIFICATION.md`](FORMAL_VERIFICATION.md).
**Non-goals.** Multi-writer; changing the `.krun` layout; changing query code or HTTP APIs.

## 2. What v2 is today (the contract v3 must preserve)

`Manifest` (`catalog.rs:87-105`), serialized as one JSON object by `encode_manifest`:

| Field | Growth | Who relies on it |
| --- | --- | --- |
| `version: u16` (= 2) | fixed | `decode_manifest` rejects `0` and anything `> 2` (`catalog.rs:1999`) |
| `generation: u64` | fixed | receipts, pins (`retired_at_gen`), GC / zero-match GDPR `fencing_cas` reconcile (`generation >= target`) |
| `fence_nonce: String` | fixed | single-writer fencing; checked first in `reconcile_current` (`catalog.rs:985`) |
| `live_runs: Vec<RunRef>` | **~10–25 KB per compacted run** | every query, compaction input selection, retention, GC protected set |
| `recent_receipts` | capped 1,000 | ingest idempotency (`batch_id` + digest), survives failover |
| `retired_runs: Vec<RetiredRunEntry>` | pruned after grace | failover-safe grace window; retired `.kannot` use `parquet_http_len = 0` |
| `annotation_runs` | O(1) after annotation compaction | `load_all_annotations`, GC protected set |
| `recent_ops` | capped 256 | lost-response reconcile for expire / replace / annotation commits |
| `revoked_run_ids` | capped 4,096, pruned with `retired_runs` | GDPR: refuse `/v1/runs/{id}.parquet` before physical delete |

`RunRef` (`run.rs:70-100`) is id, key, kind, row count, time/trace/thread min-max, five extents,
`object_bytes`, and `trace_bloom` / `thread_bloom` (`Option<CompactBloom>`, 10 bits per item,
capped at 32 KiB / 16 KiB raw, `run.rs:903-909`). The Blooms are essentially all of the per-run
bytes.

Protocol properties that code and the TLA+ model depend on:

- **One linearization point.** Objects are uploaded with `If-None-Match: *`, then one `If-Match`
  CAS on `CURRENT` makes them live. `install_view` swaps the `ArcSwap<Manifest>` before the caller
  returns.
- **Lost-response reconciliation** (`reconcile_current`): one strong GET of `CURRENT`; fence nonce
  is compared first; then "is my change present". WAL uses "run id in `live_runs`", compaction uses
  "all new ids in `live_runs`", the rest use an `op_id` in `recent_ops`. A fenced or uncertain
  writer never deletes what it uploaded (`WalPublishError::Uncertain`).
- **Retirement.** A removed run goes into `retired_runs` in the same CAS. It is deleted only when
  no `Weak<Manifest>` older than `retired_at_gen` is alive, no range pin holds it, and
  `retired_deletion_grace_secs` (30 s) has elapsed (`reclaim_drained_retired`).
- **Replicas** HEAD `CURRENT` every `replica_poll_ms`, GET it on ETag change, and install it in
  one step (`refresh_from_s3_diff`). They never write.
- **Orphan GC** (`run_gc_and_retention`): strong GET + nonce check; list direct children of
  `runs/` and `annotations/`; skip protected keys (live, persisted retired, locally retired,
  annotations) and in-flight uploads; candidate only if the ULID in the key is older than
  `orphan_gc_grace_secs` (1 h); then a no-op fencing CAS that advances the ETag so no delayed PUT
  can publish a candidate; re-filter; delete.

## 3. Alternatives

**A. Blooms in immutable side objects.** `CURRENT` keeps one slim `RunRef` (~0.5 KB, estimate)
per run plus a key and hash for a Bloom object (per run, or a new extent inside the `.krun`).
- For: smallest change; if the Bloom lives inside the `.krun` there is no new object kind and no
  new GC rule.
- Against: `CURRENT` is still O(runs): ~5 MB at 10,000 runs (10,000 × 0.5 KB, estimate), still
  rewritten per commit. Cold start needs one GET per run to get Blooms back into RAM (1,205 GETs
  at the measured top checkpoint) or lookups lose their zero-request pruning. Existing v2 runs
  have no Bloom extent, so migration needs a side object anyway.

**B. Segmented manifest.** `CURRENT` becomes a small root listing immutable manifest segments;
each segment holds ~64 full `RunRef`s including Blooms. Commits rewrite the root only.
- For: root is ~4 bytes per sealed run (§4.3); replicas fetch only new segments; Blooms stay in
  RAM so trace lookup is unchanged; in-memory `Manifest` view and all query code are unchanged.
- Against: a new object kind with its own GC and retirement rules; replica refresh and writer
  open stop being a single GET; reconciliation can no longer look for run ids in `CURRENT`.

**C. B plus tiered compaction of full runs** (merge ~55k-span runs into 500k–1M-span runs).
- For: cuts run count 10–20× (per `MANIFEST_SCALING.md`), which also cuts search fan-out and
  Bloom RAM, things B does not touch.
- Against: rewrites data (write amplification), needs a streaming merge to keep the bounded-RAM
  property `compact_one_batch` has today, and needs larger Bloom caps (a 32 KiB filter at 10
  bits per item holds ~26k traces: 32,768 × 8 / 10). It does not change the commit protocol.

## 4. Recommendation: B now, C later as its own design

B alone meets every stated goal, and it subsumes A: a segment *is* an immutable Bloom side
object, packed 64 runs at a time so cold start is N/64 GETs instead of N. C is independent, uses
the unchanged compaction commit path, and should be decided on measured fan-out and RAM numbers
after B ships. A alone is rejected because it leaves `CURRENT` linear.

### 4.1 Objects

| Object | Key | Mutability | Contents |
| --- | --- | --- | --- |
| Root | `CURRENT` | CAS-updated | fencing, generation, tail runs, segment list, bounded rings |
| Segment | `manifest/{ulid}.kseg` | immutable, `If-None-Match: *` | up to ~64 `RunRef`s with Blooms |

`.krun` and `.kannot` objects are unchanged.

### 4.2 Root schema (`version = 3`, JSON)

```
RootV3 {
  version: 3,
  generation, fence_nonce,                 // unchanged semantics
  tail_runs:  [RunRef],                    // WAL runs only, Blooms inline (they are small)
  segments:   [SegmentRef],                // ordered oldest -> newest
  recent_receipts, retired_runs, annotation_runs, recent_ops, revoked_run_ids   // as v2
}
SegmentRef {
  id, object_key, object_bytes, blake3_hex,   // hash is verified on every load
  run_count, row_count,
  min_start_ms, max_start_ms, max_retention_ms   // lets retention drop whole segments unread
}
```

Effective live set = `tail_runs` ∪ runs of every listed segment. The in-memory `Manifest` keeps
exposing a materialized `live_runs`, so `search`, `query`, `/v1/runs` and `view.sql` do not
change. Retired segments reuse `retired_runs` with `parquet_http_len = 0`, exactly like retired
`.kannot` objects today (`catalog.rs:1541-1547`), so they inherit persistence across failover,
the grace window, and GC protection with no new field.

### 4.3 Segment format and expected sizes

`KSEG` magic + format byte, then a length-prefixed record per run: the `RunRef` fields as today,
Blooms as raw bytes (no base64), a trailing blake3 of the body. Fixed order, no compression
(Blooms are high-entropy). Blooms are byte-identical to v2, so pruning behaviour is unchanged.

Estimates (arithmetic shown; none of this is measured):

- Segment of 64 runs: 64 × 10.5 KB measured v2 JSON per run ≈ 0.67 MB; raw Bloom bytes instead
  of base64 (× 3/4) gives roughly 0.5 MB. With 20–25 KB runs, roughly 1.0–1.2 MB.
- `SegmentRef` ≈ 250 B (26-char id, ~45-char key, 64-char hash, six numbers, field names).
  Per sealed run: 250 / 64 ≈ 4 B, against 10.5 KB today.
- Root at 1,205 runs: ~19 full + up to 7 small segments × 250 B ≈ 6.5 KB; tail of ≤ 32 WAL runs
  (`auto_compact_wal_runs`) × ~1.8 KB (the measured small-run row) ≈ 58 KB; `recent_receipts`
  1,000 × ~260 B ≈ 260 KB; `recent_ops` 256 × ~35 B ≈ 9 KB. Total ≈ 0.33 MB.
- Root at 10,000 runs: + 157 `SegmentRef`s ≈ + 39 KB, so ≈ 0.37 MB.
- At the measured 5 ms/MB that is about 2 ms over the 4.6 ms floor, against 66 ms measured at
  1,205 runs. The root is dominated by `recent_receipts`, not by runs (open question 3).

"Flat" therefore means: independent of run count for practical purposes, strictly 4 B per sealed
run. It also requires removing O(runs) *in-memory* work per commit: `gate.manifest.clone()`
(`catalog.rs:1050`) copies every Bloom today. Segments must be shared as `Arc<Segment>`.

### 4.4 Segment lifecycle

- **Create.** Every compaction commit writes its output runs into one new segment. Compacted
  runs never sit in `tail_runs`; WAL runs are never sealed.
- **Merge** (metadata only). When ≥ 8 segments hold fewer than 64 runs, the writer merges the
  oldest adjacent ones into one segment of ≤ 64 runs. The live run set does not change.
- **Copy-on-write.** Removing a run from a sealed segment (coalescing an under-full compacted
  run, retention, GDPR rewrite) writes a replacement segment without it, or drops the
  `SegmentRef` when nothing is left. Whole-segment retention expiry needs no segment PUT.
- **Retire.** Every replaced segment is appended to `retired_runs` in the same CAS.

## 5. Commit protocol

All commits hold `publish_gate` as today. Every v3 commit records an `op_id` in `recent_ops`,
and **reconciliation reads the root only**: "is my `op_id` present" (or, for WAL, "is my run in
`tail_runs`"). It never needs to fetch a segment. This replaces both the v2 compaction predicate
("all new ids in `live_runs`") and the `fencing_cas` reconcile predicate used by GC and zero-match
GDPR delete (`catalog.rs:710-750`, which compares `(live_runs, annotation_runs)` ids and must
instead compare `(tail_runs, segments, annotation_runs)` or record an `op_id`).

**WAL ingest** (same two requests as v2):
1. Build run, register key in `in_flight_uploads`, `PUT runs/{ulid}.krun` (`If-None-Match`).
2. CAS root: push to `tail_runs`, push receipt, `generation + 1`.

**Compaction / delete / retention rewrite:**
1. Build and PUT output run(s).
2. Build the new segment (outputs) and any copy-on-write replacements; register their keys in
   `in_flight_uploads`; PUT each `.kseg` (`If-None-Match`).
3. CAS root: remove inputs from `tail_runs`, swap `segments`, append input runs *and* replaced
   segments to `retired_runs`, record `op_id`.
4. Install the view; reclaim after pins drain and grace elapses, as today.

**Segment merge:** PUT merged segment; CAS root swapping k `SegmentRef`s for one and retiring
the k old segments.

| Crash / fault point | Resulting state | Recovery |
| --- | --- | --- |
| After run PUT, before segment PUT | orphan `.krun` | orphan GC by ULID age |
| After segment PUT, before root CAS | orphan `.krun` + orphan `.kseg`; root untouched | orphan GC |
| Root CAS lands, response lost | root already names the new segment | reconcile by `op_id` → `Committed`, install view |
| Root CAS times out, may land later | `UnchangedAtExpectedEtag` | return error, **delete nothing** (as `Uncertain` today); the GC fencing CAS later invalidates the delayed PUT |
| Root CAS returns 412, other nonce | fenced | set `fenced_out`, delete nothing, ever |
| Root CAS lands, crash before reclaim | retired runs and segments are in `retired_runs` | next writer inherits them (`from_initial`) |

No partially applied commit is ever visible, because a segment is unreachable until the root
CAS names it.

## 6. Readers, replicas, pins, grace

- **Writer open.** GET root; load every listed segment (hash-verified); *then* CAS the new
  `fence_nonce`. On 412, re-read the root and fetch only missing segments. Loading before
  fencing means a writer that cannot read the full manifest never takes over the prefix.
- **Replica refresh** becomes multi-step: HEAD root → GET root → GET segments not already cached
  by `(key, hash)` → install the whole view atomically. A WAL commit needs zero segment GETs.
- **Segment 404 or hash mismatch.** Re-GET the root. If the ETag changed, restart the refresh.
  If it did not, fail closed with `CorruptData`. **A missing segment must never be treated as an
  empty one**: on a replica that silently hides data; on a writer it would hand orphan GC every
  run in that segment.
- **Reader pins.** Unchanged for runs: a pinned `Arc<Manifest>` holds `Arc<Segment>`s in RAM, and
  queries never read `.kseg` objects, so segments need no `Weak` or range-pin tracking.
- **Grace window.** A retired `.kseg` is kept for `retired_deletion_grace_secs`, protecting a
  replica that fetched the previous root and is still fetching its segments. As in PR `#30`
  (`catalog.rs:490-509`), when a writer adopts a newly seen persisted retired segment (after a
  delayed retiring PUT or failover), it floors its local `retired_at_ms` at `now_ms` unless the
  segment is in `revoked_run_ids`, so replicas still get the full grace window. The existing
  assumption ("replica poll + query finishes within grace") gains one clause: root GET plus
  segment GETs finish within grace. Past that, the 404 rule above makes the replica retry rather
  than serve a wrong view.
- **GDPR.** `reclaim_revoked_immediately` already targets every locally retired key
  (`catalog.rs:1649-1689`), so retired segments that still name an erased run (ids, min/max
  `thread_id`, Blooms) are purged with it rather than waiting out grace.

## 7. Orphan GC and what could be deleted too early

New rules:

1. List direct children of `manifest/` as well, with suffix `.kseg` and the same ULID-age test.
2. **The protected set is transitive**: every key in the root, plus every run key inside every
   listed segment. Computing it from the root alone would mark every sealed run an orphan.
3. GC requires a fully loaded view at the generation its fencing CAS confirmed. Any segment
   load error aborts the GC pass.
4. `in_flight_uploads` covers `.kseg` keys from before the PUT until the root CAS resolves.
5. Reclaim of retired segments follows the retired `.kannot` path (grace only, no reader pins).

Hazards, each to be a model-checked scenario:

| Hazard | Why v2 did not have it | Rule that prevents it |
| --- | --- | --- |
| Sealed run deleted as orphan | every live key was in `CURRENT` itself | rules 2 and 3 |
| Segment deleted between upload and a delayed root CAS | same shape as the v2 WAL case | rule 4; never delete on `Uncertain`; GC fencing CAS advances the ETag first |
| New writer's orphan GC deletes a just-retired segment (old ULID) while a replica loads it | segments did not exist | retired segments persisted in `retired_runs` |
| Merge or copy-on-write loses a run | no metadata rewrites existed | action property: merge leaves the effective live set unchanged; copy-on-write removes exactly the intended ids |
| Stale writer deletes after takeover | covered | unchanged: fenced writers never DELETE; its own retired keys are no longer referenced by any root |
| Slow segment upload outlives ULID-age grace under a *different* writer's GC | same as runs today | a fenced writer cannot publish it; 1 h `orphan_gc_grace_secs` |

## 8. Migration and compatibility

| Binary | Sees v2 root | Sees v3 root |
| --- | --- | --- |
| v3 reader / replica | reads as today | reads root + segments |
| v3 writer, format v2 (default at first) | writes v2 | refuses to downgrade implicitly |
| v3 writer, `--manifest-format 3` | migrates (below) | writes v3 |
| old v2 binary | works | `decode_manifest` fails: "unsupported manifest version 3" |

**Migration** is one commit performed at writer open: read the v2 root, chunk compacted runs
into segments of 64 in ULID order, PUT the segments, then one CAS that writes the v3 root with
the new `fence_nonce` (WAL runs go to `tail_runs`; all rings carry over). A crash before the CAS
leaves a valid v2 root and orphan segments. No `.krun` is rewritten.

**Fencing old writers.** A v2 process cannot overwrite a v3 root: every write is `If-Match` on
an ETag the migration CAS replaced, so it gets 412; its reconcile GET then fails to decode, which
maps to `Uncertain` (no deletes) for ingest and aborts GC at `verify_ownership_for_gc`. A fresh
v2 process cannot open the prefix at all. Two things are *not* graceful and drive the rollout:
a running v2 writer does not set `fenced_out` on a decode error, so `/v1/readyz` stays green
while every write fails; and a running v2 replica keeps serving its last view forever.

**Rollout order.** (1) Ship v3-capable binaries everywhere, still writing v2. (2) Confirm no v2
binaries remain. (3) Restart the writer with `--manifest-format 3`. Serde ignores unknown fields
on `Manifest`, so the version bump is the *only* thing protecting old binaries; no v3 field may
ever be added under `version = 2`.

**Downgrade.** Explicit offline command that materializes a v2 root (open question 5).

## 9. S3 requests, before and after

Counts are derived from the code paths, not measured. N = live compacted runs.

| Operation | v2 | v3 |
| --- | --- | --- |
| WAL commit | PUT run + PUT `CURRENT` (O(N) bytes; 12.6 MB at N=1,205) | PUT run + PUT root (~0.3 MB est., flat) |
| Compaction commit | PUT run(s) + PUT `CURRENT` (O(N)) | PUT run(s) + PUT segment (+ PUT per rewritten segment) + PUT root |
| Segment merge | n/a | PUT segment + PUT root, about once per 8 compactions |
| GC pass | GET `CURRENT` + 2 LIST + PUT `CURRENT` (O(N)) + DELETEs | GET root + 3 LIST + PUT root + DELETEs |
| Replica poll, no change | 1 HEAD | 1 HEAD |
| Replica poll, change | HEAD + GET `CURRENT` (O(N)) | HEAD + GET root + GET new segments (0 for WAL commits) |
| Writer cold start | GET + PUT `CURRENT` (both O(N)) | GET root + ⌈N/64⌉ + ≤ 7 segment GETs (parallel; ~26 at N=1,205) + PUT root |
| Replica cold start | 1 GET (O(N)) | 1 GET root + same segment GETs |
| Trace lookup | 0 manifest requests (Blooms in RAM) | 0 manifest requests (Blooms in RAM) |

Cold start is the one place v3 issues more requests. Segments are immutable and hash-addressed,
so the NVMe disk cache can make restarts zero-GET (phase 5).

## 10. TLA+ changes required before implementation

To be added to `formal/KuraManifestProtocol.tla` and checked with
`everystate -workers 4 -deadlock -config formal/KuraManifestProtocol.cfg formal/KuraManifestProtocol.tla`.

**Constants:** `Segments` (segment ids, e.g. 3), `Formats == {2, 3}`.

**State variables**
- `s3_segs` — segment objects present under `manifest/`.
- `seg_runs` — `[Segments -> SUBSET AllRuns]`, fixed when the segment is uploaded.
- `s3_current` gains `tail`, `segs`, `ops`, `fmt`; `retired` entries gain a kind (run / segment).
- `w_segs`, `w_inflight_seg` — per-writer loaded segment set and in-flight segment upload.
- `w_open_pc`, `w_open_root` — writer open split into read root / load segments / fence CAS.
- `replica_pc`, `replica_root`, `replica_segs` — non-atomic replica refresh.
- `w_gc_candidates` and `w_reclaim_ready` extended to segment keys; `delayed_puts` carry `segs`.
- `w_bin` — `[Writers -> Formats]`, the binary's maximum understood format.

**Actions**
- `SegUpload(w, s, runs)`; `CompactPutSuccess / LostResponse / 412 / Reconcile` rewritten so the
  root changes `tail`, `segs`, `retired`, `ops`, and reconcile uses `ops` only.
- `SegMerge(w, olds, new)` and `SegCowRemove(w, old, new, removed)` (used by `ExpireRun`).
- `WriterReadRoot`, `WriterLoadSeg`, `WriterFenceCas` replacing the atomic `WriterBOpen`.
- `ReplicaFetchRoot`, `ReplicaFetchSeg`, `ReplicaSeg404Restart`, `ReplicaInstall` replacing the
  atomic `ReplicaRefresh`.
- `GcStartAndList`, `GcConfirmCas`, `GcDeleteCandidate`, `ReclaimCollect`, `ReclaimDelete`
  extended to segments; `GraceExpire` extended to retired segments.
- `MigrateV2ToV3(w)`; and for `w_bin[w] = 2`, every action that decodes a `fmt = 3` root is an
  error step that changes neither `s3_current` nor any object.

**Invariants** (the existing five are restated over `EffectiveLive(root) == root.tail ∪ UNION
{seg_runs[s] : s ∈ root.segs}`; none is weakened)
- `NoDanglingSegmentRef` — `s3_current.segs ⊆ s3_segs`.
- `NoDanglingCurrentRef` — `EffectiveLive(s3_current) ⊆ s3_runs`.
- `ReplicaNeverInstallsPartialView` — an installed replica view equals `EffectiveLive` of some
  root that was actually stored.
- `NoDeletedSegmentUnderLoader` — no in-grace retired segment, and no segment of the root a
  writer is about to fence, is deleted.
- `GcProtectsTransitively` — no GC candidate is in `EffectiveLive` of the root confirmed by the
  GC CAS.
- `V2BinaryNeverMutatesV3` — once `fmt = 3`, no writer with `w_bin = 2` changes `s3_current` or
  deletes a live or in-grace object.
- Action properties: `SegmentsImmutable` (`seg_runs[s]` never changes while `s ∈ s3_segs`),
  `MergePreservesLive`, `MigrationPreservesLive`.
- `NoLostCommittedWrites`, `FencedWriterNeverMutatesOrDeletesLive`, `OwnerNeverFalselyFenced`
  re-checked unchanged in meaning.

As with the original audit, two scratch mutations should be shown to fail before the spec is
trusted: GC protecting root keys only, and "segment 404 means empty segment".

## 11. Phased plan (small PRs)

Every PR touching the covered files follows `.agents/skills/verify-kura-manifest-protocol`, runs
`cargo test --locked`, and adds code in new modules (`catalog.rs` and `engine.rs` are over the
1,000-line limit and may not grow).

0. **This doc.**
1. **Spec only.** Add the v3 variables, actions, and invariants above on top of the synced v2 TLA+
   model (`#39` / Issue `#8`), with bounded CI configs that stay under 4.5 GB RSS. No Rust.
2. **No-format-change refactor.** `op_id` for WAL and compaction commits with root-only
   reconcile; `Arc`-shared run metadata so a commit does not copy every Bloom. Still writes v2.
   Re-run `bench_manifest_scale.py` to see how much of the 5 ms/MB was clone + encode.
3. **v3 read path.** `.kseg` codec with fuzz tests, root v3 decode, segment loader with the
   fail-closed rule, incremental replica refresh. Nothing writes v3 yet.
4. **GC and retirement for `.kseg`.** Transitive protected set, `manifest/` listing, retired
   segments in `retired_runs`. Must merge before any writer can emit a segment.
5. **v3 write path behind `--manifest-format 3`** (default 2): commits, migration CAS, DST
   faults at every row of the §5 table, `everystate conform` on exported traces. Segment caching
   on NVMe. Re-measure and update `MANIFEST_SCALING.md`, charts and `README.md`.
6. **Segment merge**, then flip the default, then the downgrade tool.
7. **Tiered run compaction (option C)** as a separate design doc.

## 12. Open questions

1. **Copy-on-write vs tombstones.** Tombstoned run ids in `SegmentRef` avoid a segment PUT on
   retention/delete but make the effective live set a three-way expression. Is copy-on-write of
   a ≤ ~1 MB segment acceptable for those background commits?
2. **Segment size and merge fan-in** (64 runs, merge at 8 small segments) are guesses. They
   trade cold-start GETs against copy-on-write cost. Decide from measurements in phase 5.
3. **`recent_receipts` now dominates the root** (~260 KB estimated at the 1,000 cap). Shrink the
   entry (auto batch ids repeat the digest), lower the cap, or accept it?
4. **Model-checking budget.** CI currently runs four bounded `everystate 0.4.2` configs (each up to
   4.68M distinct states and < 4.5 GB RSS on 2-vCPU GitHub runners). Segments, a non-atomic replica
   and a three-step writer open will multiply states; should merge/migration paths live in separate
   targeted `.cfg` files so every CI matrix leg stays under 4.5 GB?
5. **Downgrade.** Do we commit to a supported v3 → v2 path, and until what size?
6. **Stale v2 writers** stay `ready` after migration (§8). Is "upgrade everything first" enough,
   or should a v2 point release treat an unsupported version as fenced?
7. **Bloom RAM.** v3 keeps all Blooms resident (~10–25 KB per run, so ~100–250 MB at 10,000
   runs by the same per-run figures). Lazy per-segment loading would change the "zero requests
   per lookup" property. Out of scope here, or required for the 550M-span target?
8. **Local mode.** `LocalCasStore` gets the same layout under `<data-dir>/manifest/`. Is a
   per-commit segment `fsync` acceptable for single-node users, or should local mode stay v2?
9. **Should migration be automatic** once every binary is v3-capable, or always an explicit
   operator flag?

## 13. Things found in the current tree that affect this work

- PR `#39` (Issue `#8`) synced `formal/KuraManifestProtocol.tla` to `ac88cd2` (covering annotations,
  `recent_ops`, `revoked_run_ids`, `replace_runs_and_annotations`, `#29`'s zero-match GDPR
  `fencing_cas`, and `#30`'s delayed-PUT grace floor) and added a SHA-256 content-digest guard
  (`scripts/check_manifest_sync.py`) in CI. Phase 1 builds v3 directly on top of that synced spec.
- `ReplicaRefresh` and `WriterBOpen` are single atomic steps in the model; v3 makes both
  multi-step, which is where the new interleavings are.
- A manifest decode error during reconcile returns before `fenced_out` is set
  (`catalog.rs:981-985`), which is why a stale v2 writer would stay `ready` (§8).
