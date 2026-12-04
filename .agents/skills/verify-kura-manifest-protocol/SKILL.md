---
name: verify-kura-manifest-protocol
description: Formally verify Kura's S3 / LocalCasStore manifest coordination protocol (single-writer fencing, lost-response reconciliation, 409 Conflict (conflict-retry) answers, compaction & retention retirement, late annotations, GDPR deletes including the zero-match fencing CAS, multi-generation reader pins, read-only replica polling lag, and safe orphan GC) using TLA+ and everystate 0.4.2. Trigger whenever modifying kura-engine/src/catalog.rs, kura-engine/src/engine.rs (ingest/compaction/GC/range-pin paths), kura-engine/src/store.rs (CAS/list/delete), or kura-engine/src/local_store.rs.
---

# Verify Kura Manifest Coordination Protocol

This skill runs an exhaustive TLA+ state-space check over Kura's `CURRENT` manifest, fencing, reconciliation, retirement, and orphan GC state machine using **everystate 0.4.2** (a native Rust TLC-compatible model checker).

## Quick Check Command

```bash
everystate -workers 2 -deadlock \
  -config formal/KuraManifestProtocol.cfg \
  formal/KuraManifestProtocol.tla
```

- **Pinned tool:** `everystate 0.4.2` (verify with `everystate --version`).
- **Expected:** `Model checking completed. No error has been found.` and exit code `0`.
- **CI configs (run all four before recording a new digest; CI runs them in parallel with `-workers 2`).** Measured with `/usr/bin/time -l` on an ARM64 laptop, 2 workers. Every CI config must stay at or under **4.5 GB peak RSS** so it fits a 2-vCPU / 7 GB private-repo runner; roughly 800 bytes of RSS per distinct state on two writers, less on one.

  | Config | Scope | States generated / distinct | Depth | Time | Peak RSS |
  |---|---|---|---|---|---|
  | `KuraManifestProtocol.cfg` | every feature, two writers, one WAL batch, one rewrite, 409 steps | 18,752,548 / 3,474,726 | 25 | 47s | 2.94 GB |
  | `KuraManifestProtocol.annotations.cfg` | one writer, five annotation objects, two rewrites, concurrent `add_annotations` vs annotation compaction, 409 steps | 8,841,898 / 2,282,267 | 26 | 22s | 1.60 GB |
  | `KuraManifestProtocol.spans.cfg` | two writers, span runs only, two rewrites (`ConflictAnswers = FALSE`: state space unchanged by #22) | 29,774,891 / 5,393,704 | 27 | 68s | 4.56 GB (*) |
  | `KuraManifestProtocol.core.cfg` | pre-annotation scope at the original depth (two WAL batches, no rewrites; re-sends and zero-output compaction), 409 steps | 18,127,534 / 3,311,264 | 24 | 47s | 2.63 GB |

  (*) Measured at 2026-12-03 for issue #22. Max RSS of the identical `.spans` state space ranged from 2.76 to 4.56 GB over four runs on one laptop (peak memory footprint 3.87 to 4.23 GB) depending on memory pressure, so `.spans` is at the edge of the budget: do not grow it.

  ```bash
  for c in "" .annotations .spans .core; do
    /usr/bin/time -l everystate -workers 2 -deadlock -config formal/KuraManifestProtocol$c.cfg formal/KuraManifestProtocol.tla
  done
  ```
- **Local-only deep configs (too big for CI runners; run them when you change the model):**

  | Config | Scope | States generated / distinct | Depth | Time (4 workers) | Peak RSS |
  |---|---|---|---|---|---|
  | `KuraManifestProtocol.deep.cfg` | the previous main bounds: two WAL batches, two compaction outputs, three annotation objects (plus re-sends and zero-output compaction) | 103,673,515 / 19,379,565 | 30 | 176s | 8.08 GB (13.15 GB peak footprint) |
  | `KuraManifestProtocol.annotations_deep.cfg` | `.annotations` with two lost responses (or exhausted 409s) per behaviour | 71,722,342 / 17,267,906 | 29 | 92s | 7.96 GB (9.66 GB peak footprint) |
- **Conform checks (real Rust DST traces against the same spec; CI runs both):**
  ```bash
  KURA_DST_TRACE=/tmp/kura_dst_trace.jsonl KURA_DST_TRACE_PIN_GC=/tmp/kura_dst_trace_pin_gc.jsonl \
    CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_export_conform_trace
  everystate conform -config formal/KuraManifestProtocol.conform.cfg -hidden 4 -trace /tmp/kura_dst_trace.jsonl formal/KuraManifestProtocol.tla
  everystate conform -config formal/KuraManifestProtocol.conform_pin_gc.cfg -hidden 4 -trace /tmp/kura_dst_trace_pin_gc.jsonl formal/KuraManifestProtocol.tla
  ```
  `dst_export_conform_trace` covers annotations, compaction, GDPR delete, takeover, retention, GC and the zero-match fence. `dst_export_conform_trace_pin_gc` is the original scenario: an active writer's reader pin and replica grace across takeover, and the fenced writer's WAL orphan swept by GC. The tracer panics on any run or annotation ID it cannot map to a spec symbol.

## Coverage & Sync Record

- **Covered-files digest (SHA-256):** `ea989ce1ae483785f657c29197f157a377b7e88bad1fd46c336563efa15e2024`
- **Last confirmed sync commit:** `022210f0c38d62d7a6ea4ab0cd07c6fbe6a7596f` (`022210f`, human provenance only)
- **Drift guard:** `uv run scripts/check_manifest_sync.py` (CI job `manifest-sync`). It hashes the four covered files (sorted by path: `path NUL length NUL bytes` each, SHA-256) and fails unless this file and the `.tla` header record the same digest, that digest equals the current one, and both record the same 40-character provenance commit. It never looks the commit up in git, so it works in fresh clones, forks, shallow checkouts and after squash merges. On a pull request CI checks GitHub's merge commit, so any PR or stale branch that changes a covered file without re-recording the digest fails. `--print-digest` prints the current digest; `--rev HEAD` checks committed state only.
- **Spec files:**
  - `formal/KuraManifestProtocol.tla`
  - CI model configs: `formal/KuraManifestProtocol.cfg`, `.annotations.cfg`, `.spans.cfg`, `.core.cfg`
  - Local-only deep configs: `formal/KuraManifestProtocol.deep.cfg`, `.annotations_deep.cfg`
  - Conform configs: `formal/KuraManifestProtocol.conform.cfg` and `.conform_pin_gc.cfg` (traces from `kura-engine/src/dst_conform.rs`)
- **Covered Rust files & functions:**
  - `kura-engine/src/catalog.rs`: `Catalog::open_with_clock`, `Catalog::open_read_only_with_clock`, `Catalog::install_view`, `Catalog::pin_live_run`, `Catalog::is_run_revoked`, `Catalog::pin_run_for_range`, `Catalog::protected_keys_for_manifest`, `Catalog::refresh_from_s3_diff`, `Catalog::verify_ownership_for_gc`, `Catalog::confirm_gc_ownership_cas`, `Catalog::fence_zero_match_delete`, `Catalog::fencing_cas` (shared by GC and the zero-match GDPR delete), `local_retired_at_ms` (grace floor used by `Catalog::from_initial` and `Catalog::install_view`), `Catalog::prune_manifest_retired`, `Catalog::expire_runs_older_than`, `Catalog::reconcile_current`, `Catalog::publish_wal`, `Catalog::publish_compaction`, `Catalog::publish_annotations`, `Catalog::replace_runs_and_annotations`, `Catalog::finish_feed` (data-only `feed_safe_ms` CAS, see out of scope), `Catalog::reclaim_revoked_immediately`, `Catalog::reclaim_drained_retired`, `Manifest::record_op` (`MAX_RECENT_OPS`)
  - `kura-engine/src/engine.rs`: `Kura::ingest_with_permit`, `Kura::read_run_range`, `Kura::add_annotations`, `Kura::delete_data`, `compact_one_batch`, `compact_annotations`, `run_content_retention`, `run_gc_and_retention`
  - `kura-engine/src/store.rs`: `RunIo::put_if_absent`, `RunIo::put_if_match`, `RunIo::retry_conflicts` (bounded in-place 409 retries, `CONFLICT_ATTEMPTS`), `RunIo::try_put_if_absent` / `try_put_if_match` (one request: `PutOutcome::{Stored, PreconditionFailed, ConflictRetry}`), `settle` (409 on every attempt -> error), `is_http_conflict`, `RunIo::get_with_etag`, `RunIo::head_etag`, `RunIo::list_direct_keys`, `RunIo::delete_object`, `RunIo::invalidate_key`
  - `kura-engine/src/local_store.rs`: `LocalCasStore::open` (`.kura.lock`), `put_opts`, `get_opts`, `delete`
  - Not covered by the digest: `kura-engine/src/annotation_order.rs` (`.kannot` codec, `load_all_annotations`, `stamped_annotation_batches`, `effective_annotations`). It never touches `CURRENT`; `publish_annotations` only adds `AnnotationRunRef.commit_gen = next.generation` to the ref it already publishes, which the model abstracts away (it tracks batch identity, not latest-wins order). Likewise `publish_wal` stores `RunRef.commit_gen = next.generation` and rewrites / compaction outputs copy their sources' `commit_gen` (the span-dedup tie-break); the model tracks run identity, not row order.
  - Not covered by the digest: `kura-engine/src/bloom.rs` and `bloom_load.rs` (issue #17: per-run Bloom filters in a zstd skippable frame at the end of each run's `routes` extent, its checksum bound to the run id; `CURRENT` keeps only `RunRef.routes_bloom_len`). They only read the run objects a caller's pinned `Arc<Manifest>` lists, so they follow `ReaderPin` like every other sidecar read; decoded frames live only in `RunIo`'s bounded decoded cache, never in a `Manifest`. Covered-file changes, none of which changes a guard, CAS, retirement or delete path: `Kura::delete_data` loads the frames of its own pinned snapshot (`engine.rs:1722`); `Kura::spawn_bloom_prefetch` registers the startup prefetch as a background task that `shutdown()` stops (it re-pins the newest snapshot for each round of 64 runs); `query_trace` / `query_thread` run under `run_guarded_query`; uploads of rewritten, compacted and retention runs admit their Bloom frame bytes to the RAM cache (`admit_bloom_frame`); `Catalog::from_initial` and `Catalog::install_view` (before the swap) copy `revoked_run_ids` into `RunIo::set_revoked_runs`; `store.rs` keys decoded values by `(range, TypeId)` and gained `RunIo::get_decoded_shared` (single-flight decode that refuses, before the read and after the insert, any run `RunIo::is_run_revoked` names, evicting it with `invalidate_key`) plus the cache-only `RunIo::get_range_if_cached`. These only remove or reuse reads.
  - `compact_annotations` and the GDPR rewrite in `Kura::delete_data` can publish several `.kannot` objects when the survivors would encode past 512 MiB (`stamped_annotation_batches`). The model's single annotation-compaction / rewrite output stands for that set: every object is uploaded under one `InFlightUploadGuard` before the one `replace_runs_and_annotations` CAS that publishes them all, so they are written, protected from GC, published and retired together. `compact_annotations` now also returns without publishing when the split would not reduce the number of objects; skipping a compaction is always allowed in the model.

Check whether a branch touched any covered file since the model was last verified:

```bash
uv run scripts/check_manifest_sync.py            # fails and prints the new digest if so
git diff 022210f0c38d62d7a6ea4ab0cd07c6fbe6a7596f -- kura-engine/src/{catalog,engine,store,local_store}.rs
```

## Properties Verified (Plain English)

1. **`NoDanglingCurrentRef`**: No live `CURRENT` manifest ever points to a deleted WAL or compacted run object. *Harm if broken:* live queries and compactions fail permanently with 404 NotFound.
2. **`NoDeletedPinnedOrReplicaRun`**: No active owner's pinned reader snapshot (`Weak<Manifest>`), no in-grace retired run in `CURRENT.retired_runs`, and no read-only replica live/in-grace run is ever deleted out from under it. Stated exception: objects the GDPR immediate purge deleted skip the in-grace and replica clauses (never the owner-pin clause). *Harm if broken:* concurrent trace scans or DuckDB HTTP Range reads fail mid-query with 404.
3. **`FencedWriterNeverMutatesOrDeletesLive`**: Once another writer takes over `CURRENT` with a new `fence_nonce`, the stale writer never mutates `CURRENT` and never deletes objects belonging to the new writer (live, pinned, or in-grace). Exact scope for the GDPR immediate reclaim (`reclaim_revoked_immediately`): the Rust code deletes the delete's replaced keys **plus every locally retired key**, revoked or not, skipping grace (`catalog.rs:1736-1745`). Its deletes are checked only against the strict part (live in `CURRENT`, or pinned by the new owner's readers). Checking non-revoked keys against the in-grace clause too fails on the real code (10 states: A expires `w2`, A's GDPR delete commits, B takes over, A's reclaim deletes `w2` while it is in grace in B's `CURRENT`); DST seed 3 shows a lagging replica losing a never-revoked run the same way. That is an open Rust follow-up, not a model gap. *Harm if broken:* split-brain overwrite or silent data loss after failover.
4. **`NoLostCommittedWrites`**: Every WAL batch acknowledged with `Ok(CommitReceipt)` (and not expired by retention or removed by a GDPR delete) remains represented in `CURRENT.live_runs` across failover, compaction, rewrites, and GC. *Harm if broken:* acknowledged agent traces vanish silently.
5. **`OwnerNeverFalselyFenced`**: A writer that still owns `CURRENT` (`s3_current.nonce = w`) is never falsely marked fenced out after a single lost `CURRENT` PUT response or a `409 Conflict` answer (on one attempt or on all of them). *Harm if broken:* a single transient network blip permanently wedges the sole live writer.
6. **`NoResurrectedDeletedData`**: After a GDPR delete is acknowledged (including a zero-match delete, whose ack covers subject data whose upload call already returned), no live run or annotation batch holds the deleted data. *Harm if broken:* erased personal data is served again.
7. **`NoLostCommittedAnnotations`**: Every acknowledged annotation batch (not removed by a GDPR delete) stays in `CURRENT.annotation_runs`, including a batch `add_annotations` publishes while annotation compaction is preparing (carried forward by `replace_runs_and_annotations`). The model uses distinct batches with distinct keys: it does not model latest-wins supersession of the same `(target, key, source)` by a later batch. *Harm if broken:* saved evaluator scores disappear.
8. **`NoDanglingAnnotationRef`**: Every `.kannot` object listed in `CURRENT` exists. *Harm if broken:* every annotation query fails with 404.
9. **`GdprEarlyPurgeScope`**: The GDPR immediate purge deletes only retired objects, never live ones or ones the owner's readers pin.
10. **`ReplicaRecoversAfterRevocation`**: Once a replica has polled the current generation, its live view exists and it refuses every revoked run id.
11. **`AnnotationPublishedAtMostOnce`**: A retried annotation batch (same `idempotency_key`) is published at most once, for retries that arrive while the key is still in the 256-entry `recent_ops` dedup window (`MAX_RECENT_OPS`, `catalog.rs:32`); the model keeps `recent_ops` unbounded.

## Bounds & Assumptions (Honest Scope)

- **Model bounds:** each config file lists its constants and why. The main config uses `Writers = {"A", "B"}`, `WalRuns = {"w1"}`, `CompactRuns = {"c1"}`, `AnnRuns = {"a1", "a2", "a3"}`, `AnnOps = {"k1", "k2"}`, `RwToks = {"t1"}`, `MaxEtag = 5`, `MaxGen = 4`, `MaxLostResp = 1`, `MaxUploads = 2`, `ConflictAnswers = TRUE` (`FALSE` only in `.spans`, for its memory budget). `MaxLostResp` bounds every ambiguous outcome together: lost responses, delayed PUTs, failed PUTs, and `409` on all `CONFLICT_ATTEMPTS` requests (`WalPutConflict`, `RwPutConflict`, `ZmPutConflict`); `GcPutConflict` (GC gives up after a `409` fence) is unbudgeted. A `409` that a later attempt gets past is a stutter (re-sending the same conditional PUT later is a CAS step taken later), so it has no step. Each GDPR delete, zero-match delete, content-retention rewrite or annotation compaction spends one `RwToks` token (for the zero-match delete this is only a model budget). Not covered together in CI: concurrent `add_annotations` vs annotation compaction **and** failover in one behaviour (`.annotations` is single-writer; failover with annotation compaction is in the main config), and two lost responses (`.annotations_deep`, local only).
- **Assumptions required for safety:**
  - The object store honors linearizable conditional PUTs (`If-Match` / `If-None-Match: *`) and strong `GET` on `CURRENT`. A `409 Conflict` answer means the request was refused without writing it. Tested for `LocalCasStore` under `.kura.lock` and VersityGW; `kura check-store` checks a given bucket; the real-service matrix is open in issue #22 (`docs/operations.md`, Object store compatibility).
  - Read-only replica polling + query duration finishes within `retired_deletion_grace_secs` (default 30s). A replica stalled longer than `deletion_grace` can observe 404 on a retired run; the model encodes this in `GraceExpire` (`replica_gen >= b.gen`).
  - `orphan_gc_grace_secs` is modeled conservatively as **0** (every unprotected run is eligible immediately), so the proof does not depend on wall-clock skew for orphan GC safety.
  - Deletion grace is a generation watermark that starts when a retired entry becomes visible in `CURRENT`. The code matches this only because `local_retired_at_ms` floors a newly observed entry's `retired_at_ms` at the adopting writer's clock (PR #30). Removing that floor reintroduces a bug the model cannot see; `grace_timer_tests` and DST seed 1150 cover it.
  - After a GDPR delete of a subject is acknowledged, the client does not re-submit that subject's annotation batch (new data no delete promises to block). Earlier uploads and their delayed PUTs are all modelled.
  - GC's use of `fencing_cas` is modelled as one atomic step for "CAS landed" (stored, or lost response reconciled as committed) and for the 412 outcomes. Not modelled: a GC fence PUT that is delayed, makes GC give up without deleting, and lands later (it only advances the generation and prunes the retired list it computed when sent). GC's object deletes after the fence are separate steps (`GcDeleteCandidate`, one per object), so failover, delayed PUTs and rewrites interleave between the fence and every delete. The zero-match delete's use of the same `fencing_cas` is modelled for every outcome (stored, lost response, delayed PUT, 412, reconcile, failed reconcile GET).
  - Each writer has a main process and an annotation compaction process. They share the writer's view, the InFlightUploadGuard set and `publish_gate`; a process holds the gate while it is in an ambiguous / 412 phase (the code keeps the lock through `reconcile_current`). The model releases the gate between a same-owner-advanced reconcile and the retry CAS, which only adds interleavings. `compact_lock` serialises WAL compaction, annotation compaction, GDPR delete and content retention inside one writer.
  - When a non-zero GDPR delete is acknowledged by a writer that still owns `CURRENT`, its promise also covers subject data whose upload call already returned (the same rule as the zero-match ack), so a delayed WAL PUT holding the subject cannot resurrect it after a delete that only removed annotations.
  - Span dedup (`dedup.rs`) is modelled at payload level: `WalResendUpload` uploads a WAL batch that also carries a copy of an earlier batch's payload (a client re-send, never the GDPR subject), and `CompactDropAll` is a compaction whose every input payload has a copy in another live run of the writer's view, so it uploads nothing and publishes no output run. Its CAS records a fresh op id (a never-uploaded `CompactRuns` symbol) in `recent_ops`, and `CompactReconcile` treats it as committed only when that op id is in `recent_ops` and every input left `CURRENT`, exactly like `publish_compaction`. `CompactPutFailed` (a compaction PUT that errors and never reaches S3) is modelled so the reconcile after a failed zero-output PUT is explored. A compaction PUT that lands later is still not modelled. `ExpireRun` and retention rewrites count a payload as expired only when no other live run still holds a copy.
- **Out of scope for the TLA+ model:** which copy of a repeated span wins and which rows a compaction keeps (`dedup.rs`; the model tracks payloads per run, not rows), Parquet/FTS/Cols byte encoding, HTTP routing/auth, RAM/NVMe cache eviction, and OS crash/power-loss filesystem semantics (`fsync` behavior in `local_store.rs`), and the change-feed horizon `CURRENT.feed_safe_ms` (`feed.rs`; data only: no guard, retry, retirement, GC or delete reads it). It is written by `publish_wal`'s own CAS (`FeedTicket::safe_point`), by the takeover fence in `Catalog::open_with_clock`, and by `Catalog::finish_feed`, an owner CAS under `publish_gate` that changes only `generation` and `feed_safe_ms` after a stamped batch ended without publishing. Like GC's `fencing_cas(None)` it only moves `CURRENT`'s ETag forward (without pruning `retired_runs`), never deletes or retires, skips when fenced, and after a 412 only adopts same-owner state through `reconcile_current`; a batch whose publish was uncertain never calls it. `paging_feed_tests.rs`, `paging_tests.rs` and the `feed.rs` unit tests cover it.

## Workflow When Changing Covered Code

1. **Run `uv run scripts/check_manifest_sync.py`** and diff against the sync commit above. If your change alters any guard, CAS retry, retirement rule, pin lifetime, or delete path in the covered files, update `formal/KuraManifestProtocol.tla` to reflect what the **actual changed code** permits (keeping exact `file:line` citations).
2. **Run `everystate`** with the Quick Check Command above.
3. **If an invariant fails (exit code `12`):**
   - Walk every step of the counterexample trace back to the cited Rust lines.
   - **Never weaken an invariant to make the check pass.**
   - If the real Rust code genuinely permits the failing sequence, you found a real concurrency bug — fix the Rust code (and add a regression test), then update the model to match the fix and re-run.
   - Only revise the model if the real Rust code already contains a guard that the model omitted.
4. **Record the new digest** in this `SKILL.md` and in the header of `formal/KuraManifestProtocol.tla` **only after** confirming the spec matches the new code, `everystate` exits `0` on all four CI configs (and the two deep configs), `everystate conform` accepts both fresh DST traces, and `cargo test --locked` passes. Get the digest from `uv run scripts/check_manifest_sync.py --print-digest`, and set the provenance commit in both files to the commit you verified (any commit; it can be the parent of a one-commit PR). Then run `uv run scripts/check_manifest_sync.py` again.
5. **Prove the checker can still fail** when you change an invariant-relevant path (issue #22: M7-M12 in `docs/FORMAL_VERIFICATION.md`, e.g. `WalPutConflict` acknowledging the batch fails `.core` with `NoLostCommittedWrites` in 3 states): apply a scratch mutation that removes the guard, confirm `everystate` exits `12`, revert it. Record results in `docs/FORMAL_VERIFICATION.md`. Example: making `CompactReconcile`'s zero-output `present` vacuously `TRUE` (the pre-fix `publish_compaction`) fails `.core` with `NoDanglingCurrentRef` in 11 steps (re-send, zero-output compaction, failed PUT, reconcile retires the still-live input, reclaim deletes it).
