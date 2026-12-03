# Formal Verification & Deterministic Simulation in Kura

Kura replaces Postgres with a single `CURRENT` manifest file stored on S3 (or local disk via `LocalCasStore`). Getting that protocol right under crashes, dropped HTTP responses, delayed conditional PUTs, writer failovers, read-only replica lag, and orphan garbage collection is where normal unit tests miss subtle interleavings.

We verify Kura's coordination protocol with **two complementary checks**:

1. **Exhaustive TLA+ model checking** ([`formal/KuraManifestProtocol.tla`](../formal/KuraManifestProtocol.tla)) using `everystate 0.4.2` — explores every possible interleaving of writers, network timeouts, delayed PUTs, compaction, retention, late annotations, GDPR deletes (including the zero-match fencing CAS), reader pins, replicas, and orphan GC within finite bounds (main config: **60,979,799 states generated, 11,984,847 distinct states, depth 27, 0 errors in ~57s**; three more configs check deeper annotation, span-rewrite and original-core scopes, see [How to Run](#how-to-run)).
2. **Seeded Deterministic Simulation Testing (`FaultyCasStore` + `FakeClock`)** ([`kura-engine/src/dst.rs`](../kura-engine/src/dst.rs), [`dst_workloads.rs`](../kura-engine/src/dst_workloads.rs), [`dst_conform.rs`](../kura-engine/src/dst_conform.rs)) — runs the **real Rust `Kura` and `Catalog` code** under hostile injected faults (dropped responses *after* S3 commits, delayed in-flight conditional PUTs, transient 503s, writer failover/crash-restart, and hostile fenced-writer attacks), and cross-checks recorded execution traces directly against `formal/KuraManifestProtocol.tla` via `everystate conform`.

---

## Safety Invariants Checked

| Invariant | Plain-English rule | What breaks if violated |
|---|---|---|
| `NoDanglingCurrentRef` | Every run listed in live `CURRENT.live_runs` exists in object storage. | Live queries and compactions fail permanently with `404 NotFound`. |
| `NoDeletedPinnedOrReplicaRun` | No run pinned by an active reader (`Weak<Manifest>`), no in-grace entry in `CURRENT.retired_runs`, and no read-only replica live/in-grace run is deleted out from under it. One stated exception: objects a GDPR delete purges immediately (`reclaim_revoked_immediately`) skip the grace window for the in-grace and replica clauses, never for the owner's pins. | Active trace queries or DuckDB HTTP Range reads fail mid-scan with `404`. |
| `FencedWriterNeverMutatesOrDeletesLive` | Once Writer B fences `CURRENT` with a new `fence_nonce`, stale Writer A never mutates `CURRENT` and never deletes objects belonging to Writer B. | Split-brain overwrite or silent data loss after failover. |
| `NoLostCommittedWrites` | Every WAL batch acknowledged with `Ok(CommitReceipt)` (and not expired by retention or removed by a GDPR delete) remains covered by `CURRENT.live_runs` across failover, compaction, rewrites, and GC. | Acknowledged agent traces vanish silently. |
| `OwnerNeverFalselyFenced` | A writer that still owns `CURRENT` (`fence_nonce` matches) is never falsely marked fenced after a lost `CURRENT` PUT response. | A single network blip permanently wedges the sole live writer. |
| `NoResurrectedDeletedData` | Once a GDPR delete is acknowledged (including a zero-match delete), no live run holds the deleted spans and no live annotation batch holds the deleted annotations, across failover, delayed PUTs, compaction, retention, and GC. | Erased personal data comes back and is served again. |
| `NoLostCommittedAnnotations` | Every annotation batch acknowledged with `Ok(AnnotationReceipt)` (and not removed by a GDPR delete) stays in `CURRENT.annotation_runs`. | Evaluator scores the client was told were saved silently disappear. |
| `NoDanglingAnnotationRef` | Every `.kannot` object listed in `CURRENT` exists in storage. | Every annotation query and `kura_annotations` scan fails with `404`. |
| `GdprEarlyPurgeScope` | The GDPR immediate purge only deletes retired objects: never a live object, never one the owner's readers pin. | The GDPR shortcut deletes data a query is reading right now. |
| `ReplicaRecoversAfterRevocation` | Once a read-only replica has polled the current generation, everything in its live view exists and it refuses every revoked run id. | A replica keeps serving purged data or fails forever after a GDPR delete. |
| `AnnotationPublishedAtMostOnce` | A retried annotation batch (same `idempotency_key`) is published at most once. | Scores are double-counted in aggregates. |

---

## Real Bugs Found by the TLA+ Audit (and Fixed in `9d8d134`)

Running `everystate` against the pre-audit code surfaced two real high-severity concurrency bugs in under one second:

1. **Fenced writer deleted a WAL already compacted into the new writer's grace queue (depth 7 counterexample):**
   - Writer A uploaded `w1`, its `CURRENT` PUT landed on S3, and the HTTP response timed out.
   - Writer B took over `CURRENT` and compacted/expired `w1` into B's 30-second deletion grace queue (so B's pinned readers and read-only replicas could finish reading `w1`).
   - Writer A's `reconcile_current` ran, saw `fence_nonce != "A"` and `w1` absent from `live_runs`, returned `WalPublishError::ConfirmedNotPublished`, and `engine.rs` called `io.delete_best_effort("runs/w1.krun")` — deleting `w1` out from under B's readers!
   - **Fix:** `ReconcileState::FencedOut` now returns `WalPublishError::Uncertain`. A fenced writer never issues S3 `DELETE`s; any genuinely unreferenced WAL is swept later by the new active writer's safe orphan GC.
2. **Failover or restart orphan GC deleted recently retired runs still inside the replica grace window (depth 9 counterexample):**
   - `Catalog`'s retirement queue lived only in RAM, while orphan GC judged run age by its creation ULID timestamp (`ulid.timestamp_ms()`).
   - If Writer A compacted or expired a >1-hour-old run `w1` and Writer B took over 5 seconds later and ran orphan GC, Writer B's in-memory retirement list was empty, `w1` looked like a >1-hour-old orphan, and Writer B deleted it while read-only replicas were still inside the 30-second grace window.
   - **Fix:** Compaction and retention now persist `retired_runs` (`{ id, object_key, parquet_http_len, retired_at_gen, retired_at_ms }`) atomically inside `CURRENT`. A failover/restarted writer inherits `CURRENT.retired_runs` on startup, protecting those runs from orphan GC and continuing to serve HTTP Range reads until grace elapses.

Two additional hardening fixes landed alongside them: holding `Arc<Manifest>` across `read_run_range` (`pin_run_for_range`) and rejecting direct mutations on read-only `LocalCasStore` handles.

---

## Real Bugs Found While Re-Syncing the Model (#8), Fixed in PR #29 and PR #30

Bringing the model back in line with `catalog.rs` (issue #8) turned up two more real bugs. Both are fixed on `main`, and the model is now synced to `ac88cd2`.

1. **A zero-match GDPR delete could be undone by a delayed PUT (fixed in PR #29, `e98ac76`):**
   - Writer A ingests a batch holding the subject's spans. Its `CURRENT` PUT times out before reaching S3, so `ingest` returns `Uncertain`, but the PUT is still in flight with `If-Match: <etag 5>`.
   - The user then asks to erase the subject. `delete_data` scans `CURRENT`, finds nothing, and used to only GET-verify `CURRENT` (`verify_current_generation`). `CURRENT` stays at etag 5 and the delete is acknowledged.
   - The delayed PUT now arrives, its `If-Match: <etag 5>` still matches, and the erased trace becomes live again. The model finds this in 6 steps (mutation M1 below).
   - **Fix:** the zero-match path now runs `Catalog::fence_zero_match_delete`, a real `If-Match` CAS through the shared `Catalog::fencing_cas` that advances `generation` and the ETag before acking. Every older in-flight PUT then gets `412`. On an ambiguous outcome it reconciles: only a same-owner `CURRENT` that reached the target generation with exactly the scanned runs and annotation batches counts as "our fence landed"; a same-owner advance at a new generation means rescan; `CURRENT` unchanged at our ETag or another owner means return an error, never an ack. The fence copies the manifest unchanged apart from the generation, so it never prunes `revoked_run_ids`.
2. **A delayed retiring PUT could land with its grace window already used up (fixed in PR #30, `ac88cd2`):**
   - Writer A compacts `w1` into `c1` and stamps the retired entry for `w1` with `retired_at_ms = now` *before* sending the `CURRENT` PUT. The PUT is delayed for longer than `retired_deletion_grace_secs`, then lands.
   - Writer A (after a 412 and reconcile) or a failover writer adopts that `CURRENT`. It copied the old stamp, so `w1` looked out of grace at once and `reclaim_drained_retired` deleted it, while a read-only replica still on the previous generation was reading `w1`: `404`.
   - Found by the seeded DST workload (seed 1150), not by the model: the model measures grace in generations from the moment an entry becomes visible, so it cannot express a stamp taken before the PUT was sent.
   - **Fix:** a writer that sees a persisted retired entry for the first time starts its local grace no earlier than its own clock (`local_retired_at_ms`, used by `from_initial` and `install_view`). Read-only replicas keep the persisted stamp unless the entry was newly retired in that view. Revoked GDPR runs are never floored, because the GDPR purge ignores grace anyway. This floor is exactly what makes the model's "grace starts when visible" abstraction sound; the spec header records it.

---

## Mutation Proofs (Proving the Checker Can Fail)

Before checking in the skill, we applied two scratch mutations in both real Rust code and `formal/KuraManifestProtocol.tla` and verified `everystate` caught both immediately:

1. **Remove `fence_nonce`-first check in `reconcile_current` (`catalog.rs`):** caught in <0.2s — `FencedWriterNeverMutatesOrDeletesLive` violated (fenced Writer A adopts Writer B's ETag and overwrites `CURRENT`).
2. **Bypass GC fencing CAS in `run_gc_and_retention` (`engine.rs`):** caught in <0.2s — `NoDanglingCurrentRef` violated (orphan GC deletes a WAL object whose delayed conditional PUT lands in `CURRENT`).

Both scratch mutations were reverted and `everystate` re-verified exit code `0` across all 7.71M distinct states.

### Re-sync at `ac88cd2` (issue #8)

Each mutation below was applied to a scratch copy (model) or the working tree (Rust), checked, and reverted. The covered Rust files have zero diff against `ac88cd2`.

| # | Mutation | Checker | Result |
|---|---|---|---|
| M1 | Model: zero-match delete acks after a GET only, leaving `CURRENT` unchanged (the pre-#29 behaviour) | `everystate` main config | exit `12`, `NoResurrectedDeletedData` violated in 6 states: `WalUpload(A, w1)` → `WalPutDelayedTimeout(A)` → `WalReconcile(A)` (Uncertain) → `ZmPutSuccess(A)` (ack) → delayed PUT lands |
| M2 | Model: `fencing_cas` reconcile accepts any same-owner `CURRENT` at the target generation (drops the "same runs and annotations" match) | `everystate` main config | exit `12`, `NoResurrectedDeletedData` violated in 6 states: lost WAL response + failed reconcile GET, then the fence's 412 reconcile mistakes the WAL commit for the fence |
| M3 | Model: `add_annotations` deletes its upload when the publish outcome is uncertain (transport error, `CURRENT` unchanged) | `everystate` main config | exit `12`, `NoDanglingAnnotationRef` violated in 5 states: `AnnUpload` → `RwPutDelayed` → `RwReconcile` (deletes upload) → delayed PUT lands |
| R1 | Rust: zero-match `delete_data` acks from its snapshot with no fence | `cargo test gdpr_delete_tests`, `dst_` | 7 of 8 `gdpr_delete_tests` fail; `dst_workload_annotations_gdpr_retention` fails |
| R2 | Rust: `fencing_cas`'s `landed` closure ignores the runs/annotations match | `cargo test gdpr_delete_tests` | `delayed_put_landing_before_fence_is_found_and_deleted` and `zero_match_fence_timeout_never_falsely_acknowledges` fail |
| R3 | Rust: `add_annotations` deletes its upload when `publish_annotations` returns an error | `cargo test dst_` + seed sweep | `dst_export_conform_trace` fails (GC finds 0 orphans instead of 1); `dst_workload` seed 14 fails with `DANGLING CURRENT REF ... .kannot` |

As a check on the conform trace itself, removing the six `Zm*` actions from the spec makes `everystate conform` reject the exported trace (exit `20`), so the trace really exercises the zero-match fence.

---

## How to Run

```bash
# 1. Exhaustive TLA+ model checks (everystate 0.4.2, 4 workers; timings on an Apple-silicon laptop)
#    main (every feature):        61.0M generated / 11.98M distinct, depth 27, ~57s
#    .annotations (no span runs): 80.8M generated / 15.88M distinct, depth 26, ~75s
#    .spans (two rewrites):       70.9M generated / 13.73M distinct, depth 30, ~66s
#    .core (pre-annotation scope): 7.26M generated /  1.38M distinct, depth 23, ~6s
for c in "" .annotations .spans .core; do
  everystate -workers 4 -deadlock \
    -config formal/KuraManifestProtocol$c.cfg \
    formal/KuraManifestProtocol.tla
done

# 2. Seeded FaultyCasStore DST in Rust (fixed seed lists by default, ~1s)
CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_
#    At ac88cd2, `dst_workload` passes for every seed in 0..=2000 (KURA_DST_SEED=<n>), including 1150.

# Reproduce any single seed deterministically:
KURA_DST_SEED=42 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_manifest_protocol_simulation -- --nocapture

# 3. Export real Rust DST trace and cross-check against the TLA+ spec via everystate conform
KURA_DST_TRACE=/tmp/kura_dst_trace.jsonl CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_export_conform_trace
everystate conform -config formal/KuraManifestProtocol.conform.cfg -hidden 4 -trace /tmp/kura_dst_trace.jsonl formal/KuraManifestProtocol.tla

# 4. Drift guard: the model's sync commit matches SKILL.md and no covered file changed since
uv run scripts/check_manifest_sync.py                    # branch mode
uv run scripts/check_manifest_sync.py --base origin/main # pull request mode
```

## Continuous Integration

[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) installs `everystate 0.4.2` (cached) and runs three checks: the `formal-model` matrix job runs all four model configs in parallel; the `rust` job exports the DST trace after the unit tests and runs `everystate conform` on it; the `manifest-sync` job checks out full git history and runs `scripts/check_manifest_sync.py` (with `--base origin/<base>` on PRs). The drift guard fails a PR that changes `kura-engine/src/{catalog,engine,store,local_store}.rs` unless it also updates both `SKILL.md` and the `.tla` header to a newer sync commit, and fails any branch whose covered files differ from the sync commit.

See [`.agents/skills/verify-kura-manifest-protocol/SKILL.md`](../.agents/skills/verify-kura-manifest-protocol/SKILL.md) for the full agent maintenance workflow, bounds, assumptions, and sync commit record.
