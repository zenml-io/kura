# Formal Verification & Deterministic Simulation in Kura

Kura replaces Postgres with a single `CURRENT` manifest file stored on S3 (or local disk via `LocalCasStore`). Getting that protocol right under crashes, dropped HTTP responses, delayed conditional PUTs, writer failovers, read-only replica lag, and orphan garbage collection is where normal unit tests miss subtle interleavings.

We verify Kura's coordination protocol with **three complementary checks**:

1. **Exhaustive TLA+ model checking** ([`formal/KuraManifestProtocol.tla`](../formal/KuraManifestProtocol.tla)) using `everystate 0.4.2` — explores every possible interleaving of writers, network timeouts, delayed PUTs, `409 Conflict` answers, compaction, retention, late annotations, GDPR deletes (including the zero-match fencing CAS), reader pins, replicas, and orphan GC within finite bounds. Four configs run in CI, each under 4.5 GB peak memory (main config: **18,752,548 states generated, 3,474,726 distinct states, depth 25, 0 errors in 47s on 2 workers, 2.94 GB max RSS**); two larger configs run locally (the largest checks 19.3M distinct states). See [How to Run](#how-to-run).
2. **Seeded Deterministic Simulation Testing (`FaultyCasStore` + `FakeClock`)** ([`kura-engine/src/dst.rs`](../kura-engine/src/dst.rs), [`dst_workloads.rs`](../kura-engine/src/dst_workloads.rs), [`dst_conform.rs`](../kura-engine/src/dst_conform.rs)) — runs the **real Rust `Kura` and `Catalog` code** under hostile injected faults (dropped responses *after* S3 commits, delayed in-flight conditional PUTs, transient 503s, `409 Conflict` answers, writer failover/crash-restart, and hostile fenced-writer attacks), and cross-checks recorded execution traces directly against `formal/KuraManifestProtocol.tla` via `everystate conform`.
3. **Crash after every storage write** ([`kura-engine/src/crash_tests.rs`](../kura-engine/src/crash_tests.rs), [`crash_harness.rs`](../kura-engine/src/crash_harness.rs), [`crash_checks.rs`](../kura-engine/src/crash_checks.rs)) — kills the real writer right after (or right before) each single storage write of seven fixed workloads, in S3 mode and `--data-dir` mode, then reopens it and compares what it serves with a plain in-memory reference. See [Crash After Every Storage Write](#crash-after-every-storage-write).

The three fail in different ways. The TLA+ model checks every ordering of protocol steps, but on a simplified description of the code. The seeded simulation runs the real code, but random seeds reach some crash moments and not others. The crash suite runs the real code at every crash moment, but only for fixed workloads.

---

## Safety Invariants Checked

| Invariant | Plain-English rule | What breaks if violated |
|---|---|---|
| `NoDanglingCurrentRef` | Every run listed in live `CURRENT.live_runs` exists in object storage. | Live queries and compactions fail permanently with `404 NotFound`. |
| `NoDeletedPinnedOrReplicaRun` | No run pinned by an active reader (`Weak<Manifest>`), no in-grace entry in `CURRENT.retired_runs`, and no read-only replica live/in-grace run is deleted out from under it. One stated exception: objects a GDPR delete purges immediately (`reclaim_revoked_immediately`) skip the grace window for the in-grace and replica clauses, never for the owner's pins. | Active trace queries or DuckDB HTTP Range reads fail mid-scan with `404`. |
| `FencedWriterNeverMutatesOrDeletesLive` | Once Writer B fences `CURRENT` with a new `fence_nonce`, stale Writer A never mutates `CURRENT` and never deletes objects belonging to Writer B (live, pinned or in grace). Exact scope for the GDPR immediate reclaim: its deletes, revoked or not, are checked against "live in `CURRENT` or pinned by B's readers" only, because the Rust reclaim deletes every locally retired key (see [open follow-up](#open-follow-up-the-gdpr-reclaim-deletes-non-revoked-runs-early)). | Split-brain overwrite or silent data loss after failover. |
| `NoLostCommittedWrites` | Every WAL batch acknowledged with `Ok(CommitReceipt)` (and not expired by retention or removed by a GDPR delete) remains covered by `CURRENT.live_runs` across failover, compaction, rewrites, and GC. The model tracks runs, not rows: compaction may drop a row copy that a newer copy of the same `(trace_id, span_id)` supersedes, and the span stays covered by that newer copy (`dedup.rs`). | Acknowledged agent traces vanish silently. |
| `OwnerNeverFalselyFenced` | A writer that still owns `CURRENT` (`fence_nonce` matches) is never falsely marked fenced after a lost `CURRENT` PUT response or a `409 Conflict` answer. | A single network blip permanently wedges the sole live writer. |
| `NoResurrectedDeletedData` | Once a GDPR delete is acknowledged (including a zero-match delete; either kind of ack also covers subject data whose upload call had already returned), no live run holds the deleted spans and no live annotation batch holds the deleted annotations, across failover, delayed PUTs, compaction, retention, and GC. | Erased personal data comes back and is served again. |
| `NoLostCommittedAnnotations` | Every annotation batch acknowledged with `Ok(AnnotationReceipt)` (and not removed by a GDPR delete) stays in `CURRENT.annotation_runs`, including a batch published while annotation compaction is preparing. The model uses distinct batches with distinct keys; latest-wins supersession of the same `(target, key, source)` is not modelled. | Evaluator scores the client was told were saved silently disappear. |
| `NoDanglingAnnotationRef` | Every `.kannot` object listed in `CURRENT` exists in storage. | Every annotation query and `kura_annotations` scan fails with `404`. |
| `GdprEarlyPurgeScope` | The GDPR immediate purge only deletes retired objects: never a live object, never one the owner's readers pin. | The GDPR shortcut deletes data a query is reading right now. |
| `ReplicaRecoversAfterRevocation` | Once a read-only replica has polled the current generation, everything in its live view exists and it refuses every revoked run id. | A replica keeps serving purged data or fails forever after a GDPR delete. |
| `AnnotationPublishedAtMostOnce` | A retried annotation batch (same `idempotency_key`) is published at most once, for retries that arrive while the key is still inside the 256-entry `recent_ops` dedup window (`MAX_RECENT_OPS`). | Scores are double-counted in aggregates. |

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

## Second Review Round on #8: What Changed and What It Found

A two-model review of the first #8 re-sync found gaps in the drift guard, the CI memory budget, and model fidelity. All are fixed here, with the covered Rust files still identical to `ac88cd2`.

**Drift guard now uses a content digest, not git history.** The old guard checked that the recorded sync commit was an ancestor of the PR. That broke three ways: a squash merge deletes the PR commit, a fresh clone or fork lacks GitHub's hidden PR refs, and a one-commit PR cannot name itself. Now `scripts/check_manifest_sync.py` hashes the four covered files (sorted by path, SHA-256) and requires that exact digest in both `SKILL.md` and the `.tla` header. The commit SHA stays in both files as human provenance and is only format-checked. Any change to a covered file, in any commit or merge, changes the digest and fails CI until someone re-runs the checker and records the new digest.

**Every CI config fits a 2-vCPU / 7 GB runner.** The previous configs peaked at 7.4–10.1 GB, which a private-repo `ubuntu-latest` runner would kill with exit 137. Each CI config is now bounded to at most 4.5 GB with `-workers 2` (measured below). The previous main bounds survive as the local-only `.deep` config.

**Model fidelity fixes:**

1. *GC deletes are separate steps again.* GC's fencing CAS and each `io.delete_object` after it are now different steps (`GcDeleteCandidate`), as in the pre-#8 model. A witness confirms failover between the fence and a delete is explored: `WalUpload(A)` → delayed PUT → reconcile → `GcStartAndList(A)` → `GcConfirmCas(A)` → `WriterBOpen` while A still has candidates to delete.
2. *Annotation compaction runs concurrently with `add_annotations`.* Each writer now has a second process for `compact_annotations`. Both processes share the writer's view, its in-flight upload set and `publish_gate`; `compact_lock` keeps annotation compaction apart from WAL compaction, GDPR delete and retention, as in the code. Witness (10 states): annotation compaction prepares → `add_annotations`' CAS lands but its response is lost and the reconcile GET fails → the compaction CAS gets 412 → reconcile sees the same owner moved on → the retry carries the new batch forward. A second witness reaches the carry-forward without a 412.
   - While adding this, the checker found a counterexample that was a gap in the new model, not a Rust bug: compaction published twice while `add_annotations` was still reconciling, then `add_annotations` saw its batch gone and deleted it. In the code `publish_annotations` holds `publish_gate` through its reconcile, so that interleaving cannot happen. The model now treats a process in an ambiguous / 412 phase as holding the gate.
3. *Mixed GDPR ack.* When a non-zero GDPR delete is acknowledged by the writer that still owns `CURRENT`, its promise now also covers subject data whose upload call already returned (the zero-match rule). Example: the delete removes only the subject's annotation while the subject's WAL batch has a delayed PUT in flight; the delete's CAS moved the ETag, so the PUT can never land, and `NoResurrectedDeletedData` now checks that.
4. *Scope stated for annotation supersession and the 256-entry dedup window* (see the invariant table).

**Two conform scenarios.** The original scenario (an active writer's reader pin and replica grace across takeover, then the fenced writer's WAL orphan swept by GC) is back as `dst_export_conform_trace_pin_gc`, next to the annotations + GDPR scenario. CI runs `everystate conform` on both. The tracer now panics on any run or annotation ID it cannot map to a spec symbol instead of silently dropping it. Corrupting one observation in the restored trace (dropping an in-grace retired run from storage) makes `everystate conform` exit `20`.

**DST workload fixes (`dst_workloads.rs`):**

- The stale-writer attack used to call the shared retention helper, which widened the oracle's "may be expired" window even though a fenced writer can never expire anything. It now calls `stale.apply_retention` directly, asserts it fails whenever the stale view has something to expire (with nothing to expire the code returns `Ok` without any write), and asserts `CURRENT`'s ETag did not move.
- The retention oracle now records, per trace, which traces a retention call could expire: older than the cutoff and not protected by an acknowledged, still-live annotation (`keep_annotated: true`). Annotated old traces stay under the lost-write check.
- After an acknowledged GDPR delete the workload now does real Range reads on the replica: its old view still serves every object that exists; after `refresh_replica()` it reaches the new generation, `run_object_size` and `read_run_range` refuse every revoked run, and every live run is readable.
- Seed 14 is in the default seed list: if `add_annotations` deletes an upload whose publish was uncertain, seed 14 fails with `DANGLING CURRENT REF ... .kannot` (verified with a scratch mutation of `engine.rs`, reverted).

### Open follow-up: the GDPR reclaim deletes non-revoked runs early

`Catalog::reclaim_revoked_immediately` (`catalog.rs:1752-1821`) deletes the delete's replaced keys **plus every key in the local retirement queue** (`catalog.rs:1753-1762`), skipping the replica grace window. So a GDPR delete also deletes ordinary compaction inputs and retention-expired runs that are still in grace. Two consequences:

- *Stale writer, 10 states in the model:* A expires `w2` (retired, in grace, not revoked). A's GDPR delete of `w1` commits. B takes over. A has not noticed yet, runs its reclaim, and deletes `w2`, which is still in grace in B's `CURRENT`. A replica or B's own range reader on `w2` gets a 404. This fails `FencedWriterNeverMutatesOrDeletesLive` if non-revoked keys are checked against the in-grace clause.
- *Owner, seen in DST:* seed 3, step 35: a lagging replica's live run that was never revoked vanished during a GDPR delete.

The model keeps checking the reclaim's deletes against "live or pinned by the new owner" (which holds) and documents the wider exception; it does not weaken any other check. Fixing this needs a Rust change (restrict the immediate reclaim to revoked keys, or keep grace for non-revoked keys) in `catalog.rs`, which this change does not touch.

---

## Mutation Proofs (Proving the Checker Can Fail)

Before checking in the skill, we applied two scratch mutations in both real Rust code and `formal/KuraManifestProtocol.tla` and verified `everystate` caught both immediately:

1. **Remove `fence_nonce`-first check in `reconcile_current` (`catalog.rs`):** caught in <0.2s — `FencedWriterNeverMutatesOrDeletesLive` violated (fenced Writer A adopts Writer B's ETag and overwrites `CURRENT`).
2. **Bypass GC fencing CAS in `run_gc_and_retention` (`engine.rs`):** caught in <0.2s — `NoDanglingCurrentRef` violated (orphan GC deletes a WAL object whose delayed conditional PUT lands in `CURRENT`).

Both scratch mutations were reverted and `everystate` re-verified exit code `0` across all 7.71M distinct states.

### Re-sync at `ac88cd2` (issue #8)

Each mutation below was applied to a scratch copy (model) or the working tree (Rust), checked, and reverted. The covered Rust files have zero diff against `ac88cd2`. M1–M5 were re-run against the final spec and CI configs of the second review round.

| # | Mutation | Checker | Result |
|---|---|---|---|
| M1 | Model: zero-match delete acks after a GET only, leaving `CURRENT` unchanged (the pre-#29 behaviour) | `everystate` main config | exit `12`, `NoResurrectedDeletedData` violated in 6 states: `WalUpload(A, w1)` → `WalPutDelayedTimeout(A)` → `WalReconcile(A)` (Uncertain) → `ZmPutSuccess(A)` (ack) → delayed PUT lands |
| M2 | Model: `fencing_cas` reconcile accepts any same-owner `CURRENT` at the target generation (drops the "same runs and annotations" match) | `everystate` main config | exit `12`, `NoResurrectedDeletedData` violated in 6 states: lost WAL response + failed reconcile GET, then the fence's 412 reconcile mistakes the WAL commit for the fence |
| M3 | Model: `add_annotations` deletes its upload when the publish outcome is uncertain (transport error, `CURRENT` unchanged) | `everystate` main config | exit `12`, `NoDanglingAnnotationRef` violated in 5 states: `AnnUpload` → `RwPutDelayed` → `RwReconcile` (deletes upload) → delayed PUT lands |
| M4 | Model: annotation compaction replaces the batch list with its own output instead of carrying forward batches published after its snapshot | `everystate` `.annotations` | exit `12`, `NoLostCommittedAnnotations` violated in 9 states: two batches published, `add_annotations(k3)` uploads, compaction prepares, k3 commits, compaction lands and drops k3 |
| M5 | Model: GC's fencing CAS does not advance `CURRENT` (no fence before deleting) | `everystate` main config | exit `12`, `NoDanglingCurrentRef` violated in 8 states: delayed WAL PUT → `GcStartAndList` → `GcConfirmCas` → delayed PUT lands → `GcDeleteCandidate` deletes the now-live WAL |
| R1 | Rust: zero-match `delete_data` acks from its snapshot with no fence | `cargo test gdpr_delete_tests`, `dst_` | 7 of 8 `gdpr_delete_tests` fail; `dst_workload_annotations_gdpr_retention` fails |
| R2 | Rust: `fencing_cas`'s `landed` closure ignores the runs/annotations match | `cargo test gdpr_delete_tests` | `delayed_put_landing_before_fence_is_found_and_deleted` and `zero_match_fence_timeout_never_falsely_acknowledges` fail |
| R3 | Rust: `add_annotations` deletes its upload when `publish_annotations` returns an error | `cargo test dst_` + seed sweep | `dst_export_conform_trace` fails (GC finds 0 orphans instead of 1); `dst_workload` seed 14 fails with `DANGLING CURRENT REF ... .kannot` |

As a check on the conform trace itself, removing the six `Zm*` actions from the spec makes `everystate conform` reject the exported trace (exit `20`), so the trace really exercises the zero-match fence.

### Zero-output compaction (span dedup, issue #9)

Span dedup lets compaction drop every row of its inputs: a WAL run whose only span has a newer copy in another live run compacts to nothing, so `publish_compaction` publishes no output run. Its reconcile used to ask "are all new runs live?", which is vacuously true for an empty list. So when the `CURRENT` PUT failed before landing, or got a 412, the writer believed the compaction had committed. It then retired the input locally while `CURRENT` still listed it, and `reclaim_drained_retired` deleted a live run.

The fix: a zero-output compaction records a unique `compact:{ulid}` op id in `CURRENT.recent_ops`, and its reconcile counts as committed only when that op id is there and every input has left `live_runs`. The model now has a client re-send (`WalResendUpload`, a WAL batch that also carries an earlier batch's payload), a zero-output compaction (`CompactDropAll`, allowed only when every input payload has a copy in another live run) and a compaction PUT that fails without landing (`CompactPutFailed`).

| # | Mutation | Checker | Result |
|---|---|---|---|
| M6 | Model: zero-output `CompactReconcile` treats an empty output list as present (the pre-fix `publish_compaction`) | `everystate` `.core` | exit `12`, `NoDanglingCurrentRef` violated in 11 states: `WalUpload(A, w2)` → publish → `WalResendUpload(A, w1, w2)` → publish → `CompactDropAll(A, {w2})` → `CompactPutFailed(A)` → `CompactReconcile(A)` retires the still-live `w2` → `GraceExpire` → `ReclaimDrained(A)` deletes it |
| R6 | Rust: the zero-output `present` closure returns `true` | `cargo test dedup_regress_tests` | `zero_output_compaction_whose_put_never_lands_keeps_its_input` and `zero_output_compaction_after_412_retries_and_commits` fail |

### Conflict-retry answers (issue #22)

Real object stores give a conditional PUT a third answer besides "stored" and `412`: `409 Conflict`, "I refused this request without writing it, retry" (reported for AWS S3 when conditional writes on one key race, and for a locked Cloudflare R2 bucket). The model used to assume only two answers. Now `RunIo` re-sends the same request up to 4 times on `409` and then fails with a storage error (`store.rs` `retry_conflicts`, `settle`; behaviour per caller in [ARCHITECTURE.md](ARCHITECTURE.md#decision-storage-answers-and-409-conflict-issue-22)).

How the model covers it:

- **A `409` that a later attempt gets past needs no step.** The refused request changed nothing, and re-sending the same conditional PUT later is exactly a CAS step taken later, which `*PutSuccess` / `*Put412` already explore at every point. The DST conform trace contains one such ingest (its WAL upload and its `CURRENT` CAS each get one `409` first), and `everystate conform` maps it to a plain `WalUpload` + `WalPutSuccess`.
- **A `409` on every attempt is a new step per CAS kind:** `WalPutConflict`, `RwPutConflict` (annotations, GDPR delete, retention rewrite, annotation compaction), `ZmPutConflict` and `GcPutConflict`; `CompactPutFailed` already modelled "the compaction PUT fails and never reaches S3". Each sends the writer to its ambiguous reconcile phase with `CURRENT` unchanged and nothing in flight. All but `GcPutConflict` share the `MaxLostResp` budget with lost responses and delayed / failed PUTs. `GcPutConflict` (GC gives up) is unbudgeted, so a `409` on GC's fence combines with a delayed PUT in CI.
- **`ConflictAnswers`** switches these steps on in every config except `.spans`, which keeps exactly its pre-#22 state space (5,393,704 distinct states) because it was already close to the 4.5 GB CI budget. With the steps on, `.spans` also passes (5,545,768 distinct states with `GcPutConflict` budgeted; one local run).
- With every conflict step unbudgeted (a locked bucket answering `409` forever, plus one lost response), main, `.annotations` and `.core` also pass locally: 7.60M, 14.26M and 4.36M distinct states. That is too big for CI, so CI uses the shared budget. Two ambiguous outcomes in one behaviour, one of them a `409` on a non-GC CAS, are therefore checked only by `.annotations_deep` (`MaxLostResp = 2`).

| # | Mutation | Checker | Result |
|---|---|---|---|
| M7 | Model: `WalPutConflict` acknowledges the batch as if stored (a `409` treated as success) | `everystate` `.core` | exit `12`, `NoLostCommittedWrites` in 3 states: `WalUpload(A, w1)` → `WalPutConflict(A)` |
| M8 | Model: `WalPutConflict` marks the writer fenced (a `409` read as "another writer took over") | `everystate` `.core` | exit `12`, `OwnerNeverFalselyFenced` in 3 states |
| M9 | Model: a WAL upload refused with `409` on `If-None-Match` counts as uploaded (the pre-#22 `put_if_absent`, which read object_store's `AlreadyExists` as "already there") | `everystate` `.core` | exit `12`, `NoDanglingCurrentRef` in 3 states: `WalUploadMisread(A, w1)` → `WalPutSuccess(A)` publishes a run that does not exist |
| M10 | Model: `ZmPutConflict` acknowledges the zero-match delete without its fence landing | `everystate` main config | exit `12`, `NoResurrectedDeletedData` in 5 states: `WriterBOpen` → B publishes the subject → stale A's fence gets `409` and acks |
| M11 | Model: `RwPutConflict` acknowledges the annotation batch without its CAS landing | `everystate` main config | exit `12`, `NoLostCommittedAnnotations` in 3 states |
| M12 | Model: `GcPutConflict` goes on to delete its candidates (a `409` fence treated as done) | `everystate` main config | exit `12`, `NoDanglingCurrentRef` in 8 states: delayed WAL PUT → reconcile → `GcStartAndList` → delayed PUT lands → `GcPutConflict` → delete. While `GcPutConflict` shared the budget, only `.annotations_deep` caught this, which is why it is unbudgeted. |
| R7 | Rust: `try_put_if_absent` reads every `AlreadyExists` as "already there" (drop the `is_http_conflict` arm) | `cargo test cas_conflict` | 4 fail: `http_create_409_is_not_mistaken_for_already_exists`, `spurious_409_on_object_uploads_is_retried_and_never_publishes_a_missing_object`, `rules_current_and_state_cas_retry_past_409_and_fail_cleanly_when_it_persists`, `dst_simulation_and_workload_with_random_409s` |
| R8 | Rust: no in-place retry (`retry_conflicts` gives up after the first `409`) | `cargo test cas_conflict` | 5 fail, including `spurious_409_on_every_current_cas_never_fences_the_sole_owner` and `takeover_plus_409_still_fences_the_stale_writer` |

Every mutation was applied to a scratch copy (model) or the working tree (Rust), checked, and reverted.
### GDPR hardening: revoked runs in every cache, and `skip_missing` annotations

Two Rust changes in covered files, neither of which changes a guard, CAS, retirement or delete path, so the model body is unchanged (only comments were added). All four CI configs give the same state counts as before; both conform traces pass.

- **Every `RunIo` cache refuses a revoked run.** Since #17 only the Bloom frame loader checked revocation. Now `get_range_cached`, `get_range_if_cached`, `get_decoded_cached`, `get_decoded_shared` and `admit_range` do too. Concretely: a query pinned the snapshot before a GDPR delete and is halfway through a range GET of the subject's run when the delete commits. The GET returns, the reader finds the run revoked, refuses to put the bytes in RAM or NVMe, evicts the key, and fails with `503` instead of answering with erased spans. A second read through the same stale pin fails without touching the store. Before, those bytes went into both caches and the next query on any stale pin was served from them. This only removes reads, which the model already allows (caches are out of its scope).
- **`POST /v1/annotations?skip_missing=true`.** The model's environment assumption says a client never re-submits an erased subject's annotations after the delete's ack. A plain `POST /v1/annotations` cannot enforce that (annotations may arrive before their spans). With `skip_missing`, Kura drops items whose target has no live span, and does the check and the commit under `compact_lock`, which `delete_data` holds for its whole run. Either the delete runs first and the item is skipped, or the annotation commits first and the delete erases it with the spans. In the model `AnnUpload` never takes the lock, so the real code allows a subset of the modelled behaviours.

| # | Mutation (each from `cargo mutants`, applied to a copy of the tree; nextest stops at the first failing test) | Result |
|---|---|---|
| R9 | `RunIo::refuse_revoked` always answers `Ok(())` (no cache path checks revocation) | caught; first failing test `decoded_and_admitted_values_of_a_revoked_run_are_refused` |
| R10 | `RunIo::key_revoked` always `false` / `run_id_from_key` always `None` | caught; first failing test `bytes_cached_before_a_revocation_are_evicted_and_never_served` |
| R11 | `get_decoded_shared` reports a mid-read revocation as an error, or a real storage error as `None` (match guard `true` / `false` / `!` deleted) | caught; first failing test `decoded_and_admitted_values_of_a_revoked_run_are_refused` |
| R12 | `live_targets_only` keeps an erased trace, span or thread target (`!` deleted in each `is_empty` / `contains_key` test) | caught (all four); e.g. the trace-target one first fails `all_missing_batch_writes_no_object_and_keyed_retries_stay_deduplicated` |
| R13 | `live_targets_only` treats any recorded op as this batch's idempotency key (`==` -> `!=`) | caught; first failing test `all_missing_batch_writes_no_object_and_keyed_retries_stay_deduplicated` |

### GDPR hardening review follow-up: strict-generation `skip_missing`, and revocation everywhere

Two independent reviews found ways around the hardening above. The fixes:

- **`skip_missing` on a stale view (model changed).** A GDPR delete's `CURRENT` PUT lands on S3, but its answer and its reconcile GET both fail, so the writer's view stays at generation G with the erased trace still live. `skip_missing` checked targets on G, uploaded, got 412, reconciled to G+1 (`SameOwnerAdvanced`) and retried onto G+1, committing the erased trace's annotation. Now `Catalog::publish_annotations_at(.., Some(G))` answers `ManifestConflict` whenever the writer's manifest is not at G (before the PUT, and after a same-owner-advanced reconcile, which still installs G+1). `Kura::add_live_annotations` (`annotation_check.rs`) then deletes the unused upload and checks the batch again on G+1, where the item is skipped (up to 4 rounds, then `409`). A fenced-out writer answers `409` instead of "everything skipped", and a key committed meanwhile is answered as a retry with `annotations_skipped: 0`. The engine also deletes an unpublished upload after any `ManifestConflict` while it still owns `CURRENT` (both paths); a fenced writer still deletes nothing. The model gained one step, `RwAnnAbort`: in `rw_uploaded` an `"ann"` publish may stop, delete its upload and go idle without an ack once the writer's view has moved past the generation the batch was checked on and its key is not yet committed; `rw_uploaded` is reached only before the first PUT or after a reconcile that saw the ETag move without the batch, so no delayed PUT of the batch can land after the delete. A new check-and-publish round is a new `AnnUpload`.
- **Revocation in the remaining read paths (no model change; caches are out of its scope).** `get_range_uncached` (compaction, large HTTP range reads) refuses a revoked run before and after its store read. RAM hits re-check after the lookup. `admit_range` and the store-read path of `get_range_cached` re-check right after the RAM insert, before awaiting the NVMe write. `DiskRangeCache::put` checks revocation on its own blocking thread, before the `rename` and after the index insert, because that thread keeps running when the reader's future is dropped. `RunIo::set_revoked_runs` evicts every newly revoked run in one pass over RAM and NVMe, so a `--read-only` replica's refresh, a same-owner-advanced adoption and a restart against a persistent NVMe cache all remove the run's `.rng` files without waiting for a read.
- **Padded `thread_id` with `skip_missing`.** Ingest keeps `"case "` and `"case"` apart, but `add_annotations` trims thread ids, so the check looked at (and the write attached to) the other thread. `skip_missing` now refuses a padded `thread_id` with `400`; the plain path is unchanged.

Model results (everystate 0.4.2, 2 workers; `.spans` and `.core` have no annotation steps and are unchanged):

| Config | States generated / distinct | Depth | Peak RSS |
|---|---|---|---|
| `KuraManifestProtocol.cfg` | 19,518,243 / 3,625,178 (was 18,752,548 / 3,474,726) | 25 | 1.66 GB |
| `.annotations` | 9,306,929 / 2,409,155 (was 8,841,898 / 2,282,267) | 26 | 0.73 GB |
| `.spans` | 29,774,891 / 5,393,704 (unchanged) | 27 | 2.53 GB |
| `.core` | 18,127,534 / 3,311,264 (unchanged) | 24 | 2.41 GB |
| `.deep` (local only, 4 workers) | 106,326,069 / 19,904,120 (was 103,673,515 / 19,379,565) | 30 | 5.88 GB |
| `.annotations_deep` (local only, 4 workers) | 76,453,550 / 18,421,575 (was 71,722,342 / 17,267,906) | 29 | 9.44 GB |

Both conform traces pass. A first version of `RwAnnAbort` that could abort at any time in `rw_uploaded` also passed every invariant, but `everystate conform` on the main DST trace stopped without a verdict (more than 100,000 spec states matched one observation), so the step now carries the same two guards as the code: the batch's key is not committed yet, and the view moved past the generation the batch was checked on.

| # | Mutation | Check | Result |
|---|---|---|---|
| M13 | Model: `RwAnnAbort` may also delete the upload while the PUT outcome is unknown (`rw_put_ambig`) | `everystate` `.annotations` | exit `12`, `NoDanglingAnnotationRef` violated in 4 states: `AnnUpload` -> `RwPutLostResponse` -> `RwAnnAbort` deletes the batch `CURRENT` now lists |
| M14 | Model: `RwAnnAbort` acknowledges the batch | `everystate` `.annotations` | exit `12`, `NoLostCommittedAnnotations` violated in 7 states: lost zero-match response and failed reconcile leave the view stale -> `AnnUpload` -> 412 -> same-owner-advanced reconcile -> abort (the review's scenario) |
| R14 | Rust: each fix reverted on its own (no strict generation; no fenced check; `annotations_skipped` kept on a retry; padded ids accepted; no NVMe check before the `rename` / after the index insert; no re-check after the RAM insert; no post-insert check in `admit_range`; no check before / after the uncached read; no eviction in `set_revoked_runs`) | `cargo test gdpr_hardening` | each fails its regression test in `gdpr_hardening_tests.rs` |
| R15 | `cargo mutants --in-diff` against `origin/main` (56 mutants) | nextest | 47 caught, 9 unviable, 0 missed, 0 timeouts |

---

## Systematic Mutation Testing (`cargo mutants`, issue #21)

The two mutation proofs above were done by hand. [`cargo-mutants`](https://mutants.rs) does the same thing systematically for the Rust tests: it makes one small deliberate bug at a time (flip `>=` to `>`, replace a function body with `Ok(Default::default())`, delete a `!`), rebuilds, and runs the tests. A bug that no test notices is a place where the tests assert nothing.

**Scope** (`kura-engine/.cargo/mutants.toml`): every function in `catalog.rs`, `store.rs` and `local_store.rs`, plus the ingest, compaction, retention, GDPR delete and GC functions of `engine.rs` (including `json_attr_matches` / `resolve_nested_json`, the attribute matchers of a GDPR delete), the background compaction and GC tasks `Kura::from_parts` starts, and the in-flight upload guard that keeps GC away from objects still being written. Since the GDPR hardening follow-up it also covers `annotation_check.rs` and `Kura::add_annotations_with` / `add_annotations_skip_missing` / `publish_annotation_batch`. That is 844 mutants; 33 are excluded with a reason (below) and the other 811 are tested.

**How hangs are caught.** Some mutants turn a loop into one that never ends (`while recent_ops.len() < 256 { pop_front() }` on an empty queue, or a compaction drain that always reports more work). Under plain `cargo test` one such loop hangs the whole test process, so cargo-mutants can only report a timeout, and an earlier version of this gate excluded those 11 mutants. Now the gate runs the tests with cargo-nextest (`kura-engine/.config/nextest.toml`): each test runs in its own process, the first failing test ends the run and kills the rest, and a test still running after 3 minutes is killed and counted as failed. `hang_mutants_tests.rs` runs each of those loops on its own thread with a 5-second limit, so each of the 11 mutants now fails a test within seconds and is reported as caught.

**Triage.** The suite before issue #21 missed 227 mutants and hung on 11; rebasing onto the 409-retry (#22), embedded SQL (#14) and external Bloom frame (#17) work added 58 more in scope. Every one now has a test or a recorded reason:

- 88 tests in six modules plus a helper (`catalog_mutants_tests.rs`, `engine_mutants_tests.rs`, `compaction_mutants_tests.rs`, `retention_mutants_tests.rs`, `store_mutants_tests.rs`, `hang_mutants_tests.rs`, and the `mutants_hook_store.rs` store that moves `CURRENT`, fails deletes or reads, answers `409`, or counts PUTs and reads at an exact point). Examples of rules nothing checked before: the `recent_ops` (256) and `recent_receipts` (1000) windows keep exactly the newest entries; a retired object survives until its last HTTP Range pin drops; `CURRENT.retired_runs` drops an entry at exactly `deletion_grace`; a fenced-out writer's GDPR purge, reclaim sweep, delete and retention delete nothing; GC re-checks a candidate that went live during its fencing CAS; `put_if_absent` never overwrites, even when the `--data-dir` existence check misses an entry; a delete that matches nothing never reads annotation objects; a trace delete reads a run its Bloom frame rules out for that frame only; `409` retries wait 20, 40 and 80 ms plus jitter; which runs compaction merges, at every boundary of its batching rules.
- 33 mutants excluded with a one-line reason each, pinned to their exact `file:line:col`. They fall into three groups: a guard that another check already enforces (for example two of the three zero-length checks on retired runs), code that cannot be reached (`object_store` never hands `LocalCasStore` an empty, `.` or `..` path part; two retention branches the routes check rules out), and behaviour no test can observe (`Debug` text, a directory `fsync` that only matters after a power loss, test-only crash plumbing, and a fenced-out writer's background tasks waking up to fail instead of stopping).

**No product bug turned up**: every missed mutant was a missing check in the tests, not wrong code. With the new tests, all 773 tested mutants were accounted for: 660 caught, 113 unviable (they do not compile), 0 missed, 0 timeouts. The GDPR hardening follow-up added 23 (20 caught by `gdpr_hardening_tests.rs`, 3 unviable): 796 tested, 680 caught, 116 unviable.

**Keeping it running.** [`.github/workflows/mutants.yml`](../.github/workflows/mutants.yml) runs the same config weekly (and on demand), split over 8 runners, and fails on any missed mutant or timeout, uploading `mutants.out/` for triage. Because exclusions are pinned to line numbers, an edit that moves an excluded line makes that mutant show up as missed again; re-check its reason and update the number. AGENTS.md forbids deleting or weakening a test, or excluding a mutant a test could catch, to make this pass.

---

## Crash After Every Storage Write

Kura promises that a write it acknowledged is never lost and a delete it acknowledged stays deleted, even if the process is killed at any moment. The crash suite checks that promise at every single storage write, not at the moments a random seed happens to reach.

**How one workload is tested.** A wrapper store (`CrashStore`) sits between `Kura` and the backend and numbers every write that changes something: `put_if_absent`, `put_if_match` on `CURRENT`, and `delete`. The suite runs the workload once and counts its writes, say N. Then for every i from 1 to N it replays the workload from scratch and kills the writer at write i, once for each state that write can leave behind:

| Crash state | What storage looks like | Backends |
|---|---|---|
| `applied` | Write i landed (the real backend call must succeed, or the case fails); the writer died before it saw the reply | S3, `--data-dir` |
| `lost` | The writer died before write i reached storage | S3, `--data-dir` |
| `tmp_partial` | `LocalCasStore::put_opts` had written half the payload to its `.tmp/<ulid>.tmp` file; no `sync_all`, nothing linked or renamed | `--data-dir` puts |
| `tmp_synced` | `put_opts` had written the whole temp file and `sync_all` returned, but had not linked or renamed it into place (also what a power cut leaves when the rename was not yet durable) | `--data-dir` puts |
| `linked_tmp_left` | `put_opts`'s `hard_link` into place succeeded; it never removed the temp file | `--data-dir` creates |

The three `--data-dir` file states come from the real `LocalCasStore::put_opts`, not from files the test writes itself. `LocalCasStore` has a test-only crash point (`PutCrash`, compiled only under `#[cfg(test)]`): the wrapper arms it for one object key and calls the real `put_opts`, which runs its normal code and stops at that point (half-way through writing the temp file, right after `sync_all`, or right after `hard_link`) and returns an injected error without running any of its cleanup. The wrapper checks that the crash point actually fired.

"Killed" means: write i and every later storage call from that engine (reads too) fail at once, and the test drops the engine without `shutdown()`. In S3 mode the wrapper also copies the NVMe disk-cache directory at the moment of death, and the reopened engine uses that copy, so it sees exactly the stale cache files a killed process would leave. In `--data-dir` mode the reopen goes through `LocalCasStore::open` on the same directory, which must take over `.kura.lock` and sweep `.tmp/`. (`--data-dir` mode has no disk cache, so the cache checks are S3-only.)

**The seven workloads** (each runs after a setup that ingests data, compacts, annotates, and restarts the writer so the live objects are on NVMe):

| Workload | Call under test | Writes (default) |
|---|---|---|
| `ingest` | `ingest` of a WAL batch | 2 |
| `annotate` | `add_annotations`, trace-level and thread-level | 4 |
| `compact` | `compact_all` in several small batches (2n+1 WAL runs) | 6 |
| `compact_annotations` | `compact_all` merging `.kannot` batches | 2 |
| `content_retention` | `apply_retention` with `keep_errors` and `keep_annotated` (rewrites and drops runs) | 2 |
| `gdpr_delete` | `delete_data` by trace, then by thread: rewrites, annotation pruning, immediate revocation and purge | 26 |
| `gc` | `gc_and_retention`: retention expiry, reclaim of retired runs, orphan GC over `runs/` and `annotations/` | 6 |

**What must hold after every reopen:**

1. Every object `CURRENT` lists (`live_runs`, `annotation_runs`) exists in storage.
2. Search, every trace and every thread (every span field, read through the full-detail queries) and the annotation list (target, key, source, score, label, comment) match the reference exactly. Which reference depends on whether a `CURRENT` CAS landed during the interrupted call. If it did not, the result must be the acknowledged state. If it did, it must be the acknowledged state plus that call fully applied. A call during which the store died counts as unacknowledged even if the engine returned `Ok` (for example `delete_data` swallowing a failed best-effort purge after its commit).
3. Search reports the exact `total_matches`, and its bounded hit list (at most 500) holds distinct reference spans with the right trace, thread and status, so a large `KURA_CRASH_ITERS` does not trip the hit cap.
4. `CURRENT` holds exactly one row per reference span and one annotation per reference key. For the compaction workloads, the runs and annotation batches that left `CURRENT` hold exactly as many rows as the ones that arrived: each publication kept its inputs or installed its whole replacement.
5. Once a GDPR delete committed, the run range API (`GET /v1/runs/{id}.krun`, `Kura::read_run_range`) refuses every run that was live before the delete and is no longer live, before any GC runs. The suite reads a range of every live run before the crash, so in S3 mode the NVMe cache frozen at the crash may still hold those bytes. No NVMe cache file holds bytes of an object an acknowledged GDPR delete took out of `CURRENT`.
6. Before GC, every grace-retained run the range API still advertises is served from its object if the object exists, and serves no bytes (not even from stale cache files) if it does not. After GC with both grace windows elapsed, every reference `CURRENT` held before GC is still referenced and stored, storage holds exactly the objects `CURRENT` references, queries are unchanged, `.tmp/` is empty, and the disk cache holds no range of any unreferenced object.
7. The reopened writer is not wedged: a new ingest commits and reads back.

The default budget runs 48 writes per backend: 258 crash points (96 in S3 mode, 162 in `--data-dir` mode, where each put has up to five states) in about 10 seconds. No real bug turned up when the suite landed.

**Proof the checks can fail.** Each of these temporary changes to the engine makes the suite fail with the message shown, and passes again once reverted:

| Mutation | Fails with |
|---|---|
| `replace_runs_and_annotations` stops adding replaced runs to `revoked_run_ids` | `crash_s3_gdpr_delete` / `crash_local_gdpr_delete` clean run: `range HEAD still serves revoked run` |
| `LocalCasStore::put_opts` truncates `CURRENT` in place before writing the new version | `crash_local_ingest` op 2 `tmp_partial`: `reopen failed: corrupt data: manifest json decode` |
| A GDPR rewrite drops the `completion` text of the spans it keeps | `crash_s3_gdpr_delete` clean run: `reopened state is not the acknowledged state` (a check on span IDs alone passes) |
| `add_annotations` publishes to `CURRENT` before uploading the `.kannot` | `crash_s3_annotate` op 1 `applied`: `DANGLING CURRENT REF after reopen` |
| Orphan GC ignores the keys `CURRENT` protects | `crash_s3_ingest` clean run: `after GC, storage != objects CURRENT references` |
| `reclaim_revoked_immediately` skips the RAM/NVMe cache purge | `crash_s3_gdpr_delete` clean run: `NVMe cache still holds ranges of GDPR-erased objects` |
| `LocalCasStore::open` stops sweeping `.tmp/` | `crash_local_ingest` op 1 `tmp_partial`: `reopen did not sweep leftover temp files` |

**Reproducing a failure.** Every failure message names the workload, backend, write index, the kind of write (`Create crash/runs/*.krun`, `Update crash/CURRENT`, ...) and the crash state, followed by the command that reruns just that crash point:

```bash
KURA_CRASH_ITERS=1 KURA_CRASH_OP=4 KURA_CRASH_MODE=applied cargo test --manifest-path kura-engine/Cargo.toml --locked crash_s3_gdpr_delete -- --nocapture
```

`KURA_CRASH_ITERS=<n>` (default 1) makes every workload larger (more batches, runs and subjects), so N grows: `compact`, for example, goes from 6 writes at n=1 to 8 at n=2 and 10 at n=3. `KURA_CRASH_WORKLOAD=<name>` and `KURA_CRASH_BACKEND=s3|local` skip the other tests. A value that does not parse, a mode that is not one of the five names, `KURA_CRASH_OP=0`, or filters that select no crash point of the test fail the test instead of letting it pass with nothing checked. With `--nocapture` each test prints its write count, crash-point count and the kind of every write.

**Known gaps the suite does not fail on (open follow-ups):**

- Kura deletes a reclaimed retired object before a later commit prunes it from `CURRENT.retired_runs`, and `reclaim_revoked_immediately` purges compaction-retired copies after a GDPR delete without pruning them at all. A writer reopened in between advertises those runs through the range API again (`HEAD` returns their size; `GET` fails because the object is gone). The suite checks only that no bytes are served.
- A GDPR delete revokes the live runs it rewrites, not older compaction-retired copies of the same rows. If the writer dies after the delete's `CURRENT` commit and before `reclaim_revoked_immediately` deletes those copies (for example `crash_s3_gdpr_delete` op 4 `applied`), the reopened writer serves them through the range API, erased rows included, until recovery GC.


## How to Run

```bash
# 1. Exhaustive TLA+ model checks (everystate 0.4.2). CI configs, 2 workers, measured with
#    /usr/bin/time -l on an ARM64 laptop (peak RSS must stay <= 4.5 GB for a 7 GB CI runner):
#    main (every feature, 2 writers):  18.75M generated / 3.47M distinct, depth 25, 47s, 2.94 GB
#    .annotations (1 writer, deep):     8.84M generated / 2.28M distinct, depth 26, 22s, 1.60 GB
#    .spans (2 writers, two rewrites): 29.77M generated / 5.39M distinct, depth 27, 68s, 4.56 GB (*)
#    .core (pre-annotation scope):     18.13M generated / 3.31M distinct, depth 24, 47s, 2.63 GB
#    (*) .spans is unchanged by #22 (ConflictAnswers = FALSE). Max RSS of this same state space
#        ranged from 2.76 to 4.56 GB across four runs on one laptop (peak memory footprint 3.87 to
#        4.23 GB), depending on memory pressure from other processes.
for c in "" .annotations .spans .core; do
  /usr/bin/time -l everystate -workers 2 -deadlock \
    -config formal/KuraManifestProtocol$c.cfg formal/KuraManifestProtocol.tla
done
#    Local-only deep configs, 4 workers (too big for CI):
#    .deep (previous main bounds):          103.67M generated / 19.38M distinct, depth 30, 176s, 13.15 GB peak footprint
#    .annotations_deep (2 lost responses):   71.72M generated / 17.27M distinct, depth 29, 92s, 9.66 GB peak footprint
for c in .deep .annotations_deep; do
  everystate -workers 4 -deadlock -config formal/KuraManifestProtocol$c.cfg formal/KuraManifestProtocol.tla
done

# 2. Seeded FaultyCasStore DST in Rust (fixed seed lists by default, ~1s)
CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_

# Reproduce any single seed deterministically:
KURA_DST_SEED=42 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_manifest_protocol_simulation -- --nocapture

# 3. Export both real Rust DST traces and cross-check them against the TLA+ spec
KURA_DST_TRACE=/tmp/kura_dst_trace.jsonl KURA_DST_TRACE_PIN_GC=/tmp/kura_dst_trace_pin_gc.jsonl \
  CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_export_conform_trace
everystate conform -config formal/KuraManifestProtocol.conform.cfg -hidden 4 -trace /tmp/kura_dst_trace.jsonl formal/KuraManifestProtocol.tla
everystate conform -config formal/KuraManifestProtocol.conform_pin_gc.cfg -hidden 4 -trace /tmp/kura_dst_trace_pin_gc.jsonl formal/KuraManifestProtocol.tla

# 4. Crash after every storage write (7 workloads x S3 and --data-dir, ~10s); scale with KURA_CRASH_ITERS
CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked crash_
KURA_CRASH_ITERS=3 cargo test --manifest-path kura-engine/Cargo.toml --locked crash_

# 5. Drift guard: the covered-files digest recorded in SKILL.md and the .tla header matches the code
uv run scripts/check_manifest_sync.py                 # working tree
uv run scripts/check_manifest_sync.py --rev HEAD      # committed state only
uv run scripts/check_manifest_sync.py --print-digest  # the digest to record after re-verifying
```

## Continuous Integration

[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) installs `everystate 0.4.2` (cached per OS and CPU architecture; the version is checked on cache hits too) and runs three checks. The `formal-model` matrix job runs the four CI configs in parallel with `-workers 2`. The `rust` job exports both DST traces after the unit tests and runs `everystate conform` on each. The `manifest-sync` job runs `scripts/check_manifest_sync.py`; on a pull request the checkout is GitHub's merge commit, so a PR or stale branch that changes `kura-engine/src/{catalog,engine,store,local_store}.rs` without recording the new digest in both `SKILL.md` and the `.tla` header fails.

See [`.agents/skills/verify-kura-manifest-protocol/SKILL.md`](../.agents/skills/verify-kura-manifest-protocol/SKILL.md) for the full agent maintenance workflow, bounds, assumptions, and sync commit record.
