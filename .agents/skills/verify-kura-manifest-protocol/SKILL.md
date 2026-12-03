---
name: verify-kura-manifest-protocol
description: Formally verify Kura's S3 / LocalCasStore manifest coordination protocol (single-writer fencing, lost-response reconciliation, compaction & retention retirement, late annotations, GDPR deletes including the zero-match fencing CAS, multi-generation reader pins, read-only replica polling lag, and safe orphan GC) using TLA+ and everystate 0.4.2. Trigger whenever modifying kura-engine/src/catalog.rs, kura-engine/src/engine.rs (ingest/compaction/GC/range-pin paths), kura-engine/src/store.rs (CAS/list/delete), or kura-engine/src/local_store.rs.
---

# Verify Kura Manifest Coordination Protocol

This skill runs an exhaustive TLA+ state-space check over Kura's `CURRENT` manifest, fencing, reconciliation, retirement, and orphan GC state machine using **everystate 0.4.2** (a native Rust TLC-compatible model checker).

## Quick Check Command

```bash
everystate -workers 4 -deadlock \
  -config formal/KuraManifestProtocol.cfg \
  formal/KuraManifestProtocol.tla
```

- **Pinned tool:** `everystate 0.4.2` (`/opt/homebrew/bin/everystate`; verify with `everystate --version`).
- **Expected baseline:** `Model checking completed. No error has been found.` (60,979,799 states generated, 11,984,847 distinct states, depth 27, ~57s on 4 workers, exit code `0`).
- **Specialized configs (run all four before bumping the sync commit; CI runs them in parallel):**

  | Config | Scope | States generated / distinct | Depth | Time (4 workers) |
  |---|---|---|---|---|
  | `KuraManifestProtocol.cfg` | every feature, one delete/rewrite per behaviour | 60,979,799 / 11,984,847 | 27 | ~57s |
  | `KuraManifestProtocol.annotations.cfg` | annotations only, three client batches | 80,779,061 / 15,880,219 | 26 | ~75s |
  | `KuraManifestProtocol.spans.cfg` | span runs only, two deletes/rewrites per behaviour | 70,872,160 / 13,728,409 | 30 | ~66s |
  | `KuraManifestProtocol.core.cfg` | pre-annotation scope at the original depth (no deletes/rewrites) | 7,255,695 / 1,381,509 | 23 | ~6s |

  ```bash
  for c in "" .annotations .spans .core; do
    everystate -workers 4 -deadlock -config formal/KuraManifestProtocol$c.cfg formal/KuraManifestProtocol.tla
  done
  ```
- **Conform check (cross-check real Rust DST traces against the same spec):**
  ```bash
  KURA_DST_TRACE=/tmp/kura_dst_trace.jsonl CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_export_conform_trace
  everystate conform -config formal/KuraManifestProtocol.conform.cfg -hidden 4 -trace /tmp/kura_dst_trace.jsonl formal/KuraManifestProtocol.tla
  ```

## Coverage & Sync Record

- **Last confirmed sync commit:** `ac88cd2444b05b809b3c86b2d2b8d48cd6fba933` (`ac88cd2`)
- **Drift guard:** `uv run scripts/check_manifest_sync.py` (CI runs it with `--base origin/<base>` on PRs). It fails when this file and the `.tla` header disagree on the sync commit, when any covered file differs between the sync commit and HEAD, or when a PR changes a covered file without updating both this file and the `.tla` header to a newer sync commit.
- **Spec files:**
  - `formal/KuraManifestProtocol.tla`
  - `formal/KuraManifestProtocol.cfg` (main bounded exhaustive check) plus `.annotations.cfg`, `.spans.cfg`, `.core.cfg` (deeper scopes)
  - `formal/KuraManifestProtocol.conform.cfg` (higher bounds for `everystate conform` trace checking of `kura-engine/src/dst_conform.rs`)
- **Covered Rust files & functions:**
  - `kura-engine/src/catalog.rs`: `Catalog::open_with_clock`, `Catalog::open_read_only_with_clock`, `Catalog::install_view`, `Catalog::pin_live_run`, `Catalog::is_run_revoked`, `Catalog::pin_run_for_range`, `Catalog::protected_keys_for_manifest`, `Catalog::refresh_from_s3_diff`, `Catalog::verify_ownership_for_gc`, `Catalog::confirm_gc_ownership_cas`, `Catalog::fence_zero_match_delete`, `Catalog::fencing_cas` (shared by GC and the zero-match GDPR delete), `local_retired_at_ms` (grace floor used by `Catalog::from_initial` and `Catalog::install_view`), `Catalog::prune_manifest_retired`, `Catalog::expire_runs_older_than`, `Catalog::reconcile_current`, `Catalog::publish_wal`, `Catalog::publish_compaction`, `Catalog::publish_annotations`, `Catalog::replace_runs_and_annotations`, `Catalog::reclaim_revoked_immediately`, `Catalog::reclaim_drained_retired`
  - `kura-engine/src/engine.rs`: `Kura::ingest_with_permit`, `Kura::read_run_range`, `Kura::add_annotations`, `Kura::delete_data`, `compact_one_batch`, `compact_annotations`, `run_content_retention`, `run_gc_and_retention`
  - `kura-engine/src/store.rs`: `RunIo::put_if_absent`, `RunIo::put_if_match`, `RunIo::get_with_etag`, `RunIo::head_etag`, `RunIo::list_direct_keys`, `RunIo::delete_object`, `RunIo::invalidate_key`
  - `kura-engine/src/local_store.rs`: `LocalCasStore::open` (`.kura.lock`), `put_opts`, `get_opts`, `delete`

Check whether a branch touched any covered file since the last sync commit:

```bash
git diff ac88cd2444b05b809b3c86b2d2b8d48cd6fba933 -- \
  kura-engine/src/catalog.rs \
  kura-engine/src/engine.rs \
  kura-engine/src/store.rs \
  kura-engine/src/local_store.rs
```

## Properties Verified (Plain English)

1. **`NoDanglingCurrentRef`**: No live `CURRENT` manifest ever points to a deleted WAL or compacted run object. *Harm if broken:* live queries and compactions fail permanently with 404 NotFound.
2. **`NoDeletedPinnedOrReplicaRun`**: No active owner's pinned reader snapshot (`Weak<Manifest>`), no in-grace retired run in `CURRENT.retired_runs`, and no read-only replica live/in-grace run is ever deleted out from under it. Stated exception: objects the GDPR immediate purge deleted skip the in-grace and replica clauses (never the owner-pin clause). *Harm if broken:* concurrent trace scans or DuckDB HTTP Range reads fail mid-query with 404.
3. **`FencedWriterNeverMutatesOrDeletesLive`**: Once another writer takes over `CURRENT` with a new `fence_nonce`, the stale writer never mutates `CURRENT` and never deletes objects belonging to the new writer (live, pinned, or in-grace). *Harm if broken:* split-brain overwrite or silent data loss after failover.
4. **`NoLostCommittedWrites`**: Every WAL batch acknowledged with `Ok(CommitReceipt)` (and not expired by retention or removed by a GDPR delete) remains represented in `CURRENT.live_runs` across failover, compaction, rewrites, and GC. *Harm if broken:* acknowledged agent traces vanish silently.
5. **`OwnerNeverFalselyFenced`**: A writer that still owns `CURRENT` (`s3_current.nonce = w`) is never falsely marked fenced out after a single lost `CURRENT` PUT response. *Harm if broken:* a single transient network blip permanently wedges the sole live writer.
6. **`NoResurrectedDeletedData`**: After a GDPR delete is acknowledged (including a zero-match delete, whose ack covers subject data whose upload call already returned), no live run or annotation batch holds the deleted data. *Harm if broken:* erased personal data is served again.
7. **`NoLostCommittedAnnotations`**: Every acknowledged annotation batch (not removed by a GDPR delete) stays in `CURRENT.annotation_runs`. *Harm if broken:* saved evaluator scores disappear.
8. **`NoDanglingAnnotationRef`**: Every `.kannot` object listed in `CURRENT` exists. *Harm if broken:* every annotation query fails with 404.
9. **`GdprEarlyPurgeScope`**: The GDPR immediate purge deletes only retired objects, never live ones or ones the owner's readers pin.
10. **`ReplicaRecoversAfterRevocation`**: Once a replica has polled the current generation, its live view exists and it refuses every revoked run id.
11. **`AnnotationPublishedAtMostOnce`**: A retried annotation batch (same `idempotency_key`) is published at most once.

## Bounds & Assumptions (Honest Scope)

- **Model bounds (`KuraManifestProtocol.cfg`):** `Writers = {"A", "B"}`, `WalRuns = {"w1", "w2"}`, `CompactRuns = {"c1", "c2"}`, `AnnRuns = {"a1", "a2", "a3"}`, `AnnOps = {"k1", "k2"}`, `RwToks = {"t1"}`, `MaxEtag = 5`, `MaxGen = 4`, `MaxLostResp = 1`, `MaxUploads = 2`. Each GDPR delete, zero-match delete, content-retention rewrite or annotation compaction spends one `RwToks` token (for the zero-match delete this is only a model budget).
- **Assumptions required for safety:**
  - The object store honors linearizable conditional PUTs (`If-Match` / `If-None-Match: *`) and strong `GET` on `CURRENT` (true for AWS S3, VersityGW, and `LocalCasStore` under `.kura.lock`).
  - Read-only replica polling + query duration finishes within `retired_deletion_grace_secs` (default 30s). A replica stalled longer than `deletion_grace` can observe 404 on a retired run; the model encodes this in `GraceExpire` (`replica_gen >= b.gen`).
  - `orphan_gc_grace_secs` is modeled conservatively as **0** (every unprotected run is eligible immediately), so the proof does not depend on wall-clock skew for orphan GC safety.
  - Deletion grace is a generation watermark that starts when a retired entry becomes visible in `CURRENT`. The code matches this only because `local_retired_at_ms` floors a newly observed entry's `retired_at_ms` at the adopting writer's clock (PR #30). Removing that floor reintroduces a bug the model cannot see; `grace_timer_tests` and DST seed 1150 cover it.
  - After a GDPR delete of a subject is acknowledged, the client does not re-submit that subject's annotation batch (new data no delete promises to block). Earlier uploads and their delayed PUTs are all modelled.
  - GC's use of `fencing_cas` is modelled as one atomic step for "CAS landed" (stored, or lost response reconciled as committed) and for the 412 outcomes. Not modelled: a GC fence PUT that is delayed, makes GC give up without deleting, and lands later (it only advances the generation and prunes the retired list it computed when sent). The zero-match delete's use of the same `fencing_cas` is modelled for every outcome (stored, lost response, delayed PUT, 412, reconcile, failed reconcile GET).
- **Out of scope for the TLA+ model:** Parquet/FTS/Cols byte encoding, HTTP routing/auth, RAM/NVMe cache eviction, and OS crash/power-loss filesystem semantics (`fsync` behavior in `local_store.rs`).

## Workflow When Changing Covered Code

1. **Check the diff** against the sync commit above. If your change alters any guard, CAS retry, retirement rule, pin lifetime, or delete path in the covered files, update `formal/KuraManifestProtocol.tla` to reflect what the **actual changed code** permits (keeping exact `file:line` citations).
2. **Run `everystate`** with the Quick Check Command above.
3. **If an invariant fails (exit code `12`):**
   - Walk every step of the counterexample trace back to the cited Rust lines.
   - **Never weaken an invariant to make the check pass.**
   - If the real Rust code genuinely permits the failing sequence, you found a real concurrency bug — fix the Rust code (and add a regression test), then update the model to match the fix and re-run.
   - Only revise the model if the real Rust code already contains a guard that the model omitted.
4. **Update the sync commit** in this `SKILL.md` (and header of `formal/KuraManifestProtocol.tla`) **only after** confirming the spec matches the new code, `everystate` exits `0` on all four configs, `everystate conform` accepts a fresh DST trace, and `cargo test --locked` passes. Use the full 40-character SHA of a commit that contains your covered-file changes (in a PR, your last commit that touched them), then run `uv run scripts/check_manifest_sync.py --base origin/main`.
5. **Prove the checker can still fail** when you change an invariant-relevant path: apply a scratch mutation that removes the guard, confirm `everystate` exits `12`, revert it. Record results in `docs/FORMAL_VERIFICATION.md`.
