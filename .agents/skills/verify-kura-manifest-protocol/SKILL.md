---
name: verify-kura-manifest-protocol
description: Formally verify Kura's S3 / LocalCasStore manifest coordination protocol (single-writer fencing, lost-response reconciliation, compaction & retention retirement, multi-generation reader pins, read-only replica polling lag, and safe orphan GC) using TLA+ and everystate 0.4.2. Trigger whenever modifying kura-engine/src/catalog.rs, kura-engine/src/engine.rs (ingest/compaction/GC/range-pin paths), kura-engine/src/store.rs (CAS/list/delete), or kura-engine/src/local_store.rs.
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
- **Expected baseline:** `Model checking completed. No error has been found.` (~49.0M states generated, ~7.71M distinct states, depth 31, ~19s on 4 workers, exit code `0`).
- **Conform check (cross-check real Rust DST traces against the same spec):**
  ```bash
  KURA_DST_TRACE=/tmp/kura_dst_trace.jsonl CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_export_conform_trace
  everystate conform -config formal/KuraManifestProtocol.conform.cfg -hidden 4 -trace /tmp/kura_dst_trace.jsonl formal/KuraManifestProtocol.tla
  ```

## Coverage & Sync Record

- **Last confirmed sync commit:** `9d8d134aea8de1bdcb50bb1981d866b74c3c85a3` (`9d8d134`)
- **Spec files:**
  - `formal/KuraManifestProtocol.tla`
  - `formal/KuraManifestProtocol.cfg` (bounded exhaustive check)
  - `formal/KuraManifestProtocol.conform.cfg` (higher bounds for `everystate conform` trace checking)
- **Covered Rust files & functions:**
  - `kura-engine/src/catalog.rs`: `Catalog::open_with_clock`, `Catalog::open_read_only_with_clock`, `Catalog::install_view`, `Catalog::pin_live_run`, `Catalog::is_run_revoked`, `Catalog::pin_run_for_range`, `Catalog::protected_keys_for_manifest`, `Catalog::refresh_from_s3_diff`, `Catalog::verify_ownership_for_gc`, `Catalog::confirm_gc_ownership_cas`, `Catalog::verify_current_generation`, `Catalog::expire_runs_older_than`, `Catalog::reconcile_current`, `Catalog::publish_wal`, `Catalog::publish_compaction`, `Catalog::publish_annotations`, `Catalog::replace_runs_and_annotations`, `Catalog::reclaim_revoked_immediately`, `Catalog::reclaim_drained_retired`
  - `kura-engine/src/engine.rs`: `Kura::ingest_with_permit`, `Kura::read_run_range`, `Kura::add_annotations`, `Kura::delete_data`, `compact_one_batch`, `compact_annotations`, `run_content_retention`, `run_gc_and_retention`
  - `kura-engine/src/store.rs`: `RunIo::put_if_absent`, `RunIo::put_if_match`, `RunIo::get_with_etag`, `RunIo::head_etag`, `RunIo::list_direct_keys`, `RunIo::delete_object`, `RunIo::invalidate_key`
  - `kura-engine/src/local_store.rs`: `LocalCasStore::open` (`.kura.lock`), `put_opts`, `get_opts`, `delete`

Check whether a branch touched any covered file since the last sync commit:

```bash
git diff 9d8d134aea8de1bdcb50bb1981d866b74c3c85a3 -- \
  kura-engine/src/catalog.rs \
  kura-engine/src/engine.rs \
  kura-engine/src/store.rs \
  kura-engine/src/local_store.rs
```

## Properties Verified (Plain English)

1. **`NoDanglingCurrentRef`**: No live `CURRENT` manifest ever points to a deleted WAL or compacted run object. *Harm if broken:* live queries and compactions fail permanently with 404 NotFound.
2. **`NoDeletedPinnedOrReplicaRun`**: No active owner's pinned reader snapshot (`Weak<Manifest>`), no in-grace retired run in `CURRENT.retired_runs`, and no read-only replica live/in-grace run is ever deleted out from under it. *Harm if broken:* concurrent trace scans or DuckDB HTTP Range reads fail mid-query with 404.
3. **`FencedWriterNeverMutatesOrDeletesLive`**: Once another writer takes over `CURRENT` with a new `fence_nonce`, the stale writer never mutates `CURRENT` and never deletes objects belonging to the new writer (live, pinned, or in-grace). *Harm if broken:* split-brain overwrite or silent data loss after failover.
4. **`NoLostCommittedWrites`**: Every WAL batch acknowledged with `Ok(CommitReceipt)` (and not explicitly expired by retention) remains represented in `CURRENT.live_runs` across failover, compaction, and GC. *Harm if broken:* acknowledged agent traces vanish silently.
5. **`OwnerNeverFalselyFenced`**: A writer that still owns `CURRENT` (`s3_current.nonce = w`) is never falsely marked fenced out after a single lost `CURRENT` PUT response. *Harm if broken:* a single transient network blip permanently wedges the sole live writer.

## Bounds & Assumptions (Honest Scope)

- **Model bounds (`KuraManifestProtocol.cfg`):** `Writers = {"A", "B"}`, `WalRuns = {"w1", "w2"}`, `CompactRuns = {"c1"}`, `MaxEtag = 6`, `MaxGen = 5`, `MaxLostResp = 1`.
- **Assumptions required for safety:**
  - The object store honors linearizable conditional PUTs (`If-Match` / `If-None-Match: *`) and strong `GET` on `CURRENT` (true for AWS S3, VersityGW, and `LocalCasStore` under `.kura.lock`).
  - Read-only replica polling + query duration finishes within `retired_deletion_grace_secs` (default 30s). A replica stalled longer than `deletion_grace` can observe 404 on a retired run; the model encodes this in `GraceExpire` (`replica_gen >= b.gen`).
  - `orphan_gc_grace_secs` is modeled conservatively as **0** (every unprotected run is eligible immediately), so the proof does not depend on wall-clock skew for orphan GC safety.
- **Out of scope for the TLA+ model:** Parquet/FTS/Cols byte encoding, HTTP routing/auth, RAM/NVMe cache eviction, and OS crash/power-loss filesystem semantics (`fsync` behavior in `local_store.rs`).

## Workflow When Changing Covered Code

1. **Check the diff** against the sync commit above. If your change alters any guard, CAS retry, retirement rule, pin lifetime, or delete path in the covered files, update `formal/KuraManifestProtocol.tla` to reflect what the **actual changed code** permits (keeping exact `file:line` citations).
2. **Run `everystate`** with the Quick Check Command above.
3. **If an invariant fails (exit code `12`):**
   - Walk every step of the counterexample trace back to the cited Rust lines.
   - **Never weaken an invariant to make the check pass.**
   - If the real Rust code genuinely permits the failing sequence, you found a real concurrency bug — fix the Rust code (and add a regression test), then update the model to match the fix and re-run.
   - Only revise the model if the real Rust code already contains a guard that the model omitted.
4. **Update the sync commit** in this `SKILL.md` (and header of `formal/KuraManifestProtocol.tla`) **only after** confirming the spec matches the new code, `everystate` exits `0`, and `cargo test --locked` passes.
