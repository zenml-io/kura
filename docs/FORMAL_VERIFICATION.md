# Formal Verification & Deterministic Simulation in Kura

Kura replaces Postgres with a single `CURRENT` manifest file stored on S3 (or local disk via `LocalCasStore`). Getting that protocol right under crashes, dropped HTTP responses, delayed conditional PUTs, writer failovers, read-only replica lag, and orphan garbage collection is where normal unit tests miss subtle interleavings.

We verify Kura's coordination protocol with **two complementary checks**:

1. **Exhaustive TLA+ model checking** ([`formal/KuraManifestProtocol.tla`](../formal/KuraManifestProtocol.tla)) using `everystate 0.4.2` — explores every possible interleaving of writers, network timeouts, delayed PUTs, compaction, retention, reader pins, replicas, and orphan GC within finite bounds (**49,033,886 states generated, 7,713,012 distinct states, depth 31, 0 errors in ~19s**).
2. **Seeded Deterministic Simulation Testing (`FaultyCasStore` + `FakeClock`)** ([`kura-engine/src/dst.rs`](../kura-engine/src/dst.rs)) — runs the **real Rust `Kura` and `Catalog` code** under hostile injected faults (dropped responses *after* S3 commits, delayed in-flight conditional PUTs, transient 503s, writer failover/crash-restart, and hostile fenced-writer attacks), and cross-checks recorded execution traces directly against `formal/KuraManifestProtocol.tla` via `everystate conform`.

---

## Five Safety Invariants Checked

| Invariant | Plain-English rule | What breaks if violated |
|---|---|---|
| `NoDanglingCurrentRef` | Every run listed in live `CURRENT.live_runs` exists in object storage. | Live queries and compactions fail permanently with `404 NotFound`. |
| `NoDeletedPinnedOrReplicaRun` | No run pinned by an active reader (`Weak<Manifest>`), no in-grace entry in `CURRENT.retired_runs`, and no read-only replica live/in-grace run is deleted out from under it. | Active trace queries or DuckDB HTTP Range reads fail mid-scan with `404`. |
| `FencedWriterNeverMutatesOrDeletesLive` | Once Writer B fences `CURRENT` with a new `fence_nonce`, stale Writer A never mutates `CURRENT` and never deletes objects belonging to Writer B. | Split-brain overwrite or silent data loss after failover. |
| `NoLostCommittedWrites` | Every WAL batch acknowledged with `Ok(CommitReceipt)` (and not expired by retention) remains covered by `CURRENT.live_runs` across failover, compaction, and GC. | Acknowledged agent traces vanish silently. |
| `OwnerNeverFalselyFenced` | A writer that still owns `CURRENT` (`fence_nonce` matches) is never falsely marked fenced after a lost `CURRENT` PUT response. | A single network blip permanently wedges the sole live writer. |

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

## Mutation Proofs (Proving the Checker Can Fail)

Before checking in the skill, we applied two scratch mutations in both real Rust code and `formal/KuraManifestProtocol.tla` and verified `everystate` caught both immediately:

1. **Remove `fence_nonce`-first check in `reconcile_current` (`catalog.rs`):** caught in <0.2s — `FencedWriterNeverMutatesOrDeletesLive` violated (fenced Writer A adopts Writer B's ETag and overwrites `CURRENT`).
2. **Bypass GC fencing CAS in `run_gc_and_retention` (`engine.rs`):** caught in <0.2s — `NoDanglingCurrentRef` violated (orphan GC deletes a WAL object whose delayed conditional PUT lands in `CURRENT`).

Both scratch mutations were reverted and `everystate` re-verified exit code `0` across all 7.71M distinct states.

---

## How to Run

```bash
# 1. Exhaustive TLA+ model check (everystate 0.4.2; ~19s, 49.0M states)
everystate -workers 4 -deadlock \
  -config formal/KuraManifestProtocol.cfg \
  formal/KuraManifestProtocol.tla

# 2. Seeded FaultyCasStore DST in Rust (8 seeds by default, <1s)
CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_

# Reproduce any single seed deterministically:
KURA_DST_SEED=42 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_manifest_protocol_simulation -- --nocapture

# 3. Export real Rust DST trace and cross-check against the TLA+ spec via everystate conform
KURA_DST_TRACE=/tmp/kura_dst_trace.jsonl CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_export_conform_trace
everystate conform -config formal/KuraManifestProtocol.conform.cfg -hidden 4 -trace /tmp/kura_dst_trace.jsonl formal/KuraManifestProtocol.tla
```

See [`.agents/skills/verify-kura-manifest-protocol/SKILL.md`](../.agents/skills/verify-kura-manifest-protocol/SKILL.md) for the full agent maintenance workflow, bounds, assumptions, and sync commit record.
