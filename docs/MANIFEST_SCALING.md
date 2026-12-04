# `CURRENT` manifest scaling

Every commit (WAL ingest, compaction, delete, retention, annotation compaction) rewrites the
whole `CURRENT` JSON manifest with an `If-Match` CAS, and every read-only replica re-downloads it
when the ETag changes. `CURRENT` holds one `RunRef` per live run, so the cost of *every* commit
grows linearly with the number of live runs, and the number of live compacted runs grows
linearly with retained data (compaction merges WAL runs, and coalesces small under-full
compacted runs, into runs of at most `compact_batch_max_rows` = 55,000 spans; full compacted
runs are never merged further).

Until issue #17 each `RunRef` also carried the run's trace and thread Bloom filters as base64,
about 10 KB per run. Since #17 new runs keep those filters in a small frame at the end of their
own `routes` extent inside the `.krun` object, and `RunRef` records only the frame's length
(`routes_bloom_len`). A `RunRef` is now about 0.8 KB. Runs written by older binaries keep their
inline filters until compaction, retention or a GDPR rewrite replaces them. Design and upgrade
notes: [`ARCHITECTURE.md`](ARCHITECTURE.md#decision-bloom-filters-live-in-each-runs-routes-extent-not-in-current-issue-17),
[`operations.md`](operations.md#upgrading-to-bloom-filters-outside-current-issue-17).

## Measurement: before and after issue #17

`uv run scripts/bench_manifest_scale.py --traces-per-run 3000`, run twice each for the binary
before #17 (`bedd329`) and after, on the same ARM64 laptop (macOS). Local `--data-dir` mode, so
the CAS is a local file write with no network; background compaction disabled; each big run
holds 3,000 distinct traces and threads, so the old inline Blooms are sized like a real
compacted run's. At each checkpoint the script measures:

- **1-span commit p50:** median of 5 one-span ingests sent one at a time.
- **Commits/s:** 24 one-span ingests from 8 concurrent clients. The writer publishes one commit
  at a time under `publish_gate`, so this is roughly `1 / commit latency`.
- **Warm lookup p50:** median of 3 `GET /v1/traces/{id}` after the first.
- **Cold lookup:** stop the server, start it again, then time the first lookup of a trace no
  earlier probe read. After #17 the server must first load the Bloom frames of the runs whose
  `[min..max]` trace-id range can hold the trace and whose frame is not cached yet (one small
  range read per run, 64 at a time; a background prefetch also starts after `Kura::open`).
  Before #17 the filters arrive with `CURRENT`.
- **Restart:** time from starting the process to `GET /v1/healthz` answering, which includes
  reading and parsing `CURRENT`.

Each checkpoint adds 29 one-span runs (the probes), so "live runs" is the big runs plus those:
1,403 live runs at the last checkpoint is 1,200 big runs plus 203 probe runs. Bytes per run
averages over all of them. Cells show `before → after`; a range is the two runs.

**Commit path:**

| Live runs | `CURRENT` size | Bytes / run | 1-span commit p50 | Commits/s (8 clients) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.011 → 0.001 MB | 11.1 → 1.0 KB | 14.0–16.5 → 13.9–17.2 ms | 61–73 → 62–67 |
| 39 | 0.14 → 0.03 MB | 3.5 → 0.8 KB | 14.9–16.4 → 15.0–17.0 ms | 58–69 → 67 |
| 108 | 0.60 → 0.09 MB | 5.5 → 0.8 KB | 15.4–18.0 → 15.9–17.1 ms | 52–68 → 60–70 |
| 187 | 1.17 → 0.15 MB | 6.2 → 0.8 KB | 18.9–19.2 → 14.1–17.0 ms | 50–59 → 69–70 |
| 316 | 2.28 → 0.26 MB | 7.2 → 0.8 KB | 20.9–22.1 → 16.0–16.9 ms | 46–53 → 56–60 |
| 545 | 4.49 → 0.45 MB | 8.2 → 0.8 KB | 23.0–25.4 → 17.1–18.9 ms | 40–46 → 56–59 |
| 974 | 8.88 → 0.81 MB | 9.1 → 0.8 KB | 35.9–36.0 → 18.0–18.1 ms | 27–28 → 60–61 |
| 1,403 | **13.18 → 1.08 MB** | **9.4 → 0.8 KB** | **43.1–46.8 → 16.0–19.2 ms** | **23 → 49–60** |

**Read path:**

| Live runs | Warm lookup p50 | Cold first lookup | Restart to healthy | Exact-count search p50 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.9–1.6 → 0.7–1.2 ms | 2.1–2.9 → 1.6–2.6 ms | 14–32 → 15–16 ms | 0.7–1.4 → 0.5–0.7 ms |
| 187 | 0.5–0.6 → 0.5–0.6 ms | 1.4–1.7 → 3.5–10.2 ms | 28–29 → 17–27 ms | 0.5–0.7 → 0.6–0.8 ms |
| 545 | 0.6 → 0.6–0.7 ms | 1.6–4.0 → 1.6–8.7 ms | 40–41 → 16–29 ms | 0.8–0.9 → 0.9 ms |
| 974 | 0.5–0.8 → 0.6–0.7 ms | 1.8–2.0 → 4.5–5.1 ms | 77–78 → 29 ms | 1.7–1.8 → 1.1–3.8 ms |
| 1,403 | 0.6 → 0.5–0.6 ms | **1.8 → 10.8–15.8 ms** | **103–104 → 29 ms** | 1.5–1.6 → 1.7–1.9 ms |

**After the Bloom cache rework.** The table above measured the first #17 design, which loaded
the frame of every live run before the first lookup and kept decoded frames on each `RunRef`.
Now decoded frames live only in `RunIo`'s decoded cache (inside `--cache-mb`, keyed by object
range and type, one shared read per frame), and a lookup loads frames only for runs whose
`[min..max]` trace-id range can hold the trace. One run of the same command on the same laptop:

| Live runs | Warm lookup p50 | Cold first lookup | Restart to healthy | 1-span commit p50 | Commits/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 187 | 0.7 ms | 6.6 ms | 17 ms | 17.0 ms | 61 |
| 545 | 0.7 ms | 1.5 ms | 27 ms | 16.9 ms | 56 |
| 974 | 0.6 ms | 2.3 ms | 28 ms | 17.9 ms | 65 |
| 1,403 | 0.6 ms | 2.6 ms | 30 ms | 19.0 ms | 50 |

Warm lookups, commits and `CURRENT` size (1.083 MB at 1,403 runs) are unchanged. The cold
lookup is back near the pre-#17 1.8 ms here only because this benchmark's trace ids rise
monotonically, so each run covers its own id range and one frame is read. With random trace
ids (the usual case) every run's range overlaps every other's, the bounds prune nothing, and
the first lookup after a restart loads every frame not yet prefetched, as in the
10.8–15.8 ms figure above.

What the numbers say:

- **`CURRENT` is 12× smaller** at 1,403 runs (13.18 MB → 1.08 MB), and stays at ~0.8 KB per
  run however many traces a run holds, because the Bloom filters no longer travel with it.
- **Commit cost is now nearly flat.** On this laptop ~14–17 ms of every local commit is the
  disk syncs (`sync_all`) of the new run object and the new `CURRENT` file, whatever their
  size. Before #17 the rest grew to ~30 ms at 1,403 runs; after, it is ~2 ms.
  Single-writer throughput at 1,403 runs doubled (23 → 49–60 commits/s). On S3 the saving is
  larger still, because each commit uploads the whole manifest and each replica poll that sees
  a new ETag downloads it.
- **Warm lookups and searches are unchanged:** once a run's frame is loaded, pruning is the same
  in-memory check as before.
- **The price is the first lookup after a restart:** 10.8–15.8 ms instead of 1.8 ms at 1,403
  runs when trace ids overlap across runs, because the frames of runs not yet cached are read
  before pruning (only runs whose id range can hold the trace; see the second table). Restart itself got
  faster (103 ms → 29 ms) because `CURRENT` is smaller to read and parse. Locally the frames come
  from the OS page cache; against S3 with no NVMe cache, a lookup that arrives before the
  background prefetch finishes waits for up to `runs / 64` rounds of small range GETs (an
  estimate, not measured here: ~22 rounds at 1,400 runs, so a few hundred ms at 20–30 ms RTT).
  With `--disk-cache-dir`, frames survive restarts on NVMe. In RAM, decoded frames compete with
  other decoded sidecars for `--cache-mb` (about 48 KiB per full run), so a node whose cache is
  smaller than its live runs' frames re-reads some frames on later lookups instead of holding
  them all.

The pre-#17 table in earlier versions of this document (2-vCPU / 8 GB Linux container) showed
the same shape: 10.5 KB per run and a 66 ms commit at 1,205 runs / 12.61 MB. Its absolute
latencies are not comparable with the laptop numbers above.

## What that means for real data

The measured Bench v2 compacted run (20,000 spans, 3,334 traces, 1,112 threads) took **~12 KB**
of `CURRENT` before #17, and a full 55k-span compacted run would take roughly 20–25 KB (at most
~65 KB) from the Bloom sizing in `run.rs`. After #17 a run's `RunRef` does not depend on its
trace count, so ~0.8 KB is a fair estimate for any run. Estimates, not measurements:

| Retained spans | Compacted runs | `CURRENT` before #17 | `CURRENT` after #17 |
| ---: | ---: | ---: | ---: |
| 1M | ~18 | ~0.4 MB | ~15 KB |
| 55M | ~1,000 | ~20–25 MB | ~0.8 MB |
| 550M | ~10,000 | ~200–250 MB (not viable) | ~8 MB |

At 550M retained spans the new `CURRENT` (~8 MB) is about the size the old one reached at
~1,000 runs, where a local commit took ~36 ms on this laptop. So one `--s3-prefix` should now be
comfortable to a few hundred million retained spans, where before it became the bottleneck
around 50–100M (sooner with many replicas polling over S3). `--retention-days` bounds this in
practice; very high-volume tenants can still shard by `--s3-prefix`. Prefixes upgraded from an
older binary shrink gradually, as old runs are rewritten or expire.

## Further mitigations (not implemented)

1. ~~**Move Blooms out of `CURRENT`.**~~ Done in issue #17 (in the run's own `routes` extent,
   not a separate object, so retirement and GC needed no change).
2. **Segmented manifest (Iceberg-style manifest list).** `CURRENT` points at immutable manifest
   segments; a commit writes one small new segment plus a small root. Replicas only fetch new
   segments. This removes the remaining O(runs) cost per commit.
3. **Tiered compaction of compacted runs.** Merge ~55k-span runs into ~500k–1M-span runs to cut
   run count 10–20×. This rewrites data, so it trades write amplification for manifest size, the
   same trade-off as an LSM's higher levels.

Option 2 touches the `CURRENT` CAS, retirement and GC paths, so it would need the TLA+ model in
`formal/` updated and re-checked (see `.agents/skills/verify-kura-manifest-protocol`). A concrete
proposal is in [`MANIFEST_V3.md`](MANIFEST_V3.md) (design only, not implemented).
