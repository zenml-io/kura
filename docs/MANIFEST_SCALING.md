# `CURRENT` manifest scaling

Every commit (WAL ingest, compaction, delete, retention, annotation compaction) rewrites the
whole `CURRENT` JSON manifest with an `If-Match` CAS, and every read-only replica re-downloads it
when the ETag changes. `CURRENT` holds one `RunRef` per live run, and each `RunRef` carries
base64 trace and thread Bloom filters. So the cost of *every* commit grows linearly with the
number of live runs, and the number of live compacted runs grows linearly with retained data
(compaction merges WAL runs, and coalesces small under-full compacted runs, into runs of at
most `compact_batch_max_rows` = 55,000 spans; full compacted runs are never merged further).

## Measurement

`uv run scripts/bench_manifest_scale.py --traces-per-run 3000` (local `--data-dir` mode, so the
CAS is a local file write with no network; background compaction disabled; each run holds 3,000
distinct traces/threads so its Blooms are sized like a real compacted run's). Medians of 5
one-span ingest commits, 3 warm exact-count searches, and 3 trace lookups at each checkpoint;
2-vCPU / 8 GB cloud container.

| Live runs | `CURRENT` size | Bytes / run | 1-span commit p50 | Exact-count search p50 | Trace lookup p50 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 6 | 0.01 MB | 1.8 KB | 4.6 ms | 0.3 ms | 1.5 ms |
| 55 | 0.44 MB | 8.0 KB | 6.8 ms | 0.8 ms | 1.5 ms |
| 105 | 0.93 MB | 8.9 KB | 11.3 ms | 0.5 ms | 1.4 ms |
| 205 | 1.97 MB | 9.6 KB | 14.1 ms | 1.3 ms | 1.9 ms |
| 405 | 4.08 MB | 10.1 KB | 24–29 ms | 1.3–2.1 ms | 1.6 ms |
| 805 | 8.37 MB | 10.4 KB | 47–52 ms | 3.7–4.5 ms | 1.5 ms |
| 1,205 | 12.61 MB | 10.5 KB | 66 ms | 3.6–5.9 ms | 1.7–2.0 ms |

(Ranges are two independent runs.)

- **Commit cost is linear in live runs:** about 5 ms per MB of `CURRENT` locally, before any
  network. On S3 each commit also uploads the full manifest (12.6 MB at 1.2k runs), and each
  replica poll that sees a new ETag downloads it again.
- **Bloom pruning works:** trace lookups stay at ~1.5–2 ms regardless of run count.
- **Search fan-out is fine at this scale:** an exact-count term search over 1.2k runs is still
  ~4–6 ms warm.

## What that means for real data

The measured Bench v2 compacted run (20,000 spans, 3,334 traces, 1,112 threads) takes **~12 KB**
of `CURRENT`. Using the Bloom sizing in `run.rs` (10 bits per item, capped at 32 KiB for traces
and 16 KiB for threads, then base64), a full 55k-span compacted run with ~9k traces and ~3k
threads would take roughly **20–25 KB**, and at most ~65 KB. These are estimates from the sizing
formula, not measurements:

| Retained spans | Compacted runs | Estimated `CURRENT` | Estimated local commit cost |
| ---: | ---: | ---: | ---: |
| 1M | ~18 | ~0.4 MB | negligible |
| 55M | ~1,000 | ~20–25 MB | ~100–125 ms + S3 PUT of the full manifest |
| 550M | ~10,000 | ~200–250 MB | seconds per commit; not viable |

So the single-manifest design is comfortable up to tens of millions of retained spans per
prefix, and becomes the bottleneck somewhere around 50–100M (sooner with many replicas polling
over S3). `--retention-days` bounds this in practice; very high-volume tenants should shard by
`--s3-prefix` today.

## Possible mitigations (not implemented)

1. **Move Blooms out of `CURRENT`.** Store each run's Blooms in an immutable object (or in the
   run's own `routes` sidecar) and keep only a small summary in `RunRef`. Commits then rewrite
   a few hundred bytes per run; readers cache Bloom objects by immutable key.
2. **Segmented manifest (Iceberg-style manifest list).** `CURRENT` points at immutable manifest
   segments; a commit writes one small new segment plus a small root. Replicas only fetch new
   segments.
3. **Tiered compaction of compacted runs.** Merge ~55k-span runs into ~500k–1M-span runs (with
   bigger Blooms) to cut run count 10–20×. This rewrites data, so it trades write amplification
   for manifest size, the same trade-off as an LSM's higher levels.

Options 1 and 2 touch the `CURRENT` CAS, retirement and GC paths, so they would need the
TLA+ model in `formal/` updated and re-checked (see `.agents/skills/verify-kura-manifest-protocol`).

A concrete proposal for options 1 and 2 is in [`design/MANIFEST_V3.md`](design/MANIFEST_V3.md) (design only, not implemented).
