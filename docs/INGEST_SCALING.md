# Sustained ingest with read-only replicas

How fast can one Kura writer ingest while replicas serve reads, and what do the readers see?

**Short version:** one writer held every target up to 20,000 spans/s (about 218 MB/s of JSON) for 30 seconds with zero errors, with 0 to 4 read-only replicas attached. Replicas stayed 0.2 to 0.5 s behind and median read latency barely moved. Two things did degrade: compaction fell behind from 10,000 spans/s up (215 live runs after 30 s at 10k, 515 at 20k), and search p99 jumped to 410–530 ms at 20k.

## Setup

- One Modal container, 16 vCPU. Writer, replicas, VersityGW (S3 gateway on local disk) and the load generator all share it, so there is no network latency to the object store and the processes compete for the same cores.
- `main` engine, default flags, replicas with `--replica-poll-ms 500`.
- Bench v2 spans: 10.9 KB of JSON each, 1,000 spans per batch, 12 sender threads pacing to the target rate.
- Readers loop a search count and a trace load against every replica (against the writer when there are none).
- 30 seconds per configuration, one run each.

Reproduce with `scripts/bench_ingest_replicas.py`.

## Results

| Target spans/s | Replicas | Achieved | Ingest batch p50 / p99 | Search p50 / p99 | Trace load p50 / p99 | Replica lag p50 / max | Live runs at end |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2,000 | 0 | 2,015 | 259 / 574 ms | 1.2 / 9.7 ms | 5.5 / 15.1 ms | n/a | 29 |
| 2,000 | 1 | 2,016 | 255 / 687 ms | 1.1 / 9.8 ms | 5.5 / 13.0 ms | 0.50 / 0.50 s | 29 |
| 2,000 | 2 | 2,015 | 249 / 667 ms | 1.2 / 8.9 ms | 5.7 / 20.1 ms | 0.50 / 1.00 s | 29 |
| 2,000 | 4 | 2,015 | 265 / 530 ms | 2.0 / 11.7 ms | 6.7 / 29.5 ms | 0.00 / 1.00 s | 29 |
| 5,000 | 0 | 4,988 | 264 / 373 ms | 1.3 / 16.6 ms | 6.1 / 23.0 ms | n/a | 51 |
| 5,000 | 1 | 4,977 | 289 / 492 ms | 1.4 / 24.0 ms | 6.4 / 25.7 ms | 0.20 / 0.60 s | 81 |
| 5,000 | 2 | 4,984 | 293 / 517 ms | 1.8 / 28.4 ms | 7.1 / 35.5 ms | 0.20 / 0.80 s | 79 |
| 5,000 | 4 | 4,979 | 299 / 431 ms | 2.8 / 35.9 ms | 8.5 / 40.8 ms | 0.20 / 0.60 s | 78 |
| 10,000 | 0 | 9,934 | 298 / 1047 ms | 1.9 / 21.5 ms | 7.0 / 30.9 ms | n/a | 215 |
| 10,000 | 1 | 9,946 | 242 / 478 ms | 1.4 / 36.0 ms | 5.8 / 24.2 ms | 0.20 / 0.60 s | 215 |
| 10,000 | 2 | 9,937 | 258 / 434 ms | 1.8 / 39.0 ms | 6.2 / 31.7 ms | 0.20 / 0.50 s | 215 |
| 10,000 | 4 | 9,943 | 254 / 543 ms | 2.5 / 41.2 ms | 6.8 / 33.0 ms | 0.20 / 0.60 s | 215 |
| 20,000 | 0 | 19,837 | 253 / 1076 ms | 1.7 / 427.8 ms | 5.6 / 31.1 ms | n/a | 515 |
| 20,000 | 1 | 19,846 | 250 / 966 ms | 1.3 / 441.3 ms | 5.2 / 28.8 ms | 0.25 / 0.70 s | 515 |
| 20,000 | 2 | 19,855 | 249 / 822 ms | 2.0 / 410.4 ms | 5.4 / 29.3 ms | 0.25 / 0.80 s | 461 |
| 20,000 | 4 | 19,859 | 253 / 661 ms | 3.4 / 533.3 ms | 6.7 / 33.0 ms | 0.25 / 0.60 s | 515 |

After the senders stopped, every replica saw every row within 0.5 s. No request failed in any configuration.

## What degrades

- **Compaction does not keep up.** Live runs at the end of 30 s grow from 29 (2k/s) to 215 (10k/s) and 515 (20k/s). The manifest-scaling measurements show search fan-out and commit cost growing with live runs, so a run longer than 30 s at these rates would keep getting slower until compaction catches up. This benchmark does not show where that settles.
- **Search tail latency at 20k/s.** p99 goes from about 40 ms to 410–530 ms, with or without replicas.
- **Ingest latency is flat at about 250–300 ms per 1,000-span batch**, so throughput here comes from concurrent batches, not faster ones.

## What this does not show

- The ceiling. 20,000 spans/s was the highest rate tried and it held.
- Anything longer than 30 seconds, or more than one run per cell.
- A real object store or a network between the processes.
- Replicas under heavier read load than one looping reader each.
