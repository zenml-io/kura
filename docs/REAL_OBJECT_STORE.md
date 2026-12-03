# Kura vs ClickHouse on a real object store

Every other benchmark in this repository talks to a local S3 gateway with 20 ms of injected latency. This one uses a real bucket over the public internet, with no proxy and no simulated latency, and puts a ClickHouse server with its table on the same bucket next to Kura.

**Short version:** on the Phase 1 50k dataset, Kura answers the four Phase 1 queries cold with 1 to 4 object-store requests in 85 to 400 ms. ClickHouse 26.11 with MergeTree on the same bucket needs 12 to 86 requests and 1.2 to 1.8 seconds for the same four. Search with hits costs Kura 16 requests and ClickHouse 94. Kura stores the dataset in half the bytes of ZSTD ClickHouse. Warm, Kura is faster on four of five queries on `main`, and on all five with the fast-hits change (#32).

## Setup

- **Object store:** Cloudflare R2, one bucket in eastern North America.
- **Machine:** one Modal container in `us-east`, 8 vCPU, 32 GB. A TLS request to the R2 endpoint took 49 to 59 ms from it.
- **Dataset:** frozen Phase 1 `medium` preset: 50,016 spans, 1.33 GB of raw payload.
- **Kura:** `main`, S3-only mode, default flags, no disk cache. Search hits are also shown for #32.
- **ClickHouse:** 26.11.8.18 official build. `MergeTree ORDER BY (thread_id, start_time_ms, span_id)` on an `s3` disk wrapped in the local filesystem `cache` disk, a `bloom_filter` index on `trace_id`, `text` indexes on the three text columns, `OPTIMIZE FINAL` after load. Measured with default (LZ4) and with ZSTD compression.
- **Cold:** fresh process, empty caches (ClickHouse: server restart plus wiped filesystem cache), one query. **Warm:** the same query again. Median of 5.
- **Request counts** are each engine's own counters: Kura's `kura_s3_range_gets_total`, ClickHouse's `S3GetObject` profile event for the query.

Reproduce with `scripts/bench_real_s3.py` and `scripts/bench_clickhouse_s3.py`.

## Storage

| | Bytes in the bucket | Per GB of raw payload |
|---|---:|---:|
| Kura | 37.3 MB | 28 MB |
| ClickHouse, ZSTD | 75.2 MB | 56 MB |
| ClickHouse, default LZ4 | 173.2 MB | 130 MB |

## Cold queries

| Query | Kura ms | Kura GETs | Kura bytes | ClickHouse ZSTD ms | GETs | bytes |
|---|---:|---:|---:|---:|---:|---:|
| Load one trace | 211 | 2 | 0.6 MB | 1247 | 79 | 38.3 MB |
| Metadata filter, newest 50 | 84 | 1 | 0.8 MB | 1823 | 86 | 44.9 MB |
| Full-text count by agent | 312 | 4 | 0.4 MB | 1626 | 12 | 6.5 MB |
| Rebuild one thread | 174 | 2 | 0.6 MB | 1236 | 74 | 6.0 MB |
| Search count + newest 20 hits | 1589 (624 with #32) | 16 | 8.3 MB | 2317 | 94 | 61.5 MB |

ClickHouse with LZ4 is within noise of ZSTD on latency and reads more bytes (71 MB for the trace load, 107 MB for search hits).

Kura's cold numbers moved a lot between three runs on different containers (for example the metadata filter measured 84, 102 and 139 ms), so read them as a range.

## Warm queries

| Query | Kura `main` | ClickHouse ZSTD |
|---|---:|---:|
| Load one trace | 24.2 ms | 54.7 ms |
| Metadata filter, newest 50 | 0.9 ms | 85.6 ms |
| Full-text count by agent | 2.7 ms | 21.2 ms |
| Rebuild one thread | 28.4 ms | 54.9 ms |
| Search count + newest 20 hits | **162.5 ms** | **92.1 ms** |

Kura on `main` loses the search-hits query warm. With #32 it measured 48.2 ms on the same setup.

## Request cost

A cold query's object-store bill is its GET count. At R2's list price of $0.36 per million Class B requests (S3 Standard is $0.40 per million GETs; check current pricing before quoting these):

| Query | Kura, $ per 1M cold queries | ClickHouse ZSTD |
|---|---:|---:|
| Load one trace | $0.72 | $28.44 |
| Metadata filter | $0.36 | $30.96 |
| Full-text count by agent | $1.44 | $4.32 |
| Rebuild one thread | $0.72 | $26.64 |
| Search count + newest 20 | $5.76 | $33.84 |

Warm queries issue no requests in either engine. Storage at R2's $0.015 per GB-month comes to about $0.0004 per raw GB per month for Kura and $0.0008 for ZSTD ClickHouse; at this size both are negligible.

## What this does not show

- **One small dataset.** 50k spans compact to one Kura run and one ClickHouse part. Request counts grow with runs and parts; the 1M numbers in the README use the local gateway.
- **R2, not AWS S3.** No AWS credentials were available. Latency and pricing differ.
- **ClickHouse was not tuned.** Default index granularity and one sort key chosen for thread reads. A sort key led by `trace_id`, a projection, or smaller granules would cut its request counts for some queries and raise them for others. ClickHouse also needed `s3_strict_upload_part_size` to write to R2 at all.
- **Process start is excluded for both.** Kura took about 350 ms to start and read its manifest from the bucket; ClickHouse took about 2 seconds and keeps part metadata on local disk, so it is not stateless the way Kura is.
- **Full-text semantics differ.** ClickHouse uses `hasToken` on its text index, Kura's count-by-agent matches substrings. Both found the same 94 rows for this keyword.
- **Result rows were compared by count, not content.** The exact-parity checks against DuckDB and ClickHouse live in the other benchmarks.
