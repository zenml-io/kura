# Operate Kura in production

Kura deploys as one Rust binary with no external database. You can run a single local instance against a directory, or run one writer plus stateless read-only replicas against S3-compatible object storage.

## Choose a deployment mode

### Local disk mode (`--data-dir`)

Use `--data-dir` for local development, CI runs, or single-host setups where you do not want S3 or Docker.

```bash
kura --listen 127.0.0.1:18095 --data-dir /var/lib/kura
```

How local mode works:

- Kura acquires an exclusive non-blocking lock on `<data-dir>/.kura.lock`. If a second writer starts against the same directory, it fails fast with a conflict error instead of corrupting the manifest.
- Atomic compare-and-swap updates use BLAKE3 digests, `fsync`, and atomic `hard_link`/`rename` under `<data-dir>/.tmp`.
- You can run any number of `--read-only` processes (HTTP replicas or `--mcp-stdio --read-only` agents) against the same `--data-dir` while the writer is live.

### S3-backed mode (production)

Omit `--data-dir` to run against AWS S3, Cloudflare R2, MinIO, VersityGW, or any S3-compatible store that supports conditional `PUT` (`If-Match` / `If-None-Match`).

```bash
export KURA_S3_ENDPOINT="https://s3.us-east-1.amazonaws.com"
export KURA_S3_BUCKET="prod-agent-traces"
export KURA_S3_REGION="us-east-1"
export KURA_S3_PREFIX="kura-prod"
export KURA_S3_ACCESS_KEY="..."
export KURA_S3_SECRET_KEY="..."
export KURA_ADMIN_TOKEN="change-me-to-a-long-random-secret"

kura \
  --listen 0.0.0.0:18095 \
  --disk-cache-dir /mnt/nvme/kura-cache \
  --disk-cache-mb 8192 \
  --cache-mb 2048 \
  --retention-days 30 \
  --retention-keep-errors \
  --retention-keep-annotated
```

> **S3 requirement:** Kura coordinates its `CURRENT` manifest using S3 conditional writes (`If-Match` and `If-None-Match`). Verify your object store supports conditional `PUT`s before deploying (AWS S3, Cloudflare R2, GCS S3-interop, and VersityGW all support them).

### Local S3 testing with Docker

For local S3 testing without cloud credentials, start the VersityGW container in `deploy/docker-compose.bench.yml`. Its default credentials match Kura's built-in defaults (`http://127.0.0.1:19000`, bucket `kura-engine`).

```bash
docker compose -f deploy/docker-compose.bench.yml up -d s3
kura --listen 127.0.0.1:18095 --disk-cache-dir /tmp/kura-cache
```

## Scale reads with `--read-only` replicas

Each S3 prefix allows **one active writer** at a time. On startup, the writer writes a fresh fencing nonce into `CURRENT`. If a second writer starts against the same prefix, it fences out the older writer; the older writer's `/v1/readyz` immediately switches to HTTP `503` (`"status": "fenced_out"`) so your load balancer drains it.

To scale read traffic, run as many stateless `--read-only` replicas as you need against the same S3 bucket and prefix:

```bash
kura \
  --listen 0.0.0.0:18095 \
  --read-only \
  --replica-poll-ms 2000 \
  --disk-cache-dir /mnt/nvme/kura-cache \
  --disk-cache-mb 8192 \
  --cache-mb 2048
```

What replicas do:

- Replicas poll `CURRENT`'s ETag every `--replica-poll-ms` milliseconds (default `2000`, minimum effective `100`).
- They reject write endpoints (`POST /v1/traces`, `/v1/ingest`, `/v1/compact`, `/v1/annotations`, `/v1/admin/*`) with HTTP `405 Method Not Allowed`.
- Route ingest and annotation writes to the single writer, and spread search, trace, aggregate, and DuckDB traffic across replicas.
- Keep `--retired-deletion-grace-secs` (default `30` seconds) comfortably higher than `--replica-poll-ms` so the writer does not physically delete a compacted `.krun` object before replicas advance to the new `CURRENT` manifest.

## Tune caching

Kura uses a two-tier byte-range cache for immutable `.krun` objects:

1. **In-memory cache (`--cache-mb`, default `512`):** Keeps decoded sidecars and hot byte ranges in RAM. Newly ingested WAL objects enter RAM write-through on commit, so fresh reads make zero S3 GETs.
2. **NVMe disk cache (`--disk-cache-dir`, `--disk-cache-mb`, default `2048`):** Persists CRC32-verified byte ranges across process restarts in S3 mode. After a container restart, warm queries read from NVMe with zero S3 GETs and zero S3 HEADs. (`--disk-cache-dir` is unused in `--data-dir` mode.)

## Lock down authentication

Set `--admin-token` (or `KURA_ADMIN_TOKEN`) in every non-local deployment. Clients pass it as `Authorization: Bearer <token>`.

Kura enforces admin auth in two cases:

- Whenever `--admin-token` is configured (even on loopback).
- Whenever `--listen` binds to a non-loopback address (for example `0.0.0.0:18095`). If you bind to a non-loopback address without setting `--admin-token`, every admin-guarded endpoint returns HTTP `401 Unauthorized`.

Endpoints guarded by `--admin-token`:

- `POST /v1/compact`
- `POST /v1/admin/gc`
- `POST /v1/admin/retention`
- `POST /v1/admin/delete`
- `GET /v1/annotations`, `POST /v1/annotations`
- `GET /v1/annotations.parquet`, `HEAD /v1/annotations.parquet`
- `POST /v1/aggregate`
- `POST /v1/export`
- `GET /v1/tail`
- `POST /mcp` write tool (`kura_annotate`; read tools remain accessible)

Note that `POST /v1/traces`, `POST /v1/ingest`, `POST /v1/search`, `GET /v1/traces/{id}`, `GET /v1/threads/{id}`, `GET /v1/runs/{id}.parquet`, `GET /metrics`, and `GET /` do not check `--admin-token`. Place Kura behind a reverse proxy, VPC, or private ingress if you need authentication on ingest and general reads.

## Protect latency with query guardrails

Heavy searches, aggregates, pattern scans, and exports run behind two built-in guardrails:

- `--max-concurrent-queries` (`KURA_MAX_CONCURRENT_QUERIES`, default `8`, range `1..=1024`): Limits how many heavy read queries execute at once. Excess requests receive HTTP `429 Too Many Requests` with `Retry-After: 1` and increment `kura_query_rejected_429_total`.
- `--query-timeout-secs` (`KURA_QUERY_TIMEOUT_SECS`, default `30`, range `1..=3600`): Aborts long-running read queries cooperatively and returns HTTP `504 Gateway Timeout`, incrementing `kura_query_timeouts_total`.

Live `/v1/tail` streams and cached `/v1/annotations.parquet` range reads run outside the query semaphore so they stay responsive under load.

Ingest concurrency is bounded separately by `--max-concurrent-ingests` (default `16`).

## Compaction, retention, and garbage collection

### Background compaction

Each ingest writes a small immutable WAL `.krun` object (default Zstd level `3`). The writer automatically compacts WAL runs into larger thread-sorted `.krun` objects (default Zstd level `6`) when either:

- Live WAL runs reach `--auto-compact-wal-runs` (default `32`), or
- Live WAL rows reach `--auto-compact-wal-rows` (default `48000`).

Each compaction step merges at most `--compact-batch-max-rows` spans (default `55000`) to keep writer RAM bounded. Annotations compact automatically once 8 `.kannot` batches accumulate. You can trigger a full drain manually with `POST /v1/compact`.

Every commit rewrites `CURRENT` with per-run Bloom filters, so keep retained live run counts bounded with `--retention-days` or separate `--s3-prefix` namespaces for very large workloads (see [`MANIFEST_SCALING.md`](MANIFEST_SCALING.md) for measured scaling numbers).

### Content-aware retention

Set `--retention-days <N>` to expire old runs automatically during the writer's 10-minute background maintenance cycle, or trigger retention on demand with `POST /v1/admin/retention`.

```bash
curl -s http://127.0.0.1:18095/v1/admin/retention \
  -H "Authorization: Bearer $KURA_ADMIN_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"retention_days": 30, "keep_errors": true, "keep_annotated": true}'
```

- When both `keep_errors` and `keep_annotated` are `false`, Kura drops expired runs from `CURRENT` with zero Parquet reads.
- When `keep_errors` is `true`, Kura preserves every span belonging to a trace that contains an `error` or `timeout` span.
- When `keep_annotated` is `true`, Kura preserves every span belonging to an annotated trace or thread. Mixed runs are rewritten into compacted `.krun` files keeping only protected spans.

### Targeted GDPR and PII erasure

Delete all spans and matching annotations for a specific thread, trace, or JSON attribute value using `POST /v1/admin/delete`:

```bash
curl -s http://127.0.0.1:18095/v1/admin/delete \
  -H "Authorization: Bearer $KURA_ADMIN_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"attr_path": "user.email", "attr_value": "alice@example.com"}'
```

Provide at least one of `thread_id`, `trace_id`, or both `attr_path` and `attr_value` (multiple selectors combine with `AND`). Kura rewrites affected runs without the deleted rows, drops runs that become empty, revokes old run IDs immediately so live `/v1/tail` streams cannot emit deleted data, and purges revoked objects from local RAM and NVMe caches.

### Orphan garbage collection

Every 10 minutes (or on `POST /v1/admin/gc`), the writer lists `runs/` and `annotations/`, skips every live, retired, and in-flight key, selects orphaned objects older than `--orphan-gc-grace-secs` (default `3600` seconds), confirms ownership with a fencing CAS on `CURRENT`, and deletes the orphans.

## Monitor health and metrics

### Probes

- **Liveness:** `GET /v1/healthz` returns `200 OK` (`{"status":"ok"}`) while the HTTP server is up.
- **Readiness:** `GET /v1/readyz` returns `200 OK` (`{"status":"ready","generation":...}`) when healthy, or `503 Service Unavailable` (`{"status":"fenced_out","generation":...}`) if another writer has fenced this process out.
- **JSON stats:** `GET /v1/stats` returns generation, run counts, row counts, storage bytes, and cache weights.

### Prometheus metrics (`GET /metrics`)

Scrape `/metrics` for key operational signals:

| Metric | Type | What to alert on |
| :--- | :--- | :--- |
| `kura_fenced_out` | gauge | Alert immediately if `1` on a writer (another writer took over the prefix). |
| `kura_ingest_errors_total` | counter | Sustained rate above 0 indicates S3 errors, bad OTLP payloads, or fencing. |
| `kura_query_rejected_429_total` | counter | Spike means read concurrency hit `--max-concurrent-queries`; scale replicas or raise the cap. |
| `kura_query_timeouts_total` | counter | Spike means queries exceeded `--query-timeout-secs`. |
| `kura_wal_runs` | gauge | Unbounded growth means background compaction is falling behind ingest rate. |
| `kura_s3_range_gets_total`, `kura_s3_range_bytes_total` | counter | Unexpected jump indicates cache thrashing (`--cache-mb` or `--disk-cache-mb` too small). |
| `kura_cache_hits_total{tier="decoded\|ram\|nvme"}` | counter | Tracks cache effectiveness across all three tiers. |
| `kura_live_runs`, `kura_total_rows`, `kura_storage_bytes` | gauge | Capacity and storage growth tracking. |

### Logging and graceful shutdown

- Control log verbosity with `RUST_LOG` (default `warn`), for example `RUST_LOG=info`. Logs always write to `stderr`.
- Send `SIGTERM` (or `Ctrl-C`) for clean shutdown. Kura immediately closes `/v1/tail` SSE streams, stops accepting new connections, enforces a 10-second HTTP drain deadline, and drains background compaction and maintenance workers before exiting.
