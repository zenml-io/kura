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

Omit `--data-dir` to run against an S3-compatible store that supports conditional `PUT` (`If-Match` / `If-None-Match`). Run `kura --check-store` against your bucket before the first deploy; see [Check your object store first](#check-your-object-store-first) for which stores have actually been tested.

```bash
export KURA_S3_ENDPOINT="https://s3.us-east-1.amazonaws.com"
export KURA_S3_BUCKET="prod-agent-traces"
export KURA_S3_REGION="us-east-1"
export KURA_S3_PREFIX="kura-prod"
export KURA_S3_ACCESS_KEY="..."
export KURA_S3_SECRET_KEY="..."
export KURA_ADMIN_TOKEN="change-me-to-a-long-random-secret"
export KURA_READ_TOKEN="another-long-random-secret"
export KURA_INGEST_TOKEN="a-third-long-random-secret"

kura \
  --listen 0.0.0.0:18095 \
  --disk-cache-dir /mnt/nvme/kura-cache \
  --disk-cache-mb 8192 \
  --cache-mb 2048 \
  --retention-days 30 \
  --retention-keep-errors \
  --retention-keep-annotated
```

> **S3 requirement:** Kura coordinates its `CURRENT` manifest using S3 conditional writes (`If-Match` and `If-None-Match`). A store that accepts these headers but does not enforce them will silently lose data, so check the store with `kura --check-store` (next section) rather than trusting its documentation.

### Check your object store first

Kura's safety rests on a few promises from the object store: a create-only write never overwrites, a replace with a stale ETag is refused, only one of several racing writers wins, and a write is visible to the next read and list. `kura --check-store` tests those promises against the real bucket, using the same storage code the server uses.

```bash
kura --check-store                       # uses the same --s3-* / KURA_S3_* settings as the server
kura --check-store --data-dir ./traces   # local directory mode
kura --check-store --check-store-rounds 50 --check-store-writers 16
```

It writes only under a fresh `<prefix>/check-store-<id>/` folder, deletes that folder when done, never touches `CURRENT` or any run, and exits `0` only if every check passed. It is safe to run next to a live server.

| Check | What a failure would mean |
|-------|---------------------------|
| Create-only write stores / refuses overwrite | Two writers could both "create" the same run or manifest |
| Replace with current ETag / stale ETag refused / missing key refused | A stale writer could overwrite newer manifest state |
| Racing replaces: exactly one wins (N writers, M rounds) | Two writers could both believe they committed |
| Racing creates: exactly one wins | Two servers could both bootstrap `CURRENT` |
| Read and list right after write | Replicas or orphan cleanup could act on a stale view |
| Delete, then read and list | Deleted runs could reappear |

Stores checked so far (December 2026):

| Store | Result | How it was run |
|-------|--------|----------------|
| Cloudflare R2 | **Pass**: 50 rounds x 16 racing writers, one winner every round, 750 losers all refused, 0 errors, 0 list misses | Real R2 bucket over the public internet |
| VersityGW (POSIX backend) | **Pass**: 25 rounds x 8 writers | Local Docker (`deploy/docker-compose.bench.yml`) |
| Local directory (`--data-dir`) | **Pass**: 25 rounds x 8 writers | Also runs in `cargo test` |
| AWS S3, GCS (S3 interop), MinIO, others | **Not tested yet** | Run `kura --check-store` and please report the output |

How the server reacts to each answer from the store when it updates `CURRENT`:

| Store answers | Kura does |
|---------------|-----------|
| Stored (new ETag) | Commit is done; the new manifest is installed before the request returns |
| Precondition failed (`412`) | Re-reads `CURRENT`. If its own write is there (a lost response), it counts as committed; if another owner took over, this writer is fenced and stops; otherwise the commit fails and is retried by the caller |
| Timeout or connection error | Same re-read. If `CURRENT` is unchanged the write may still land later, so the request fails without ever claiming success |
| `409` conflict ("try again", which AWS S3 can return for concurrent conditional writes) | The S3 client retries a few times. If it still fails, a replace is treated like the ambiguous error above (safe, but the request fails). A create is treated as "already exists": for `CURRENT` that is confirmed by a re-read, but for a new run object it is **not** re-checked today (known gap, not reachable on R2 or VersityGW in testing; tracked in issue #22) |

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

Kura checks bearer tokens itself. Clients send `Authorization: Bearer <token>`. You do not need a reverse proxy for basic access control.

> **Breaking change:** Kura used to leave ingest and most read routes open on every listener. Now, when `--listen` is not a loopback address (for example `0.0.0.0:18095`), every route that returns or accepts trace content needs a valid token. If you bind off loopback and configure no tokens at all, those routes return `401 Unauthorized`. Configure tokens (below) before you upgrade a deployment that listens on `0.0.0.0`. Loopback listeners (`127.0.0.1`, `::1`) with no tokens configured stay open for local development.

### Roles

Each token has exactly one role:

| Role | Can do | Typical holder |
| :--- | :--- | :--- |
| `ingest` | Write spans: `POST /v1/traces`, `POST /v1/ingest`. Cannot read anything back. | OpenTelemetry collectors and agent SDKs |
| `read` | Every read route: search, trace and thread fetches, pattern queries, aggregate, export, `/v1/tail`, annotation reads, `/v1/runs`, DuckDB views, `/v1/stats`, `/metrics`, and MCP read tools. Cannot write. | Dashboards, DuckDB users, coding agents over MCP |
| `admin` | Everything `ingest` and `read` can do, plus compaction, GC, retention, deletes, and annotation writes (`POST /v1/annotations`, MCP `kura_annotate`). | Operators, evaluation jobs that write scores |

Only three routes never need a token, because none of them returns or accepts trace content: `GET /v1/healthz`, `GET /v1/readyz` (for load balancers), and `GET /` (the static UI page). The UI page's own API calls do need a token, and the built-in UI cannot send one. So whenever tokens are enforced (off loopback, or on loopback once any token is configured) the UI's data panels get `401` unless something in front of Kura, such as a reverse proxy, adds the header. See [`reference.md`](reference.md#http-endpoints) for the role each route needs.

A token with the wrong role gets `403 Forbidden`. A missing or unknown token gets `401 Unauthorized`.

### Single tokens from flags

The simplest setup gives each role one token:

```bash
export KURA_INGEST_TOKEN="$(openssl rand -hex 32)"
export KURA_READ_TOKEN="$(openssl rand -hex 32)"
export KURA_ADMIN_TOKEN="$(openssl rand -hex 32)"
kura --listen 0.0.0.0:18095 --data-dir /var/lib/kura
```

The flags are `--ingest-token`, `--read-token`, and `--admin-token` (environment variables `KURA_INGEST_TOKEN`, `KURA_READ_TOKEN`, `KURA_ADMIN_TOKEN`). The access log names these tokens `ingest`, `read`, and `admin`.

Once you configure any token, Kura enforces tokens on loopback too.

### Named tokens from a file (rotation without downtime)

For more than one token per role, or to rotate tokens without a restart, point `--tokens-file` (`KURA_TOKENS_FILE`) at a JSON file:

```json
{
  "tokens": [
    { "name": "otel-collector", "role": "ingest", "token": "…long random secret…" },
    { "name": "grafana", "role": "read", "token": "…long random secret…" },
    { "name": "eval-swarm", "role": "admin", "token": "…long random secret…" }
  ]
}
```

Rules Kura checks when it loads the file:

- `name` is 1–64 characters of `A-Z a-z 0-9 . _ -`, and is unique (also against the `admin` / `read` / `ingest` names of any flag tokens).
- `role` is `ingest`, `read`, or `admin`.
- `token` is printable ASCII with no spaces, and no two tokens share a secret.

Kura refuses to start if the file is missing, invalid, or larger than 1 MiB, and it checks this before it opens storage, so a typo never fences out a running writer. While running, Kura re-reads the file at most once per second and reloads it when its contents change (it compares a hash of the bytes, not the modification time, so a same-length edit that keeps the old timestamp is still picked up). To rotate a token:

1. Add the new token under a new name and save the file. Kura accepts both tokens within a second.
2. Move your clients to the new token.
3. Delete the old entry and save again. Kura rejects the old token within a second, and any open `/v1/tail` stream that the old token opened closes within a second too.

If a reload fails (bad JSON, a duplicate name, a missing file), Kura logs an error once and keeps using the last valid token set, so a half-written file never locks every client out. It keeps checking every second, so fixing the file is enough to recover. Error messages give the line and column of a problem, never the values, so a secret pasted into the wrong field does not end up in the log. Write the file atomically (write a temporary file, then `mv` it into place) so Kura never reads a partial file. An empty `"tokens": []` list is valid and revokes every file token.

You can use `--tokens-file` together with the flag tokens.

Kura stores only a BLAKE3 hash of each token in memory and compares tokens in constant time.

### Access log

Kura writes one JSON line per request to a token-protected route on the `kura::access` log target, to `stderr`. The access log is on by default. Example:

```json
{"method":"POST","outcome":"allowed","query":"agent:checkout status:error","role":"read","route":"/v1/search","status":200,"token":"grafana","ts":"2026-12-03T10:15:02.118Z"}
```

Each line has `ts` (UTC), `token` (the token's name, never the secret; `loopback-unauthenticated` on an open loopback listener; `null` when no valid token was sent), `role`, `method`, `route` (the route template, such as `/v1/traces/{trace_id}`), `status`, and `outcome` (`allowed` or `denied`). Where the request carries them, the line also has `trace_ids`, `thread_id`, `run_id`, `query` (the search expression), `agent`, `annotation_key`, `mcp_method`, and `mcp_tool`.

Kura copies only those named fields. It never logs prompts, completions, tool I/O, attributes, annotation comments, or any other span payload. Note that a search expression is logged as written, so a search for a quoted phrase records that phrase.

DuckDB reads `/v1/runs/{id}.parquet` with many range requests, so one DuckDB query produces several access lines. To turn the access log off, set `RUST_LOG=warn,kura::access=off`. If you set `RUST_LOG` yourself, include `kura::access=info` to keep it.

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
- **JSON stats:** `GET /v1/stats` returns generation, run counts, row counts, storage bytes, and cache weights. It needs a `read` token when tokens are enforced.

### Prometheus metrics (`GET /metrics`)

Scrape `/metrics` for key operational signals. When tokens are enforced, `/metrics` needs a `read` token: give Prometheus its own named token (`authorization: { credentials: <token> }` in the scrape config) so the access log shows its reads separately.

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

- Control log verbosity with `RUST_LOG` (default `warn,kura::access=info`, which keeps the [access log](#access-log) on), for example `RUST_LOG=info`. Logs always write to `stderr`.
- Send `SIGTERM` (or `Ctrl-C`) for clean shutdown. Kura immediately closes `/v1/tail` SSE streams, stops accepting new connections, enforces a 10-second HTTP drain deadline, and drains background compaction and maintenance workers before exiting.
