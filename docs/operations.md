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

Omit `--data-dir` to run against an S3-compatible object store that supports conditional `PUT` (`If-Match` / `If-None-Match: *`). Run [`kura check-store`](#verify-your-object-store-kura-check-store) against your bucket first: the [compatibility table](#object-store-compatibility) lists which stores have been tested.

```bash
export KURA_S3_ENDPOINT="https://s3.us-east-1.amazonaws.com"
export KURA_S3_BUCKET="prod-agent-traces"
export KURA_S3_REGION="us-east-1"
export KURA_S3_PREFIX="kura-prod"
export KURA_S3_ACCESS_KEY="..."
export KURA_S3_SECRET_KEY="..."
# export KURA_S3_SESSION_TOKEN="..."   # optional: for temporary AWS STS / SSO credentials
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

> **S3 requirement:** Kura coordinates its `CURRENT` manifest using S3 conditional writes (`If-Match` and `If-None-Match: *`). If two writes can both win, two writers can both believe they own the data (split brain). Run `kura check-store` against your bucket before deploying.

### Verify your object store (`kura check-store`)

`kura check-store` probes a bucket (or a `--data-dir`) for the five behaviours Kura's `CURRENT` protocol depends on. It takes the same `--s3-*` flags and `KURA_S3_*` environment variables as the server; the flags go after `check-store` (`kura --s3-bucket b check-store` is refused with exit `2`, because the flag would otherwise be dropped and the default endpoint probed). It writes only six fixed keys plus one `create-race-<round>` key per `--rounds` round under `<prefix>/_kura_check_store/<ulid>/` and afterwards deletes exactly those keys, pass or fail; it never deletes anything a LIST returns. A sixth row, `cleanup`, fails if any probe key could not be deleted or is still there afterwards (for example a key without `s3:DeleteObject`): Kura itself must delete objects for orphan GC, compaction reclaim and GDPR purge. It exits `0` only if every row passes, `1` if any row fails, and `2` if it could not run at all (a first LIST under the probe prefix fails: bad credentials or an unreachable endpoint; or a `--data-dir` locked by a running writer). In `--data-dir` mode it removes only the directories it created; it leaves the `.kura.lock` file and `.tmp/` directory every Kura writer creates. Credentials written into `--s3-endpoint` (`https://user:password@host`) are replaced by `***` in the report and in error messages.

```bash
# Against the bucket you plan to deploy on (same env vars as the server):
export KURA_S3_ENDPOINT="https://s3.us-east-1.amazonaws.com" KURA_S3_BUCKET="prod-agent-traces" \
       KURA_S3_REGION="us-east-1" KURA_S3_PREFIX="kura-prod" KURA_S3_ACCESS_KEY="..." KURA_S3_SECRET_KEY="..."
kura check-store

# Harder race, machine-readable report:
kura check-store --concurrency 64 --rounds 20 --json

# A local data directory (stop any Kura writer using it first; check-store takes its lock):
kura check-store --data-dir /var/lib/kura
```

Sample output (local data directory):

```text
kura check-store: local data-dir /var/lib/kura
probe prefix: kura/_kura_check_store/01M8YZEB0VWGWSZVBXWKT9EESZ

check              result detail
create-only        PASS   second create refused with 412; first payload intact
cas-race           PASS   5 rounds x 16 writers; winners per round [1, 1, 1, 1, 1]; losers: 75 x 412, 0 gave up after 409; 0 x 409 retried; stale-ETag PUT refused with 412 in 5/5 rounds
create-race        PASS   5 rounds x 16 writers; winners per round [1, 1, 1, 1, 1]; losers: 75 x 412, 0 gave up after 409; 0 x 409 retried; quiet re-create refused with 412 in 5/5 rounds
read-after-write   PASS   GET and HEAD after create and after update return the new bytes and ETag
list-after-write   PASS   each of 3 new keys was listed straight after its write
cleanup            PASS   deleted the 11 probe keys; HEAD and LIST confirm none is left

result: PASS
```

| Check | What it does | What breaks in Kura if it fails |
| :--- | :--- | :--- |
| `create-only` | Creates a key with `If-None-Match: *`, then tries again with different bytes. The second write must be refused and the first bytes must survive. | Two writers could both create `CURRENT`, or an upload could overwrite an immutable run. |
| `cas-race` | Each round, `--concurrency` writers (default 16) send `If-Match` PUTs with the same ETag at the same moment, for `--rounds` rounds (default 5). Exactly one may win per round, and the stored bytes and ETag must be the winner's. Losers must get `412 Precondition Failed`, or `409 Conflict` that Kura retries (the report counts both). After each round, with no writer in flight, one more PUT names the ETag from before the round; it must get `412` and leave the winner's bytes alone. Without this step, a store that never compares `If-Match` but answers every concurrent writer with `409` would show one winner per round and pass. | Two writers both believe their `CURRENT` update won: split brain, lost writes. A writer holding an old ETag (one that was fenced out) could overwrite `CURRENT`. |
| `create-race` | Each round, `--concurrency` writers create the same fresh key with `If-None-Match: *` at the same moment, one new key per round for `--rounds` rounds. Exactly one may be stored per round, and the stored bytes and ETag must be the winner's. Losers must get `412`, or `409` that Kura retries (the report counts both; a writer that gets `409` on all 4 attempts is counted as having given up). After each round, with no writer in flight, one more create of that key must get `412` and leave the winner's bytes alone. Without this step, a store that never evaluates `If-None-Match` but answers every concurrent writer with `409` would show one winner per round and pass. | Two writers starting on an empty prefix both believe they created `CURRENT`: split brain from the first commit. A later writer could overwrite an existing `CURRENT` or an immutable run. |
| `cleanup` | Deletes the probe keys by name (six fixed keys plus one per `create-race` round), then checks with a HEAD per key and a LIST of the probe prefix that none is left. | Orphan GC, compaction and GDPR purge cannot delete objects: storage grows, and erased data stays in the bucket. |
| `read-after-write` | GET and HEAD straight after a create and after a conditional update must return the new bytes and ETag. | After a failed or ambiguous `CURRENT` write, Kura reads `CURRENT` to find out what happened; a stale read leads it to the wrong conclusion. |
| `list-after-write` | LIST straight after each of three creates must show the new key. | Orphan garbage collection lists `runs/` and `annotations/`; a store that hides new keys makes its view of what exists wrong. |

`--s3-max-retries` defaults to `0` here (the server's default is `2`) so the report shows every raw `409`; Kura's own bounded 409 retries are always on.

### How Kura handles each storage answer

Kura sends every write to `CURRENT` as a conditional `PUT` and reacts to the store's answer like this (full table per caller in [ARCHITECTURE.md](ARCHITECTURE.md#decision-storage-answers-and-409-conflict-issue-22)):

- **Stored:** the change is committed.
- **`412 Precondition Failed`:** someone changed `CURRENT` first. Kura reads `CURRENT`, checks the owner's fence nonce first, and then adopts its own earlier commit, retries on top of its own newer state, or stops because another writer took over.
- **`409 Conflict`** (reported for S3 while another conditional write on the same key is in flight, and for a locked R2 bucket): the store refused the request without writing it. The two retry loops multiply. Kura sends each write up to `CONFLICT_ATTEMPTS` = 4 times (3 Kura retries), sleeping 20, 40 and 80 ms plus up to the same again of random jitter in between. On `If-Match`, each of those attempts is itself up to `1 + --s3-max-retries` requests, because object_store's S3 client retries a `409` on its own first (sleeping 100 ms, then 100 to 200 ms). At the default `--s3-max-retries 2` a write to a locked bucket makes `4 * (1 + 2) = 12` requests and sleeps 0.94 to 1.48 s in total, so it fails after roughly 1.5 to 2.7 s depending on request latency. On `If-None-Match: *` object_store does not retry a `409`, so it is 4 requests and under 0.3 s of sleep. Either way the call then fails with a storage error; it never hangs and never treats the write as done. `kura_s3_put_conflicts_total` counts the `409`s Kura's own loop sees, one per attempt, after object_store's internal retries: one count on `If-Match` can stand for `1 + --s3-max-retries` `409`s on the wire. One of object_store's earlier internal retries may have got an ambiguous `5xx` or timeout before the final `409`, so a write that ends in `409` on every attempt may still have landed; Kura therefore treats it like a timeout and reads `CURRENT` to find out (next item).
- **Timeout, lost response, `5xx`, auth error:** the write may or may not have landed. Kura reads `CURRENT` to find out; if it cannot tell, the call fails as "uncertain" and the uploaded data is kept so a retry with the same `batch_id` is safe.

### Object store compatibility

Only stores marked **Verified** have passed Kura's tests. Everything else may work, but nobody has checked it yet: run `kura check-store` against your bucket before deploying. Tests against the real cloud services are tracked in [issue #22](https://github.com/zenml-io/kura/issues/22).

| Store | Status | What was tested |
| :--- | :--- | :--- |
| Local disk (`--data-dir`, `LocalCasStore`) | **Verified** (2026-12-03, Kura `main` + issue #22 branch) | `kura check-store --data-dir` passes, and the crash-after-every-write suite runs on this backend (and on `InMemory`). The seeded fault simulation (DST) and the TLA+ conform traces run on `object_store`'s `InMemory` store behind `FaultyCasStore`, not on this backend. |
| VersityGW (local S3 gateway, `deploy/docker-compose.bench.yml`) | **Verified** for Kura's benchmark and fault suite (image `versity/versitygw:latest`, unpinned); conditional-write probe passed (Dec 2026, [PR #49](https://github.com/zenml-io/kura/pull/49)) | All S3 benchmark, OTLP, stress and fault-injection runs in this repo use it. PR #49's store probe (the forerunner of `kura check-store`) passed on the local Docker container at its default 25 rounds x 8 racing writers. That run used an unpinned image and predates the stale-ETag and quiet re-create steps; `kura check-store` has not yet been recorded against a pinned version. |
| AWS S3 | **Verified** (2026-12-04, `eu-central-1`) | Passed `kura check-store --s3-max-retries 0` at both `5 rounds x 16 writers` (18 raw `409`s retried on `cas-race`) and `50 rounds x 16 writers`: 1 winner every round on both `cas-race` (`750 x 412`, `0` gave up, `420` raw `409`s retried cleanly, `50/50` stale-ETag `412`s) and `create-race` (`750 x 412`, `0` gave up, `0` `409`s, `50/50` quiet re-create `412`s), plus `create-only`, `read-after-write`, `list-after-write`, and full `cleanup`. Also passed an end-to-end writer + `--read-only` replica smoke run covering ingest, search, `?skip_missing=true` annotations, compaction, GDPR delete + replica eviction, and second-writer takeover fencing. Temporary STS/SSO credentials work via `--s3-session-token` / `KURA_S3_SESSION_TOKEN`. |
| Cloudflare R2 | **Verified** (Dec 2026, [PR #49](https://github.com/zenml-io/kura/pull/49)) | A real R2 bucket over the public internet passed 50 rounds x 16 racing writers: one winner every round, all 750 losing writes refused, 0 errors, 0 list misses. This ran with PR #49's store probe, before `check-store` became a subcommand, so it predates the stale-ETag and quiet re-create steps and the `409` retry counts; re-verify any bucket with `kura check-store`. Kura's read path has also been benchmarked on R2 ([REAL_OBJECT_STORE.md](REAL_OBJECT_STORE.md)). R2 is reported to answer `409` for a locked bucket (not confirmed in that run); Kura retries `409` and then reports a storage error. |
| Google Cloud Storage (S3-compatible XML API) | Unverified | Its native API uses generation numbers, not ETags; `If-Match` behaviour through the S3 interface is unconfirmed. |
| MinIO | Unverified | Whether a conditional write is all-or-nothing across a multi-node cluster is not documented. Run `kura check-store` against your own cluster layout. |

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

### Upgrading to Bloom filters outside `CURRENT` (issue #17)

Each run has two small Bloom filters (one for trace ids, one for thread ids) that let a trace or thread lookup skip runs that cannot hold it. Older binaries store them inside `CURRENT`, about 10 KB per run. Newer binaries store them at the end of the run's own `routes` section inside its `.krun` object, and `CURRENT` keeps only their length (`routes_bloom_len`), so a run costs a few hundred bytes of `CURRENT`. The filters sit in a zstd *skippable frame*: any binary that decodes `routes`, old or new, steps over them.

What each binary does with the other's data:

| Situation | What happens | Effect |
| :--- | :--- | :--- |
| New binary reads an old `CURRENT` | Runs with inline filters use them, exactly as before. | Same answers, same speed. |
| New writer adopts an old `CURRENT` | Old runs keep their inline filters (their `.krun` has no frame). New WAL runs, compaction outputs and rewrites carry a frame and no inline filters. | `CURRENT` shrinks as compaction rewrites old runs. |
| New replica restarts | It loads every run's frame in the background (one small range read per run, 64 at a time) and, on demand, the frames of the runs whose trace-id or thread-id range can hold the id a lookup asks for. Frames are cached by object range in RAM (inside `--cache-mb`) and NVMe and never go stale; a replica that reloads `CURRENT` keeps the cached frames of every run it still lists. | The first lookup after a cold start may wait for those reads (see [`MANIFEST_SCALING.md`](MANIFEST_SCALING.md)). |
| Old binary reads a new `CURRENT` | It ignores `routes_bloom_len` and finds no inline filters. It still skips runs whose `[min..max]` trace-id or thread-id range cannot hold the id, so it does not read every run, but every new-format run whose range can hold it counts as "may contain this trace". | Same answers, but trace and thread lookups read the `routes` of every new-format run whose id range overlaps, and a GDPR delete by an old writer reads every such run in full. |
| Old writer takes over a new `CURRENT` | It drops `routes_bloom_len` at once: the fencing write in `Catalog::open` at startup already rewrites `CURRENT` with the fields it knows, before its first commit. Runs it writes carry inline filters. | Old binaries prune new-format runs by id range only. After re-upgrading, the new binary reads the last 64 KiB of each such run's `routes` once, finds the frame (checksum-verified), and prunes again. Answers stay correct throughout. |

No flag is needed: every mix of versions returns the same answers. The order only matters for speed.

**Upgrade (zero downtime):**

1. Upgrade the `--read-only` replicas first, one at a time. A new replica reads the old `CURRENT` unchanged.
2. Then restart the writer on the new binary. From its first commit, new runs carry frames. Old replicas still answer correctly, but without pruning for new runs, which is why they go first.
3. Optional: `POST /v1/compact` to rewrite small WAL runs sooner. Compacted runs written by older binaries keep their inline filters until retention or a rewrite removes them.

**Rollback:** stop the new writer and start the old one, then roll back the replicas. The old writer removes `routes_bloom_len` from `CURRENT` as soon as it starts (its startup fencing write), not at its first commit. Expect slower trace and thread lookups on new-format runs: old binaries cannot use their Bloom frames, though they still skip every run whose `[min..max]` id range cannot hold the id, so a lookup reads only the new-format runs whose range overlaps it, not every run. WAL runs get inline filters again when the old writer compacts them; full compacted runs are never re-compacted, so they stay unpruned on old binaries until retention or a GDPR rewrite replaces them. Nothing needs to be repaired by hand, nothing is lost, and upgrading again restores pruning (see the table).

## Tune caching

Kura uses a two-tier byte-range cache for immutable `.krun` objects:

1. **In-memory cache (`--cache-mb`, default `512`):** Keeps decoded sidecars (including each run's decoded Bloom frame, about 48 KiB for a full run) and hot byte ranges in RAM. Newly ingested WAL objects enter RAM write-through on commit, so fresh reads make zero S3 GETs.
2. **NVMe disk cache (`--disk-cache-dir`, `--disk-cache-mb`, default `2048`):** Persists CRC32-verified byte ranges across process restarts in S3 mode. After a container restart, warm queries read from NVMe with zero S3 GETs and zero S3 HEADs. (`--disk-cache-dir` is unused in `--data-dir` mode.)

## Lock down authentication

Kura checks bearer tokens itself. Clients send `Authorization: Bearer <token>`. You do not need a reverse proxy for basic access control.

> **Breaking change:** Kura used to leave ingest and most read routes open on every listener. Now, when `--listen` is not a loopback address (for example `0.0.0.0:18095`), every route that returns or accepts trace content needs a valid token. If you bind off loopback and configure no tokens at all, those routes return `401 Unauthorized`. Configure tokens (below) before you upgrade a deployment that listens on `0.0.0.0`. Loopback listeners (`127.0.0.1`, `::1`) with no tokens configured stay open for local development.

### Roles

Each token has exactly one role. `annotate` and `rules` also cover everything `read` covers, because their clients read before they write; neither can erase data, so a leaked write-back token cannot delete a customer's history:

| Role | Can do | Typical holder |
| :--- | :--- | :--- |
| `ingest` | Write spans: `POST /v1/traces`, `POST /v1/ingest`. Cannot read anything back. | OpenTelemetry collectors and agent SDKs |
| `read` | Every read route: search, trace and thread fetches, pattern queries, aggregate, export, `/v1/tail`, annotation reads, `/v1/runs`, DuckDB views, `/v1/stats`, `/metrics`, and MCP read tools. Cannot write. | Dashboards, DuckDB users, coding agents over MCP |
| `annotate` | Everything `read` can do, plus annotation writes (`POST /v1/annotations`, MCP `kura_annotate`). Cannot ingest, change rules, compact, run GC or retention, or delete. | Evaluation jobs that write scores, such as the [Kitaru write-back](kitaru-writeback.md) |
| `rules` | Everything `read` can do, plus saved-rule writes: `POST /v1/rules`, `PUT` and `DELETE /v1/rules/{name}`, `POST /v1/rules/{name}/backfill` (backfill writes only `rule:<name>` verdicts), and the matching MCP tools. Cannot ingest, write other annotations, compact, run GC or retention, or delete. | Jobs that keep saved rules in sync, such as the [Kitaru rules export](kitaru-writeback.md) |
| `admin` | Everything the other roles can do, plus compaction, GC, retention and deletes. | Operators |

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

The flags are `--ingest-token`, `--read-token`, `--annotate-token`, `--rules-token` and `--admin-token` (environment variables `KURA_INGEST_TOKEN`, `KURA_READ_TOKEN`, `KURA_ANNOTATE_TOKEN`, `KURA_RULES_TOKEN`, `KURA_ADMIN_TOKEN`). Set only the ones you need. The access log names these tokens after their role: `ingest`, `read`, `annotate`, `rules`, and `admin`.

Once you configure any token, Kura enforces tokens on loopback too.

### Named tokens from a file (rotation without downtime)

For more than one token per role, or to rotate tokens without a restart, point `--tokens-file` (`KURA_TOKENS_FILE`) at a JSON file:

```json
{
  "tokens": [
    { "name": "otel-collector", "role": "ingest", "token": "…long random secret…" },
    { "name": "grafana", "role": "read", "token": "…long random secret…" },
    { "name": "kitaru-writeback", "role": "annotate", "token": "…long random secret…" },
    { "name": "kitaru-rules", "role": "rules", "token": "…long random secret…" },
    { "name": "ops", "role": "admin", "token": "…long random secret…" }
  ]
}
```

Rules Kura checks when it loads the file:

- `name` is 1–64 characters of `A-Z a-z 0-9 . _ -`, and is unique (also against the `admin` / `read` / `ingest` / `annotate` / `rules` names of any flag tokens).
- `role` is `ingest`, `read`, `annotate`, `rules`, or `admin`.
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

Every commit rewrites `CURRENT` (about 0.8 KB per live run since issue #17; ~10 KB per run written by older binaries), so keep retained live run counts bounded with `--retention-days` or separate `--s3-prefix` namespaces for very large workloads (see [`MANIFEST_SCALING.md`](MANIFEST_SCALING.md) for measured scaling numbers).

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
| `kura_s3_put_conflicts_total` | counter | `409 Conflict` answers Kura's own retry loop saw on conditional PUTs (one per attempt; on `If-Match` each count comes after object_store's own `--s3-max-retries` retries of that `409`). A steady rate means the bucket is locked or something else writes the same keys. |
| `kura_cache_hits_total{tier="decoded\|ram\|nvme"}` | counter | Tracks cache effectiveness across all three tiers. |
| `kura_live_runs`, `kura_total_rows`, `kura_storage_bytes` | gauge | Capacity and storage growth tracking. |

### Logging and graceful shutdown

- Control log verbosity with `RUST_LOG` (default `warn,kura::access=info`, which keeps the [access log](#access-log) on), for example `RUST_LOG=info`. Logs always write to `stderr`.
- Send `SIGTERM` (or `Ctrl-C`) for clean shutdown. Kura immediately closes `/v1/tail` SSE streams, stops accepting new connections, enforces a 10-second HTTP drain deadline, and drains background compaction and maintenance workers before exiting.
