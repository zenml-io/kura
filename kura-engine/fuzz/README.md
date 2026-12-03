# Coverage-guided fuzz targets

Real libFuzzer targets ([`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz), nightly
toolchain) for every place Kura parses bytes it did not produce in the same process. They
complement the deterministic stable-toolchain fuzzers in `../src/fuzz_tests.rs`, which run in
every `cargo test`.

The fuzz binaries are one-liners. Each harness lives in the engine at
`../src/fuzz_api/harness.rs` (compiled only with the `fuzzing` cargo feature or under
`cargo test`), so the same code that libFuzzer drives also replays the checked-in inputs on the
stable toolchain.

## Setup

```bash
rustup toolchain install nightly --profile minimal --component rust-src
cargo install cargo-fuzz --locked
```

## Run

```bash
cd kura-engine

# One target, 5 minutes, AddressSanitizer (the cargo-fuzz default), seeded from fuzz/seeds/.
# The first directory is the working corpus (gitignored); the second is read-only seeds.
mkdir -p fuzz/corpus/search_query
CARGO_BUILD_JOBS=2 cargo +nightly fuzz run search_query \
  fuzz/corpus/search_query fuzz/seeds/search_query -- \
  -dict=fuzz/dict/search.dict -max_total_time=300 -rss_limit_mb=2048 -timeout=30

# Reproduce / minimise a crash artifact
cargo +nightly fuzz run krun_sidecars fuzz/artifacts/krun_sidecars/crash-<hash>
cargo +nightly fuzz tmin krun_sidecars fuzz/artifacts/krun_sidecars/crash-<hash>
```

Dictionaries: `dict/search.dict` for `search_query`; `dict/json.dict` for `json_ingest`,
`mcp_rpc`, and `query_requests`. The first ASan build instruments the whole dependency tree and
takes a while; later builds are incremental.

## Targets

| Target | Entry point | Must hold for any input |
|---|---|---|
| `search_query` | `parse_query` (`/v1/search` query language) | returns `Ok`/`Err`, never panics |
| `otlp_protobuf` | `decode_otlp_protobuf` | never panics |
| `json_ingest` | `decode_otlp_json` + `decode_json_batch` | never panics |
| `content_encoding` | `decompress_http_body` (gzip / zstd / identity) | never panics; decoded output never exceeds the byte cap (decompression bombs) |
| `mcp_rpc` | `mcp::handle_rpc_value_with_auth` on a seeded in-memory engine | every request with an `id` gets a JSON-RPC 2.0 reply with exactly one of `result` / `error`; notifications get none; no panic |
| `query_requests` | serde request types + execution of `/v1/aggregate`, `/v1/traces/query`, `/v1/threads/query`, `/v1/search`, `/v1/traces/diff`, `/v1/export` | bad requests are rejected with `Err`; accepted ones execute without panicking or hanging |
| `krun_sidecars` | `decode_routes_sidecar`, filter decode, `decode_fts_v3_dict`, `decode_fts_bytes`, `decode_cols_sidecar`, `decode_footer_metadata`, plus the lookups that run on their output | corrupt bytes give `Err`; no panic, no unbounded allocation |
| `krun_object` | a whole `.krun` object with one corrupted region (row groups, routes, filter, FTS dict, FTS postings, cols) behind a read-only engine, queried through trace/thread/filter/search/aggregate/pattern paths | every query returns `Ok` or `Err` |
| `http_headers` | admin `Authorization: Bearer` check and `Range: bytes=` parsing | the token check accepts exactly `Bearer <token>`; parsed ranges lie inside the object |

Input layouts (selector bytes, edit scripts) are documented on each harness function. The two
`krun_*` targets build one small valid run in-process and let libFuzzer either replace a region
outright or apply a compact edit script to it, above or below the zstd layer, so a 6-byte input
can plant a hostile length prefix deep inside a valid sidecar.

## Checked-in inputs

- `seeds/<target>/` - a few tiny hand-picked inputs per target (ported from the seeds in
  `fuzz_tests.rs`). `cargo test` checks that the request seeds are actually accepted by the
  engine, so they keep reaching past validation as the API evolves. Binary seeds are regenerated
  with `cargo test --locked write_binary_seeds -- --ignored`.
- `regressions/<target>/` - minimised crash inputs. Dropping a file here makes it a permanent
  stable-toolchain test (`fuzz_api::replay_tests`); no test code needs to change.

- `open-findings/<target>/` - minimised reproducers for findings that are **not fixed yet**.
  They still crash the target, so they are not replayed by `cargo test`.

Working corpora (`corpus/`), raw crash artifacts (`artifacts/`), and `target/` are gitignored.

## Findings so far

Fixed (inputs in `regressions/`, replayed by `cargo test`):

| Input | What happened | Fix |
|---|---|---|
| `krun_object/fst-corrupt-node-lookup-assert` | one corrupt byte in an FTS dictionary made the `fst` crate assert during a term lookup | FSTs are CRC-verified when the dictionary is decoded (`sidecar_guard::open_verified_fst`) |
| `krun_sidecars/parquet-thrift-footer-read-double-oob` | `parquet` 55 Thrift reader sliced past a truncated footer (`thrift.rs:236`) on the query task | footer is pre-walked and decoded under `catch_decoder_panic` |
| `krun_sidecars/parquet-thrift-footer-list-875gib-alloc` | corrupt list length in the footer made `parquet` request an 875 GiB `Vec` and abort | `validate_thrift_compact` rejects lengths that cannot fit in the remaining bytes |
| `krun_object/routes-inverted-thread-range-slice-panic` | routes sidecar with `lo > hi` for a thread panicked `/v1/traces/query` (`trajectory.rs`) | `validate_routes` at decode, plus a clamp at the slice |
| `krun_object/parquet-rle-data-page-assert` | corrupt data page trips an assert in `parquet`'s RLE decoder | none needed: it runs in `spawn_blocking`, and the engine already turns the `JoinError` into an error for that query |

Open (inputs in `open-findings/`):

- `krun_sidecars/parquet-thrift-footer-type-confusion-alloc` - a footer whose field header was
  corrupted to a different Thrift wire type (e.g. `row_groups` declared as `i16`) makes
  `parquet` 55 read a list header from scalar bytes and `Vec::with_capacity` up to ~137 GiB,
  which aborts the process. The pre-walk cannot see this without the Parquet schema. Needs a
  `parquet` release whose Thrift decoder bounds list allocations (not verified here) or a checksum over the routes
  sidecar. Until then the `krun_*` targets hit it within a minute or two; run them with
  `-fork=1 -ignore_crashes=1 -ignore_ooms=1` to keep going and collect other crashes.
