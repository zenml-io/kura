# Coverage-guided fuzz targets

Real libFuzzer targets ([`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz), nightly
toolchain) for every place Kura parses bytes it did not produce in the same process. They
complement the deterministic stable-toolchain fuzzers in `../src/fuzz_tests.rs` (client input)
and `../src/storage_fuzz_tests.rs` / `../src/storage_isolation_tests.rs` (bytes read back from
storage), which run in every `cargo test`.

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
| `storage_metadata` | `.kannot` annotation batches (v1 and v2, re-encoded as v3 with commit positions), the `CURRENT` manifest, and the per-run Bloom filters inside it; corrupted manifests are also served to a read-only engine and queried | corrupt bytes give `Err`; whatever decodes re-encodes to the same value; a decoded Bloom filter answers lookups with no false negative after insert; no panic, no unbounded allocation |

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
  They still crash the target, so they are not replayed by `cargo test`. (None at the moment.)

Working corpora (`corpus/`), raw crash artifacts (`artifacts/`), and `target/` are gitignored.

## Findings so far

Fixed (inputs in `regressions/`, replayed by `cargo test`):

| Input | What happened | Fix |
|---|---|---|
| `krun_object/fst-corrupt-node-lookup-assert` | one corrupt byte in an FTS dictionary made the `fst` crate assert during a term lookup | FSTs are CRC-verified when the dictionary is decoded (`sidecar_guard::open_verified_fst`) |
| `krun_sidecars/parquet-thrift-footer-read-double-oob` | `parquet` 55 Thrift reader sliced past a truncated footer (`thrift.rs:236`) on the query task | footer is pre-walked and decoded under `catch_decoder_panic` |
| `krun_sidecars/parquet-thrift-footer-list-875gib-alloc` | corrupt list length in the footer made `parquet` request an 875 GiB `Vec` and abort | `validate_thrift_compact` rejects lengths that cannot fit in the remaining bytes |
| `krun_object/routes-inverted-thread-range-slice-panic` | routes sidecar with `lo > hi` for a thread panicked `/v1/traces/query` (`trajectory.rs`) | `validate_routes` at decode, plus a clamp at the slice |
| `krun_object/parquet-rle-data-page-assert` | corrupt data page trips an assert in `parquet`'s RLE decoder | row-group decodes run under `catch_decoder_panic`, so the query gets `CorruptData` (before, the `spawn_blocking` `JoinError` became `Internal`) |
| `krun_sidecars/parquet-thrift-footer-type-confusion-alloc` | a footer whose `row_groups` field header was corrupted to another Thrift wire type made `parquet` 55 read a list header from scalar bytes and pre-allocate GiBs (3.4 GB on macOS, ~137 GiB under ASan), aborting the process | `parquet_guard::validate_parquet_footer` walks the footer the way `parquet` reads it: every known field must declare the type `parquet` expects, and list capacity is capped at 256 MiB per footer |

The limits the storage readers enforce, all failing with `CorruptData`:

| Limit | Value | Where |
|---|---|---|
| decompressed sidecar (routes, filter, FTS dictionary, cols) or `.kannot` object | 1 GiB, summed over every zstd frame including skippable ones; checked from frame headers before decoding and again while streaming, and the output buffer never grows past it | `sidecar_guard::decode_sidecar_zstd` |
| Parquet schema nesting | 64 groups, checked for every root tree and for the last of repeated `schema` fields (the one `parquet` keeps) | `parquet_guard::validate_parquet_footer` |
| Thrift nesting in a footer or offset index | 32 levels, structs and lists/sets/maps alike | `parquet_guard::ThriftWalker` |
| list capacity `parquet` pre-allocates | 256 MiB per footer, and 256 MiB shared by all of a run's offset indexes | `parquet_guard` |
| footer length field | must equal the cached footer's metadata length, so `parquet` reads exactly the bytes that were validated | `sidecar_guard::parquet_footer_len_matches` |
| section row counts | routes, cols and FTS hold exactly `RunRef.row_count` rows (row groups tile `0..row_count` with no gap), `.kannot` objects exactly `AnnotationRunRef.count`; checked on every read, cached or not | `run.rs`, `annotation_order.rs` |
| annotation compaction / GDPR rewrite object | 512 MiB uncompressed; larger survivor sets are split into several v3 objects | `annotation_order::stamped_annotation_batches` |

Found by the stable-toolchain storage tests (deterministic regression tests in
`../src/storage_fuzz_tests.rs`, `../src/storage_isolation_tests.rs` and `../src/parquet_guard.rs`):

| What happened | Fix |
|---|---|
| a 1.2 MB footer whose schema nests 200k single-child groups overflowed the stack in `parquet::schema::types::from_thrift` (`SIGABRT`, so `catch_decoder_panic` cannot contain it) | `validate_parquet_footer` rejects schemas nested deeper than 64 levels |
| `decode_annotations_zstd` used an uncapped `zstd::stream::decode_all`: a 32 KiB `.kannot` RLE bomb made one 2 GiB allocation (unbounded in general) | `.kannot` batches use the 1 GiB sidecar cap, and every capped zstd decode refuses a frame whose header declares more than the cap before decoding |
| a cols sidecar with fewer rows than its run panicked `/v1/search` (`search.rs: index out of bounds: the len is 40 but the index is 41`); with more rows, or an FTS dictionary with more rows, searches silently answered for rows that do not exist | routes, cols and FTS sections must hold exactly `RunRef.row_count` rows; `.kannot` batches exactly `AnnotationRunRef.count` annotations |
| `parquet.offset` near `u64::MAX` in `CURRENT` overflowed (`attempt to add with overflow`) in the uncached row-group and column-window reads | checked offset arithmetic (`sidecar_guard::checked_offset`, `RunIo::get_range_uncached`) |
| an `fts` extent shorter than its postings made FTS v3 lookups read bitmaps from outside the section | posting windows must lie inside the postings blob; `fts_dict_len` must not exceed `fts.len` |
| Bloom filter base64 accepted padding mid-string (`AA==AAAA`) and non-zero bits under the padding (`AB==`) | only canonical base64 decodes |
| the footer cached in the routes sidecar reached `ParquetRecordBatchReaderBuilder` (trace/thread loads, trace detail, FTS fallback, compaction) without `parquet_guard`, so the 200k-level schema aborted the server on `GET /v1/traces/{id}`; a footer whose length field covered only its tail hid a second, unvalidated footer behind a validated prefix | `validate_routes` runs `validate_parquet_footer` on the cached footer and requires the length field to match |
| `parquet_guard` itself recursed once per nested unknown list/map (100k levels overflowed its stack), walked only the first schema root, and capped list capacity per column chunk (1,000 columns aliasing one offset index multiplied it) | containers count towards the depth limit, every root is checked, the cap is shared |
| a skippable zstd frame in front of a bomb hid the bomb's declared size; an unknown-size frame grew the output `Vec` by doubling past the cap | every frame's declared size is summed; streaming output grows by capped reservations |
| count checks ran inside the decode closure, so a warm cache entry skipped them | counts are checked after the cache lookup |
| corrupt page bytes panicked inside `parquet` (`range end out of bounds`) on a blocking task and surfaced as `Internal` | row-group decodes run under `catch_decoder_panic` and return `CorruptData` |
| annotation compaction could publish a `.kannot` object larger than the 1 GiB read cap, which no reader could then load | rewrites split into v3 objects of at most 512 MiB |
