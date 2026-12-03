//! Thin entry points for the coverage-guided `cargo-fuzz` targets in `kura-engine/fuzz/`.
//!
//! Only compiled with `--features fuzzing` (and under `cargo test`, which replays the checked-in
//! seeds and regression inputs); normal builds never see this module. Everything here
//! is a wrapper over a private parser or decoder plus the cheap consumers that run on its output,
//! so a decoder that accepts corrupt bytes still has to survive being *used*.

pub mod harness;
#[cfg(test)]
mod replay_tests;

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutPayload};
use roaring::RoaringBitmap;

use crate::catalog::SystemClock;
use crate::engine::{Config, Kura};
use crate::index::{decode_fts_bytes, decode_fts_v3_dict, FtsIndex, ALL_TEXT_FIELDS, FIELD_ATTR};
use crate::model::{
    AggregateRequest, MetadataFilter, SearchCountMode, SearchRequest, SearchReturnMode, Span,
    SpanId, ThreadId, TraceId, TracePatternQuery,
};
use crate::run::{
    build_run, decode_cols_sidecar, decode_filter_sidecar, decode_footer_metadata,
    decode_routes_sidecar, RunKind,
};
use crate::search::row_group_key;

pub use crate::http_util::{check_admin_bearer, parse_byte_range};

/// `parse_query` must return `Ok`/`Err` for any string; returns whether it parsed.
pub fn parse_query(q: &str, now_ms: i64) -> bool {
    crate::search::parse_query(q, now_ms).is_ok()
}

/// Deterministic spans shared by the fuzz harnesses (fixed ids, timestamps, and text).
pub fn seed_spans(n: usize) -> Vec<Span> {
    const AGENTS: [&str; 3] = ["support-triage", "code-reviewer", "sql-analyst"];
    const STATUSES: [&str; 3] = ["ok", "error", "timeout"];
    const TEXT: [&str; 4] = [
        "why rate_limit_exceeded on checkout?",
        "I cannot help with that",
        "watchdog stalled worker retry",
        "refund invoice for café ÉCOLE",
    ];
    (0..n)
        .map(|i| {
            let start = 1_700_000_000_000 + (i as i64) * 1_000;
            let tool = i % 2 == 1;
            Span {
                trace_id: TraceId(1_000 + (i / 4) as u128),
                span_id: SpanId(90_000 + i as u128),
                parent_span_id: (i % 4 != 0).then(|| SpanId(90_000 + (i - 1) as u128)),
                thread_id: ThreadId(format!("thread-{:02}", i / 8)),
                turn_index: (i % 3) as i32,
                agent: AGENTS[i % 3].into(),
                name: if tool { "tool.search".into() } else { "llm.chat".into() },
                span_type: if tool { "tool".into() } else { "llm".into() },
                status: STATUSES[(i / 3) % 3].into(),
                model: Some("claude-opus-4-6".into()),
                provider: Some("anthropic".into()),
                tool_name: tool.then(|| "search".into()),
                start_time_ms: start,
                end_time_ms: start + 250 + (i as i64) * 7,
                arrival_time_ms: start + 70_000,
                input_tokens: 100 + i as i32,
                output_tokens: 10 + i as i32,
                cost_usd: i as f64 / 1_000.0,
                prompt: Some(format!("{} #{i}", TEXT[i % 4])),
                completion: (i % 5 != 0).then(|| TEXT[(i + 1) % 4].to_string()),
                tool_io_text: tool.then(|| format!("code=rate_limit_exceeded attempt {}", i % 3)),
                attributes_json: format!(r#"{{"customer":{{"tier":"{}"}}}}"#, ["pro", "free"][i % 2]),
                feed_ms: None,
            }
        })
        .collect()
}

/// Apply a compact edit script to `base`. Each op is 4 bytes: `[op, pos_lo, pos_hi, val]`.
/// Lets libFuzzer make small, targeted corruptions of a large valid blob with a tiny input.
pub fn apply_edits(base: &[u8], script: &[u8]) -> Vec<u8> {
    const WORDS: [u64; 8] = [0, 1, u64::MAX, 1 << 31, 1 << 32, 0xFFFF, 1 << 40, i64::MAX as u64];
    let mut out = base.to_vec();
    for op in script.chunks_exact(4).take(16) {
        let pos = u16::from_le_bytes([op[1], op[2]]) as usize;
        let val = op[3];
        let at = if out.is_empty() { 0 } else { pos % out.len() };
        match op[0] % 7 {
            0 if !out.is_empty() => out[at] = val,
            1 if !out.is_empty() => out[at] ^= val | 1,
            2 => out.truncate(pos % (out.len() + 1)),
            3 => out.insert(pos % (out.len() + 1), val),
            4 if !out.is_empty() => {
                let end = (at + val as usize + 1).min(out.len());
                out.drain(at..end);
            }
            5 if !out.is_empty() => {
                let end = (at + 4).min(out.len());
                out[at..end].fill(if val & 1 == 1 { 0xFF } else { 0 });
            }
            6 if !out.is_empty() => {
                // Overwrite with an "interesting" little-endian u64 (bincode length prefixes).
                let word = WORDS[(val % 8) as usize].to_le_bytes();
                let end = (at + 8).min(out.len());
                out[at..end].copy_from_slice(&word[..end - at]);
            }
            _ => {}
        }
    }
    out
}

/// One independently decodable region of a `.krun` object.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum Section {
    Routes,
    Filter,
    /// Split-fetch FTS v3 dictionary (`[0..fts_dict_len]` of the FTS region).
    FtsDict,
    /// Legacy inline FTS v1/v2 blob.
    FtsLegacy,
    Cols,
    /// Raw (uncompressed) Parquet footer: `thrift metadata | len | PAR1`.
    Footer,
}

impl Section {
    pub const ALL: [Section; 6] = [
        Section::Routes,
        Section::Filter,
        Section::FtsDict,
        Section::FtsLegacy,
        Section::Cols,
        Section::Footer,
    ];

    /// True when the on-disk form is a zstd frame around a bincode payload.
    pub fn is_zstd(self) -> bool {
        self != Section::Footer
    }
}

/// Byte regions of one valid, deterministic `.krun` object built from [`seed_spans`].
pub struct ValidRun {
    run_ref_json: serde_json::Value,
    object_key: String,
    /// Parquet row groups + page indexes (everything before the routes sidecar).
    pub data: Vec<u8>,
    pub routes: Vec<u8>,
    pub filter: Vec<u8>,
    pub fts_dict: Vec<u8>,
    pub fts_postings: Vec<u8>,
    pub fts_legacy: Vec<u8>,
    pub cols: Vec<u8>,
    /// Trailing Parquet footer (`metadata | len | PAR1`).
    pub footer: Vec<u8>,
}

/// Build (once per process) the valid run every sidecar harness mutates.
pub fn valid_run() -> &'static ValidRun {
    static RUN: OnceLock<ValidRun> = OnceLock::new();
    RUN.get_or_init(|| {
        let built = build_run(seed_spans(48), RunKind::Compacted, |_| "runs/FUZZ.krun".into(), 3)
            .expect("seed run builds");
        let r = &built.run_ref;
        let obj = &built.object_bytes;
        let cut = |off: u64, len: u64| obj[off as usize..(off + len) as usize].to_vec();
        let cols = r.cols.expect("seed run has cols sidecar");
        let dict_len = u64::from(r.fts_dict_len);
        ValidRun {
            run_ref_json: serde_json::to_value(r).expect("run ref json"),
            object_key: r.object_key.clone(),
            data: cut(0, r.routes.offset),
            routes: cut(r.routes.offset, r.routes.len),
            filter: cut(r.filter.offset, r.filter.len),
            fts_dict: cut(r.fts.offset, dict_len),
            fts_postings: cut(r.fts.offset + dict_len, r.fts.len - dict_len),
            fts_legacy: legacy_fts_blob(),
            cols: cut(cols.offset, cols.len),
            footer: obj[(cols.offset + cols.len) as usize..].to_vec(),
        }
    })
}

/// A small valid legacy FTS v2 blob (`KRFT v2 | bincode`), mirroring `FtsWireV2` field order.
fn legacy_fts_blob() -> Vec<u8> {
    let terms = ["alpha", "beta", "rate", "watchdog"];
    let mut fst = fst::MapBuilder::memory();
    let mut postings: Vec<Vec<u8>> = Vec::new();
    for (i, t) in terms.iter().enumerate() {
        fst.insert(t, i as u64).expect("sorted fst keys");
        let mut bm = RoaringBitmap::new();
        bm.insert(i as u32);
        bm.insert(3);
        let mut raw = Vec::new();
        bm.serialize_into(&mut raw).expect("roaring serialize");
        postings.push(raw);
    }
    let wire = (
        fst.into_inner().expect("fst bytes"),
        postings,
        vec!["planner".to_string(), "coder".to_string()],
        vec![0u32, 1, 0, 1],
        vec![4_000i64, 3_000, 2_000, 1_000],
    );
    let mut framed = b"KRFT\x00\x02\x00\x00".to_vec();
    framed.extend_from_slice(&bincode::serialize(&wire).expect("bincode"));
    zstd::bulk::compress(&framed, 3).expect("zstd")
}

impl ValidRun {
    /// On-disk bytes of `section` (zstd-compressed for everything except the footer).
    pub fn section(&self, section: Section) -> &[u8] {
        match section {
            Section::Routes => &self.routes,
            Section::Filter => &self.filter,
            Section::FtsDict => &self.fts_dict,
            Section::FtsLegacy => &self.fts_legacy,
            Section::Cols => &self.cols,
            Section::Footer => &self.footer,
        }
    }
}

fn exercise_fts(idx: &FtsIndex) {
    let rows = idx.row_count();
    let mut universe = RoaringBitmap::new();
    universe.insert_range(0..rows.min(4096));
    let _ = idx.count_all_by_agent();
    let _ = idx.counts_by_agent_for_bitmap(&universe);
    let _ = idx.top_k_newest_ordinals(&universe, 5);
    let fields: &[u8] = if idx.is_field_prefixed() { &ALL_TEXT_FIELDS } else { &[FIELD_ATTR] };
    for term in ["rate", "watchdog", "a"] {
        let mut refs = idx.lookup_exact_refs(fields, term).unwrap_or_default();
        refs.extend(idx.lookup_prefix_refs(fields, term).unwrap_or_default());
        refs.extend(idx.lookup_infix_refs(fields, term).unwrap_or_default());
        refs.truncate(64);
        let _ = idx.decode_inline_refs(&refs);
    }
    let _ = idx.lookup_attr_value_refs("customer.tier", 16);
}

/// Decode one section's on-disk bytes and run the cheap consumers over the decoded value.
/// Must return (never panic, never allocate without bound) for arbitrary `bytes`.
pub fn decode_section(section: Section, bytes: &[u8]) -> bool {
    match section {
        Section::Routes => match decode_routes_sidecar(bytes) {
            Ok((routes, _)) => {
                let _ = decode_footer_metadata(&routes.parquet_footer_bytes);
                true
            }
            Err(_) => false,
        },
        Section::Filter => match decode_filter_sidecar(bytes) {
            Ok((filter, _)) => {
                for g in filter.groups.iter().take(64) {
                    let _ = filter.query_top_k(&MetadataFilter {
                        agent: g.agent.clone(),
                        status: g.status.clone(),
                        window_start_ms: i64::MIN,
                        window_end_ms: i64::MAX,
                        top_k: 8,
                    }, None);
                }
                true
            }
            Err(_) => false,
        },
        Section::FtsDict => decode_fts_v3_dict(bytes).map(|idx| exercise_fts(&idx)).is_ok(),
        Section::FtsLegacy => decode_fts_bytes(bytes).map(|idx| exercise_fts(&idx)).is_ok(),
        Section::Cols => match decode_cols_sidecar(bytes) {
            Ok((cols, _)) => {
                for ord in 0..cols.start_time_ms.len().min(64) as u32 {
                    for g in ["agent", "status", "model", "provider", "tool", "span_type"] {
                        let _ = row_group_key(Some(&cols), g, ord);
                    }
                }
                true
            }
            Err(_) => false,
        },
        Section::Footer => decode_footer_metadata(bytes).is_ok(),
    }
}

/// Region of a stored run object that [`query_corrupted_run`] replaces.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ObjectRegion {
    Data,
    Routes,
    Filter,
    FtsDict,
    FtsPostings,
    Cols,
}

impl ObjectRegion {
    pub const ALL: [ObjectRegion; 6] = [
        ObjectRegion::Data,
        ObjectRegion::Routes,
        ObjectRegion::Filter,
        ObjectRegion::FtsDict,
        ObjectRegion::FtsPostings,
        ObjectRegion::Cols,
    ];
}

impl ValidRun {
    pub fn region(&self, region: ObjectRegion) -> &[u8] {
        match region {
            ObjectRegion::Data => &self.data,
            ObjectRegion::Routes => &self.routes,
            ObjectRegion::Filter => &self.filter,
            ObjectRegion::FtsDict => &self.fts_dict,
            ObjectRegion::FtsPostings => &self.fts_postings,
            ObjectRegion::Cols => &self.cols,
        }
    }

    /// Reassemble the object with `region` replaced, plus a `CURRENT` manifest whose extents
    /// describe the new layout (so sidecars may change length).
    pub fn assemble(&self, region: ObjectRegion, replacement: &[u8]) -> (Vec<u8>, Vec<u8>) {
        let pick = |r: ObjectRegion| if r == region { replacement } else { self.region(r) };
        let mut obj = Vec::new();
        let mut ext = Vec::new();
        for r in ObjectRegion::ALL {
            let part = pick(r);
            ext.push((obj.len() as u64, part.len() as u64));
            obj.extend_from_slice(part);
        }
        obj.extend_from_slice(&self.footer);
        let mut run = self.run_ref_json.clone();
        let extent = |(offset, len): (u64, u64)| serde_json::json!({ "offset": offset, "len": len });
        run["routes"] = extent(ext[1]);
        run["filter"] = extent(ext[2]);
        run["fts"] = extent((ext[3].0, ext[3].1 + ext[4].1));
        run["fts_dict_len"] = serde_json::json!(ext[3].1);
        run["cols"] = extent(ext[5]);
        run["object_bytes"] = serde_json::json!(obj.len());
        let manifest = serde_json::json!({
            "version": 2, "generation": 7, "fence_nonce": "fuzz",
            "live_runs": [run], "recent_receipts": [],
        });
        (obj, serde_json::to_vec(&manifest).expect("manifest json"))
    }
}

/// Serve a run whose `region` bytes were replaced through a read-only engine and run the real
/// read paths (trace/thread lookups, filter, search, aggregate, pattern queries) against it.
/// Every query must come back as `Ok` or `Err`; the count of successful queries is returned.
pub async fn query_corrupted_run(region: ObjectRegion, replacement: &[u8]) -> usize {
    let (object, manifest) = valid_run().assemble(region, replacement);
    query_stored_run(object, manifest).await
}

/// The valid run object and the `CURRENT` manifest that describes it.
pub fn valid_object_and_manifest() -> (Vec<u8>, Vec<u8>) {
    let base = valid_run();
    base.assemble(ObjectRegion::Data, &base.data)
}

/// Serve `object` under the valid run's key with `manifest` as `CURRENT` through a read-only
/// engine and run every read path against it (see [`query_corrupted_run`]). Returns the number
/// of queries that succeeded, or 0 when the engine refuses to open.
pub async fn query_stored_run(object: Vec<u8>, manifest: Vec<u8>) -> usize {
    let Ok(engine) = open_stored_run(object, manifest).await else {
        return 0;
    };
    let ok = run_read_paths(&engine).await;
    engine.shutdown().await;
    ok
}

/// [`open_read_only`] over `manifest` as `CURRENT` and `object` under the valid run's key.
pub async fn open_stored_run(object: Vec<u8>, manifest: Vec<u8>) -> crate::model::Result<Kura> {
    open_read_only(vec![("CURRENT".into(), manifest), (valid_run().object_key.clone(), object)]).await
}

/// Open a read-only engine (unprefixed keys, no replica polling) over an in-memory bucket
/// holding exactly `objects` (`CURRENT` included).
pub async fn open_read_only(objects: Vec<(String, Vec<u8>)>) -> crate::model::Result<Kura> {
    let store = Arc::new(InMemory::new());
    for (key, bytes) in objects {
        store
            .put(&ObjPath::from(key), PutPayload::from(Bytes::from(bytes)))
            .await
            .expect("in-memory put");
    }
    let mut cfg = Config { read_only: true, replica_poll_ms: 3_600_000, ..Config::default() };
    cfg.s3.prefix = String::new();
    cfg.cache_max_bytes = 8 * 1024 * 1024;
    Kura::open_with_store_and_clock(cfg, store, Arc::new(SystemClock)).await
}

/// Run every read path over the [`seed_spans`] data; returns how many queries succeeded.
async fn run_read_paths(engine: &Kura) -> usize {
    let mut ok = 0usize;
    let trace = TraceId(1_001);
    let thread = ThreadId("thread-01".into());
    ok += engine.query_trace(trace).await.is_ok() as usize;
    ok += engine.query_trace_detail(trace).await.is_ok() as usize;
    ok += engine.query_thread(&thread).await.is_ok() as usize;
    ok += engine.query_thread_detail(&thread).await.is_ok() as usize;
    ok += engine.list_threads(10, None, None).await.is_ok() as usize;
    ok += engine.query_fts_count_by_agent("rate").await.is_ok() as usize;
    ok += engine.search_spans("watchdog", 5).await.is_ok() as usize;
    let filter = MetadataFilter {
        agent: "support-triage".into(),
        status: "ok".into(),
        window_start_ms: 0,
        window_end_ms: i64::MAX,
        top_k: 5,
    };
    ok += engine.query_filter(&filter).await.is_ok() as usize;
    for (q, group_by) in [
        ("rate_limit_exceeded", None),
        ("watch* AND status:error", Some("agent")),
        ("\"cannot help\" OR *heck*", Some("model")),
        ("attr.customer.tier:pro tokens:>100 duration:>1s", Some("status")),
        ("NOT tool:rate_limit_exceeded cost:<0.02", None),
    ] {
        for return_mode in [SearchReturnMode::Spans, SearchReturnMode::Traces] {
            let req = SearchRequest {
                q: q.into(),
                limit: 10,
                count: SearchCountMode::Exact,
                group_by: group_by.map(str::to_string),
                return_mode,
            };
            ok += engine.search(&req).await.is_ok() as usize;
        }
    }
    let agg: AggregateRequest = serde_json::from_str(
        r#"{"q":"status:error OR rate*","group_by":["agent","attr.customer.tier"],"bucket":"1h"}"#,
    )
    .expect("aggregate request");
    ok += engine.aggregate(&agg).await.is_ok() as usize;
    let pat: TracePatternQuery = serde_json::from_str(
        r#"{"any_node":{"span_type":"tool"},"min_depth":1,"min_repeat_tool_loop":2}"#,
    )
    .expect("pattern request");
    ok += engine.query_traces(&pat).await.is_ok() as usize;
    ok
}
