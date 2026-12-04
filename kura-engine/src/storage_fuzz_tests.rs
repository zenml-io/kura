//! Seeded mutation and round-trip tests for every reader of bytes Kura reads back from storage:
//! the `.krun` sidecars (routes, cols, FTS v3 dictionary, legacy FTS with inline postings, the
//! Parquet footer), `.kannot` annotation batches, the `CURRENT` manifest, and the per-run Bloom
//! filters (legacy inline JSON in `CURRENT`, and the Bloom frame that ends `routes`).
//!
//! Same conventions as `fuzz_tests.rs`: stable toolchain, fixed seed, `KURA_FUZZ_ITERS` scales
//! the budget and `KURA_FUZZ_SEED` picks another seed. Every decode must return `Ok` or
//! `KuraError::CorruptData`, never panic, and never make one allocation above [`ALLOC_LIMIT`]:
//! a counting global allocator watches the decoding thread while a decoder runs.
//! Engine-level checks (one corrupt run next to a healthy one) live in `storage_isolation_tests`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

use roaring::RoaringBitmap;
use serde_json::Value;

use crate::bloom::{decode_bloom_frame, find_trailing_bloom_frame, CompactBloom};
use crate::bloom_load::bloom_frame_range;
use crate::annotation_order::{
    decode_annotations_zstd, encode_annotations_zstd, encode_stamped_annotations_zstd,
};
use crate::catalog::{decode_manifest, encode_manifest, AnnotationRunRef, Manifest, RetiredRunEntry};
use crate::fuzz_api::{apply_edits, decode_section, valid_run, Section};
use crate::fuzz_tests::{budget, mutate, Rng};
use crate::index::{build_fts_v3, decode_fts_bytes, decode_fts_v3_dict, PostingRef, FIELD_PROMPT};
use crate::model::{Annotation, KuraError, Result, Span, SpanId, ThreadId, TraceId};
use crate::run::{
    build_cols_sidecar, build_run, decode_cols_sidecar, decode_footer_metadata,
    decode_routes_sidecar, encode_routes_sidecar, hash_opt_text64, hash_span_id64, RunKind,
};
use crate::sidecar_guard::tests::{unknown_size_frame, SKIPPABLE};
use crate::sidecar_guard::{decode_zstd_capped, routes_row_count, MAX_SIDECAR_DECODED_BYTES};

/// Largest single allocation a decoder may make for the small inputs these tests feed it.
const ALLOC_LIMIT: usize = 64 << 20;

struct WatchedAlloc;

thread_local! {
    static WATCH_LIMIT: Cell<usize> = const { Cell::new(usize::MAX) };
    static WATCH_WORST: Cell<usize> = const { Cell::new(0) };
}

fn note_alloc(size: usize) {
    let _ = WATCH_LIMIT.try_with(|limit| {
        if size > limit.get() {
            let _ = WATCH_WORST.try_with(|worst| worst.set(worst.get().max(size)));
        }
    });
}

// SAFETY: forwards every call to `System` unchanged; only records requested sizes.
unsafe impl GlobalAlloc for WatchedAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note_alloc(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note_alloc(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note_alloc(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: WatchedAlloc = WatchedAlloc;

/// Run `f` and return its result plus the largest single allocation over [`ALLOC_LIMIT`] it made
/// on this thread (0 when none did).
pub(crate) fn with_alloc_watch<T>(f: impl FnOnce() -> T) -> (T, usize) {
    WATCH_WORST.with(|w| w.set(0));
    WATCH_LIMIT.with(|l| l.set(ALLOC_LIMIT));
    let out = catch_unwind(AssertUnwindSafe(f));
    WATCH_LIMIT.with(|l| l.set(usize::MAX));
    match out {
        Ok(v) => (v, WATCH_WORST.with(Cell::get)),
        Err(panic) => resume_unwind(panic),
    }
}

/// Decode `input` under the allocation watch. A panic, an oversized allocation, or an error
/// other than `CorruptData` fails the test and prints the input so it can be replayed.
pub(crate) fn decode_clean<T>(what: &str, input: &[u8], decode: impl FnOnce(&[u8]) -> Result<T>) -> Option<T> {
    let report = |why: &str| format!("{what}: {why}; input ({} bytes) = {:02x?}", input.len(), input);
    let (res, worst) = match catch_unwind(AssertUnwindSafe(|| with_alloc_watch(|| decode(input)))) {
        Ok(pair) => pair,
        Err(panic) => {
            eprintln!("{}", report("decoder panicked"));
            resume_unwind(panic)
        }
    };
    assert_eq!(worst, 0, "{}", report(&format!("one allocation of {worst} bytes")));
    match res {
        Ok(v) => Some(v),
        Err(KuraError::CorruptData(_)) => None,
        Err(e) => panic!("{}", report(&format!("non-CorruptData error {e:?}"))),
    }
}

/// A zstd frame of RLE blocks (4 bytes per 128 KiB of zeros) that expands to `total` bytes and
/// declares that size in its header, like every frame Kura writes.
pub(crate) fn zstd_rle_bomb(total: u64) -> Vec<u8> {
    const BLOCK: u64 = 128 * 1024;
    // Magic; descriptor: 8-byte content size, not single-segment; window descriptor: 128 KiB.
    let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0xc0, 0x38];
    frame.extend_from_slice(&total.to_le_bytes());
    let mut left = total;
    while left > 0 {
        let n = left.min(BLOCK);
        left -= n;
        let header = u32::from(left == 0) | (1 << 1) | ((n as u32) << 3); // last | RLE | size
        frame.extend_from_slice(&header.to_le_bytes()[..3]);
        frame.push(0);
    }
    frame
}

/// One storage-style corruption of on-disk bytes `valid` (`zstd`: they are a zstd frame).
/// `donor` is another valid section to splice from.
pub(crate) fn corrupt(rng: &mut Rng, valid: &[u8], zstd: bool, donor: &[u8]) -> Vec<u8> {
    let script = |rng: &mut Rng| -> Vec<u8> { (0..4 * (1 + rng.below(6))).map(|_| rng.next() as u8).collect() };
    match rng.below(if zstd { 7 } else { 4 }) {
        0 => mutate(rng, valid),
        // Targeted edits: huge little-endian u64 words over bincode length prefixes, fills, cuts.
        1 => apply_edits(valid, &script(rng)),
        2 => {
            let (at, take) = (rng.below(valid.len() + 1), rng.below(donor.len() + 1));
            let start = rng.below(donor.len() - take + 1);
            [&valid[..at], &donor[start..start + take], &valid[at..]].concat()
        }
        // Short upload, or an object with trailing garbage.
        3 => {
            let mut out = valid[..rng.below(valid.len() + 1)].to_vec();
            if rng.chance(50) {
                out.extend((0..rng.below(64)).map(|_| rng.next() as u8));
            }
            out
        }
        // Corrupt the payload *under* a valid zstd frame, so the bincode layer sees it.
        4 | 5 => {
            let plain = zstd::stream::decode_all(valid).expect("valid section decompresses");
            let edited = if rng.chance(50) { mutate(rng, &plain) } else { apply_edits(&plain, &script(rng)) };
            zstd::bulk::compress(&edited, 1).expect("zstd compress")
        }
        _ => zstd_rle_bomb(MAX_SIDECAR_DECODED_BYTES as u64 + 1 + rng.below(1 << 20) as u64),
    }
}

/// Random spans with real-looking variety: shared traces/threads, missing optional fields.
pub(crate) fn random_spans(rng: &mut Rng, n: usize) -> Vec<Span> {
    const WORDS: [&str; 10] =
        ["alpha", "beta", "watchdog", "refund", "retry", "tool", "café", "ÉCOLE", "rate_limit_exceeded", "42"];
    let text = |rng: &mut Rng| (0..1 + rng.below(6)).map(|_| *rng.pick(&WORDS)).collect::<Vec<_>>().join(" ");
    (0..n)
        .map(|i| {
            let start = 1_700_000_000_000 + rng.below(10_000_000) as i64;
            let tool = rng.chance(40);
            Span {
                trace_id: TraceId(1 + rng.below(1 + n / 3) as u128),
                span_id: SpanId(1_000_000 + i as u128),
                parent_span_id: (i > 0 && rng.chance(70)).then(|| SpanId(1_000_000 + rng.below(i) as u128)),
                thread_id: ThreadId(format!("th-{}", rng.below(1 + n / 5))),
                turn_index: rng.below(5) as i32,
                agent: rng.pick(&["planner", "coder", "critic"]).to_string(),
                name: if tool { "tool.search".into() } else { "llm.chat".into() },
                span_type: if tool { "tool".into() } else { "llm".into() },
                status: rng.pick(&["ok", "error", "timeout"]).to_string(),
                model: rng.chance(70).then(|| rng.pick(&["m-small", "m-large"]).to_string()),
                provider: rng.chance(60).then(|| "org-a".into()),
                tool_name: tool.then(|| "search".into()),
                start_time_ms: start,
                end_time_ms: start + rng.below(60_000) as i64,
                arrival_time_ms: start + 5,
                input_tokens: rng.below(5_000) as i32,
                output_tokens: rng.below(500) as i32,
                cost_usd: rng.below(10_000) as f64 / 1e5,
                prompt: rng.chance(85).then(|| text(rng)),
                completion: rng.chance(70).then(|| text(rng)),
                tool_io_text: tool.then(|| text(rng)),
                attributes_json: format!(r#"{{"tier":"{}"}}"#, rng.pick(&["pro", "free"])),
                feed_ms: None,
            }
        })
        .collect()
}

fn random_annotations(rng: &mut Rng, thread_targets: bool) -> Vec<Annotation> {
    (0..rng.below(20))
        .map(|i| {
            let on_thread = thread_targets && rng.chance(50);
            Annotation {
                id: format!("01ANN{i:04}"),
                trace_id: (!on_thread).then(|| format!("{:032x}", rng.next())),
                span_id: (!on_thread && rng.chance(30)).then(|| format!("{:032x}", rng.next())),
                thread_id: on_thread.then(|| format!("th-{}", rng.below(9))),
                key: rng.pick(&["correctness", "swarm", "helpfulness"]).to_string(),
                score: rng.chance(60).then(|| rng.below(1000) as f64 / 1000.0),
                label: rng.chance(50).then(|| "user_frustrated".into()),
                comment: rng.chance(30).then(|| "needs review ✓".into()),
                source: rng.pick(&["api", "evaluator"]).to_string(),
                created_at_ms: 1_700_000_000_000 + rng.below(1 << 30) as i64,
                commit_gen: rng.below(1 << 20) as u64,
                batch_index: rng.below(1 << 16) as u32,
            }
        })
        .collect()
}

fn random_bloom(rng: &mut Rng) -> CompactBloom {
    let mut b = CompactBloom::with_capacity(1 + rng.below(500), 10, 16 + rng.below(4096));
    for _ in 0..rng.below(300) {
        b.insert_bytes(&rng.next().to_be_bytes());
    }
    b
}

fn random_manifest(rng: &mut Rng) -> Manifest {
    let mut m: Manifest = serde_json::from_value(serde_json::json!({
        "version": 2, "generation": rng.next() >> 1, "fence_nonce": format!("{:026}", rng.below(1 << 40)),
        "live_runs": [], "recent_receipts": [],
    }))
    .expect("minimal manifest");
    for i in 0..rng.below(4) {
        let n = 1 + rng.below(30);
        let spans = random_spans(rng, n);
        let built = build_run(spans, RunKind::Wal, |id| format!("runs/{id}.krun"), 1).expect("run builds");
        let mut run = built.run_ref;
        run.max_arrival_ms = rng.below(1 << 40) as i64;
        if i % 2 == 1 {
            // A legacy (pre-#17) run: inline filters in `CURRENT`, no Bloom frame in `routes`.
            run.trace_bloom = Some(random_bloom(rng));
            run.thread_bloom = rng.chance(50).then(|| random_bloom(rng));
            run.routes_bloom_len = 0;
        }
        m.live_runs.push(run);
    }
    m.retired_runs = (0..rng.below(3))
        .map(|i| RetiredRunEntry {
            id: format!("R{i}"),
            object_key: format!("runs/R{i}.krun"),
            parquet_http_len: rng.next() >> 20,
            retired_at_gen: rng.below(1000) as u64,
            retired_at_ms: rng.below(1 << 40) as i64,
        })
        .collect();
    m.annotation_runs = (0..rng.below(3))
        .map(|i| AnnotationRunRef {
            id: format!("A{i}"),
            object_key: format!("annotations/A{i}.kannot"),
            object_bytes: rng.below(1 << 20) as u64,
            count: rng.below(100) as u32,
            created_at_ms: rng.below(1 << 40) as i64,
            commit_gen: rng.chance(50).then(|| rng.below(1000) as u64),
        })
        .collect();
    m.recent_ops = (0..rng.below(4)).map(|i| format!("op-{i}")).collect::<VecDeque<_>>();
    m.revoked_run_ids = (0..rng.below(3)).map(|i| format!("X{i}")).collect();
    m
}

fn positions(anns: &[Annotation]) -> Vec<(u64, u32)> {
    anns.iter().map(|a| (a.commit_gen, a.batch_index)).collect()
}

fn json(v: &impl serde::Serialize) -> Value {
    serde_json::to_value(v).expect("serializes")
}

// --- round trips: random valid contents, encode, decode, same contents --------------------------

#[test]
fn krun_sections_round_trip_for_random_spans() {
    let mut rng = Rng::new(0x5701);
    for _ in 0..budget(12) {
        let n = 1 + rng.below(120);
        let spans = random_spans(&mut rng, n);
        let built = build_run(spans, RunKind::Compacted, |id| format!("runs/{id}.krun"), 1).unwrap();
        let (r, obj) = (&built.run_ref, &built.object_bytes[..]);
        let cut = |off: u64, len: u64| &obj[off as usize..(off + len) as usize];
        let n = r.row_count as usize;

        // routes + Parquet footer: row groups cover exactly the run, intervals agree with the
        // footer, and re-encoding the decoded sidecar reproduces it.
        let (routes, _) = decode_routes_sidecar(cut(r.routes.offset, r.routes.len)).unwrap();
        assert_eq!(routes_row_count(&routes), r.row_count);
        let md = decode_footer_metadata(&routes.parquet_footer_bytes).unwrap();
        assert_eq!(md.file_metadata().num_rows() as usize, n);
        assert_eq!(md.num_row_groups(), routes.row_groups.len());
        for (rg, meta) in routes.row_groups.iter().zip(md.row_groups()) {
            assert_eq!(i64::from(rg.row_end - rg.row_start), meta.num_rows());
        }
        let covered: u32 = routes.traces.iter().flat_map(|(_, ivs)| ivs).map(|(lo, hi)| hi - lo).sum();
        assert_eq!(covered as usize, n, "trace intervals cover every row once");
        let again = decode_routes_sidecar(&encode_routes_sidecar(&routes, 1).unwrap()).unwrap().0;
        assert_eq!(bincode::serialize(&again).unwrap(), bincode::serialize(&routes).unwrap());

        // FTS v3 dictionary: one row per span, and the agent counts match the cols sidecar.
        let fts = decode_fts_v3_dict(cut(r.fts.offset, u64::from(r.fts_dict_len))).unwrap();
        assert_eq!(fts.row_count() as usize, n);
        let (cols, _) = decode_cols_sidecar(cut(r.cols.unwrap().offset, r.cols.unwrap().len)).unwrap();
        assert_eq!(cols.start_time_ms.len(), n);
        let mut by_agent = BTreeMap::new();
        for &id in &cols.agent_ids {
            *by_agent.entry(cols.agent_dict[id as usize].clone()).or_insert(0u64) += 1;
        }
        let fts_counts: BTreeMap<_, _> = fts.count_all_by_agent().into_iter().map(|c| (c.agent, c.match_count)).collect();
        assert_eq!(fts_counts, by_agent);
    }
}

#[test]
fn cols_and_fts_round_trip_row_by_row() {
    let mut rng = Rng::new(0x5702);
    for _ in 0..budget(12) {
        let n = 1 + rng.below(150);
        let spans = random_spans(&mut rng, n);
        let (cols, _) = decode_cols_sidecar(&build_cols_sidecar(&spans, 1, &Default::default()).unwrap()).unwrap();
        assert!(cols.has_tree_cols);
        for (i, s) in spans.iter().enumerate() {
            let dict = |d: &[String], id: u16| d[id as usize].clone();
            assert_eq!(dict(&cols.agent_dict, cols.agent_ids[i]), s.agent);
            assert_eq!(dict(&cols.status_dict, cols.status_ids[i]), s.status);
            assert_eq!(dict(&cols.model_dict, cols.model_ids[i]), s.model.clone().unwrap_or_default());
            assert_eq!(dict(&cols.provider_dict, cols.provider_ids[i]), s.provider.clone().unwrap_or_default());
            assert_eq!(dict(&cols.tool_dict, cols.tool_ids[i]), s.tool_name.clone().unwrap_or_default());
            assert_eq!(dict(&cols.span_type_dict, cols.span_type_ids[i]), s.span_type);
            assert_eq!(cols.name_dict[cols.name_ids[i] as usize], s.name);
            assert_eq!(cols.start_time_ms[i], s.start_time_ms);
            assert_eq!(cols.duration_ms[i], s.end_time_ms - s.start_time_ms);
            assert_eq!((cols.input_tokens[i], cols.output_tokens[i]), (s.input_tokens, s.output_tokens));
            assert_eq!(cols.cost_usd[i].to_bits(), s.cost_usd.to_bits());
            assert_eq!(cols.prompt_hash[i], hash_opt_text64(s.prompt.as_deref()));
            assert_eq!(cols.tool_io_hash[i], hash_opt_text64(s.tool_io_text.as_deref()));
            assert_eq!(cols.span_hash[i], hash_span_id64(s.span_id));
            assert_eq!(cols.parent_hash[i], s.parent_span_id.map_or(0, hash_span_id64));
            assert_eq!(cols.turn_index[i], s.turn_index);
        }

        // FTS v3: every exact prompt-term lookup returns exactly the rows whose prompt has it.
        let built = build_fts_v3(&spans, 1).unwrap();
        let dict_len = built.dict_len as usize;
        let fts = decode_fts_v3_dict(&built.bytes[..dict_len]).unwrap();
        for word in ["alpha", "beta", "watchdog", "refund", "retry", "tool"] {
            let want: RoaringBitmap = spans
                .iter()
                .enumerate()
                .filter(|(_, s)| s.prompt.as_deref().is_some_and(|p| p.split(' ').any(|w| w == word)))
                .map(|(i, _)| i as u32)
                .collect();
            let mut got = RoaringBitmap::new();
            for r in fts.lookup_exact_refs(&[FIELD_PROMPT], word).unwrap() {
                let PostingRef::Remote { offset, len } = r else { panic!("v3 refs are remote") };
                let at = dict_len + offset as usize;
                got |= RoaringBitmap::deserialize_from(&built.bytes[at..at + len as usize]).unwrap();
            }
            assert_eq!(got, want, "postings for {word}");
        }
    }
}

/// Legacy v1 / v2 FTS blobs (inline postings) as older Kura versions wrote them.
fn legacy_fts_blob(terms: &[(String, RoaringBitmap)], rows: u32, v2: bool) -> Vec<u8> {
    let mut fst = fst::MapBuilder::memory();
    let mut postings = Vec::new();
    for (i, (term, bm)) in terms.iter().enumerate() {
        fst.insert(term, i as u64).unwrap();
        let mut raw = Vec::new();
        bm.serialize_into(&mut raw).unwrap();
        postings.push(raw);
    }
    let fst = fst.into_inner().unwrap();
    let agents = vec!["planner".to_string(), "coder".to_string()];
    let row_agents: Vec<u32> = (0..rows).map(|r| r % 2).collect();
    let framed = if v2 {
        let start: Vec<i64> = (0..rows).map(|r| 1_000 * i64::from(r)).collect();
        let body = bincode::serialize(&(fst, postings, agents, row_agents, start)).unwrap();
        [&b"KRFT\x00\x02\x00\x00"[..], &body].concat()
    } else {
        bincode::serialize(&(fst, postings, agents, row_agents)).unwrap()
    };
    zstd::bulk::compress(&framed, 1).unwrap()
}

#[test]
fn legacy_fts_inline_postings_round_trip() {
    let mut rng = Rng::new(0x5703);
    for _ in 0..budget(24) {
        let rows = 1 + rng.below(3_000) as u32;
        let mut terms: Vec<(String, RoaringBitmap)> = (0..1 + rng.below(12))
            .map(|i| (format!("t{i:02}{}", rng.below(9)), (0..rng.below(50)).map(|_| rng.below(rows as usize) as u32).collect()))
            .collect();
        terms.sort_by(|a, b| a.0.cmp(&b.0));
        terms.dedup_by(|a, b| a.0 == b.0);
        let idx = decode_fts_bytes(&legacy_fts_blob(&terms, rows, rng.chance(50))).unwrap();
        assert_eq!(idx.row_count(), rows);
        let mut union = RoaringBitmap::new();
        let mut all_refs = Vec::new();
        for (term, bm) in &terms {
            let refs = idx.lookup_exact_refs(&[], term).unwrap();
            assert_eq!(&idx.decode_inline_refs(&refs).unwrap(), bm, "{term}");
            union |= bm;
            all_refs.extend(refs);
        }
        assert_eq!(idx.decode_inline_refs(&all_refs).unwrap(), union);
    }
}

#[test]
fn annotations_manifest_and_bloom_round_trip() {
    let mut rng = Rng::new(0x5704);
    for _ in 0..budget(40) {
        for thread_targets in [false, true] {
            let anns = random_annotations(&mut rng, thread_targets);
            let blob = encode_annotations_zstd(&anns, 1).unwrap();
            let v1 = anns.iter().all(|a| a.thread_id.is_none());
            let plain = zstd::stream::decode_all(&blob[..]).unwrap();
            assert_eq!(&plain[..8], if v1 { b"KRAN\x00\x01\x00\x00" } else { b"KRAN\x00\x02\x00\x00" });
            let (decoded, _) = decode_annotations_zstd(&blob).unwrap();
            assert_eq!(json(&decoded), json(&anns));
            // Raw batches carry no positions: gen 0, the record's index as `batch_index`.
            assert!(decoded.iter().enumerate().all(|(i, a)| (a.commit_gen, a.batch_index) == (0, i as u32)));
            let (stamped, _) = decode_annotations_zstd(&encode_stamped_annotations_zstd(&anns, 1).unwrap()).unwrap();
            assert_eq!((json(&stamped), positions(&stamped)), (json(&anns), positions(&anns)));
        }

        let m = random_manifest(&mut rng);
        let decoded = decode_manifest(&encode_manifest(&m).unwrap()).unwrap();
        assert_eq!(json(&decoded), json(&m));

        let bloom = random_bloom(&mut rng);
        let text = serde_json::to_string(&bloom).unwrap();
        let back: CompactBloom = serde_json::from_str(&text).unwrap();
        assert_eq!((back.num_hashes, &back.bits), (bloom.num_hashes, &bloom.bits));
        assert_eq!(serde_json::to_string(&back).unwrap(), text, "base64 is canonical");
        for bad in ["AA==AAAA", "A=AA", "AA=A", "====", "AB==", "AAB="] {
            let doc = format!(r#"{{"num_hashes":3,"bits":"{bad}"}}"#);
            assert!(serde_json::from_str::<CompactBloom>(&doc).is_err(), "non-canonical base64 {bad}");
        }
        for (good, bits) in [("AQ==", vec![1u8]), ("AAE=", vec![0, 1])] {
            let doc = format!(r#"{{"num_hashes":3,"bits":"{good}"}}"#);
            assert_eq!(serde_json::from_str::<CompactBloom>(&doc).unwrap().bits, bits, "{good}");
        }
        let legacy = serde_json::json!({ "num_hashes": bloom.num_hashes, "bits": bloom.bits });
        assert_eq!(serde_json::from_value::<CompactBloom>(legacy).unwrap().bits, bloom.bits);
    }
}

// --- mutations: corrupt valid bytes, decode, never panic / over-allocate ------------------------

fn mutate_section(salt: u64, section: Section, iters: usize, decode: impl Fn(&[u8]) -> bool) {
    let mut rng = Rng::new(salt);
    let run = valid_run();
    let (valid, donor) = (run.section(section), run.section(Section::Filter));
    let mut accepted = 0usize;
    for _ in 0..budget(iters) {
        let bytes = corrupt(&mut rng, valid, section.is_zstd(), donor);
        if decode(&bytes) {
            // Whatever decodes must also survive the lookups queries run on it.
            decode_section(section, &bytes);
            accepted += 1;
        }
    }
    eprintln!("{section:?}: {accepted}/{} mutants decoded cleanly", budget(iters));
}

#[test]
fn mutated_routes_sidecars_never_panic() {
    mutate_section(0x5711, Section::Routes, 400, |b| {
        decode_clean("routes", b, decode_routes_sidecar).is_some_and(|(routes, _)| {
            let rows = routes_row_count(&routes);
            assert!(routes.threads.iter().all(|&(_, lo, hi)| lo <= hi && hi <= rows));
            decode_clean("routes footer", &routes.parquet_footer_bytes, decode_footer_metadata);
            true
        })
    });
}

#[test]
fn mutated_cols_sidecars_never_panic() {
    mutate_section(0x5712, Section::Cols, 400, |b| {
        decode_clean("cols", b, decode_cols_sidecar).is_some_and(|(cols, _)| {
            assert_eq!(cols.turn_index.len(), cols.start_time_ms.len());
            true
        })
    });
}

#[test]
fn mutated_fts_dictionaries_and_inline_postings_never_panic() {
    mutate_section(0x5713, Section::FtsDict, 400, |b| decode_clean("fts v3", b, decode_fts_v3_dict).is_some());
    // Legacy blobs carry their postings inline, so this also corrupts `decode_inline_refs` input.
    mutate_section(0x5714, Section::FtsLegacy, 400, |b| decode_clean("fts legacy", b, decode_fts_bytes).is_some());
}

#[test]
fn mutated_parquet_footers_never_panic() {
    mutate_section(0x5715, Section::Footer, 600, |b| decode_clean("footer", b, decode_footer_metadata).is_some());
}

#[test]
fn mutated_annotation_batches_never_panic() {
    let mut rng = Rng::new(0x5716);
    let donor = valid_run().section(Section::Routes).to_vec();
    for _ in 0..budget(300) {
        let thread_targets = rng.chance(50);
        let anns = random_annotations(&mut rng, thread_targets);
        let valid = if rng.chance(50) {
            encode_annotations_zstd(&anns, 1).unwrap()
        } else {
            encode_stamped_annotations_zstd(&anns, 1).unwrap()
        };
        let bytes = corrupt(&mut rng, &valid, true, &donor);
        if let Some((decoded, _)) = decode_clean("kannot", &bytes, decode_annotations_zstd) {
            // Anything accepted re-encodes (as v3, which keeps positions) to the same annotations.
            let again = decode_annotations_zstd(&encode_stamped_annotations_zstd(&decoded, 1).unwrap()).unwrap().0;
            assert_eq!((json(&again), positions(&again)), (json(&decoded), positions(&decoded)));
        }
    }
}

/// Replace one random scalar inside `v` (or delete an object key) with a hostile value.
fn mutate_json(rng: &mut Rng, v: &mut Value) {
    fn leaves<'a>(v: &'a mut Value, out: &mut Vec<&'a mut Value>) {
        if !matches!(v, Value::Object(_) | Value::Array(_)) {
            return out.push(v);
        }
        match v {
            Value::Object(m) => m.values_mut().for_each(|c| leaves(c, out)),
            Value::Array(a) => a.iter_mut().for_each(|c| leaves(c, out)),
            _ => {}
        }
    }
    let mut all = Vec::new();
    leaves(v, &mut all);
    let n = all.len();
    let target = all.swap_remove(rng.below(n));
    *target = match rng.below(10) {
        0 => Value::from(u64::MAX),
        1 => Value::from(-1),
        2 => Value::from(0),
        3 => Value::from(1e300),
        4 => Value::from(u64::from(u32::MAX) + 1),
        5 => Value::Null,
        6 => Value::from("A=B="),
        7 => serde_json::json!([]),
        8 => serde_json::json!({}),
        _ => Value::from(rng.next() >> rng.below(64)),
    };
}

#[test]
fn mutated_manifests_never_panic() {
    let mut rng = Rng::new(0x5717);
    for _ in 0..budget(300) {
        let valid = encode_manifest(&random_manifest(&mut rng)).unwrap().to_vec();
        let bytes = match rng.below(4) {
            0 | 1 => {
                let mut v: Value = serde_json::from_slice(&valid).unwrap();
                mutate_json(&mut rng, &mut v);
                serde_json::to_vec(&v).unwrap()
            }
            // Duplicate fields, deep nesting, and unknown future versions.
            2 => match rng.below(3) {
                0 => [&b"{\"version\":1,"[..], &valid[1..]].concat(),
                1 => [&b"{\"x\":"[..], &vec![b'['; 4096], &vec![b']'; 4096], b",", &valid[1..]].concat(),
                _ => String::from_utf8(valid.clone()).unwrap().replacen("\"version\":2", "\"version\":3", 1).into_bytes(),
            },
            _ => corrupt(&mut rng, &valid, false, b"{\"live_runs\":[{\"bits\":\"AAAA\"}]}"),
        };
        if let Some(m) = decode_clean("manifest", &bytes, decode_manifest) {
            assert!((1..=2).contains(&m.version));
            let again = decode_manifest(&encode_manifest(&m).unwrap()).unwrap();
            assert_eq!(json(&again), json(&m));
            for run in &m.live_runs {
                let _ = run.may_contain_trace(TraceId(rng.next().into()));
                let _ = run.may_contain_thread("th-1");
            }
        }
    }
}

#[test]
fn mutated_bloom_filters_never_panic_or_divide_by_zero() {
    let mut rng = Rng::new(0x5718);
    for _ in 0..budget(500) {
        let valid = serde_json::to_vec(&random_bloom(&mut rng)).unwrap();
        let bytes = if rng.chance(25) {
            let k = rng.pick(&[0u64, 1, 255, 256]);
            let bits = rng.pick(&["\"\"", "\"AA==\"", "\"A=A=\"", "\"AA==AAAA\"", "[]", "[1,2,300]", "\"====\""]);
            format!(r#"{{"num_hashes":{k},"bits":{bits}}}"#).into_bytes()
        } else {
            corrupt(&mut rng, &valid, false, b"\"bits\":[255,0]")
        };
        let parsed = decode_clean("bloom", &bytes, |b| {
            serde_json::from_slice::<CompactBloom>(b).map_err(|e| KuraError::CorruptData(e.to_string()))
        });
        if let Some(mut bloom) = parsed {
            let item = rng.next().to_be_bytes();
            let _ = bloom.might_contain_bytes(&item);
            bloom.insert_bytes(&item);
            assert!(bloom.might_contain_bytes(&item), "no false negatives after insert");
        }
    }
}

/// Issue #17: the Bloom frame at the end of `routes`. A frame that decodes is byte-identical to
/// the one written (its checksum covers every byte), so a stored filter can never silently lose
/// bits (a false negative would make trace lookups skip the run). `routes` with a mangled frame
/// still decodes or fails cleanly, and hostile `routes_bloom_len` values never index out of range.
#[test]
fn mutated_bloom_frames_never_panic_or_change_bits() {
    let mut rng = Rng::new(0x5719);
    for _ in 0..budget(150) {
        let n = 1 + rng.below(40);
        let spans = random_spans(&mut rng, n);
        let built = build_run(spans.clone(), RunKind::Wal, |id| format!("runs/{id}.krun"), 1).unwrap();
        let mut run = built.run_ref;
        let routes = &built.object_bytes[run.routes.offset as usize..(run.routes.offset + run.routes.len) as usize];
        let (start, len) = bloom_frame_range(&run).unwrap();
        let frame = &built.object_bytes[start as usize..(start + len) as usize];
        assert!(routes.ends_with(frame));
        let (blooms, _) = decode_bloom_frame(&run.id, frame).unwrap();
        // The checksum binds the run id: the same bytes are not a frame of any other run.
        assert!(decode_bloom_frame(&format!("{}x", run.id), frame).is_err(), "frame accepted for another run");
        for s in &spans {
            assert!(blooms.trace.might_contain_bytes(&s.trace_id.0.to_be_bytes()), "trace false negative");
            assert!(blooms.thread.might_contain_bytes(s.thread_id.0.as_bytes()), "thread false negative");
        }
        let bad = corrupt(&mut rng, frame, false, routes);
        if let Some((b, _)) = decode_clean("bloom frame", &bad, |b| decode_bloom_frame(&run.id, b)) {
            assert_eq!(bad, frame, "a changed Bloom frame was accepted");
            assert_eq!(b.trace.bits, blooms.trace.bits);
        }
        let head = &routes[..routes.len() - frame.len()];
        let mangled = [head, &corrupt(&mut rng, frame, false, routes)[..]].concat();
        let _ = decode_clean("routes + mangled frame", &mangled, decode_routes_sidecar);
        // Searching the end of `routes` for a frame (no `routes_bloom_len`) finds the written one
        // or nothing, never a different filter.
        let tail = &mangled[mangled.len().saturating_sub(64 << 10)..];
        if let Some(Some(b)) = decode_clean("frame search", tail, |t| Ok(find_trailing_bloom_frame(&run.id, t))) {
            assert_eq!((b.trace.bits, b.thread.bits), (blooms.trace.bits.clone(), blooms.thread.bits.clone()));
        }
        assert!(find_trailing_bloom_frame(&run.id, routes).is_some_and(|b| b.trace.bits == blooms.trace.bits));
        assert!(find_trailing_bloom_frame(&run.id, head).is_none());
        let _ = decode_clean("frame + routes", &[frame, head].concat(), decode_routes_sidecar);
        run.routes_bloom_len = *rng.pick(&[0, 1, 7, len as u32 - 1, len as u32 + 1, run.routes.len as u32, u32::MAX]);
        if let Ok((s, l)) = bloom_frame_range(&run) {
            assert!(s + l <= run.object_bytes && l <= run.routes.len, "range {s}+{l} escapes the run");
        }
    }
}

// --- hard caps -----------------------------------------------------------------------------------

#[test]
fn rle_bomb_frames_are_real_zstd() {
    let small = zstd_rle_bomb(3 << 20);
    assert!(small.len() < 128, "{} byte frame", small.len());
    assert_eq!(zstd::stream::decode_all(&small[..]).unwrap(), vec![0u8; 3 << 20]);
}

/// Regression: `decode_annotations_zstd` used `zstd::stream::decode_all`, so a ~32 KiB `.kannot`
/// object expanded to its full declared size (1 GiB here, without bound in general) before the
/// magic check ran.
#[test]
fn annotation_zstd_bomb_is_refused_without_allocating() {
    let bomb = zstd_rle_bomb(MAX_SIDECAR_DECODED_BYTES as u64 + (128 << 10));
    assert!(bomb.len() < 64 << 10);
    let (res, worst) = with_alloc_watch(|| decode_annotations_zstd(&bomb));
    assert_eq!(worst, 0, "allocated {worst} bytes for a {} byte object", bomb.len());
    assert!(matches!(res, Err(KuraError::CorruptData(ref m)) if m.contains("exceeds")), "{res:?}");
    let (_, worst) = with_alloc_watch(|| {
        for s in Section::ALL.into_iter().filter(|s| s.is_zstd()) {
            assert!(!decode_section(s, &bomb), "{s:?} accepted a bomb");
        }
    });
    assert_eq!(worst, 0, "a sidecar decoder inflated the bomb");
}

/// Regression: a skippable frame in front of a bomb hid the bomb's declared size, and an
/// unknown-size frame grew the output `Vec` by doubling past the cap (`read_to_end`).
#[test]
fn zstd_cap_bounds_every_allocation() {
    let hidden = [&SKIPPABLE[..], &zstd_rle_bomb(MAX_SIDECAR_DECODED_BYTES as u64 + 1)].concat();
    let (res, worst) = with_alloc_watch(|| decode_sidecar_zstd_for_test(&hidden));
    assert_eq!(worst, 0, "allocated {worst} bytes before refusing a declared bomb");
    assert!(matches!(res, Err(KuraError::CorruptData(ref m)) if m.contains("exceeds")), "{res:?}");
    let streaming = unknown_size_frame(ALLOC_LIMIT + (32 << 20));
    let (res, worst) = with_alloc_watch(|| decode_zstd_capped(&streaming, "cols", ALLOC_LIMIT));
    assert_eq!(worst, 0, "output capacity grew to {worst} bytes past a {ALLOC_LIMIT} byte cap");
    assert!(matches!(res, Err(KuraError::CorruptData(ref m)) if m.contains("exceeds")), "{res:?}");
}

fn decode_sidecar_zstd_for_test(raw: &[u8]) -> Result<Vec<u8>> {
    crate::sidecar_guard::decode_sidecar_zstd(raw, "cols")
}

/// Regression (open finding from PR #40, now fixed by `parquet_guard`): a footer whose
/// `row_groups` field header declares a bool made `parquet` 55 read a list header out of the
/// next field and pre-allocate ~137 GiB, which aborts the process on Linux.
#[test]
fn parquet_footer_type_confusion_is_refused_without_allocating() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/fuzz/regressions/krun_sidecars/parquet-thrift-footer-type-confusion-alloc");
    let input = std::fs::read(path).unwrap();
    let footer = &input[2..]; // `[section, layer, raw footer...]`, see `harness::krun_sidecars`
    let (res, worst) = with_alloc_watch(|| decode_footer_metadata(footer));
    assert_eq!(worst, 0, "one allocation of {worst} bytes for a {} byte footer", footer.len());
    assert!(matches!(res, Err(KuraError::CorruptData(_))), "{res:?}");
}
