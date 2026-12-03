//! Annotation `.kannot` codec and the commit-order "latest wins" rule.
//!
//! Every annotation has a commit position `(commit_gen, batch_index)`:
//! - `commit_gen` is the `CURRENT` generation whose CAS published the `POST /v1/annotations`
//!   batch. The object is uploaded before that CAS (and the CAS may retry at a higher generation),
//!   so the object bytes cannot know it: `Catalog::publish_annotations` writes it into the batch's
//!   `AnnotationRunRef`, and `load_all_annotations` copies it onto every record of that batch.
//! - `batch_index` is the record's 0-based index inside the batch it was posted in.
//!
//! Compaction and GDPR rewrites write `.kannot` v3 objects that store each record's position
//! explicitly, so a merged object keeps the positions of the batches it came from and merging the
//! same records in any order, any number of times, picks the same winners.
//!
//! Records written before positions existed (v1/v2 objects under a ref without `commit_gen`) get
//! `commit_gen = 0`. They sort before every positioned record, and among themselves by
//! `(created_at_ms, batch_index, id)`, so legacy data stays deterministic too.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::mem::size_of;
use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::catalog::{AnnotationRunRef, Manifest};
use crate::model::{Annotation, KuraError, Result};
use crate::store::RunIo;

/// Raw batches whose items all target a trace or span (readable by every Kura version).
const ANNOT_V1_MAGIC: &[u8; 8] = b"KRAN\x00\x01\x00\x00";
/// Raw batches with at least one thread-targeted item.
const ANNOT_V2_MAGIC: &[u8; 8] = b"KRAN\x00\x02\x00\x00";
/// Compaction/GDPR rewrites: v2 records plus each record's explicit commit position.
const ANNOT_V3_MAGIC: &[u8; 8] = b"KRAN\x00\x03\x00\x00";

#[derive(Serialize, Deserialize)]
struct RecordV1 {
    id: String,
    trace_id: String,
    span_id: Option<String>,
    key: String,
    score: Option<f64>,
    label: Option<String>,
    comment: Option<String>,
    source: String,
    created_at_ms: i64,
}

/// The `Annotation` field layout before commit positions existed. Frozen: bincode is positional,
/// so every v2 object ever written decodes with exactly these fields in exactly this order.
#[derive(Serialize, Deserialize)]
struct RecordV2 {
    id: String,
    trace_id: Option<String>,
    span_id: Option<String>,
    thread_id: Option<String>,
    key: String,
    score: Option<f64>,
    label: Option<String>,
    comment: Option<String>,
    source: String,
    created_at_ms: i64,
}

#[derive(Serialize, Deserialize)]
struct RecordV3 {
    rec: RecordV2,
    commit_gen: u64,
    batch_index: u32,
}

impl From<&Annotation> for RecordV2 {
    fn from(a: &Annotation) -> Self {
        Self {
            id: a.id.clone(),
            trace_id: a.trace_id.clone(),
            span_id: a.span_id.clone(),
            thread_id: a.thread_id.clone(),
            key: a.key.clone(),
            score: a.score,
            label: a.label.clone(),
            comment: a.comment.clone(),
            source: a.source.clone(),
            created_at_ms: a.created_at_ms,
        }
    }
}

impl RecordV2 {
    fn into_annotation(self, commit_gen: u64, batch_index: u32) -> Annotation {
        Annotation {
            id: self.id,
            trace_id: self.trace_id,
            span_id: self.span_id,
            thread_id: self.thread_id,
            key: self.key,
            score: self.score,
            label: self.label,
            comment: self.comment,
            source: self.source,
            created_at_ms: self.created_at_ms,
            commit_gen,
            batch_index,
        }
    }
}

fn index_u32(i: usize) -> u32 {
    u32::try_from(i).unwrap_or(u32::MAX)
}

fn frame_and_compress(magic: &[u8; 8], payload: &[u8], zstd_level: i32) -> Result<Bytes> {
    let mut framed = Vec::with_capacity(magic.len() + payload.len());
    framed.extend_from_slice(magic);
    framed.extend_from_slice(payload);
    let compressed = zstd::bulk::compress(&framed, zstd_level)
        .map_err(|e| KuraError::Internal(format!("annotations zstd encode: {e}")))?;
    Ok(Bytes::from(compressed))
}

/// Encode one raw `POST /v1/annotations` batch. Positions are implicit: the record's index in
/// the object is its `batch_index`, and `commit_gen` comes from the `AnnotationRunRef` once the
/// batch commits. Emits v1 whenever no item targets a thread, so older replicas keep reading
/// trace-only batches during rolling upgrades.
pub(crate) fn encode_annotations_zstd(anns: &[Annotation], zstd_level: i32) -> Result<Bytes> {
    let all_v1_compatible = anns
        .iter()
        .all(|a| a.trace_id.is_some() && a.thread_id.is_none());
    if all_v1_compatible {
        let v1: Vec<RecordV1> = anns
            .iter()
            .map(|a| RecordV1 {
                id: a.id.clone(),
                trace_id: a.trace_id.clone().unwrap_or_default(),
                span_id: a.span_id.clone(),
                key: a.key.clone(),
                score: a.score,
                label: a.label.clone(),
                comment: a.comment.clone(),
                source: a.source.clone(),
                created_at_ms: a.created_at_ms,
            })
            .collect();
        let p = bincode::serialize(&v1)
            .map_err(|e| KuraError::Internal(format!("annotations v1 bincode encode: {e}")))?;
        return frame_and_compress(ANNOT_V1_MAGIC, &p, zstd_level);
    }
    let v2: Vec<RecordV2> = anns.iter().map(RecordV2::from).collect();
    let p = bincode::serialize(&v2)
        .map_err(|e| KuraError::Internal(format!("annotations v2 bincode encode: {e}")))?;
    frame_and_compress(ANNOT_V2_MAGIC, &p, zstd_level)
}

/// Encode records that already carry their final commit positions (compaction output, GDPR
/// rewrites) as v3, storing each record's `(commit_gen, batch_index)` explicitly.
pub(crate) fn encode_stamped_annotations_zstd(anns: &[Annotation], zstd_level: i32) -> Result<Bytes> {
    let v3: Vec<RecordV3> = anns
        .iter()
        .map(|a| RecordV3 { rec: RecordV2::from(a), commit_gen: a.commit_gen, batch_index: a.batch_index })
        .collect();
    let p = bincode::serialize(&v3)
        .map_err(|e| KuraError::Internal(format!("annotations v3 bincode encode: {e}")))?;
    frame_and_compress(ANNOT_V3_MAGIC, &p, zstd_level)
}

struct DecodedAnnotations {
    anns: Vec<Annotation>,
    /// `true` for v3 objects (each record already carries its persisted `(commit_gen, batch_index)`),
    /// `false` for raw v1/v2 batches whose positions come from the manifest.
    stamped: bool,
}

fn decode_annotations_zstd_inner(raw: &[u8]) -> Result<(DecodedAnnotations, usize)> {
    let dec = crate::sidecar_guard::decode_sidecar_zstd(raw, "annotations")?;
    let weight = dec.len().saturating_mul(2);
    if let Some(body) = dec.strip_prefix(ANNOT_V3_MAGIC) {
        let recs: Vec<RecordV3> = bincode::deserialize(body)
            .map_err(|e| KuraError::CorruptData(format!("annotations v3 bincode decode: {e}")))?;
        let anns = recs
            .into_iter()
            .map(|r| r.rec.into_annotation(r.commit_gen, r.batch_index))
            .collect();
        return Ok((DecodedAnnotations { anns, stamped: true }, weight));
    }
    if let Some(body) = dec.strip_prefix(ANNOT_V2_MAGIC) {
        let recs: Vec<RecordV2> = bincode::deserialize(body)
            .map_err(|e| KuraError::CorruptData(format!("annotations v2 bincode decode: {e}")))?;
        let anns = recs
            .into_iter()
            .enumerate()
            .map(|(i, r)| r.into_annotation(0, index_u32(i)))
            .collect();
        return Ok((DecodedAnnotations { anns, stamped: false }, weight));
    }
    if let Some(body) = dec.strip_prefix(ANNOT_V1_MAGIC) {
        let recs: Vec<RecordV1> = bincode::deserialize(body)
            .map_err(|e| KuraError::CorruptData(format!("annotations v1 bincode decode: {e}")))?;
        let anns = recs
            .into_iter()
            .enumerate()
            .map(|(i, a)| Annotation {
                id: a.id,
                trace_id: (!a.trace_id.is_empty()).then_some(a.trace_id),
                span_id: a.span_id,
                thread_id: None,
                key: a.key,
                score: a.score,
                label: a.label,
                comment: a.comment,
                source: a.source,
                created_at_ms: a.created_at_ms,
                commit_gen: 0,
                batch_index: index_u32(i),
            })
            .collect();
        return Ok((DecodedAnnotations { anns, stamped: false }, weight));
    }
    Err(KuraError::CorruptData(
        "annotations missing KRAN v1/v2/v3 magic".into(),
    ))
}

/// Decode any `.kannot` version. v1/v2 records come back with `commit_gen = 0` and their index
/// in the object as `batch_index`; `load_all_annotations` then applies the ref's `commit_gen`
/// (or preserves legacy manifest order across pre-#19 v1/v2 batches).
#[cfg(any(test, feature = "fuzzing"))]
pub(crate) fn decode_annotations_zstd(raw: &[u8]) -> Result<(Vec<Annotation>, usize)> {
    let (decoded, weight) = decode_annotations_zstd_inner(raw)?;
    Ok((decoded.anns, weight))
}

/// Copy a raw batch's committed generation onto its records. Records that already carry a
/// position (v3) keep it.
pub(crate) fn apply_commit_gen(batch: &mut [Annotation], ann_ref: &AnnotationRunRef) {
    if let Some(g) = ann_ref.commit_gen {
        for a in batch.iter_mut().filter(|a| a.commit_gen == 0) {
            a.commit_gen = g;
        }
    }
}

/// Load all live annotations from immutable `.kannot` objects through `RunIo`'s RAM + NVMe cache,
/// with each record's commit position resolved. Uncompacted legacy pre-#19 v1/v2 objects
/// (`commit_gen = None` and not v3) receive a monotonic sequence across `manifest.annotation_runs`
/// so upgrading preserves pre-#19 manifest-order tie-breaks for same-millisecond batches before
/// and after v3 compaction.
pub(crate) async fn load_all_annotations(io: &RunIo, manifest: &Manifest) -> Result<Vec<Annotation>> {
    let mut out = Vec::new();
    let mut legacy_seq: u32 = 0;
    for ann_ref in &manifest.annotation_runs {
        let batch: Arc<DecodedAnnotations> = io
            .get_decoded_cached(
                &ann_ref.object_key,
                0,
                ann_ref.object_bytes,
                decode_annotations_zstd_inner,
            )
            .await?;
        // After the cache, so a warm entry is still checked against this `CURRENT`'s count.
        crate::sidecar_guard::check_count("annotations batch", batch.anns.len(), u64::from(ann_ref.count))?;
        let start = out.len();
        out.extend(batch.anns.iter().cloned());
        if ann_ref.commit_gen.is_some() {
            apply_commit_gen(&mut out[start..], ann_ref);
        } else if batch.stamped {
            for a in &out[start..] {
                if a.commit_gen == 0 {
                    legacy_seq = legacy_seq.max(a.batch_index.saturating_add(1));
                }
            }
        } else {
            for a in &mut out[start..] {
                if a.commit_gen == 0 {
                    a.batch_index = legacy_seq;
                    legacy_seq = legacy_seq.saturating_add(1);
                }
            }
        }
    }
    Ok(out)
}

/// Largest uncompressed v3 body one compaction or GDPR rewrite object may hold: half of what
/// `decode_sidecar_zstd` accepts, so every object a rewrite publishes stays readable.
pub(crate) const MAX_STAMPED_OBJECT_BYTES: u64 = (crate::sidecar_guard::MAX_SIDECAR_DECODED_BYTES / 2) as u64;

/// Build the v3 objects and their `AnnotationRunRef`s for a compaction or GDPR rewrite: one
/// object normally, more when the surviving annotations would encode past
/// [`MAX_STAMPED_OBJECT_BYTES`]. Records keep their positions, so the split changes no winner.
pub(crate) fn stamped_annotation_batches(
    io: &RunIo,
    anns: &[Annotation],
    zstd_level: i32,
    now_ms: i64,
) -> Result<Vec<(AnnotationRunRef, Bytes)>> {
    stamped_batches_with_limit(io, anns, zstd_level, now_ms, MAX_STAMPED_OBJECT_BYTES)
}

pub(crate) fn stamped_batches_with_limit(
    io: &RunIo,
    anns: &[Annotation],
    zstd_level: i32,
    now_ms: i64,
    max_object_bytes: u64,
) -> Result<Vec<(AnnotationRunRef, Bytes)>> {
    chunk_by_encoded_size(anns, max_object_bytes)?
        .into_iter()
        .map(|chunk| stamped_annotation_batch(io, chunk, zstd_level, now_ms))
        .collect()
}

/// Split `anns` into runs whose framed v3 encoding (magic, bincode length prefix, records) stays
/// within `max_bytes`. A single record larger than that still gets an object of its own.
fn chunk_by_encoded_size(anns: &[Annotation], max_bytes: u64) -> Result<Vec<&[Annotation]>> {
    const OVERHEAD: u64 = (ANNOT_V3_MAGIC.len() + size_of::<u64>()) as u64;
    let (mut chunks, mut start, mut size) = (Vec::new(), 0, OVERHEAD);
    for (i, a) in anns.iter().enumerate() {
        let rec = RecordV3 { rec: RecordV2::from(a), commit_gen: a.commit_gen, batch_index: a.batch_index };
        let rec_bytes = bincode::serialized_size(&rec)
            .map_err(|e| KuraError::Internal(format!("annotations v3 size: {e}")))?;
        if i > start && size.saturating_add(rec_bytes) > max_bytes {
            chunks.push(&anns[start..i]);
            (start, size) = (i, OVERHEAD);
        }
        size = size.saturating_add(rec_bytes);
    }
    if start < anns.len() {
        chunks.push(&anns[start..]);
    }
    Ok(chunks)
}

/// Build one v3 object and its `AnnotationRunRef`. The ref has no `commit_gen`: every record
/// already carries its own position.
fn stamped_annotation_batch(
    io: &RunIo,
    anns: &[Annotation],
    zstd_level: i32,
    now_ms: i64,
) -> Result<(AnnotationRunRef, Bytes)> {
    let id = Ulid::new().to_string();
    let object_key = io.prefixed_key(&format!("annotations/{id}.kannot"));
    let bytes = encode_stamped_annotations_zstd(anns, zstd_level)?;
    let ann_ref = AnnotationRunRef {
        id,
        object_key,
        object_bytes: bytes.len() as u64,
        count: u32::try_from(anns.len()).unwrap_or(u32::MAX),
        created_at_ms: now_ms,
        commit_gen: None,
    };
    Ok((ann_ref, bytes))
}

/// Total order deciding which annotation is "later". Positioned records compare by
/// `(commit_gen, batch_index)` only, never by the writer's clock. Legacy records
/// (`commit_gen = 0`) fall back to `(created_at_ms, batch_index)`. `id` breaks any remaining tie
/// so the order never depends on input order.
pub(crate) fn commit_order_key(a: &Annotation) -> (u64, i64, u32, &str) {
    let legacy_ts = if a.commit_gen == 0 { a.created_at_ms } else { 0 };
    (a.commit_gen, legacy_ts, a.batch_index, a.id.as_str())
}

/// What makes two annotations "the same thing": target, key and source, with `key` and
/// `source` compared case-insensitively. Different sources never replace each other.
type Identity = (Option<String>, Option<String>, Option<String>, String, String);

fn identity(a: &Annotation) -> Identity {
    (
        a.trace_id.clone(),
        a.span_id.clone(),
        a.thread_id.clone(),
        a.key.to_ascii_lowercase(),
        a.source.to_ascii_lowercase(),
    )
}

/// Keep the latest annotation (by `commit_order_key`) per `(target, key, source)` and return the
/// winners sorted oldest to newest commit. The result depends only on the set of input records,
/// not on their order or on how often a record appears, so it is the same before and after any
/// number of compactions merged in any order.
pub(crate) fn effective_annotations(raw: &[Annotation]) -> Vec<Annotation> {
    let mut latest: HashMap<Identity, &Annotation> = HashMap::with_capacity(raw.len());
    for a in raw {
        match latest.entry(identity(a)) {
            Entry::Occupied(mut e) => {
                if commit_order_key(a) > commit_order_key(e.get()) {
                    e.insert(a);
                }
            }
            Entry::Vacant(e) => {
                e.insert(a);
            }
        }
    }
    let mut out: Vec<Annotation> = latest.into_values().cloned().collect();
    out.sort_by(|x, y| commit_order_key(x).cmp(&commit_order_key(y)));
    out
}
