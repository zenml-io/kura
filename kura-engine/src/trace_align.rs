//! Step-by-step alignment of two trace trajectories (`"align": true` on `POST /v1/traces/diff`).
//!
//! Two runs of the same task rarely have the same number of steps, so comparing step `i` with
//! step `i` reports everything after one inserted call as "different". This module aligns the two
//! step lists with a longest-common-subsequence over **step signatures**
//! (`span_type`, `tool_name`, `name`) and then compares the aligned pairs on their secondary
//! attributes (`status`, tool input/output hash, prompt hash).
//!
//! **Cost bound.** The common signature prefix and suffix are stripped first. The remaining
//! middle is aligned with an exact LCS table when it has at most `max_cells` cells. Larger
//! middles use a band around the length-scaled diagonal sized to stay within `max_cells`
//! (a valid but possibly non-maximal alignment), and if even the narrowest usable band does not
//! fit, the middle is reported as one replaced block. The response says which happened.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};


/// Default DP budget: 4M cells (16 MB of `i32`), exact for middles up to about 2000 x 2000 steps.
pub(crate) const MAX_ALIGN_CELLS: usize = 4_000_000;
/// Maximum number of run-length operations returned in `edit_script`.
pub(crate) const MAX_EDIT_SCRIPT_OPS: usize = 500;

/// Request for `POST /v1/traces/diff` (compare two run trajectories step-by-step).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceDiffRequest {
    pub trace_a: String,
    pub trace_b: String,
    /// Also align the two step lists (LCS over step signatures) and return `alignment`.
    #[serde(default)]
    pub align: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceStepSummary {
    pub step_index: usize,
    /// 1-based step number (`step_index + 1`) in the fixed order of `step_order.rs`.
    pub step: u32,
    pub span_id: String,
    pub agent: String,
    pub name: String,
    pub span_type: String,
    pub tool_name: Option<String>,
    pub status: String,
    pub model: Option<String>,
    pub duration_ms: i64,
    pub input_tokens: i32,
    pub output_tokens: i32,
    pub cost_usd: f64,
    pub tool_io_hash: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceDiffResponse {
    pub trace_a: String,
    pub trace_b: String,
    pub first_divergence_step: Option<usize>,
    pub divergence_reason: Option<String>,
    pub tool_sequence_a: Vec<String>,
    pub tool_sequence_b: Vec<String>,
    pub tools_added: Vec<String>,
    pub tools_removed: Vec<String>,
    pub delta_spans: i64,
    pub delta_duration_ms: i64,
    pub delta_input_tokens: i64,
    pub delta_output_tokens: i64,
    pub delta_cost_usd: f64,
    pub steps_a: Vec<TraceStepSummary>,
    pub steps_b: Vec<TraceStepSummary>,
    /// Present only when the request set `"align": true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alignment: Option<TraceAlignment>,
}

/// One run of the edit script that turns trajectory A into trajectory B.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlignOp {
    /// `equal` (aligned, identical), `changed` (aligned by signature, secondary attributes
    /// differ), `delete` (steps only in A), or `insert` (steps only in B).
    pub op: String,
    /// First step index in A (absent for `insert`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub a_start: Option<usize>,
    /// First step index in B (absent for `delete`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub b_start: Option<usize>,
    /// Number of consecutive steps covered.
    pub len: usize,
    /// For `changed`: which of `status`, `tool_input`, `prompt` differ.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changes: Vec<String>,
}

/// Where two aligned trajectories first stop agreeing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlignDivergence {
    /// Position in A (equals `steps_a` when A ended first).
    pub index_a: usize,
    /// Position in B (equals `steps_b` when B ended first).
    pub index_b: usize,
    /// `missing_step` (A has a step B lacks), `extra_step` (B has a step A lacks),
    /// `different_tool`, `different_step`, `status_changed`, `input_changed`, or `prompt_changed`.
    pub kind: String,
    pub detail: String,
}

/// Result of aligning trajectory A (baseline) with trajectory B.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceAlignment {
    /// `lcs` (exact), `banded_lcs` (bounded, possibly non-maximal), or `prefix_suffix_only`.
    pub algorithm: String,
    /// `true` when the alignment is a true longest common subsequence of step signatures.
    pub exact: bool,
    /// Half-width of the diagonal band used by `banded_lcs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub band: Option<usize>,
    pub steps_a: usize,
    pub steps_b: usize,
    /// Leading aligned steps that are identical in signature, status, tool input, and prompt.
    pub aligned_prefix_len: usize,
    /// Aligned pairs (same signature), whether or not their secondary attributes match.
    pub aligned_steps: usize,
    /// Aligned pairs whose status, tool input, or prompt differ.
    pub changed_steps: usize,
    /// Steps only in A.
    pub deleted_steps: usize,
    /// Steps only in B.
    pub inserted_steps: usize,
    pub first_divergence: Option<AlignDivergence>,
    /// Run-length edit script from A to B, in step order.
    pub edit_script: Vec<AlignOp>,
    /// `true` when `edit_script` was cut at 500 operations (the counts above stay complete).
    pub edit_script_truncated: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Edit {
    Pair,
    Delete,
    Insert,
}

/// Longest-common-subsequence edits for `a` vs `b` inside per-row column ranges `[lo(i), hi(i)]`.
/// `None` when the ranges leave no path from `(0, 0)` to `(n, m)`.
fn lcs_edits(a: &[u32], b: &[u32], range: impl Fn(usize) -> (usize, usize)) -> Option<Vec<Edit>> {
    let (n, m) = (a.len(), b.len());
    let ranges: Vec<(usize, usize)> = (0..=n).map(&range).collect();
    let mut offsets = Vec::with_capacity(n + 2);
    let mut total = 0usize;
    for &(lo, hi) in &ranges {
        offsets.push(total);
        total += hi - lo + 1;
    }
    // table[i][j] = LCS length of a[i..] and b[j..] using in-range cells only; -1 = no path.
    let mut table = vec![-1i32; total];
    let get = |table: &[i32], i: usize, j: usize| -> i32 {
        if i > n {
            return -1;
        }
        let (lo, hi) = ranges[i];
        if j < lo || j > hi { -1 } else { table[offsets[i] + j - lo] }
    };
    for i in (0..=n).rev() {
        let (lo, hi) = ranges[i];
        for j in (lo..=hi).rev() {
            let mut best = if i == n && j == m { 0 } else { -1 };
            if i < n && j < m && a[i] == b[j] {
                let d = get(&table, i + 1, j + 1);
                if d >= 0 {
                    best = best.max(d + 1);
                }
            }
            if i < n {
                best = best.max(get(&table, i + 1, j));
            }
            if j < m {
                best = best.max(get(&table, i, j + 1));
            }
            table[offsets[i] + j - lo] = best;
        }
    }
    if get(&table, 0, 0) < 0 {
        return None;
    }
    let mut edits = Vec::with_capacity(n + m);
    let (mut i, mut j) = (0usize, 0usize);
    while i < n || j < m {
        let here = get(&table, i, j);
        if i < n && j < m && a[i] == b[j] && get(&table, i + 1, j + 1) == here - 1 && here >= 1 {
            edits.push(Edit::Pair);
            i += 1;
            j += 1;
        } else if i < n && get(&table, i + 1, j) == here {
            edits.push(Edit::Delete);
            i += 1;
        } else {
            edits.push(Edit::Insert);
            j += 1;
        }
    }
    Some(edits)
}

type Signature<'s> = (&'s str, Option<&'s str>, &'s str);

/// Intern each step's `(span_type, tool_name, name)` signature to a small id.
fn signatures<'s>(steps: &'s [TraceStepSummary], interner: &mut HashMap<Signature<'s>, u32>) -> Vec<u32> {
    steps
        .iter()
        .map(|s| {
            let next = interner.len() as u32;
            *interner.entry((s.span_type.as_str(), s.tool_name.as_deref(), s.name.as_str())).or_insert(next)
        })
        .collect()
}

/// Align two step lists. `prompts_*` hold one prompt hash per step (`0` = no prompt).
/// `max_cells` bounds the DP table (time and memory) for the non-common middle.
pub(crate) fn align_steps(
    a: &[TraceStepSummary],
    prompts_a: &[u64],
    b: &[TraceStepSummary],
    prompts_b: &[u64],
    max_cells: usize,
) -> TraceAlignment {
    let (n, m) = (a.len(), b.len());
    let mut interner = HashMap::new();
    let sa = signatures(a, &mut interner);
    let sb = signatures(b, &mut interner);

    let prefix = sa.iter().zip(&sb).take_while(|(x, y)| x == y).count();
    let suffix = sa[prefix..]
        .iter()
        .rev()
        .zip(sb[prefix..].iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let (ma, mb) = (&sa[prefix..n - suffix], &sb[prefix..m - suffix]);
    let (mn, mm) = (ma.len(), mb.len());

    let mut algorithm = "lcs";
    let mut band_used = None;
    let middle: Vec<Edit> = if mn == 0 || mm == 0 {
        std::iter::repeat_n(Edit::Delete, mn).chain(std::iter::repeat_n(Edit::Insert, mm)).collect()
    } else if (mn + 1).saturating_mul(mm + 1) <= max_cells {
        lcs_edits(ma, mb, |_| (0, mm)).expect("the full table always has a path")
    } else {
        // Band around the scaled diagonal j = i * mm / mn; it must be wide enough to step from
        // one row's range into the next.
        let band = max_cells / (2 * (mn + 1));
        let needed = mm / mn + 2;
        let center = |i: usize| ((i as u128 * mm as u128) / mn as u128) as usize;
        let banded = (band >= needed)
            .then(|| lcs_edits(ma, mb, |i| (center(i).saturating_sub(band), (center(i) + band).min(mm))))
            .flatten();
        match banded {
            Some(edits) => {
                algorithm = "banded_lcs";
                band_used = Some(band);
                edits
            }
            None => {
                algorithm = "prefix_suffix_only";
                std::iter::repeat_n(Edit::Delete, mn).chain(std::iter::repeat_n(Edit::Insert, mm)).collect()
            }
        }
    };

    let edits = std::iter::repeat_n(Edit::Pair, prefix)
        .chain(middle)
        .chain(std::iter::repeat_n(Edit::Pair, suffix));

    // Fold the edits into run-length operations and classify aligned pairs.
    let mut ops: Vec<AlignOp> = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    let (mut aligned, mut changed, mut deleted, mut inserted) = (0usize, 0usize, 0usize, 0usize);
    for e in edits {
        let (op, changes, a_start, b_start) = match e {
            Edit::Pair => {
                aligned += 1;
                let mut ch = Vec::new();
                if a[i].status != b[j].status {
                    ch.push("status".to_string());
                }
                if a[i].tool_io_hash != b[j].tool_io_hash {
                    ch.push("tool_input".to_string());
                }
                if prompts_a.get(i) != prompts_b.get(j) {
                    ch.push("prompt".to_string());
                }
                changed += usize::from(!ch.is_empty());
                (if ch.is_empty() { "equal" } else { "changed" }, ch, Some(i), Some(j))
            }
            Edit::Delete => {
                deleted += 1;
                ("delete", Vec::new(), Some(i), None)
            }
            Edit::Insert => {
                inserted += 1;
                ("insert", Vec::new(), None, Some(j))
            }
        };
        match ops.last_mut() {
            Some(last) if last.op == op && last.changes == changes => last.len += 1,
            _ => ops.push(AlignOp { op: op.to_string(), a_start, b_start, len: 1, changes }),
        }
        i += usize::from(e != Edit::Insert);
        j += usize::from(e != Edit::Delete);
    }

    let aligned_prefix_len = ops.first().filter(|o| o.op == "equal").map_or(0, |o| o.len);
    let first_divergence = ops.iter().position(|o| o.op != "equal").map(|k| {
        let op = &ops[k];
        let ia = op.a_start.unwrap_or(aligned_prefix_len);
        let ib = op.b_start.unwrap_or(aligned_prefix_len);
        let describe = |s: &TraceStepSummary| match &s.tool_name {
            Some(t) => format!("{} '{}' ({})", s.span_type, t, s.name),
            None => format!("{} ({})", s.span_type, s.name),
        };
        let replaced = op.op == "delete" && ops.get(k + 1).is_some_and(|nx| nx.op == "insert");
        let (kind, detail, index_b) = match op.op.as_str() {
            "changed" => {
                let (x, y) = (&a[ia], &b[ib]);
                if x.status != y.status {
                    ("status_changed", format!("{}: status '{}' in A, '{}' in B", describe(x), x.status, y.status), ib)
                } else if x.tool_io_hash != y.tool_io_hash {
                    ("input_changed", format!("{}: same step, different tool input/output", describe(x)), ib)
                } else {
                    ("prompt_changed", format!("{}: same step, different prompt", describe(x)), ib)
                }
            }
            "delete" if replaced => {
                let ib = ops[k + 1].b_start.unwrap_or(ib);
                let (x, y) = (&a[ia], &b[ib]);
                let both_tools = x.tool_name.is_some() && y.tool_name.is_some() && x.tool_name != y.tool_name;
                let kind = if both_tools && x.span_type == y.span_type { "different_tool" } else { "different_step" };
                (kind, format!("A ran {} where B ran {}", describe(x), describe(y)), ib)
            }
            "delete" => ("missing_step", format!("B is missing {} from A", describe(&a[ia])), ib),
            _ => ("extra_step", format!("B has an extra {}", describe(&b[ib])), ib),
        };
        AlignDivergence { index_a: ia, index_b, kind: kind.to_string(), detail }
    });

    let edit_script_truncated = ops.len() > MAX_EDIT_SCRIPT_OPS;
    ops.truncate(MAX_EDIT_SCRIPT_OPS);
    TraceAlignment {
        algorithm: algorithm.to_string(),
        exact: algorithm == "lcs",
        band: band_used,
        steps_a: n,
        steps_b: m,
        aligned_prefix_len,
        aligned_steps: aligned,
        changed_steps: changed,
        deleted_steps: deleted,
        inserted_steps: inserted,
        first_divergence,
        edit_script: ops,
        edit_script_truncated,
    }
}
