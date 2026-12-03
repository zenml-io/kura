//! Compact, sidecar-backed span references shared by the trajectory query modules.
//!
//! A `CompactSpanRef` addresses one row of a loaded run's `ColsSidecar`; every accessor resolves
//! dictionary ids lazily, so trajectory, step-pattern, and thread queries never read Parquet.

use std::sync::Arc;

use crate::model::SpanPredicate;
use crate::run::{ColsSidecar, RoutesSidecar};

pub(crate) struct LoadedRun {
    pub(crate) cols: Arc<ColsSidecar>,
    pub(crate) routes: Arc<RoutesSidecar>,
    pub(crate) ord_thread_idx: Vec<Option<u32>>,
}

/// Zero-allocation compact span reference (16 bytes vs ~250 bytes of heap `String`s).
#[derive(Copy, Clone, Debug)]
pub(crate) struct CompactSpanRef {
    pub(crate) run_idx: u32,
    pub(crate) ord: u32,
}

impl CompactSpanRef {
    #[inline]
    pub(crate) fn cols<'a>(&self, runs: &'a [LoadedRun]) -> &'a ColsSidecar {
        &runs[self.run_idx as usize].cols
    }

    #[inline]
    pub(crate) fn thread_id<'a>(&self, runs: &'a [LoadedRun]) -> &'a str {
        let lr = &runs[self.run_idx as usize];
        lr.ord_thread_idx
            .get(self.ord as usize)
            .and_then(|opt| *opt)
            .and_then(|ti| lr.routes.threads.get(ti as usize))
            .map(|(s, _, _)| s.as_str())
            .unwrap_or("")
    }

    #[inline]
    pub(crate) fn agent<'a>(&self, runs: &'a [LoadedRun]) -> &'a str {
        let c = self.cols(runs);
        c.agent_dict
            .get(c.agent_ids[self.ord as usize] as usize)
            .map(String::as_str)
            .unwrap_or("")
    }

    #[inline]
    pub(crate) fn status<'a>(&self, runs: &'a [LoadedRun]) -> &'a str {
        let c = self.cols(runs);
        c.status_dict
            .get(c.status_ids[self.ord as usize] as usize)
            .map(String::as_str)
            .unwrap_or("")
    }

    #[inline]
    pub(crate) fn span_type<'a>(&self, runs: &'a [LoadedRun]) -> &'a str {
        let c = self.cols(runs);
        c.span_type_dict
            .get(c.span_type_ids[self.ord as usize] as usize)
            .map(String::as_str)
            .unwrap_or("")
    }

    #[inline]
    pub(crate) fn tool_name<'a>(&self, runs: &'a [LoadedRun]) -> &'a str {
        let c = self.cols(runs);
        c.tool_dict
            .get(c.tool_ids[self.ord as usize] as usize)
            .map(String::as_str)
            .unwrap_or("")
    }

    #[inline]
    pub(crate) fn model<'a>(&self, runs: &'a [LoadedRun]) -> &'a str {
        let c = self.cols(runs);
        c.model_dict
            .get(c.model_ids[self.ord as usize] as usize)
            .map(String::as_str)
            .unwrap_or("")
    }

    #[inline]
    pub(crate) fn name<'a>(&self, runs: &'a [LoadedRun]) -> &'a str {
        let c = self.cols(runs);
        c.name_dict
            .get(c.name_ids[self.ord as usize] as usize)
            .map(String::as_str)
            .unwrap_or("")
    }

    #[inline]
    pub(crate) fn start_time_ms(&self, runs: &[LoadedRun]) -> i64 {
        self.cols(runs).start_time_ms[self.ord as usize]
    }

    #[inline]
    pub(crate) fn duration_ms(&self, runs: &[LoadedRun]) -> i64 {
        self.cols(runs).duration_ms[self.ord as usize]
    }

    #[inline]
    pub(crate) fn input_tokens(&self, runs: &[LoadedRun]) -> i32 {
        self.cols(runs).input_tokens[self.ord as usize]
    }

    #[inline]
    pub(crate) fn output_tokens(&self, runs: &[LoadedRun]) -> i32 {
        self.cols(runs).output_tokens[self.ord as usize]
    }

    #[inline]
    pub(crate) fn cost_usd(&self, runs: &[LoadedRun]) -> f64 {
        self.cols(runs).cost_usd[self.ord as usize]
    }

    #[inline]
    pub(crate) fn tool_io_hash(&self, runs: &[LoadedRun]) -> u64 {
        self.cols(runs).tool_io_hash[self.ord as usize]
    }

    #[inline]
    pub(crate) fn span_hash(&self, runs: &[LoadedRun]) -> u64 {
        self.cols(runs).span_hash[self.ord as usize]
    }

    #[inline]
    pub(crate) fn parent_hash(&self, runs: &[LoadedRun]) -> u64 {
        self.cols(runs).parent_hash[self.ord as usize]
    }
}


/// The span attributes a `SpanPredicate` can test. Implemented for sidecar-backed spans and for
/// plain in-memory steps (tests), so every trajectory matcher shares one predicate evaluator.
pub(crate) trait StepAttrs {
    fn agent(&self) -> &str;
    fn status(&self) -> &str;
    fn span_type(&self) -> &str;
    fn tool_name(&self) -> &str;
    fn model(&self) -> &str;
    fn name(&self) -> &str;
    fn duration_ms(&self) -> i64;
    fn input_tokens(&self) -> i32;
    fn cost_usd(&self) -> f64;
    /// `0` when the span has no tool I/O payload.
    fn tool_io_hash(&self) -> u64;
}

/// One sidecar row viewed through `StepAttrs`.
#[derive(Copy, Clone)]
pub(crate) struct SpanView<'a> {
    pub(crate) runs: &'a [LoadedRun],
    pub(crate) span: CompactSpanRef,
}

impl StepAttrs for SpanView<'_> {
    fn agent(&self) -> &str {
        self.span.agent(self.runs)
    }
    fn status(&self) -> &str {
        self.span.status(self.runs)
    }
    fn span_type(&self) -> &str {
        self.span.span_type(self.runs)
    }
    fn tool_name(&self) -> &str {
        self.span.tool_name(self.runs)
    }
    fn model(&self) -> &str {
        self.span.model(self.runs)
    }
    fn name(&self) -> &str {
        self.span.name(self.runs)
    }
    fn duration_ms(&self) -> i64 {
        self.span.duration_ms(self.runs)
    }
    fn input_tokens(&self) -> i32 {
        self.span.input_tokens(self.runs)
    }
    fn cost_usd(&self) -> f64 {
        self.span.cost_usd(self.runs)
    }
    fn tool_io_hash(&self) -> u64 {
        self.span.tool_io_hash(self.runs)
    }
}

/// Evaluate one `SpanPredicate` (string fields compare ASCII-case-insensitively; all set fields must hold).
pub(crate) fn pred_matches<S: StepAttrs + ?Sized>(s: &S, p: &SpanPredicate) -> bool {
    let eq = |want: &Option<String>, got: &str| want.as_deref().is_none_or(|w| got.eq_ignore_ascii_case(w));
    eq(&p.agent, s.agent())
        && eq(&p.status, s.status())
        && eq(&p.span_type, s.span_type())
        && eq(&p.tool_name, s.tool_name())
        && eq(&p.model, s.model())
        && eq(&p.name, s.name())
        && p.min_duration_ms.is_none_or(|d| s.duration_ms() >= d)
        && p.max_duration_ms.is_none_or(|d| s.duration_ms() <= d)
        && p.min_input_tokens.is_none_or(|t| s.input_tokens() >= t)
        && p.min_cost_usd.is_none_or(|c| s.cost_usd() >= c)
}

pub(crate) fn span_matches_pred(runs: &[LoadedRun], s: CompactSpanRef, p: &SpanPredicate) -> bool {
    pred_matches(&SpanView { runs, span: s }, p)
}

/// Sort key of a span in a trace's **step order**, shared by `POST /v1/traces/query` (step
/// patterns), `POST /v1/traces/diff`, and `POST /v1/traces/variants`: `start_time_ms`, then tree
/// depth (a parent before its children), then `span_hash` (`run::hash_span_id64` of `span_id`).
/// The last key is a hash rather than the raw id so it can be computed from the `cols` sidecar.
#[inline]
pub(crate) fn step_sort_key(start_time_ms: i64, depth: usize, span_hash: u64) -> (i64, usize, u64) {
    (start_time_ms, depth, span_hash)
}
