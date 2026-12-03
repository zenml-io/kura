//! Caps on the SQL functions that build large values from small inputs (`--features sql`).
//!
//! DataFusion's memory pool (`--sql-memory-limit-mb`) only counts memory that operators such as
//! sorts, joins and aggregates reserve. A scalar function's output is never counted. So under a
//! 16 MiB limit, `SELECT length(repeat('x', 100000000))` built one 100 MB string, and
//! `range(1, 4000000)` one 32 MB list, and the process grew by that much per query.
//!
//! Each session therefore replaces seven such functions with a wrapper ([`Bounded`]) that works
//! out, from the arguments alone and before calling the real function, how large the result will
//! be, and refuses the call (a `400`) when it is too large:
//!
//! | function | result size worked out as |
//! |---|---|
//! | `repeat(s, n)` | `bytes(s) * n` |
//! | `lpad` / `rpad(s, n [, fill])` | `bytes(s) + n * (1, or 4 when fill is not ASCII)` |
//! | `range` / `generate_series(..)` (the scalar, list-returning forms) | `(stop - start) / step + 1` elements |
//! | `array_repeat(x, n)` | `n` elements of `x`'s size |
//! | `array_resize(list, n [, x])` | `n` elements of the list's element size |
//!
//! Limits: one value at most [`MAX_CELL_BYTES`] bytes and (lists) [`MAX_ELEMENTS`] elements; one
//! call over a batch of rows at most `--sql-memory-limit-mb / MAX_GENERATOR_CALLS` bytes (between
//! 1 and 16 MiB); and `sql_guard.rs` allows at most [`MAX_GENERATOR_CALLS`] calls per query, so
//! everything these functions build at once stays within about the memory limit. Constant calls
//! (`repeat('x', 100000000)`, folded while planning) and per-row calls (`range(1, v + 300000)`)
//! go through the same check. The table functions `generate_series(...)` / `range(...)` in `FROM`
//! stream rows in batches and are not affected.

use std::any::Any;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array};
use arrow::datatypes::{DataType, FieldRef, IntervalMonthDayNanoType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
};
use datafusion::prelude::SessionContext;

/// Largest value (string or list) one generator call may build for one row.
pub(crate) const MAX_CELL_BYTES: usize = 1024 * 1024;
/// Most elements one generated list may hold; longer sequences belong in the
/// `generate_series(...)` table function, which streams.
pub(crate) const MAX_ELEMENTS: usize = 10_000;
/// Most generator calls one query may contain (checked by `sql_guard.rs`).
pub(crate) const MAX_GENERATOR_CALLS: usize = 16;

const DAY_NS: i128 = 86_400_000_000_000;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Repeat,
    Pad,
    Range,
    ArrayRepeat,
    ArrayResize,
}

const GENERATORS: [(&str, Kind); 7] = [
    ("repeat", Kind::Repeat),
    ("lpad", Kind::Pad),
    ("rpad", Kind::Pad),
    ("range", Kind::Range),
    ("generate_series", Kind::Range),
    ("array_repeat", Kind::ArrayRepeat),
    ("array_resize", Kind::ArrayResize),
];

/// True for every name (and alias) of a capped function.
pub(crate) fn is_generator(name: &str) -> bool {
    GENERATORS.iter().any(|(n, _)| *n == name) || matches!(name, "list_repeat" | "list_resize")
}

/// Replace the session's generator functions with capped wrappers. `memory_limit` is the query's
/// memory pool size in bytes.
pub(crate) fn register_bounded(ctx: &SessionContext, memory_limit: usize) -> DfResult<()> {
    let per_call = (memory_limit / MAX_GENERATOR_CALLS).clamp(MAX_CELL_BYTES, 16 * MAX_CELL_BYTES);
    for (name, kind) in GENERATORS {
        let inner = ctx.udf(name)?.inner().clone();
        ctx.register_udf(ScalarUDF::new_from_impl(Bounded { inner, kind, per_call }));
    }
    Ok(())
}

/// A generator function that refuses calls whose result would pass the caps (module docs).
#[derive(Debug)]
struct Bounded {
    inner: Arc<dyn ScalarUDFImpl>,
    kind: Kind,
    per_call: usize,
}

impl ScalarUDFImpl for Bounded {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn display_name(&self, args: &[Expr]) -> DfResult<String> {
        self.inner.display_name(args)
    }
    fn schema_name(&self, args: &[Expr]) -> DfResult<String> {
        self.inner.schema_name(args)
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        self.inner.return_type(arg_types)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> DfResult<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        check(self.name(), self.kind, &args.args, self.per_call)?;
        self.inner.invoke_with_args(args)
    }
}

fn limit_err(msg: String) -> DataFusionError {
    DataFusionError::Execution(format!("kura SQL limit: {msg}"))
}

/// Arguments as arrays (a constant becomes a 1-element array) and the number of result values:
/// 1 when every argument is a constant, else the batch's row count.
fn arrays(args: &[ColumnarValue]) -> DfResult<(Vec<ArrayRef>, usize)> {
    let rows = args.iter().filter_map(|a| if let ColumnarValue::Array(x) = a { Some(x.len()) } else { None }).max().unwrap_or(1);
    let arrays = args
        .iter()
        .map(|a| match a {
            ColumnarValue::Array(x) => Ok(x.clone()),
            ColumnarValue::Scalar(s) => s.to_array_of_size(1),
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok((arrays, rows))
}

/// Row `i` of `a`, where a 1-element array stands for a constant.
fn idx(a: &ArrayRef, i: usize) -> usize {
    if a.len() == 1 { 0 } else { i }
}

/// `a` as Int64 (NULL and out-of-range values read as 0).
fn ints(a: &ArrayRef) -> DfResult<Int64Array> {
    Ok(arrow::compute::cast(a, &DataType::Int64)?.as_primitive::<arrow::datatypes::Int64Type>().clone())
}

fn int_at(a: &Int64Array, i: usize) -> i128 {
    let j = if a.len() == 1 { 0 } else { i };
    if a.is_null(j) { 0 } else { i128::from(a.value(j)) }
}

/// The string at row `i` of `a`, if `a` holds text.
fn str_at(a: &ArrayRef, i: usize) -> Option<&str> {
    let i = idx(a, i);
    if a.is_null(i) {
        return None;
    }
    match a.data_type() {
        DataType::Utf8 => Some(a.as_string::<i32>().value(i)),
        DataType::LargeUtf8 => Some(a.as_string::<i64>().value(i)),
        DataType::Utf8View => Some(a.as_string_view().value(i)),
        _ => None,
    }
}

/// Average bytes per row of `a` (at least 1).
fn row_bytes(a: &ArrayRef) -> i128 {
    (a.get_array_memory_size() / a.len().max(1)).max(1) as i128
}

/// Average bytes per element of the list array `a` (at least 8).
fn element_bytes(a: &ArrayRef) -> i128 {
    let values = match a.data_type() {
        DataType::List(_) => a.as_list::<i32>().values().clone(),
        DataType::LargeList(_) => a.as_list::<i64>().values().clone(),
        DataType::FixedSizeList(..) => a.as_fixed_size_list().values().clone(),
        _ => return 8,
    };
    row_bytes(&values).max(8)
}

/// `range` / `generate_series` arguments, converted once per call: start/stop (and an integer
/// step) as Int64, and the interval step of the date and timestamp forms.
struct RangeArgs {
    ints: Vec<Int64Array>,
    interval: Option<ArrayRef>,
    date: bool,
}

impl RangeArgs {
    fn new(a: &[ArrayRef]) -> DfResult<Self> {
        let first = a.first().map(|x| x.data_type().clone());
        let temporal = matches!(first, Some(DataType::Date32 | DataType::Timestamp(..)));
        let n = if temporal { 2 } else { a.len() };
        let ints = a.iter().take(n).map(ints).collect::<DfResult<_>>()?;
        let interval = if temporal { a.get(2).filter(|s| matches!(s.data_type(), DataType::Interval(_))).cloned() } else { None };
        Ok(Self { ints, interval, date: matches!(first, Some(DataType::Date32)) })
    }

    /// Elements for row `i`, never fewer than the real function builds.
    fn len(&self, i: usize) -> DfResult<i128> {
        let (start, stop, step) = match (self.ints.as_slice(), &self.interval) {
            ([stop], None) => (0, int_at(stop, i), 1),
            ([start, stop], None) => (int_at(start, i), int_at(stop, i), 1),
            ([start, stop, step, ..], None) => (int_at(start, i), int_at(stop, i), int_at(step, i)),
            ([start, stop], Some(iv)) => (int_at(start, i), int_at(stop, i), self.interval_step(iv, i)?),
            _ => return Ok(0),
        };
        Ok((stop - start).abs() / step.abs().max(1) + 1)
    }

    /// An interval step in the unit of start/stop (days for dates, nanoseconds for timestamps),
    /// counting a month as 28 days so it is never longer than the real step.
    fn interval_step(&self, iv: &ArrayRef, i: usize) -> DfResult<i128> {
        let j = idx(iv, i);
        if iv.is_null(j) {
            return Ok(1);
        }
        let (m, d, ns) = IntervalMonthDayNanoType::to_parts(iv.as_primitive::<IntervalMonthDayNanoType>().value(j));
        let (m, d, ns) = (i128::from(m), i128::from(d), i128::from(ns));
        let signs = [m.signum(), d.signum(), ns.signum()];
        if signs.contains(&1) && signs.contains(&-1) {
            return Err(limit_err("range/generate_series steps must not mix positive and negative interval parts".into()));
        }
        Ok(if self.date { m * 28 + d } else { (m * 28 + d) * DAY_NS + ns })
    }
}

/// Refuse a call whose result passes the caps (module docs).
fn check(name: &str, kind: Kind, args: &[ColumnarValue], per_call: usize) -> DfResult<()> {
    let (a, rows) = arrays(args)?;
    let arg = |k: usize| a.get(k).ok_or_else(|| DataFusionError::Execution(format!("{name}: missing argument {}", k + 1)));
    let counts: Option<Int64Array> = match kind {
        Kind::Repeat | Kind::Pad | Kind::ArrayRepeat | Kind::ArrayResize => Some(ints(arg(1)?)?),
        Kind::Range => None,
    };
    let range = match kind {
        Kind::Range => Some(RangeArgs::new(&a)?),
        _ => None,
    };
    let mut total: i128 = 0;
    for i in 0..rows {
        let n = counts.as_ref().map_or(0, |c| int_at(c, i).max(0));
        let (elements, bytes) = match kind {
            Kind::Repeat => (None, str_at(arg(0)?, i).map_or(0, str::len) as i128 * n),
            Kind::Pad => {
                let fill = match a.get(2) {
                    Some(f) => str_at(f, i).map_or(1, |s| if s.is_ascii() { 1 } else { 4 }),
                    None => 1,
                };
                (None, str_at(arg(0)?, i).map_or(0, str::len) as i128 + n * fill)
            }
            Kind::Range => {
                let len = range.as_ref().map_or(Ok(0), |r| r.len(i))?;
                (Some(len), len * 8)
            }
            Kind::ArrayRepeat => (Some(n), n * row_bytes(arg(0)?)),
            Kind::ArrayResize => {
                let value = a.get(2).map_or(8, row_bytes);
                (Some(n), n * element_bytes(arg(0)?).max(value))
            }
        };
        if let Some(e) = elements.filter(|&e| e > MAX_ELEMENTS as i128) {
            return Err(limit_err(format!(
                "{name} would build a list of {e} elements; each generated list may hold at most {MAX_ELEMENTS} (use the generate_series(...) table function in FROM for long sequences)"
            )));
        }
        if bytes > MAX_CELL_BYTES as i128 {
            return Err(limit_err(format!("{name} would build a {bytes}-byte value; each generated value may be at most {MAX_CELL_BYTES} bytes")));
        }
        total += bytes;
        if total > per_call as i128 {
            return Err(limit_err(format!(
                "{name} would build more than {per_call} bytes for one batch of rows (the limit is --sql-memory-limit-mb / {MAX_GENERATOR_CALLS}); filter rows first or build shorter values"
            )));
        }
    }
    Ok(())
}
