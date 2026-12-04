//! Unit tests for promoted attributes: the `--promote-attr` spec, the canonical JSON lookup, the
//! `attr.<path>:<cmp><number>` parser, the `cols` v4 codec (round trip and corrupt input), and
//! the typed Parquet columns.

use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::DataType;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};

use crate::attr_cmp::NumCmp;
use crate::fuzz_tests::{budget, Rng};
use crate::model::KuraError;
use crate::promoted_attrs::{
    extract, frame_cols_v4, lookup, lookup_number, PromotedAttr, PromotedAttrs, PromotedCols, PromotedColumn,
    PromotedType,
};
use crate::promoted_engine_tests::{random_spans, LAT};
use crate::run::{build_cols_sidecar, build_run, build_run_with, decode_cols_sidecar, record_batch_to_spans, RunKind};
use crate::search::{parse_query, Expr};
use crate::storage_fuzz_tests::{corrupt, decode_clean};

#[test]
fn spec_parses_typed_list_and_rejects_bad_input() {
    let p = PromotedAttrs::parse(" Retrieval.Latency_MS:F64 , customer.id:string,flag:bool,n:i64 ").unwrap();
    let got: Vec<(&str, PromotedType)> = p.iter().map(|a| (a.path.as_str(), a.ty)).collect();
    assert_eq!(
        got,
        [("retrieval.latency_ms", PromotedType::F64), ("customer.id", PromotedType::String), ("flag", PromotedType::Bool), ("n", PromotedType::I64)]
    );
    assert!(PromotedAttrs::parse("").unwrap().is_empty());
    for bad in ["nocolon", "a:float", "a..b:f64", ".a:f64", "a b:f64", "a:f64,a:i64", "a\"b:f64", "a:b:f64"] {
        assert!(matches!(PromotedAttrs::parse(bad), Err(KuraError::InvalidInput(_))), "{bad}");
    }
    let many: Vec<String> = (0..33).map(|i| format!("a{i}:f64")).collect();
    assert!(PromotedAttrs::parse(&many.join(",")).is_err());
    let json = serde_json::to_string(&p).unwrap();
    assert_eq!(serde_json::from_str::<PromotedAttrs>(&json).unwrap(), p, "Config round-trips through serde");
    assert!(serde_json::from_str::<PromotedAttrs>(r#"[{"path": "a'\"b", "ty": "f64"}]"#).is_err(), "serde validates paths");
}

#[test]
fn lookup_resolves_flat_nested_and_mixed_case_scalars_only() {
    let v = |s: &str| -> Value { serde_json::from_str(s).unwrap() };
    let num = |s: &str| lookup(&v(s), LAT).and_then(Value::as_f64);
    assert_eq!(num(r#"{"retrieval.latency_ms": 5}"#), Some(5.0));
    assert_eq!(num(r#"{"retrieval": {"latency_ms": 6.5}}"#), Some(6.5));
    assert_eq!(num(r#"{"Retrieval": {"LATENCY_MS": -7}}"#), Some(-7.0));
    assert_eq!(num(r#"{"retrieval.latency": {"ms": 8}}"#), None, "path splits only where keys end");
    assert_eq!(num(r#"{"retrieval": {"latency.ms": 9}}"#), None);
    for none in [r#"{"retrieval.latency_ms": null}"#, r#"{"retrieval.latency_ms": [1]}"#, r#"{"retrieval.latency_ms": {"x": 1}}"#, "[1]", "5"] {
        assert_eq!(num(none), None, "{none}");
    }
    assert_eq!(lookup(&v(r#"{"retrieval.latency_ms": "slow"}"#), LAT), Some(&json!("slow")));
    assert_eq!(lookup(&v(r#"{"_events": {"retrieval.latency_ms": 1}}"#), "_events.retrieval.latency_ms"), None);
    // Two keys reaching one path: the first in key order wins ("retrieval" < "retrieval.latency_ms").
    assert_eq!(num(r#"{"retrieval.latency_ms": 1, "retrieval": {"latency_ms": 2}}"#), Some(2.0));
    assert_eq!(num(r#"{"retrieval": {"other": 1}, "retrieval.latency_ms": 3}"#), Some(3.0), "a dead-end branch keeps searching");

    assert_eq!(lookup_number(r#"{"retrieval.latency_ms": 12}"#, LAT), Some(12.0));
    assert_eq!(lookup_number("not json", LAT), None);
    assert_eq!(lookup_number(r#"{"retrieval.latency\u005fms": 13}"#, LAT), Some(13.0), "escaped keys skip the text pre-check");
    assert_eq!(lookup_number(r#"{"other": 1}"#, LAT), None);
}

#[test]
fn attr_clause_parses_numeric_comparisons_and_keeps_text_equality() {
    let cmp = |q: &str| match parse_query(q, 0).unwrap() {
        Expr::AttrCmp { path_lower, op, value } => Some((path_lower, op, value)),
        _ => None,
    };
    assert_eq!(cmp("attr.retrieval.latency_ms:>500"), Some((LAT.into(), NumCmp::Gt, 500.0)));
    assert_eq!(cmp("attr.Retrieval.Latency_MS:>=1.5e2"), Some((LAT.into(), NumCmp::Gte, 150.0)));
    assert_eq!(cmp("attr.x:<-3"), Some(("x".into(), NumCmp::Lt, -3.0)));
    assert_eq!(cmp("attr.x:<=0"), Some(("x".into(), NumCmp::Lte, 0.0)));
    assert_eq!(cmp("attr.x:=7"), Some(("x".into(), NumCmp::Eq, 7.0)));
    assert_eq!(cmp("attr.x:!=7"), Some(("x".into(), NumCmp::Ne, 7.0)));
    for text in ["attr.x:500", "attr.x:\">500\"", "attr.x:>abc", "attr.x:>inf", "attr.x:>NaN", "attr.x:="] {
        assert!(matches!(parse_query(text, 0).unwrap(), Expr::AttrEq { .. }), "{text} stays exact text equality");
    }
    assert!(NumCmp::Ne.eval(1.0, 2.0) && !NumCmp::Eq.eval(0.1 + 0.2, 0.3) && NumCmp::Eq.eval(0.5, 0.5));
}

fn promoted(spec: &str) -> PromotedAttrs {
    PromotedAttrs::parse(spec).unwrap()
}

fn raw_cols(spans: &[crate::model::Span], attrs: &PromotedAttrs) -> Vec<u8> {
    build_cols_sidecar(spans, 1, &PromotedCols::from_extracted(&extract(spans, attrs))).unwrap()
}

#[test]
fn cols_v4_round_trips_with_and_without_feed() {
    let mut spans = random_spans(31, 50, 1);
    let attrs = promoted(&format!("{LAT}:i64,customer.id:string,flag:bool"));
    for with_feed in [false, true] {
        if with_feed {
            spans.iter_mut().enumerate().for_each(|(i, s)| s.feed_ms = Some(9_000 + i as i64));
        }
        let (plain, _) = decode_cols_sidecar(&build_cols_sidecar(&spans, 1, &PromotedCols::default()).unwrap()).unwrap();
        let (v4, _) = decode_cols_sidecar(&raw_cols(&spans, &attrs)).unwrap();
        assert_eq!(bincode::serialize(&v4).unwrap(), bincode::serialize(&plain).unwrap(), "v2 body unchanged");
        assert_eq!(v4.feed_ms, plain.feed_ms);
        assert_eq!(v4.feed_ms.len(), if with_feed { 50 } else { 0 });
        assert!(v4.has_tree_cols && plain.promoted.is_empty());
        let want: Vec<Option<f64>> = spans.iter().map(|s| lookup_number(&s.attributes_json, LAT)).collect();
        assert_eq!(v4.promoted.numbers(LAT).unwrap(), want.as_slice(), "i64 attributes keep every JSON number");
        assert!(v4.promoted.numbers("customer.id").is_none() && v4.promoted.numbers("flag").is_none());
        assert_eq!(v4.promoted.attrs().cloned().collect::<Vec<_>>(), attrs.iter().cloned().collect::<Vec<_>>());
    }
}

/// Re-frame a v4 sidecar with a hand-made promoted block.
fn v4_with_block(spans: &[crate::model::Span], cols: Vec<PromotedColumn>) -> Vec<u8> {
    let plain = zstd::bulk::decompress(&build_cols_sidecar(spans, 1, &PromotedCols::default()).unwrap(), 1 << 24).unwrap();
    let body = &plain[8..];
    zstd::bulk::compress(&frame_cols_v4(body, None, &PromotedCols { cols }).unwrap(), 1).unwrap()
}

#[test]
fn cols_v4_rejects_inconsistent_promoted_blocks() {
    let spans = random_spans(32, 20, 1);
    let col = |path: &str, ty, numbers: Option<Vec<Option<f64>>>| PromotedColumn { attr: PromotedAttr { path: path.into(), ty }, numbers };
    let ok = vec![col("a", PromotedType::F64, Some(vec![Some(1.0); 20])), col("b", PromotedType::String, None)];
    assert!(decode_cols_sidecar(&v4_with_block(&spans, ok)).is_ok());
    for (what, bad) in [
        ("short numbers", vec![col("a", PromotedType::F64, Some(vec![None; 19]))]),
        ("non-finite", vec![col("a", PromotedType::F64, Some(vec![Some(f64::NAN); 20]))]),
        ("numeric without numbers", vec![col("a", PromotedType::I64, None)]),
        ("string with numbers", vec![col("a", PromotedType::String, Some(vec![None; 20]))]),
        ("repeated path", vec![col("a", PromotedType::Bool, None), col("a", PromotedType::Bool, None)]),
        ("invalid path", vec![col("A b", PromotedType::Bool, None)]),
    ] {
        let res = decode_cols_sidecar(&v4_with_block(&spans, bad));
        assert!(matches!(res, Err(KuraError::CorruptData(_))), "{what}: {res:?}");
    }
}

#[test]
fn cols_v4_corruption_returns_corrupt_data_without_panics_or_huge_allocations() {
    let mut rng = Rng::new(0x16);
    let spans = random_spans(33, 40, 1);
    let attrs = promoted(&format!("{LAT}:f64,customer.id:string,config.version:i64"));
    let valid = raw_cols(&spans, &attrs);
    let framed = zstd::bulk::decompress(&valid, 1 << 24).unwrap();
    let donor = raw_cols(&random_spans(34, 7, 1), &promoted("x:f64"));
    for i in 0..budget(400) {
        let input = if i % 2 == 0 {
            corrupt(&mut rng, &valid, true, &donor)
        } else {
            zstd::bulk::compress(&corrupt(&mut rng, &framed, false, &framed[..framed.len().min(64)]), 1).unwrap()
        };
        if let Some((cols, _)) = decode_clean("cols v4", &input, decode_cols_sidecar) {
            let rows = cols.start_time_ms.len();
            assert!(cols.promoted.cols.iter().all(|c| c.numbers.as_ref().is_none_or(|n| n.len() == rows)));
        }
    }
}

#[test]
fn promoted_parquet_columns_are_typed_nullable_and_invisible_to_span_readers() {
    let mut spans = random_spans(35, 30, 1);
    spans[0].attributes_json = r#"{"retrieval.latency_ms": 12.5, "flag": true, "customer.id": "c-1"}"#.into();
    spans[1].attributes_json = r#"{"retrieval": {"latency_ms": 40}, "flag": "yes", "customer.id": 7}"#.into();
    spans[2].attributes_json = r#"{"retrieval.latency_ms": 18446744073709551615}"#.into();
    spans[3].attributes_json = "not json".into();
    let attr = |path: &str, ty| PromotedAttr { path: path.into(), ty };
    let attrs = PromotedAttrs::from_list(vec![
        attr(LAT, PromotedType::F64),
        attr("retrieval", PromotedType::I64),
        attr("flag", PromotedType::Bool),
        attr("customer.id", PromotedType::String),
    ])
    .unwrap();
    let built = build_run_with(spans.clone(), RunKind::Wal, |id| format!("t/{id}.krun"), 1, &attrs).unwrap();
    // The whole `.krun` is a valid Parquet file (footer last).
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(built.object_bytes.to_vec())).unwrap();
    let schema = reader.schema().clone();
    let names: Vec<&str> = schema.fields().iter().skip(22).map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["attr.retrieval.latency_ms", "attr.retrieval", "attr.flag", "attr.customer.id"]);
    let types: Vec<&DataType> = schema.fields().iter().skip(22).map(|f| f.data_type()).collect();
    assert_eq!(types, [&DataType::Float64, &DataType::Int64, &DataType::Boolean, &DataType::Utf8]);
    assert!(schema.fields().iter().skip(22).all(|f| f.is_nullable()));
    let batches: Vec<_> = reader.build().unwrap().collect::<Result<_, _>>().unwrap();
    let batch = arrow::compute::concat_batches(&schema, &batches).unwrap();
    let by_span: Vec<_> = record_batch_to_spans(&batch).unwrap();
    let mut sorted = spans.clone();
    sorted.sort_by(|a, b| a.physical_sort_key().cmp(&b.physical_sort_key()));
    let ids = |v: &[crate::model::Span]| v.iter().map(|s| (s.span_id, s.attributes_json.clone())).collect::<Vec<_>>();
    assert_eq!(ids(&by_span), ids(&sorted), "the 22 span columns read back unchanged");
    let row = |sid: u128| sorted.iter().position(|s| s.span_id == spans[sid as usize].span_id).unwrap();
    let f = batch.column(22).as_any().downcast_ref::<Float64Array>().unwrap();
    let nested = batch.column(23).as_any().downcast_ref::<Int64Array>().unwrap();
    let flag = batch.column(24).as_any().downcast_ref::<BooleanArray>().unwrap();
    let cust = batch.column(25).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!((f.value(row(0)), flag.value(row(0)), cust.value(row(0))), (12.5, true, "c-1"));
    assert_eq!(f.value(row(1)), 40.0);
    assert!(flag.is_null(row(1)) && cust.is_null(row(1)), "wrong JSON type -> NULL");
    assert!(nested.iter().all(|v| v.is_none()), "an object is never a scalar value");
    assert_eq!(f.value(row(2)), 18446744073709551615.0);
    assert!(f.is_null(row(3)) && flag.is_null(row(3)), "invalid JSON -> NULL");
}

#[test]
fn empty_promoted_list_writes_byte_identical_runs() {
    let spans = random_spans(36, 80, 1);
    let a = build_run(spans.clone(), RunKind::Wal, |id| format!("t/{id}.krun"), 3).unwrap();
    let b = build_run_with(spans, RunKind::Wal, |id| format!("t/{id}.krun"), 3, &PromotedAttrs::default()).unwrap();
    // Byte-identical except the last 8 bytes of the Bloom frame: its checksum binds each run's
    // (random) id, so both frames still decode for their own run.
    let (start, len) = crate::bloom_load::bloom_frame_range(&a.run_ref).unwrap();
    let sum = (start + len) as usize - 8;
    assert_eq!(a.object_bytes.len(), b.object_bytes.len());
    assert_eq!((&a.object_bytes[..sum], &a.object_bytes[sum + 8..]), (&b.object_bytes[..sum], &b.object_bytes[sum + 8..]));
    for r in [&a, &b] {
        crate::bloom::decode_bloom_frame(&r.run_ref.id, &r.object_bytes[start as usize..sum + 8]).unwrap();
    }
}

#[test]
fn lookup_handles_non_ascii_paths_and_trailing_dots() {
    let v = |s: &str| -> Value { serde_json::from_str(s).unwrap() };
    // "ab" is 2 bytes and "aé" is 3: splitting the path at 2 bytes lands inside 'é'.
    assert_eq!(lookup(&v(r#"{"ab": 1, "aé": 10}"#), "aé"), Some(&json!(10)));
    assert_eq!(lookup_number(r#"{"ab": 1, "aé": 10}"#, "aé"), Some(10.0));
    assert_eq!(lookup_number(r#"{"foo.": 10}"#, "foo."), Some(10.0), "an empty last segment skips the pre-check");
    assert_eq!(lookup_number(r#"{"eps": 1e-23}"#, "eps"), serde_json::from_str::<f64>("1e-23").ok());
}

/// A tiny zstd frame whose promoted block claims 32M numbers for a 20-row run (and carries 32M
/// 1-byte `None` tags): rejected before the 512 MB `Vec<Option<f64>>` is allocated.
#[test]
fn cols_v4_huge_numbers_length_is_rejected_before_allocating() {
    let spans = random_spans(37, 20, 1);
    let plain = zstd::bulk::decompress(&build_cols_sidecar(&spans, 1, &PromotedCols::default()).unwrap(), 1 << 24).unwrap();
    let n: u64 = 1 << 25;
    let mut block = Vec::new();
    block.extend_from_slice(&1u64.to_le_bytes());
    block.extend_from_slice(&1u64.to_le_bytes());
    block.push(b'a');
    block.extend_from_slice(&0u32.to_le_bytes());
    block.push(1);
    block.extend_from_slice(&n.to_le_bytes());
    block.resize(block.len() + n as usize, 0);
    let mut framed = frame_cols_v4(&plain[8..], None, &PromotedCols::default()).unwrap();
    framed.truncate(framed.len() - 8); // drop the empty block (`u64` count 0)
    framed.extend_from_slice(&block);
    let input = zstd::bulk::compress(&framed, 3).unwrap();
    assert!(input.len() < 64 << 10, "{} bytes", input.len());
    assert!(decode_clean("cols v4 numbers bomb", &input, decode_cols_sidecar).is_none());
    // The same block with a trailing byte after a valid empty list is rejected too.
    let mut trailing = frame_cols_v4(&plain[8..], None, &PromotedCols::default()).unwrap();
    trailing.push(0);
    let res = decode_cols_sidecar(&zstd::bulk::compress(&trailing, 1).unwrap());
    assert!(matches!(res, Err(KuraError::CorruptData(_))), "{res:?}");
}
