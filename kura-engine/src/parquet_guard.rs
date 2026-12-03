//! Structural pre-checks for the Thrift compact-protocol structures `parquet` 55 decodes from a
//! `.krun` object: the `FileMetaData` footer (cached in the routes sidecar) and the per-column
//! `OffsetIndex` structs in the page-index region.
//!
//! `parquet` 55's generated Thrift readers trust the wire. For every field id they know, they read
//! the type the Parquet schema *expects*, whatever type the field header *declares*, and they
//! pre-allocate `Vec::with_capacity(list_size)` straight from a list header. So one corrupt
//! header can ask the allocator for hundreds of GiB and abort the process, and a schema that nests
//! one group inside the next a few hundred thousand times overflows the stack in
//! `parquet::schema::types::from_thrift`. Neither is a panic, so `catch_decoder_panic` cannot
//! contain them.
//!
//! [`ThriftWalker`] walks the bytes the same way `parquet` will read them: each known field must
//! declare the type `parquet` expects (transcribed below from `parquet` 55's generated
//! `format.rs`), unknown fields are skipped by their declared type exactly like `parquet` skips
//! them, every list must fit in the bytes that remain, and the total capacity `parquet` will
//! pre-allocate for lists is capped. Footers Kura writes always pass; see the tests.

use std::mem::size_of;

use parquet::file::metadata::ParquetMetaData;
use parquet::format as pf;

use crate::model::{KuraError, Result};

/// Cap on the bytes `parquet` may pre-allocate for the lists of one footer or offset index.
/// A maximum-size Kura run (1M spans, ~500 row groups x 22 columns) needs a few MiB.
const MAX_LIST_ALLOC_BYTES: u64 = 256 << 20;

/// Deepest group nesting accepted in a Parquet schema. Kura's span schema is flat (depth 1).
const MAX_SCHEMA_DEPTH: usize = 64;

/// The Thrift structs `parquet` reads below `FileMetaData` and `OffsetIndex`. `Empty` stands for
/// every struct without fields (`StringType`, `TypeDefinedOrder`, `MilliSeconds`, ...); `Aes`
/// for `AesGcmV1` / `AesGcmCtrV1`; `TimeType` for `TimeType` / `TimestampType`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum S {
    FileMetaData,
    SchemaElement,
    RowGroup,
    KeyValue,
    ColumnOrder,
    EncryptionAlgorithm,
    Aes,
    LogicalType,
    DecimalType,
    TimeType,
    TimeUnit,
    IntType,
    ColumnChunk,
    SortingColumn,
    ColumnMetaData,
    ColumnCryptoMetaData,
    EncryptionWithColumnKey,
    Statistics,
    PageEncodingStats,
    SizeStatistics,
    OffsetIndex,
    PageLocation,
    Empty,
}

/// The value type `parquet` reads for a field. All integer widths share the zig-zag varint; no
/// field in these structs is a `double`.
#[derive(Copy, Clone, Debug)]
enum K {
    Varint,
    Byte,
    Bool,
    Binary,
    Struct(S),
    List(&'static K),
}

use K::{Binary as BIN, Bool as BOOL, Byte as BYTE, Varint as INT};

use K::Struct as St;

impl S {
    fn fields(self) -> &'static [(i16, K)] {
        use S::*;
        match self {
            FileMetaData => &[
                (1, INT), (2, K::List(&St(SchemaElement))), (3, INT), (4, K::List(&St(RowGroup))),
                (5, K::List(&St(KeyValue))), (6, BIN), (7, K::List(&St(ColumnOrder))),
                (8, St(EncryptionAlgorithm)), (9, BIN),
            ],
            SchemaElement => &[
                (1, INT), (2, INT), (3, INT), (4, BIN), (5, INT), (6, INT), (7, INT), (8, INT),
                (9, INT), (10, St(LogicalType)),
            ],
            RowGroup => &[
                (1, K::List(&St(ColumnChunk))), (2, INT), (3, INT),
                (4, K::List(&St(SortingColumn))), (5, INT), (6, INT), (7, INT),
            ],
            KeyValue => &[(1, BIN), (2, BIN)],
            ColumnOrder => &[(1, St(Empty))],
            EncryptionAlgorithm => &[(1, St(Aes)), (2, St(Aes))],
            Aes => &[(1, BIN), (2, BIN), (3, BOOL)],
            LogicalType => &[
                (1, St(Empty)), (2, St(Empty)), (3, St(Empty)), (4, St(Empty)),
                (5, St(DecimalType)), (6, St(Empty)), (7, St(TimeType)), (8, St(TimeType)),
                (10, St(IntType)), (11, St(Empty)), (12, St(Empty)), (13, St(Empty)),
                (14, St(Empty)), (15, St(Empty)),
            ],
            DecimalType => &[(1, INT), (2, INT)],
            TimeType => &[(1, BOOL), (2, St(TimeUnit))],
            TimeUnit => &[(1, St(Empty)), (2, St(Empty)), (3, St(Empty))],
            IntType => &[(1, BYTE), (2, BOOL)],
            ColumnChunk => &[
                (1, BIN), (2, INT), (3, St(ColumnMetaData)), (4, INT), (5, INT), (6, INT),
                (7, INT), (8, St(ColumnCryptoMetaData)), (9, BIN),
            ],
            SortingColumn => &[(1, INT), (2, BOOL), (3, BOOL)],
            ColumnMetaData => &[
                (1, INT), (2, K::List(&INT)), (3, K::List(&BIN)), (4, INT), (5, INT), (6, INT),
                (7, INT), (8, K::List(&St(KeyValue))), (9, INT), (10, INT), (11, INT),
                (12, St(Statistics)), (13, K::List(&St(PageEncodingStats))), (14, INT),
                (15, INT), (16, St(SizeStatistics)),
            ],
            ColumnCryptoMetaData => &[(1, St(Empty)), (2, St(EncryptionWithColumnKey))],
            EncryptionWithColumnKey => &[(1, K::List(&BIN)), (2, BIN)],
            Statistics => &[
                (1, BIN), (2, BIN), (3, INT), (4, INT), (5, BIN), (6, BIN), (7, BOOL), (8, BOOL),
            ],
            PageEncodingStats => &[(1, INT), (2, INT), (3, INT)],
            SizeStatistics => &[(1, INT), (2, K::List(&INT)), (3, K::List(&INT))],
            OffsetIndex => &[(1, K::List(&St(PageLocation))), (2, K::List(&INT))],
            PageLocation => &[(1, INT), (2, INT), (3, INT)],
            Empty => &[],
        }
    }

    fn expected(self, id: i16) -> Option<K> {
        self.fields().iter().find(|(fid, _)| *fid == id).map(|&(_, k)| k)
    }
}

impl K {
    /// Whether a field or list header declaring wire type `ty` is read by `parquet` as `self`
    /// without desynchronising.
    fn accepts(self, ty: u8) -> bool {
        match self {
            K::Varint => matches!(ty, 4..=6),
            K::Byte => ty == 3,
            K::Bool => matches!(ty, 1 | 2),
            K::Binary => ty == 8,
            K::List(_) => ty == 9,
            K::Struct(_) => ty == 12,
        }
    }

    /// Bytes one list element occupies in the `Vec` that `parquet` pre-allocates.
    fn rust_size(self) -> usize {
        match self {
            K::Varint | K::Byte | K::Bool => size_of::<i64>(),
            K::Binary => size_of::<Vec<u8>>(),
            K::Struct(S::SchemaElement) => size_of::<pf::SchemaElement>(),
            K::Struct(S::RowGroup) => size_of::<pf::RowGroup>(),
            K::Struct(S::ColumnChunk) => size_of::<pf::ColumnChunk>(),
            K::Struct(S::KeyValue) => size_of::<pf::KeyValue>(),
            K::Struct(S::ColumnOrder) => size_of::<pf::ColumnOrder>(),
            K::Struct(S::SortingColumn) => size_of::<pf::SortingColumn>(),
            K::Struct(S::PageEncodingStats) => size_of::<pf::PageEncodingStats>(),
            K::Struct(S::PageLocation) => size_of::<pf::PageLocation>(),
            K::Struct(_) | K::List(_) => size_of::<pf::ColumnChunk>(),
        }
    }
}

/// Schema-free structural pre-check of a Thrift compact-protocol struct: rejects truncated input
/// and any list, map, or binary whose declared length cannot fit in the bytes that remain.
#[cfg(test)]
pub(crate) fn validate_thrift_compact(buf: &[u8], what: &str) -> Result<()> {
    let mut walker = ThriftWalker::new(buf);
    walker.skip_struct(None, 0).ok_or_else(|| malformed(what))
}

/// Schema-aware pre-check of a Parquet `FileMetaData` footer (the bytes before `len | PAR1`).
pub(crate) fn validate_parquet_footer(buf: &[u8], what: &str) -> Result<()> {
    let mut walker = ThriftWalker::new(buf);
    walker.skip_struct(Some(S::FileMetaData), 0).ok_or_else(|| malformed(what))?;
    if !schema_depth_ok(&walker.num_children) {
        return Err(KuraError::CorruptData(format!(
            "{what}: schema nests groups deeper than {MAX_SCHEMA_DEPTH} levels"
        )));
    }
    Ok(())
}

/// Pre-check every column's `OffsetIndex` inside a page-index region that starts at file offset
/// `start`, slicing it exactly as `ParquetMetaDataReader::read_page_indexes_sized` will.
///
/// `parquet` decodes every column's index and keeps them all, so the list capacity cap is shared
/// across columns: 1,000 columns pointing at the same 256 KiB slice cost 1,000 times its lists.
pub(crate) fn validate_offset_indexes(md: &ParquetMetaData, start: u64, region: &[u8]) -> Result<()> {
    let mut list_alloc = 0u64;
    for col in md.row_groups().iter().flat_map(|rg| rg.columns()) {
        let (Some(off), Some(len)) = (col.offset_index_offset(), col.offset_index_length()) else {
            continue;
        };
        let slice = u64::try_from(off)
            .ok()
            .and_then(|off| off.checked_sub(start))
            .and_then(|lo| Some((usize::try_from(lo).ok()?, usize::try_from(len).ok()?)))
            .and_then(|(lo, len)| region.get(lo..lo.checked_add(len)?));
        let mut walker = ThriftWalker::new(slice.ok_or_else(|| malformed("parquet offset index"))?);
        walker.list_alloc = list_alloc;
        walker.skip_struct(Some(S::OffsetIndex), 0).ok_or_else(|| malformed("parquet offset index"))?;
        list_alloc = walker.list_alloc;
    }
    Ok(())
}

fn malformed(what: &str) -> KuraError {
    KuraError::CorruptData(format!("{what}: malformed thrift structure"))
}

/// Mirrors `parquet::schema::types::from_thrift_helper`, which recurses once per nested group:
/// each element with `num_children > 0` opens a group that the next `num_children` siblings
/// belong to. `from_thrift` keeps parsing root trees until the list ends (and only then rejects
/// more than one), so every root's subtree is checked, not just the first.
fn schema_depth_ok(num_children: &[Option<i32>]) -> bool {
    let mut open: Vec<i64> = Vec::new();
    for &n in num_children {
        if let Some(remaining) = open.last_mut() {
            *remaining -= 1;
        }
        if let Some(n) = n.filter(|&n| n > 0) {
            open.push(i64::from(n));
            if open.len() > MAX_SCHEMA_DEPTH {
                return false;
            }
        }
        while open.last() == Some(&0) {
            open.pop();
        }
    }
    true
}

struct ThriftWalker<'a> {
    buf: &'a [u8],
    /// Capacity, in bytes, of every list `parquet` will pre-allocate while reading `buf`.
    list_alloc: u64,
    /// `num_children` of each `SchemaElement`, in order.
    num_children: Vec<Option<i32>>,
}

impl<'a> ThriftWalker<'a> {
    const MAX_DEPTH: u32 = 32;

    fn new(buf: &'a [u8]) -> Self {
        Self { buf, list_alloc: 0, num_children: Vec::new() }
    }

    fn byte(&mut self) -> Option<u8> {
        let (&b, rest) = self.buf.split_first()?;
        self.buf = rest;
        Some(b)
    }

    fn varint(&mut self) -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            v |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    }

    fn zigzag(&mut self) -> Option<i64> {
        let v = self.varint()?;
        Some((v >> 1) as i64 ^ -((v & 1) as i64))
    }

    fn skip(&mut self, n: u64) -> Option<()> {
        self.buf = self.buf.get(usize::try_from(n).ok()?..)?;
        Some(())
    }

    /// Element count of a list/set/map; every element occupies at least one byte.
    fn count(&self, n: u64) -> Option<u64> {
        (n <= self.buf.len() as u64).then_some(n)
    }

    /// `(element type, count)` of a list or set header.
    fn list_header(&mut self) -> Option<(u8, u64)> {
        let header = self.byte()?;
        let n = match header >> 4 {
            15 => self.varint()?,
            short => u64::from(short),
        };
        Some((header & 0x0f, self.count(n)?))
    }

    /// Skip a value by its declared wire type, the way Thrift's `skip` does for unknown fields.
    /// Nested lists, sets and maps count towards the depth limit too, or 100k nested unknown
    /// lists would overflow this walker's own stack.
    fn skip_value(&mut self, ty: u8, depth: u32, in_container: bool) -> Option<()> {
        if depth > Self::MAX_DEPTH {
            return None;
        }
        match ty {
            // Booleans live in the field header inside structs, and take a byte in containers.
            1 | 2 => if in_container { self.skip(1) } else { Some(()) },
            3 => self.skip(1),
            4..=6 => self.varint().map(drop),
            7 => self.skip(8),
            8 => {
                let len = self.varint()?;
                self.skip(len)
            }
            9 | 10 => {
                let (elem, n) = self.list_header()?;
                (0..n).try_for_each(|_| self.skip_value(elem, depth + 1, true))
            }
            11 => {
                let n = self.varint()?;
                if n == 0 {
                    return Some(());
                }
                let n = self.count(n)?;
                let types = self.byte()?;
                for _ in 0..n {
                    self.skip_value(types >> 4, depth + 1, true)?;
                    self.skip_value(types & 0x0f, depth + 1, true)?;
                }
                Some(())
            }
            12 => self.skip_struct(None, depth + 1),
            _ => None,
        }
    }

    /// Walk a value `parquet` reads as `kind`, given the wire type the bytes declare.
    fn skip_expected(&mut self, kind: K, ty: u8, depth: u32, in_container: bool) -> Option<()> {
        if !kind.accepts(ty) {
            return None;
        }
        match kind {
            K::Struct(s) => self.skip_struct(Some(s), depth + 1),
            K::List(elem) => {
                let (elem_ty, n) = self.list_header()?;
                let bytes = n.checked_mul(elem.rust_size() as u64)?;
                self.list_alloc = self.list_alloc.checked_add(bytes)?;
                if self.list_alloc > MAX_LIST_ALLOC_BYTES {
                    return None;
                }
                (0..n).try_for_each(|_| self.skip_expected(*elem, elem_ty, depth + 1, true))
            }
            _ => self.skip_value(ty, depth, in_container),
        }
    }

    /// Walk a struct. `schema` is the struct `parquet` reads here, or `None` for a struct it
    /// skips (or for the schema-free check).
    fn skip_struct(&mut self, schema: Option<S>, depth: u32) -> Option<()> {
        if depth > Self::MAX_DEPTH {
            return None;
        }
        let is_schema_element = schema == Some(S::SchemaElement);
        if is_schema_element {
            self.num_children.push(None);
        }
        let mut id: i16 = 0;
        loop {
            let header = self.byte()?;
            if header == 0 {
                return Some(());
            }
            let ty = header & 0x0f;
            // Same field-id rules as `parquet`'s `read_field_begin`: a non-zero high nibble is a
            // delta from the previous id, zero means a zig-zag i16 follows.
            id = match header >> 4 {
                0 => self.zigzag()? as i16,
                delta => id.checked_add(i16::from(delta))?,
            };
            match schema.and_then(|s| s.expected(id)) {
                Some(K::Varint) if is_schema_element && id == 5 => {
                    if !K::Varint.accepts(ty) {
                        return None;
                    }
                    let n = self.zigzag()? as i32;
                    *self.num_children.last_mut()? = Some(n);
                }
                Some(kind) => {
                    // A repeated `FileMetaData.schema` replaces the earlier one in `parquet`, so
                    // only the last list's shape matters (and must be checked).
                    if schema == Some(S::FileMetaData) && id == 2 {
                        self.num_children.clear();
                    }
                    self.skip_expected(kind, ty, depth, false)?
                }
                None => self.skip_value(ty, depth, false)?,
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, BinaryArray, Date32Array, Decimal128Array, Int32Array, Int8Array, ListArray,
        StringArray, StructArray, Time64MicrosecondArray, TimestampMillisecondArray,
    };
    use arrow::datatypes::{DataType, Field, Int32Type};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::{KeyValue, ParquetMetaDataReader};
    use parquet::format::SortingColumn;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};

    fn varint(mut v: u64, out: &mut Vec<u8>) {
        loop {
            let b = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                return out.push(b);
            }
            out.push(b | 0x80);
        }
    }

    fn thrift_of(footer: &[u8]) -> &[u8] {
        &footer[..footer.len() - 8]
    }

    /// A Parquet file using every footer feature the schema table covers: logical types,
    /// nested groups, statistics, page encoding stats, key/value metadata, sorting columns.
    fn rich_parquet_file() -> Vec<u8> {
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        let list = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), Some(2)]),
            None,
            Some(vec![]),
        ]);
        let inner = StructArray::from(vec![(
            Arc::new(Field::new("x", DataType::Int32, true)),
            ints.clone(),
        )]);
        let batch = RecordBatch::try_from_iter(vec![
            ("i8", Arc::new(Int8Array::from(vec![1, 2, 3])) as ArrayRef),
            ("s", Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef),
            ("b", Arc::new(BinaryArray::from(vec![&b"x"[..], b"y", b"z"])) as ArrayRef),
            ("d", Arc::new(Date32Array::from(vec![1, 2, 3])) as ArrayRef),
            ("t", Arc::new(Time64MicrosecondArray::from(vec![1, 2, 3])) as ArrayRef),
            ("ts", Arc::new(TimestampMillisecondArray::from(vec![1, 2, 3]).with_timezone("UTC")) as ArrayRef),
            ("dec", Arc::new(Decimal128Array::from(vec![1, 2, 3]).with_precision_and_scale(9, 2).unwrap()) as ArrayRef),
            ("list", Arc::new(list) as ArrayRef),
            ("nested", Arc::new(inner) as ArrayRef),
        ])
        .unwrap();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_key_value_metadata(Some(vec![KeyValue::new("k".into(), "v".to_string())]))
            .set_sorting_columns(Some(vec![SortingColumn { column_idx: 0, descending: false, nulls_first: true }]))
            .build();
        let mut out = Vec::new();
        let mut w = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        out
    }

    #[test]
    fn real_parquet_footers_and_offset_indexes_pass() {
        let file = rich_parquet_file();
        let meta_len = u32::from_le_bytes(file[file.len() - 8..file.len() - 4].try_into().unwrap()) as usize;
        let footer = &file[file.len() - 8 - meta_len..];
        validate_parquet_footer(thrift_of(footer), "footer").unwrap();
        let md = ParquetMetaDataReader::decode_metadata(thrift_of(footer)).unwrap();
        assert!(md.row_groups()[0].column(0).offset_index_offset().is_some());
        // Offset indexes start right after the column indexes; validate the whole data prefix.
        validate_offset_indexes(&md, 0, &file).unwrap();
        let kura = crate::fuzz_api::valid_run();
        validate_parquet_footer(thrift_of(&kura.footer), "footer").unwrap();
    }

    #[test]
    fn declared_type_confusion_is_rejected() {
        // The open `type-confusion` finding from PR #40: field 4 (`row_groups`, a list) declared
        // as a bool, so `parquet` would read a list header out of the next field's bytes.
        let confused = [0x42, 0xf4, 0xf4, 0xf4, 0xf4, 0x0f, 0x00];
        assert!(validate_thrift_compact(&confused, "footer").is_ok(), "schema-free walk misses it");
        assert!(validate_parquet_footer(&confused, "footer").is_err());
        // List element type confusion: `schema` declared as list<i32> instead of list<struct>.
        let elems = [0x15, 0x02, 0x19, 0x35, 0x02, 0x04, 0x06, 0x00];
        assert!(validate_thrift_compact(&elems, "footer").is_ok());
        assert!(validate_parquet_footer(&elems, "footer").is_err());
    }

    #[test]
    fn list_capacity_is_capped_even_when_elements_are_present() {
        // `schema` list of 4M one-byte (empty) SchemaElement structs: every element is present,
        // but `parquet` would pre-allocate 4M x size_of::<SchemaElement>() bytes.
        let n = (MAX_LIST_ALLOC_BYTES / size_of::<pf::SchemaElement>() as u64) + 1;
        let mut t = vec![0x19, 0xfc];
        varint(n, &mut t);
        t.extend(std::iter::repeat_n(0u8, n as usize));
        t.push(0);
        assert!(validate_thrift_compact(&t, "footer").is_ok());
        assert!(validate_parquet_footer(&t, "footer").is_err());
    }

    /// `schema` list header plus one root tree per entry of `depths`: `depth` single-child
    /// groups, then one INT32 leaf.
    fn schema_list(depths: &[u64], t: &mut Vec<u8>) {
        t.extend_from_slice(&[0xfc]);
        varint(depths.iter().map(|d| d + 1).sum(), t);
        for &depth in depths {
            for _ in 0..depth {
                t.extend_from_slice(&[0x35, 0x00, 0x18, 0x01, b'g', 0x15, 0x02, 0x00]); // REQUIRED group, 1 child
            }
            t.extend_from_slice(&[0x15, 0x02, 0x25, 0x00, 0x18, 0x01, b'v', 0x00]); // INT32 leaf
        }
    }

    /// `thrift | len | PAR1` with the length field set correctly.
    fn with_trailer(mut t: Vec<u8>) -> Vec<u8> {
        let len = t.len() as u32;
        t.extend_from_slice(&len.to_le_bytes());
        t.extend_from_slice(b"PAR1");
        t
    }

    /// A footer (`metadata | len | PAR1`) whose `schema` holds one root tree per entry of
    /// `depths` (`schema` lists repeated once per element of `lists`).
    fn schema_footer(lists: &[&[u64]]) -> Vec<u8> {
        let mut t = vec![0x15, 0x02]; // version = 1
        for (i, depths) in lists.iter().enumerate() {
            // Field 2 again: a delta of 1 the first time, a long-form id (zig-zag 2) after.
            t.extend_from_slice(if i == 0 { &[0x19][..] } else { &[0x09, 0x04][..] });
            schema_list(depths, &mut t);
        }
        t.extend_from_slice(&[0x06, 0x06, 0x00, 0x19, 0x0c, 0x00]); // num_rows=0 (id 3), row_groups=[]
        with_trailer(t)
    }

    /// A footer whose schema nests `depth` single-child groups, then one leaf.
    pub(crate) fn deep_schema_footer(depth: u64) -> Vec<u8> {
        schema_footer(&[&[depth]])
    }

    #[test]
    fn deeply_nested_schema_is_rejected_before_parquet_recurses() {
        let shallow = deep_schema_footer(MAX_SCHEMA_DEPTH as u64);
        validate_parquet_footer(thrift_of(&shallow), "footer").unwrap();
        assert!(ParquetMetaDataReader::decode_metadata(thrift_of(&shallow)).is_ok());
        let deep = deep_schema_footer(MAX_SCHEMA_DEPTH as u64 + 1);
        assert!(validate_parquet_footer(thrift_of(&deep), "footer").is_err());
        // 200k levels overflowed the stack inside `parquet::schema::types::from_thrift`
        // (SIGABRT, not a panic) before this check existed.
        let bomb = deep_schema_footer(200_000);
        let err = crate::run::decode_footer_metadata(&bomb).unwrap_err();
        assert!(matches!(err, KuraError::CorruptData(ref m) if m.contains("deeper")), "{err}");
    }

    /// Regression: only the first root tree was walked, but `parquet::schema::types::from_thrift`
    /// parses every root before rejecting extra ones, so a shallow first root let a deep second
    /// one through to the recursion.
    #[test]
    fn every_schema_root_is_depth_checked() {
        let depth = MAX_SCHEMA_DEPTH as u64;
        validate_parquet_footer(thrift_of(&schema_footer(&[&[1, depth]])), "footer").unwrap();
        assert!(validate_parquet_footer(thrift_of(&schema_footer(&[&[1, depth + 1]])), "footer").is_err());
        let err = crate::run::decode_footer_metadata(&schema_footer(&[&[1, 200_000]])).unwrap_err();
        assert!(matches!(err, KuraError::CorruptData(ref m) if m.contains("deeper")), "{err}");
    }

    /// Regression: `parquet` keeps the last of repeated `FileMetaData.schema` fields, so each
    /// repeat restarts the depth check (a deep list after a shallow one is caught; a shallow one
    /// after a deep one is what `parquet` uses, and is accepted).
    #[test]
    fn repeated_schema_field_is_checked_as_parquet_reads_it() {
        let depth = MAX_SCHEMA_DEPTH as u64;
        let err = crate::run::decode_footer_metadata(&schema_footer(&[&[1], &[200_000]])).unwrap_err();
        assert!(matches!(err, KuraError::CorruptData(ref m) if m.contains("deeper")), "{err}");
        assert!(validate_parquet_footer(thrift_of(&schema_footer(&[&[1], &[depth + 1]])), "footer").is_err());
        let replaced = schema_footer(&[&[depth + 1], &[1]]);
        validate_parquet_footer(thrift_of(&replaced), "footer").unwrap();
        let md = ParquetMetaDataReader::decode_metadata(thrift_of(&replaced)).unwrap();
        assert_eq!(md.file_metadata().schema_descr().num_columns(), 1);
    }

    /// Regression: unknown fields are skipped by declared type, and nested lists, sets and maps
    /// did not count towards the depth limit, so 100k of them overflowed the walker's own stack.
    #[test]
    fn deeply_nested_unknown_containers_are_rejected_without_recursing() {
        const LEVELS: usize = 100_000;
        let mut lists = vec![0x09, 0xc8, 0x01]; // field 100 (long form), list
        lists.extend(std::iter::repeat_n(0x19, LEVELS)); // list<list> of one element, nested
        lists.extend_from_slice(&[0x09, 0x00]); // innermost: empty list<list>; stop
        let mut maps = vec![0x0b, 0xc8, 0x01]; // field 100 (long form), map
        maps.extend(std::iter::repeat_n([0x01, 0x3b, 0x00], LEVELS).flatten()); // map<i8, map>, 1 entry
        maps.extend_from_slice(&[0x00, 0x00]); // innermost: empty map; stop
        for t in [lists, maps] {
            assert!(validate_thrift_compact(&t, "footer").is_err());
            assert!(validate_parquet_footer(&t, "footer").is_err());
        }
        // Shallow nesting of the same shape still passes.
        validate_parquet_footer(&[0x09, 0xc8, 0x01, 0x19, 0x19, 0x09, 0x00], "footer").unwrap();
    }

    /// Regression: the list capacity cap was per column chunk, so many columns whose offset
    /// index ranges alias one slice multiplied `parquet`'s allocations past it.
    #[test]
    fn offset_index_capacity_cap_is_shared_by_all_columns() {
        use parquet::file::metadata::{ColumnChunkMetaData, FileMetaData, RowGroupMetaData};
        use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};
        // One OffsetIndex: 300k empty PageLocation structs, ~7 MB of `Vec` capacity in `parquet`.
        let pages = 300_000u64;
        let mut region = vec![0x19, 0xfc];
        varint(pages, &mut region);
        region.extend(std::iter::repeat_n(0u8, pages as usize));
        region.push(0);
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(parse_message_type("message m { required int32 a; }").unwrap())));
        let aliased = |row_groups: u64| {
            let rg = |_| {
                let col = ColumnChunkMetaData::builder(schema.column(0))
                    .set_offset_index_offset(Some(0))
                    .set_offset_index_length(Some(region.len() as i32))
                    .build()
                    .unwrap();
                RowGroupMetaData::builder(schema.clone()).set_column_metadata(vec![col]).build().unwrap()
            };
            let file = FileMetaData::new(1, 0, None, None, schema.clone(), None);
            ParquetMetaData::new(file, (0..row_groups).map(rg).collect())
        };
        let per_column = pages * size_of::<pf::PageLocation>() as u64;
        let fits = MAX_LIST_ALLOC_BYTES / per_column;
        validate_offset_indexes(&aliased(fits), 0, &region).unwrap();
        assert!(validate_offset_indexes(&aliased(fits + 1), 0, &region).is_err());
    }
}
