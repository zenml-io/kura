//! Promoted attributes (`--promote-attr retrieval.latency_ms:f64,customer.id:string`).
//!
//! An operator names custom attributes, each with a type. For every run written afterwards, Kura
//! copies those values out of `attributes_json` into:
//! - one real nullable Parquet column per attribute, named `attr.<path>` and placed after the 22
//!   fixed span columns, so DuckDB, PyArrow, and Polars read a typed column instead of parsing
//!   JSON text (`span_parquet.rs` writes them);
//! - the `cols` sidecar (`KRCL` v4): the run's promoted list, plus a numeric value per row for
//!   every `f64`/`i64` attribute, so `attr.<path>:>500` and `POST /v1/aggregate` `attr_metrics`
//!   read numbers without touching Parquet.
//!
//! The promoted copies are derived data. Every answer Kura gives is defined by [`lookup`] over
//! `attributes_json`, so a run without the column (written before promotion, or with another
//! list) gives the same answer through the JSON fallback, and compaction just recomputes the
//! columns from `attributes_json` with the writer's current list.
//!
//! Why an explicit list and not Parquet VARIANT shredding: `parquet` 55.2 has no VARIANT logical
//! type, and an explicit list keeps the stored layout predictable (the operator decides which
//! columns exist, so DuckDB view columns and sidecar size never change behind their back).

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::model::{KuraError, Result, Span};

/// Most attributes one deployment may promote (each one adds a Parquet column to every run).
pub(crate) const MAX_PROMOTED_ATTRS: usize = 32;
/// Longest accepted attribute path, in bytes.
pub(crate) const MAX_PROMOTED_PATH_BYTES: usize = 128;
/// `cols` sidecar version 4: `[magic | u32 v2_len | v2 body | u32 feed_len | feed | promoted]`.
pub(crate) const COLS_V4_MAGIC: &[u8; 8] = b"KRCL\x00\x04\x00\x00";

/// Declared type of a promoted attribute. It sets the type of the typed Parquet / DuckDB column;
/// search and aggregate comparisons always use the JSON number, whatever the declared type.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PromotedType {
    F64,
    I64,
    Bool,
    String,
}

impl PromotedType {
    fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "f64" => Ok(Self::F64),
            "i64" => Ok(Self::I64),
            "bool" => Ok(Self::Bool),
            "string" => Ok(Self::String),
            other => Err(KuraError::InvalidInput(format!(
                "unsupported promoted attribute type '{other}' (expected f64, i64, bool, or string)"
            ))),
        }
    }

    /// True for the types whose per-row numbers live in the `cols` sidecar.
    pub(crate) fn is_numeric(self) -> bool {
        matches!(self, Self::F64 | Self::I64)
    }
}

/// One promoted attribute: a lowercase dotted path (as written after `attr.` in a query) + type.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PromotedAttr {
    pub path: String,
    pub ty: PromotedType,
}

impl PromotedAttr {
    /// Name of this attribute's Parquet column (`attr.retrieval.latency_ms`).
    pub(crate) fn column_name(&self) -> String {
        format!("attr.{}", self.path)
    }
}

/// The operator's promoted attribute list (`Config::promoted_attrs`, `--promote-attr`).
/// Deserializing validates like [`PromotedAttrs::from_list`], so a path can never smuggle
/// quotes into the generated DuckDB view SQL.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Vec<PromotedAttr>", into = "Vec<PromotedAttr>")]
pub struct PromotedAttrs(Vec<PromotedAttr>);

impl TryFrom<Vec<PromotedAttr>> for PromotedAttrs {
    type Error = KuraError;

    fn try_from(items: Vec<PromotedAttr>) -> Result<Self> {
        Self::from_list(items)
    }
}

impl From<PromotedAttrs> for Vec<PromotedAttr> {
    fn from(p: PromotedAttrs) -> Self {
        p.0
    }
}

impl PromotedAttrs {
    /// Parse `path:type[,path:type...]`, for example `retrieval.latency_ms:f64,customer.id:string`.
    /// Paths are lowercased (attribute keys match case-insensitively, like `attr.<path>:<value>`).
    pub fn parse(spec: &str) -> Result<Self> {
        let mut items = Vec::new();
        for part in spec.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (path, ty) = part.rsplit_once(':').ok_or_else(|| {
                KuraError::InvalidInput(format!(
                    "promoted attribute '{part}' must look like path:type (for example retrieval.latency_ms:f64)"
                ))
            })?;
            items.push(PromotedAttr { path: path.trim().to_ascii_lowercase(), ty: PromotedType::parse(ty)? });
        }
        Self::from_list(items)
    }

    /// Validate and wrap an explicit list (paths lowercase, unique, at most 32 entries).
    pub fn from_list(items: Vec<PromotedAttr>) -> Result<Self> {
        if items.len() > MAX_PROMOTED_ATTRS {
            return Err(KuraError::InvalidInput(format!(
                "at most {MAX_PROMOTED_ATTRS} promoted attributes are allowed, got {}",
                items.len()
            )));
        }
        for (i, a) in items.iter().enumerate() {
            if !valid_path(&a.path) {
                return Err(KuraError::InvalidInput(format!(
                    "invalid promoted attribute path '{}' (1-{MAX_PROMOTED_PATH_BYTES} lowercase ASCII letters, digits, '_', '-', '/', or '.' between segments)",
                    a.path
                )));
            }
            if items[..i].iter().any(|b| b.path == a.path) {
                return Err(KuraError::InvalidInput(format!("promoted attribute '{}' listed twice", a.path)));
            }
        }
        Ok(Self(items))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &PromotedAttr> {
        self.0.iter()
    }

    pub(crate) fn as_slice(&self) -> &[PromotedAttr] {
        &self.0
    }
}

/// Accepted promoted path: lowercase ASCII segments separated by single dots.
pub(crate) fn valid_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= MAX_PROMOTED_PATH_BYTES
        && path.split('.').all(|seg| {
            !seg.is_empty()
                && seg
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-' | b'/'))
        })
}

/// The value of attribute `path_lower` in a parsed `attributes_json` object: the first scalar
/// (number, string, or bool) whose key chain, lowercased and joined with dots, equals the path.
/// Both the OpenTelemetry flat form (`{"retrieval.latency_ms": 5}`) and nested objects
/// (`{"retrieval": {"latency_ms": 5}}`) resolve, keys compare ASCII case-insensitively, `_events`
/// is skipped, and arrays and `null` never resolve. "First" follows the JSON object key order
/// Kura's parser keeps (sorted by key). Promotion and the JSON fallback both call this, so a
/// promoted column and `attributes_json` can never disagree.
pub(crate) fn lookup<'a>(root: &'a Value, path_lower: &str) -> Option<&'a Value> {
    let Value::Object(map) = root else {
        return None;
    };
    for (k, v) in map {
        if k == "_events" {
            continue;
        }
        // `get` (not `split_at`): a key length can fall inside a multi-byte character of the path.
        let Some(head) = path_lower.get(..k.len()) else { continue };
        if !head.eq_ignore_ascii_case(k) {
            continue;
        }
        let rest = &path_lower[k.len()..];
        let found = if rest.is_empty() {
            matches!(v, Value::Number(_) | Value::String(_) | Value::Bool(_)).then_some(v)
        } else if let Some(sub) = rest.strip_prefix('.') {
            lookup(v, sub)
        } else {
            None
        };
        if found.is_some() {
            return found;
        }
    }
    None
}

/// The number at `path_lower` in raw `attributes_json` text (`None` when absent, not a JSON
/// number, or the text is not valid JSON). This is the JSON fallback behind
/// `attr.<path>:<cmp><number>` and `attr_metrics` for runs without a promoted column.
#[cfg(test)]
pub(crate) fn lookup_number(attrs_json: &str, path_lower: &str) -> Option<f64> {
    lookup_numbers(attrs_json, std::slice::from_ref(&path_lower)).pop().flatten()
}

/// [`lookup_number`] for several paths, parsing the JSON text at most once.
pub(crate) fn lookup_numbers<P: AsRef<str>>(attrs_json: &str, paths: &[P]) -> Vec<Option<f64>> {
    let doc = attrs_json.as_bytes();
    let escaped = doc.contains(&b'\\');
    // Cheap pre-check: the last key on the path always contains the path's last segment, so a
    // document without it (and without JSON escapes that could spell it) cannot match. A path
    // ending in '.' has an empty last segment, which every document trivially contains.
    let may_match = |path: &str| {
        let seg = path.rsplit('.').next().unwrap_or(path).as_bytes();
        escaped || seg.is_empty() || doc.windows(seg.len()).any(|w| w.eq_ignore_ascii_case(seg))
    };
    let candidates: Vec<bool> = paths.iter().map(|p| may_match(p.as_ref())).collect();
    let root: Option<Value> = candidates.contains(&true).then(|| serde_json::from_str(attrs_json).ok()).flatten();
    paths
        .iter()
        .zip(candidates)
        .map(|(p, c)| c.then(|| root.as_ref().and_then(|r| lookup(r, p.as_ref())).and_then(Value::as_f64)).flatten())
        .collect()
}

/// One extracted promoted value, before it is split into a typed Parquet column and the sidecar.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Scalar {
    /// A JSON number: its `f64` value and, when it is an integer that fits, its `i64` value.
    Num(f64, Option<i64>),
    Bool(bool),
    Str(String),
}

/// Promoted values of a run, one column (`Vec` over rows in physical order) per attribute.
pub(crate) struct Extracted {
    pub attrs: Vec<PromotedAttr>,
    pub cols: Vec<Vec<Option<Scalar>>>,
}

/// Parse each span's `attributes_json` once and pull out every promoted attribute.
pub(crate) fn extract(spans: &[Span], attrs: &PromotedAttrs) -> Extracted {
    let mut cols: Vec<Vec<Option<Scalar>>> = attrs.iter().map(|_| Vec::with_capacity(spans.len())).collect();
    for s in spans {
        let root: Option<Value> = serde_json::from_str(&s.attributes_json).ok();
        for (a, col) in attrs.iter().zip(cols.iter_mut()) {
            col.push(root.as_ref().and_then(|r| lookup(r, &a.path)).and_then(|v| match v {
                Value::Number(n) => n.as_f64().map(|f| Scalar::Num(f, n.as_i64())),
                Value::Bool(b) => Some(Scalar::Bool(*b)),
                Value::String(s) => Some(Scalar::Str(s.clone())),
                _ => None,
            }));
        }
    }
    Extracted { attrs: attrs.as_slice().to_vec(), cols }
}

/// Promoted attributes as stored in one run's `cols` sidecar: the run's whole promoted list, with
/// per-row numbers for the numeric ones (string/bool values live only in the Parquet columns).
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct PromotedCols {
    pub cols: Vec<PromotedColumn>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct PromotedColumn {
    pub attr: PromotedAttr,
    /// `Some` exactly for `f64` / `i64` attributes: the JSON number per row (`None` = no number).
    pub numbers: Option<Vec<Option<f64>>>,
}

impl PromotedCols {
    pub(crate) fn from_extracted(ex: &Extracted) -> Self {
        let cols = ex
            .attrs
            .iter()
            .zip(&ex.cols)
            .map(|(attr, vals)| PromotedColumn {
                attr: attr.clone(),
                numbers: attr.ty.is_numeric().then(|| {
                    vals.iter().map(|v| match v {
                        Some(Scalar::Num(f, _)) => Some(*f),
                        _ => None,
                    }).collect()
                }),
            })
            .collect();
        Self { cols }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.cols.is_empty()
    }

    /// Per-row numbers for `path_lower` when this run promoted it as `f64` or `i64`.
    pub(crate) fn numbers(&self, path_lower: &str) -> Option<&[Option<f64>]> {
        self.cols.iter().find(|c| c.attr.path == path_lower).and_then(|c| c.numbers.as_deref())
    }

    pub(crate) fn attrs(&self) -> impl Iterator<Item = &PromotedAttr> {
        self.cols.iter().map(|c| &c.attr)
    }

    fn encode(&self) -> Result<Vec<u8>> {
        bincode::serialize(&self.cols).map_err(|e| KuraError::Internal(format!("cols promoted bincode: {e}")))
    }

    /// Decode and check the promoted block of a `cols` v4 sidecar holding `rows` rows. Corrupt
    /// input returns `CorruptData`: bad paths, duplicates, wrong value presence, row-count
    /// mismatches, non-finite numbers, and trailing bytes are all rejected.
    ///
    /// The block is the `bincode` 1 encoding of `Vec<PromotedColumn>` (little-endian `u64`
    /// lengths, `u32` enum tags, `u8` option tags), read by hand so every count is checked before
    /// anything is allocated: a plain `bincode::deserialize` would grow a `Vec<Option<f64>>` of 16
    /// bytes per element from 1-byte `None` tags before the row count could be compared.
    pub(crate) fn decode(bytes: &[u8], rows: usize) -> Result<Self> {
        let bad = |m: String| KuraError::CorruptData(format!("cols promoted block: {m}"));
        let mut r = BlockReader { buf: bytes };
        let n_cols = r.u64()?;
        if n_cols > MAX_PROMOTED_ATTRS as u64 {
            return Err(bad(format!("{n_cols} attributes exceed {MAX_PROMOTED_ATTRS}")));
        }
        let mut cols: Vec<PromotedColumn> = Vec::with_capacity(n_cols as usize);
        for _ in 0..n_cols {
            let path_len = r.u64()?;
            if path_len > MAX_PROMOTED_PATH_BYTES as u64 {
                return Err(bad(format!("path length {path_len} exceeds {MAX_PROMOTED_PATH_BYTES}")));
            }
            let path = std::str::from_utf8(r.take(path_len as usize)?).map_err(|_| bad("path is not UTF-8".into()))?;
            if !valid_path(path) || cols.iter().any(|d| d.attr.path == path) {
                return Err(bad(format!("invalid or repeated path '{}'", path.escape_debug())));
            }
            let ty = match r.u32()? {
                0 => PromotedType::F64,
                1 => PromotedType::I64,
                2 => PromotedType::Bool,
                3 => PromotedType::String,
                t => return Err(bad(format!("unknown type tag {t}"))),
            };
            let numbers = match (r.u8()?, ty.is_numeric()) {
                (0, false) => None,
                (1, true) => {
                    let len = r.u64()?;
                    // Each row takes at least its 1-byte tag, so a valid length also fits the input.
                    if len != rows as u64 || len > r.buf.len() as u64 {
                        return Err(bad(format!("'{path}' holds {len} numbers for {rows} rows")));
                    }
                    let mut nums = Vec::with_capacity(rows);
                    for _ in 0..rows {
                        nums.push(match r.u8()? {
                            0 => None,
                            1 => match f64::from_le_bytes(r.take(8)?.try_into().expect("8 bytes")) {
                                f if f.is_finite() => Some(f),
                                _ => return Err(bad(format!("'{path}' holds a non-finite number"))),
                            },
                            t => return Err(bad(format!("bad option tag {t}"))),
                        });
                    }
                    Some(nums)
                }
                (t, _) => return Err(bad(format!("'{path}' numbers tag {t} does not match type {ty:?}"))),
            };
            cols.push(PromotedColumn { attr: PromotedAttr { path: path.to_string(), ty }, numbers });
        }
        if !r.buf.is_empty() {
            return Err(bad(format!("{} trailing bytes", r.buf.len())));
        }
        Ok(Self { cols })
    }
}

/// Little-endian cursor over a promoted block; running out of bytes is `CorruptData`.
struct BlockReader<'a> {
    buf: &'a [u8],
}

impl<'a> BlockReader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.buf.len() < n {
            return Err(KuraError::CorruptData("cols promoted block: truncated".into()));
        }
        let (head, rest) = self.buf.split_at(n);
        self.buf = rest;
        Ok(head)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().expect("4 bytes")))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().expect("8 bytes")))
    }
}

/// Frame a `cols` v4 payload (written only when the run promotes at least one attribute).
pub(crate) fn frame_cols_v4(v2_body: &[u8], feed: Option<&[u8]>, promoted: &PromotedCols) -> Result<Vec<u8>> {
    let block = promoted.encode()?;
    let feed = feed.unwrap_or_default();
    let len32 = |n: usize| u32::try_from(n).map_err(|_| KuraError::Internal("cols v4 section exceeds u32".into()));
    let mut out = Vec::with_capacity(16 + v2_body.len() + feed.len() + block.len());
    out.extend_from_slice(COLS_V4_MAGIC);
    out.extend_from_slice(&len32(v2_body.len())?.to_le_bytes());
    out.extend_from_slice(v2_body);
    out.extend_from_slice(&len32(feed.len())?.to_le_bytes());
    out.extend_from_slice(feed);
    out.extend_from_slice(&block);
    Ok(out)
}

/// Sections of a `cols` v4 body (after the magic): `(v2 body, feed column if any, promoted block)`.
pub(crate) fn split_cols_v4(body: &[u8]) -> Result<(&[u8], Option<&[u8]>, &[u8])> {
    let bad = || KuraError::CorruptData("cols v4 section lengths overrun the sidecar".into());
    let take = |buf: &[u8]| -> Result<(usize, usize)> {
        let n = buf.get(..4).ok_or_else(bad)?;
        let len = u32::from_le_bytes(n.try_into().map_err(|_| bad())?) as usize;
        if buf.len() - 4 < len {
            return Err(bad());
        }
        Ok((4, 4 + len))
    };
    let (s, e) = take(body)?;
    let (v2, rest) = (&body[s..e], &body[e..]);
    let (s, e) = take(rest)?;
    let feed = &rest[s..e];
    Ok((v2, (!feed.is_empty()).then_some(feed), &rest[e..]))
}
