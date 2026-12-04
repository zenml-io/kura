//! JSON whitespace escapes in indexed text (`\n`, `\r`, `\t` written as two bytes).
//!
//! Agents often store prompts JSON-encoded, so a line break arrives as a backslash followed by
//! the letter `n`. The plain tokenizer treats the backslash as a separator but keeps the letter,
//! so the word after the line break was indexed as `nhello` and `prompt:hello` missed it.
//!
//! The rule, shared by the indexer (`index.rs`) and the phrase planner (`search.rs`):
//! - Backslashes are read left to right in pairs: `\\` is one escaped backslash, so in `C:\\new`
//!   the `n` is an ordinary letter and `new` is a token.
//! - A backslash that starts an escape, followed by `n`, `r` or `t`, makes that letter a
//!   separator: `line1\nhello` gives the tokens `line1` and `hello` (never `nhello`).
//! - Raw text with a single backslash reads the same way: an unescaped Windows path `C:\new`
//!   gives `c` and `ew`. Its JSON-encoded form `C:\\new` gives `new`. The rule runs on the
//!   lowercased text, so `\N`, `\R` and `\T` count too (JSON encoders never write those).
//! - So that `*infix*` and the legacy substring query stay exact substring matches of the raw
//!   text, each escape also adds one *glued* term: the backslash, the letter, and up to 63 of the
//!   alphanumeric bytes after it (`\nhello`). Exact and prefix queries never contain a
//!   backslash, so only substring lookups can reach a glued term: `*nhello*` still matches
//!   `line1\nhello` (as DuckDB `contains` does), while `prompt:nhello` and `nhel*` do not.

/// Longest alphanumeric needle the FTS substring index answers (`index::MAX_FAST_NEEDLE_BYTES`).
const MAX_NEEDLE_BYTES: usize = 64;

pub(crate) fn is_ws_escape_letter(b: u8) -> bool {
    matches!(b, b'n' | b'r' | b't')
}

/// Byte positions of the letters of every `\n`, `\r`, `\t` escape in `bytes`, reading backslashes
/// in pairs from the left (any backslash plus the byte after it is one escape).
pub(crate) fn ws_escape_letters(bytes: &[u8]) -> Vec<usize> {
    let mut out = Vec::new();
    if !bytes.contains(&b'\\') {
        return out;
    }
    let mut i = 0;
    while i + 1 < bytes.len() {
        if bytes[i] == b'\\' {
            if is_ws_escape_letter(bytes[i + 1]) {
                out.push(i + 1);
            }
            i += 2;
        } else {
            i += 1;
        }
    }
    out
}

/// `lower` with each escape letter replaced by a space, so both tokenizer passes split there.
pub(crate) fn mask_letters(lower: &str, letters: &[usize]) -> String {
    let mut bytes = lower.as_bytes().to_vec();
    for &p in letters {
        bytes[p] = b' ';
    }
    // Only ASCII letters became ASCII spaces, so the bytes are still valid UTF-8.
    String::from_utf8(bytes).unwrap_or_else(|_| lower.to_string())
}

/// Emit the glued substring-only term for each escape letter (see the module docs).
pub(crate) fn visit_glued_terms<'a>(lower: &'a str, letters: &[usize], mut emit: impl FnMut(&'a str)) {
    let bytes = lower.as_bytes();
    for &p in letters {
        let mut end = p + 1;
        while end < bytes.len() && end - p < MAX_NEEDLE_BYTES && bytes[end].is_ascii_alphanumeric() {
            end += 1;
        }
        emit(&lower[p - 1..end]);
    }
}
