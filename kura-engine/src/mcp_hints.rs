//! Error messages that say how to fix the call: MCP argument errors name the offending field and
//! show a valid example; search-query errors name the offending token and show a valid form.

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::model::KuraError;

/// A valid argument object for each MCP tool.
pub(crate) fn example(tool: &str) -> &'static str {
    match tool {
        "kura_search" => r#"{"q": "status:error AND tool:search AND start:>now-1h", "limit": 20, "format": "compact"}"#,
        "kura_aggregate" => r#"{"q": "start:>now-6h", "grain": "traces", "bucket": "1h", "group_by": ["agent"], "sort_by": "error_rate"}"#,
        "kura_query_traces" => r#"{"root": {"status": "ok"}, "any_child": {"span_type": "tool", "status": "error"}, "limit": 10}"#,
        "kura_query_threads" => r#"{"min_repeated_prompts": 2, "limit": 10}"#,
        "kura_get_trace" => r#"{"trace_id": "01JEZ0000000000000000000AA", "max_bytes": 32768, "from_step": 1}"#,
        "kura_get_thread" => r#"{"thread_id": "th-123", "max_bytes": 32768}"#,
        "kura_get_span_field" => r#"{"trace_id": "01JEZ0000000000000000000AA", "span_id": "01JEZ0000000000000000000AB", "field": "prompt", "offset": 4096}"#,
        "kura_diff_traces" => r#"{"trace_a": "01JEZ0000000000000000000AA", "trace_b": "01JEZ0000000000000000000AB", "align": true}"#,
        "kura_trace_variants" => r#"{"sequence_by": "tool_name", "collapse_repeats": true, "limit": 20}"#,
        "kura_annotate" => r#"{"trace_id": "01JEZ0000000000000000000AA", "step": 3, "key": "triage", "label": "tool-timeout"}"#,
        "kura_changes" => r#"{"after": "<next_position from the previous call>", "limit": 100}"#,
        "kura_duckdb_view_sql" => r#"{"source": "local"}"#,
        "kura_sql" => r#"{"sql": "SELECT agent, count(*) AS errors FROM kura_spans WHERE status = 'error' GROUP BY agent ORDER BY errors DESC", "limit": 50, "format": "compact"}"#,
        _ => "{}",
    }
}

/// Deserialize tool arguments; on failure name the field and show a valid example.
pub(crate) fn parse_args<T: DeserializeOwned>(tool: &str, args: Value) -> Result<T, String> {
    let e = match serde_json::from_value::<T>(args.clone()) {
        Ok(v) => return Ok(v),
        Err(e) => e.to_string(),
    };
    Err(format!("invalid {tool} arguments: {}. Valid example: {}", locate(&args, &e, |v| serde_json::from_value::<T>(v).err().map(|e| e.to_string())), example(tool)))
}

/// serde names unknown and missing fields but not the field of a type error: find the top-level
/// key to blame. First choice: the key whose removal makes the arguments valid. Else: a key whose
/// removal changes the error to another one that is not a missing field (removing a valid
/// required field only trades the error for "missing field", which says nothing about it).
fn locate(args: &Value, err: &str, check: impl Fn(Value) -> Option<String>) -> String {
    if err.contains("unknown field") || err.contains("missing field") {
        return err.to_string();
    }
    let Some(obj) = args.as_object() else {
        return format!("arguments must be a JSON object ({err})");
    };
    let without = |key: &str| {
        let mut rest = obj.clone();
        rest.remove(key);
        check(Value::Object(rest))
    };
    let blamed = obj
        .keys()
        .find(|k| without(k).is_none())
        .or_else(|| obj.keys().find(|k| without(k).is_some_and(|e2| e2 != err && !e2.contains("missing field"))));
    match blamed {
        Some(key) => format!("field `{key}`: {err}"),
        None => err.to_string(),
    }
}

/// Add the offending token and a valid form to a search query error.
pub(crate) fn search_hint(q: &str, e: KuraError) -> KuraError {
    let KuraError::InvalidInput(msg) = e else { return e };
    let msg = readable_tokens(&msg);
    let hint = [
        ("unterminated quoted", r#"close the quote, e.g. completion:"I cannot help with that""#),
        ("invalid duration", "use a number with ms, s, m, h or d, e.g. duration:>30s or start:>now-24h"),
        ("invalid timestamp", "use epoch milliseconds or now-<duration>, e.g. start:>now-24h or start:>=1767225600000"),
        ("invalid tokens", "use an integer, e.g. tokens:>1000"),
        ("invalid input_tokens", "use an integer, e.g. input_tokens:>=500"),
        ("invalid output_tokens", "use an integer, e.g. output_tokens:>=500"),
        ("invalid cost", "use a number in USD, e.g. cost:>0.05"),
        ("invalid score", "use a number, e.g. score.correctness:<0.5"),
        ("missing value after", "give a value after ':', e.g. label.triage:tool-timeout"),
        ("missing closing ')'", "close every '(', e.g. (tool:search OR tool:fetch) AND status:error"),
        ("unexpected token", "AND, OR and NOT need a term on each side and parentheses must match, e.g. status:error AND NOT tool:search"),
        ("unexpected end", "the query ends with an operator; finish it, e.g. status:error AND tool:search"),
        ("unexpected trailing", "join terms with AND or OR and match every ')', e.g. (tool:a OR tool:b) AND status:error"),
        ("empty search term", r#"give a term, e.g. agent:checkout or "exact phrase""#),
        ("nesting exceeds", "use fewer nested parentheses"),
    ]
    .iter()
    .find(|(k, _)| msg.contains(k))
    .map(|(_, h)| *h);
    let shown = crate::mcp_budget::head(q, 200);
    match hint {
        Some(h) => KuraError::InvalidInput(format!("{msg}; {h} (query: {shown:?})")),
        None => KuraError::InvalidInput(msg),
    }
}

/// `unexpected token Word("x") in search query` -> `unexpected token 'x' in search query`,
/// `RParen` -> `')'`, `And` -> `'AND'`. Only the token the parser names is rewritten; the rest of
/// the message (which can quote the caller's query) is left exactly as it was.
fn readable_tokens(msg: &str) -> String {
    let (Some(at), Some(end)) = (msg.find("token "), msg.rfind(" in search query")) else { return msg.to_string() };
    let start = at + "token ".len();
    if end < start {
        return msg.to_string();
    }
    let tok = &msg[start..end];
    let tok = tok.strip_prefix("Some(").and_then(|t| t.strip_suffix(')')).unwrap_or(tok);
    let shown = match tok {
        "LParen" => "'('".to_string(),
        "RParen" => "')'".to_string(),
        "And" => "'AND'".to_string(),
        "Or" => "'OR'".to_string(),
        "Not" => "'NOT'".to_string(),
        _ => {
            let inner = ["Word(", "Quoted("].iter().find_map(|tag| tok.strip_prefix(tag).and_then(|t| t.strip_suffix(')')));
            match inner {
                Some(dbg) => format!("'{}'", serde_json::from_str::<String>(dbg).unwrap_or_else(|_| dbg.to_string())),
                None => return msg.to_string(),
            }
        }
    };
    format!("{}{shown}{}", &msg[..start], &msg[end..])
}
