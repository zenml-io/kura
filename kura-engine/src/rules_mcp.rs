//! MCP tools for saved rules. `kura_list_rules` and `kura_dry_run_rule` need any token that
//! covers `read` on HTTP `/mcp`; `kura_save_rule`, `kura_delete_rule` and `kura_backfill_rule`
//! need a `rules` or `admin` token (the same split as the HTTP routes).

use serde_json::{json, Value};

use crate::auth::Role;
use crate::engine::Kura;
use crate::rules::RuleSpec;
use crate::rules_eval::{RuleBackfillRequest, RuleDryRunRequest};

/// Tool definitions appended to `tools/list`.
pub(crate) fn tool_definitions() -> Vec<Value> {
    let rule = json!({
        "type": "object",
        "description": "Rule definition: exactly one of `traces` (a kura_query_traces body without window/limit/cursor) or `threads` (a kura_query_threads body); `match_means` says whether a match is a `violation` or a `pass`; optional `q` (search grammar) limits which traces the rule applies to.",
        "properties": {
            "name": { "type": "string" },
            "description": { "type": "string" },
            "traces": { "type": "object" },
            "threads": { "type": "object" },
            "q": { "type": "string" },
            "match_means": { "type": "string", "enum": ["violation", "pass"] },
            "settled_for_ms": { "type": "integer", "minimum": 0 },
            "enabled": { "type": "boolean", "default": true }
        },
        "required": ["match_means"]
    });
    // `kura_save_rule` needs a name; a dry-run of an unsaved definition does not.
    let mut named_rule = rule.clone();
    named_rule["required"] = json!(["name", "match_means"]);
    vec![
        json!({
            "name": "kura_list_rules",
            "description": "List saved rules (or one rule by `name`). Each rule is checked automatically against every settled trace; verdicts are annotations with key `rule:<name>`, label `pass`/`violation`, source `kura-rule` (search `label.rule:<name>:violation`).",
            "inputSchema": { "type": "object", "additionalProperties": false, "properties": { "name": { "type": "string" } } }
        }),
        json!({
            "name": "kura_dry_run_rule",
            "description": "Show what a saved rule (`name`) or an unsaved definition (`rule`) would decide over a time window, with the violating step and span id. Writes nothing.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "name": { "type": "string" },
                    "rule": rule,
                    "window_start_ms": { "type": "integer" },
                    "window_end_ms": { "type": "integer" },
                    "limit": { "type": "integer", "default": 100, "maximum": 1000 },
                    "include_passes": { "type": "boolean", "default": false }
                }
            }
        }),
        json!({
            "name": "kura_save_rule",
            "description": "Create or replace a saved rule (rules or admin token). A changed definition bumps the rule version; the writer then checks new traces automatically. Set `backfill: true` to also judge existing traces now (one page budget; continue with kura_backfill_rule).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": { "rule": named_rule, "backfill": { "type": "boolean", "default": false } },
                "required": ["rule"]
            }
        }),
        json!({
            "name": "kura_delete_rule",
            "description": "Delete a saved rule (rules or admin token). Verdicts it already wrote stay as annotations.",
            "inputSchema": { "type": "object", "additionalProperties": false, "properties": { "name": { "type": "string" } }, "required": ["name"] }
        }),
        json!({
            "name": "kura_backfill_rule",
            "description": "Judge a saved rule over existing traces (or threads) in a window and write the verdicts (rules or admin token). Pass `next_cursor` back as `cursor` to continue.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "name": { "type": "string" },
                    "window_start_ms": { "type": "integer" },
                    "window_end_ms": { "type": "integer" },
                    "cursor": { "type": "string" },
                    "max_targets": { "type": "integer", "default": 2000, "maximum": 20000 }
                },
                "required": ["name"]
            }
        }),
    ]
}

/// Run a rule tool; `None` when `name` is not a rule tool.
/// The write tools (`kura_save_rule`, `kura_delete_rule`, `kura_backfill_rule`) need a `role` that
/// covers [`Role::Rules`]; the read tools work for every role that reached `/mcp`.
pub(crate) async fn execute(engine: &Kura, name: &str, mut args: Value, role: Role) -> Option<Result<Value, String>> {
    let writes = matches!(name, "kura_save_rule" | "kura_delete_rule" | "kura_backfill_rule");
    if !writes && !matches!(name, "kura_list_rules" | "kura_dry_run_rule") {
        return None;
    }
    if writes && !role.covers(Role::Rules) {
        return Some(Err(format!("forbidden: {name} requires a rules or admin token on HTTP /mcp")));
    }
    let to_value = |v: Result<Value, crate::model::KuraError>| v.map_err(|e| e.to_string());
    let bad = |e: serde_json::Error| format!("invalid {name} args: {e}");
    let take_name = |args: &mut Value| args.as_object_mut().and_then(|o| o.remove("name")).and_then(|v| v.as_str().map(str::to_owned));
    Some(match name {
        "kura_list_rules" => match take_name(&mut args) {
            Some(n) => to_value(engine.get_rule(&n).await.map(|r| json!({ "rules": r.into_iter().collect::<Vec<_>>() }))),
            None => to_value(engine.list_rules().await.map(|r| json!({ "rules": r }))),
        },
        "kura_dry_run_rule" => match serde_json::from_value::<RuleDryRunRequest>(args) {
            Ok(req) => to_value(engine.dry_run_rule(&req).await.map(|r| json!(r))),
            Err(e) => Err(bad(e)),
        },
        "kura_save_rule" => {
            let backfill = args.get("backfill").and_then(Value::as_bool).unwrap_or(false);
            let spec = match args.get_mut("rule").map(Value::take).map(serde_json::from_value::<RuleSpec>) {
                Some(Ok(spec)) => spec,
                Some(Err(e)) => return Some(Err(bad(e))),
                None => return Some(Err(format!("invalid {name} args: missing `rule`"))),
            };
            let Some(rule_name) = spec.name.clone() else { return Some(Err("rule `name` is required".into())) };
            match engine.put_rule(&rule_name, spec).await {
                Err(e) => Err(e.to_string()),
                Ok(rule) if backfill => to_value(engine.backfill_rule(&rule_name, &RuleBackfillRequest::default()).await.map(|b| json!({ "rule": rule, "backfill": b }))),
                Ok(rule) => Ok(json!({ "rule": rule })),
            }
        }
        "kura_delete_rule" => match take_name(&mut args) {
            Some(n) => to_value(engine.delete_rule(&n).await.map(|d| json!({ "deleted": d }))),
            None => Err(format!("invalid {name} args: missing `name`")),
        },
        _ => match (take_name(&mut args), serde_json::from_value::<RuleBackfillRequest>(args)) {
            (Some(n), Ok(req)) => to_value(engine.backfill_rule(&n, &req).await.map(|r| json!(r))),
            (None, _) => Err(format!("invalid {name} args: missing `name`")),
            (_, Err(e)) => Err(bad(e)),
        },
    })
}
