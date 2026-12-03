//! Saved rules: stored `POST /v1/traces/query` or `POST /v1/threads/query` bodies that the writer
//! checks against every settled trace (or thread) and records as annotations.
//!
//! **Storage.** All rules live in one JSON object, `rules/CURRENT`, next to (never inside) the
//! manifest `CURRENT`. Every change reads it with its ETag and writes it back with a conditional
//! PUT (`If-Match`, or `If-None-Match: *` for the first rule), retrying on a lost race, so two
//! admins editing at once never lose an edit. Read-only replicas read the same object, so rules
//! reach them without any manifest change, and the manifest protocol (and its TLA+ model) stays
//! untouched.
//!
//! **Versions.** Creating a rule gives it version 1. A `PUT` that changes anything bumps the
//! version by one; a `PUT` with an identical definition keeps the version, so re-applying the same
//! config does not rewrite every verdict.
//!
//! **Verdicts.** See `rules_eval.rs` (how one rule is judged) and `rules_watch.rs` (when).

use serde::{Deserialize, Serialize};

use crate::engine::Kura;
use crate::model::{KuraError, Result, ThreadPatternQuery, TracePatternQuery};
use crate::store::PutOutcome;

/// Object key (under the store prefix) holding every saved rule.
pub(crate) const RULES_KEY: &str = "rules/CURRENT";
/// `source` of every verdict annotation. One constant source means a verdict's identity is
/// `(target, "rule:<name>", "kura-rule")`, so a newer verdict for the same rule and target (new
/// version, or late spans) replaces the older one under commit-order latest-wins.
pub const VERDICT_SOURCE: &str = "kura-rule";
/// How long a trace must go without new spans before rules judge it, unless a rule overrides it.
pub const DEFAULT_SETTLED_FOR_MS: u64 = 30_000;
const MAX_SETTLED_FOR_MS: u64 = 7 * 24 * 3_600 * 1_000;
const MAX_RULES: usize = 256;
const MAX_NAME_LEN: usize = 64;
const MAX_DESCRIPTION_LEN: usize = 1_024;
const MAX_Q_LEN: usize = 4_096;
const CAS_ATTEMPTS: usize = 8;
/// `limit` stored in a rule's pattern; scans ignore it (every target is judged).
const RULE_LIMIT: usize = 50;
/// Names that collide with fixed routes under `/v1/rules/`.
const RESERVED_NAMES: [&str; 1] = ["dry-run"];

/// What a pattern match means for a rule's verdict.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MatchMeans {
    /// A matching trace breaks the rule (the pattern describes the bad case).
    Violation,
    /// A matching trace follows the rule; an in-scope trace that does not match breaks it.
    Pass,
}

/// Body of `POST /v1/rules` (create) and `PUT /v1/rules/{name}` (create or replace).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleSpec {
    /// Required on create; on `PUT` it may be omitted but must equal the path name if given.
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    /// A `POST /v1/traces/query` body (without `window_*`, `limit`, `cursor`). Exactly one of
    /// `traces` and `threads` must be set.
    #[serde(default)]
    pub traces: Option<TracePatternQuery>,
    /// A `POST /v1/threads/query` body (without `window_*`, `limit`, `cursor`).
    #[serde(default)]
    pub threads: Option<ThreadPatternQuery>,
    /// Optional `/v1/search` expression: the rule applies only to traces (threads) with at least
    /// one span matching it. Everything in the pattern decides the verdict; only `q` decides scope.
    #[serde(default)]
    pub q: Option<String>,
    pub match_means: MatchMeans,
    /// Per-rule override of how long a trace must be idle before this rule judges it.
    #[serde(default)]
    pub settled_for_ms: Option<u64>,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

fn default_enabled() -> bool {
    true
}

/// A stored rule as returned by `GET /v1/rules`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SavedRule {
    pub name: String,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traces: Option<TracePatternQuery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threads: Option<ThreadPatternQuery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub q: Option<String>,
    pub match_means: MatchMeans,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_for_ms: Option<u64>,
    pub enabled: bool,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    /// Change-feed horizon when the rule was first saved. Every row committed after that has a
    /// larger stamp, so a watcher that starts with no `rules/STATE` (say, after a crash before its
    /// first checkpoint) reads from the oldest enabled rule's value and skips no trace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_feed_ms: Option<i64>,
}

impl SavedRule {
    /// Annotation key of this rule's verdicts.
    pub fn verdict_key(&self) -> String {
        format!("rule:{}", self.name)
    }

    pub(crate) fn settle_ms(&self, default_ms: u64) -> u64 {
        self.settled_for_ms.unwrap_or(default_ms)
    }

    /// Everything that defines the verdict, so `PUT` can tell a real change from a re-apply.
    fn definition(&self) -> serde_json::Value {
        serde_json::json!([self.description, self.traces, self.threads, self.q, self.match_means, self.settled_for_ms, self.enabled])
    }
}

/// The whole `rules/CURRENT` document.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct RulesDoc {
    pub format: u32,
    pub rules: Vec<SavedRule>,
}

pub(crate) fn validate_name(name: &str) -> Result<()> {
    let ok_char = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_' | '.');
    let first_ok = name.chars().next().is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    if name.is_empty() || name.len() > MAX_NAME_LEN || !first_ok || !name.chars().all(ok_char) {
        return Err(KuraError::InvalidInput(format!(
            "rule name '{name}' must be 1..={MAX_NAME_LEN} chars of a-z, 0-9, '-', '_', '.' starting with a letter or digit"
        )));
    }
    if RESERVED_NAMES.contains(&name) {
        return Err(KuraError::InvalidInput(format!("rule name '{name}' is reserved")));
    }
    Ok(())
}

/// Check and normalise a spec into a rule (version and timestamps are filled in by the caller).
/// The pattern itself is checked by running it over an empty trace set (`rules_eval`), so a
/// saved rule accepts exactly what `POST /v1/traces/query` accepts.
pub(crate) fn rule_from_spec(name: &str, spec: RuleSpec, now_ms: i64) -> Result<SavedRule> {
    validate_name(name)?;
    let bad = |m: &str| Err(KuraError::InvalidInput(m.to_string()));
    let (mut traces, mut threads) = (spec.traces, spec.threads);
    match (&mut traces, &mut threads) {
        (Some(t), None) => {
            if t.window_start_ms.is_some() || t.window_end_ms.is_some() || t.cursor.is_some() {
                return bad("a saved rule judges each settled trace: remove window_start_ms, window_end_ms and cursor from `traces`");
            }
            t.limit = RULE_LIMIT;
        }
        (None, Some(t)) => {
            if t.window_start_ms.is_some() || t.window_end_ms.is_some() || t.cursor.is_some() {
                return bad("a saved rule judges each settled thread: remove window_start_ms, window_end_ms and cursor from `threads`");
            }
            t.limit = RULE_LIMIT;
        }
        _ => return bad("a rule needs exactly one of `traces` (a /v1/traces/query body) or `threads` (a /v1/threads/query body)"),
    }
    let q = spec.q.map(|q| q.trim().to_string()).filter(|q| !q.is_empty());
    if let Some(ref q) = q {
        if q.len() > MAX_Q_LEN {
            return bad("rule `q` is longer than 4096 bytes");
        }
        crate::search::parse_query(q, now_ms)?;
    }
    let description = spec.description.map(|d| d.trim().to_string()).filter(|d| !d.is_empty());
    if description.as_ref().is_some_and(|d| d.len() > MAX_DESCRIPTION_LEN) {
        return bad("rule description is longer than 1024 bytes");
    }
    if spec.settled_for_ms.is_some_and(|s| s > MAX_SETTLED_FOR_MS) {
        return bad("settled_for_ms must be at most 7 days (604800000)");
    }
    Ok(SavedRule {
        name: name.to_string(),
        version: 1,
        description,
        traces,
        threads,
        q,
        match_means: spec.match_means,
        settled_for_ms: spec.settled_for_ms,
        enabled: spec.enabled,
        created_at_ms: now_ms,
        updated_at_ms: now_ms,
        created_feed_ms: None,
    })
}

/// How a CAS update ended.
enum Edit<T> {
    /// Write the changed document and return `T`.
    Write(T),
    /// Nothing to write; return `T` as is.
    Keep(T),
}

impl Kura {
    /// Strong read of `rules/CURRENT` with its ETag (`None` when no rule was ever saved).
    pub(crate) async fn load_rules_doc(&self) -> Result<(RulesDoc, Option<String>)> {
        let key = self.io.prefixed_key(RULES_KEY);
        match self.io.get_with_etag(&key).await? {
            None => Ok((RulesDoc { format: 1, rules: Vec::new() }, None)),
            Some((bytes, etag)) => {
                let doc: RulesDoc = serde_json::from_slice(&bytes)
                    .map_err(|e| KuraError::CorruptData(format!("{RULES_KEY}: {e}")))?;
                if doc.format != 1 {
                    return Err(KuraError::CorruptData(format!("{RULES_KEY}: unsupported format {}", doc.format)));
                }
                Ok((doc, Some(etag)))
            }
        }
    }

    /// Read-modify-write `rules/CURRENT` under its ETag, retrying when another writer won.
    async fn edit_rules<T>(&self, f: impl Fn(&mut RulesDoc, i64) -> Result<Edit<T>>) -> Result<T> {
        if self.cfg.read_only {
            return Err(KuraError::ReadOnly("read-only replica cannot change rules".into()));
        }
        let key = self.io.prefixed_key(RULES_KEY);
        for _ in 0..CAS_ATTEMPTS {
            // A writer fenced out by a newer one must not change rules behind its back.
            if self.is_fenced_out() {
                return Err(KuraError::ManifestConflict(format!("this writer was fenced out; {RULES_KEY} is not changed")));
            }
            let (mut doc, etag) = self.load_rules_doc().await?;
            let out = match f(&mut doc, self.catalog.now_ms())? {
                Edit::Keep(out) => return Ok(out),
                Edit::Write(out) => out,
            };
            doc.rules.sort_by(|a, b| a.name.cmp(&b.name));
            let bytes = bytes::Bytes::from(serde_json::to_vec(&doc).map_err(|e| KuraError::Internal(e.to_string()))?);
            let put = match etag {
                Some(ref e) => self.io.put_if_match(&key, e, bytes).await?,
                None => self.io.put_if_absent(&key, bytes).await?,
            };
            if let PutOutcome::Stored { .. } = put {
                return Ok(out);
            }
        }
        Err(KuraError::ManifestConflict(format!("{RULES_KEY} kept changing under concurrent edits; retry")))
    }

    /// All saved rules, sorted by name.
    pub async fn list_rules(&self) -> Result<Vec<SavedRule>> {
        Ok(self.load_rules_doc().await?.0.rules)
    }

    pub async fn get_rule(&self, name: &str) -> Result<Option<SavedRule>> {
        Ok(self.list_rules().await?.into_iter().find(|r| r.name == name))
    }

    /// `POST /v1/rules`: save a new rule at version 1 (`409` if the name is taken).
    pub async fn create_rule(&self, spec: RuleSpec) -> Result<SavedRule> {
        let name = spec.name.clone().ok_or_else(|| KuraError::InvalidInput("rule `name` is required".into()))?;
        let candidate = rule_from_spec(&name, spec, self.catalog.now_ms())?;
        self.run_guarded_query(self.check_rule_pattern(&candidate)).await?;
        let feed = crate::feed::feed_horizon(&self.catalog.pin());
        self.edit_rules(|doc, now| {
            if doc.rules.iter().any(|r| r.name == name) {
                return Err(KuraError::ManifestConflict(format!("rule '{name}' already exists; use PUT /v1/rules/{name} to change it")));
            }
            if doc.rules.len() >= MAX_RULES {
                return Err(KuraError::InvalidInput(format!("at most {MAX_RULES} rules can be saved")));
            }
            let rule = SavedRule { created_at_ms: now, updated_at_ms: now, created_feed_ms: Some(feed), ..candidate.clone() };
            doc.rules.push(rule.clone());
            Ok(Edit::Write(rule))
        })
        .await
    }

    /// `PUT /v1/rules/{name}`: create or replace. A changed definition bumps the version.
    pub async fn put_rule(&self, name: &str, spec: RuleSpec) -> Result<SavedRule> {
        if spec.name.as_deref().is_some_and(|n| n != name) {
            return Err(KuraError::InvalidInput("body `name` must match the rule name in the path".into()));
        }
        let candidate = rule_from_spec(name, spec, self.catalog.now_ms())?;
        self.run_guarded_query(self.check_rule_pattern(&candidate)).await?;
        let feed = crate::feed::feed_horizon(&self.catalog.pin());
        self.edit_rules(|doc, now| {
            let count = doc.rules.len();
            match doc.rules.iter_mut().find(|r| r.name == name) {
                Some(old) if old.definition() == candidate.definition() => Ok(Edit::Keep(old.clone())),
                Some(old) => {
                    let (version, created_at_ms, created_feed_ms) = (old.version + 1, old.created_at_ms, old.created_feed_ms.or(Some(feed)));
                    *old = SavedRule { version, created_at_ms, updated_at_ms: now, created_feed_ms, ..candidate.clone() };
                    Ok(Edit::Write(old.clone()))
                }
                None if count >= MAX_RULES => Err(KuraError::InvalidInput(format!("at most {MAX_RULES} rules can be saved"))),
                None => {
                    let rule = SavedRule { created_at_ms: now, updated_at_ms: now, created_feed_ms: Some(feed), ..candidate.clone() };
                    doc.rules.push(rule.clone());
                    Ok(Edit::Write(rule))
                }
            }
        })
        .await
    }

    /// `DELETE /v1/rules/{name}`: stop evaluating a rule. Verdicts it already wrote stay as
    /// annotations (they are history); returns `false` if no such rule existed.
    pub async fn delete_rule(&self, name: &str) -> Result<bool> {
        self.edit_rules(|doc, _| {
            let before = doc.rules.len();
            doc.rules.retain(|r| r.name != name);
            Ok(if doc.rules.len() == before { Edit::Keep(false) } else { Edit::Write(true) })
        })
        .await
    }
}
