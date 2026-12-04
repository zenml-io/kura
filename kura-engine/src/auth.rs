//! Bearer-token roles, the route access policy, and the auth middleware for the HTTP server.
//!
//! Five roles exist: `ingest` (write spans), `read` (read, search, export, tail, MCP read
//! tools), `annotate` (everything `read` may do plus `POST /v1/annotations` and MCP
//! `kura_annotate`), `rules` (everything `read` may do plus creating, changing, deleting and
//! backfilling saved rules) and `admin` (everything, including compaction, retention, GC and
//! deletes). Neither `annotate` nor `rules` may ingest spans or call an admin route. Tokens come
//! from `--ingest-token`, `--read-token`, `--annotate-token`, `--rules-token`, `--admin-token`
//! (named after their role in the access log) and from an optional JSON `--tokens-file` of named
//! tokens that Kura re-reads when the file changes, so a token can be rotated without a restart.
//!
//! Enforcement is on whenever the listener is not loopback or any token is configured. With
//! enforcement on, every route except the public probes needs a valid token whose role covers
//! the route; with no tokens configured off loopback that means every such route returns `401`.

use std::io::Read as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use axum::extract::{MatchedPath, Request, State};
use axum::handler::Handler;
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::MethodRouter;
use axum::Router;
use serde::Deserialize;

use crate::access_log;

/// Name recorded in the access log when enforcement is off (loopback listener, no tokens).
pub const LOOPBACK_CALLER_NAME: &str = "loopback-unauthenticated";
/// How often (at most) a request checks whether `--tokens-file` changed on disk.
const TOKENS_FILE_CHECK_INTERVAL: Duration = Duration::from_secs(1);
/// A tokens file larger than this is refused (it holds a few names and secrets, not data).
const MAX_TOKENS_FILE_BYTES: u64 = 1024 * 1024;
const MAX_TOKEN_NAME_LEN: usize = 64;

/// What a token is allowed to do. `Admin` covers every other role; `Annotate` and `Rules` each
/// also cover `Read`, because their clients read before they write (the Kitaru write-back checks
/// that a trace still exists; reviewing a rule uses `dry-run` and `GET /v1/rules`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Ingest,
    Read,
    Annotate,
    Rules,
    Admin,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Ingest => "ingest",
            Role::Read => "read",
            Role::Annotate => "annotate",
            Role::Rules => "rules",
            Role::Admin => "admin",
        }
    }

    /// True when a caller holding `self` may use a route that needs `needed`.
    pub fn covers(self, needed: Role) -> bool {
        self == Role::Admin
            || self == needed
            || (needed == Role::Read && matches!(self, Role::Annotate | Role::Rules))
    }
}

/// True when an annotation targets the saved-rule verdict namespace (`rule:*` keys or the
/// `kura-rule` source). Callers holding only `Role::Annotate` must not forge or overwrite
/// saved-rule verdicts.
pub fn is_reserved_rule_annotation(key: &str, source: &str) -> bool {
    let k = key.trim();
    let reserved_key = k.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("rule:"));
    let reserved_source = source.trim().eq_ignore_ascii_case(crate::rules::VERDICT_SOURCE);
    reserved_key || reserved_source
}

/// The access class of one `(method, route)` pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    /// Never needs a token: liveness/readiness probes and the static UI page. None of these
    /// return or accept trace content.
    Public,
    Ingest,
    Read,
    /// Annotation writes: the `annotate` or `admin` role.
    Annotate,
    /// Saved-rule writes (create, change, delete, backfill): the `rules` or `admin` role.
    Rules,
    Admin,
}

impl Access {
    pub fn required_role(self) -> Option<Role> {
        match self {
            Access::Public => None,
            Access::Ingest => Some(Role::Ingest),
            Access::Read => Some(Role::Read),
            Access::Annotate => Some(Role::Annotate),
            Access::Rules => Some(Role::Rules),
            Access::Admin => Some(Role::Admin),
        }
    }
}

/// Route access policy, keyed by HTTP method and axum route template. The middleware denies
/// any matched route missing from this table (fail closed), and `auth_tests` checks that every
/// route registered on the router appears here.
pub const ROUTE_POLICY: &[(&str, &str, Access)] = &[
    ("GET", "/", Access::Public),
    ("GET", "/v1/healthz", Access::Public),
    ("GET", "/v1/readyz", Access::Public),
    ("GET", "/metrics", Access::Read),
    ("GET", "/v1/stats", Access::Read),
    ("POST", "/v1/traces", Access::Ingest),
    ("POST", "/v1/ingest", Access::Ingest),
    ("POST", "/v1/compact", Access::Admin),
    ("POST", "/v1/admin/gc", Access::Admin),
    ("POST", "/v1/admin/retention", Access::Admin),
    ("POST", "/v1/admin/delete", Access::Admin),
    ("GET", "/v1/threads", Access::Read),
    ("POST", "/v1/threads/query", Access::Read),
    ("POST", "/v1/traces/query", Access::Read),
    ("POST", "/v1/traces/diff", Access::Read),
    ("POST", "/v1/traces/variants", Access::Read),
    ("GET", "/v1/annotations", Access::Read),
    ("POST", "/v1/annotations", Access::Annotate),
    ("GET", "/v1/annotations.parquet", Access::Read),
    ("HEAD", "/v1/annotations.parquet", Access::Read),
    ("POST", "/v1/aggregate", Access::Read),
    ("POST", "/v1/export", Access::Read),
    ("POST", "/mcp", Access::Read),
    ("GET", "/v1/runs", Access::Read),
    ("GET", "/v1/runs/{run_file}", Access::Read),
    ("HEAD", "/v1/runs/{run_file}", Access::Read),
    ("GET", "/v1/duckdb/view.sql", Access::Read),
    ("GET", "/v1/traces/{trace_id}", Access::Read),
    ("GET", "/v1/traces/{trace_id}/spans/{span_id}/field", Access::Read),
    ("GET", "/v1/threads/{thread_id}", Access::Read),
    ("POST", "/v1/spans/filter", Access::Read),
    ("POST", "/v1/search", Access::Read),
    ("GET", "/v1/tail", Access::Read),
    ("GET", "/v1/changes", Access::Read),
    ("GET", "/v1/search/count-by-agent", Access::Read),
    ("GET", "/v1/search/spans", Access::Read),
    // `501` in builds without `--features sql`, so this table is the same in every build.
    ("POST", "/v1/sql", Access::Read),
    ("GET", "/v1/rules", Access::Read),
    ("POST", "/v1/rules", Access::Rules),
    ("POST", "/v1/rules/dry-run", Access::Read),
    ("GET", "/v1/rules/{name}", Access::Read),
    ("PUT", "/v1/rules/{name}", Access::Rules),
    ("DELETE", "/v1/rules/{name}", Access::Rules),
    ("POST", "/v1/rules/{name}/backfill", Access::Rules),
];

/// Look up the access class for a matched route. axum answers `HEAD` on a `GET` route with the
/// `GET` handler, so a `HEAD` without its own entry falls back to the `GET` entry.
pub fn route_access(method: &Method, route: &str) -> Option<Access> {
    let find = |m: &str| {
        ROUTE_POLICY
            .iter()
            .find(|(pm, pr, _)| *pm == m && *pr == route)
            .map(|(_, _, a)| *a)
    };
    find(method.as_str()).or_else(|| (method == Method::HEAD).then(|| find("GET")).flatten())
}

/// Token sources for the HTTP server.
#[derive(Clone, Debug, Default)]
pub struct AuthConfig {
    pub admin_token: Option<String>,
    pub read_token: Option<String>,
    pub ingest_token: Option<String>,
    pub annotate_token: Option<String>,
    pub rules_token: Option<String>,
    /// JSON file of named tokens: `{"tokens": [{"name", "role", "token"}, ...]}`.
    pub tokens_file: Option<PathBuf>,
}

#[derive(Clone)]
struct TokenEntry {
    name: Arc<str>,
    role: Role,
    digest: blake3::Hash,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokensFileDoc {
    tokens: Vec<TokensFileEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokensFileEntry {
    name: String,
    role: Role,
    token: String,
}

fn validate_secret(name: &str, token: &str) -> Result<(), String> {
    if token.is_empty() {
        return Err(format!("token '{name}' is empty"));
    }
    if !token.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        return Err(format!(
            "token '{name}' must be printable ASCII with no spaces (it travels in an HTTP header)"
        ));
    }
    Ok(())
}

/// Check a tokens-file entry name. An invalid name is reported by its position, never echoed,
/// in case a secret was pasted into the `name` field by mistake.
fn validate_name(name: &str, index: usize) -> Result<(), String> {
    let ok_chars = name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.');
    if name.is_empty() || name.len() > MAX_TOKEN_NAME_LEN || !ok_chars {
        return Err(format!(
            "tokens[{index}].name must be 1-{MAX_TOKEN_NAME_LEN} characters of [A-Za-z0-9._-]"
        ));
    }
    if name == LOOPBACK_CALLER_NAME {
        return Err(format!("token name '{name}' is reserved"));
    }
    Ok(())
}

/// Describe a JSON error by position and kind only. `serde_json`'s own messages quote the
/// offending value (`unknown variant `...``), which could print a secret pasted into the wrong
/// field to the server log.
fn json_error_summary(e: &serde_json::Error) -> String {
    use serde_json::error::Category;
    let reason = match e.classify() {
        Category::Io => "read error",
        Category::Syntax => "malformed JSON",
        Category::Eof => "unexpected end of file",
        Category::Data => {
            "wrong shape: expected {\"tokens\": [{\"name\", \"role\", \"token\"}]} with role one of ingest, read, annotate, rules, admin and no other fields"
        }
    };
    format!("invalid tokens file at line {} column {}: {reason}", e.line(), e.column())
}

fn entry(name: &str, role: Role, token: &str) -> TokenEntry {
    TokenEntry { name: Arc::from(name), role, digest: blake3::hash(token.as_bytes()) }
}

/// Build the fixed token list from the single-token CLI flags.
fn cli_entries(cfg: &AuthConfig) -> Result<Vec<TokenEntry>, String> {
    let mut out = Vec::new();
    let mut labels = Vec::new();
    for (token, role, flag) in [
        (&cfg.admin_token, Role::Admin, "--admin-token"),
        (&cfg.read_token, Role::Read, "--read-token"),
        (&cfg.ingest_token, Role::Ingest, "--ingest-token"),
        (&cfg.annotate_token, Role::Annotate, "--annotate-token"),
        (&cfg.rules_token, Role::Rules, "--rules-token"),
    ] {
        if let Some(token) = token {
            validate_secret(flag, token)?;
            out.push(entry(role.as_str(), role, token));
            labels.push(flag.to_owned());
        }
    }
    reject_duplicates(&out, &labels)?;
    Ok(out)
}

/// Parse a tokens file body. `cli` is passed so file names and secrets cannot collide with the
/// CLI tokens (the access log would otherwise be ambiguous).
fn parse_tokens_file(body: &[u8], cli: &[TokenEntry]) -> Result<Vec<TokenEntry>, String> {
    let doc: TokensFileDoc = serde_json::from_slice(body).map_err(|e| json_error_summary(&e))?;
    let mut out = Vec::with_capacity(doc.tokens.len());
    let mut labels: Vec<String> = cli.iter().map(|e| format!("--{}-token", e.role.as_str())).collect();
    for (i, t) in doc.tokens.iter().enumerate() {
        validate_name(&t.name, i)?;
        validate_secret(&format!("tokens[{i}]"), &t.token)?;
        out.push(entry(&t.name, t.role, &t.token));
        labels.push(format!("tokens[{i}]"));
    }
    let mut all = cli.to_vec();
    all.extend(out.iter().cloned());
    reject_duplicates(&all, &labels)?;
    Ok(out)
}

fn reject_duplicates(entries: &[TokenEntry], labels: &[String]) -> Result<(), String> {
    for (i, a) in entries.iter().enumerate() {
        for (j, b) in entries[i + 1..].iter().enumerate() {
            let k = i + 1 + j;
            if a.name == b.name {
                return Err(format!("{} and {} use the same token name", labels[i], labels[k]));
            }
            if a.digest == b.digest {
                return Err(format!(
                    "{} and {} have the same secret; every token must be unique",
                    labels[i], labels[k]
                ));
            }
        }
    }
    Ok(())
}

/// Read the whole tokens file, refusing anything over [`MAX_TOKENS_FILE_BYTES`].
fn read_tokens_file(path: &Path) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?.take(MAX_TOKENS_FILE_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_TOKENS_FILE_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("tokens file is larger than {MAX_TOKENS_FILE_BYTES} bytes"),
        ));
    }
    Ok(bytes)
}

/// Why the last reload attempt failed, so a file that stays broken is logged once rather than
/// on every check.
#[derive(PartialEq)]
enum ReloadFailure {
    Io(std::io::ErrorKind),
    Parse(blake3::Hash),
}

struct FileWatch {
    last_check: Instant,
    /// Hash of the exact bytes the current token set was built from.
    loaded_hash: blake3::Hash,
    last_failure: Option<ReloadFailure>,
}

struct TokensFile {
    path: PathBuf,
    current: ArcSwap<Vec<TokenEntry>>,
    watch: Mutex<FileWatch>,
}

/// Who made a request, inserted into request extensions for handlers on non-public routes.
#[derive(Clone, Debug)]
pub struct Caller {
    pub name: Arc<str>,
    pub role: Role,
    /// True when the server is enforcing tokens (so generated client snippets need one too).
    pub auth_enforced: bool,
}

/// Why a request was refused.
#[derive(Debug, PartialEq, Eq)]
pub enum Denial {
    /// Off loopback with no tokens configured at all: nothing can authenticate.
    NoTokensConfigured,
    MissingToken,
    /// More than one `Authorization` header: refused rather than guessing which one counts.
    DuplicateAuthorization,
    InvalidToken,
    Forbidden { name: Arc<str>, role: Role, needed: Role },
}

impl Denial {
    pub fn status(&self) -> StatusCode {
        match self {
            Denial::Forbidden { .. } => StatusCode::FORBIDDEN,
            _ => StatusCode::UNAUTHORIZED,
        }
    }

    pub fn token_name(&self) -> Option<&str> {
        match self {
            Denial::Forbidden { name, .. } => Some(name),
            _ => None,
        }
    }

    fn message(&self) -> String {
        match self {
            Denial::NoTokensConfigured => "bearer token required: this server listens off loopback and no tokens are configured (set --read-token, --ingest-token, --annotate-token, --rules-token, --admin-token or --tokens-file)".into(),
            Denial::MissingToken => "missing bearer token (send Authorization: Bearer <token>)".into(),
            Denial::DuplicateAuthorization => "send exactly one Authorization header".into(),
            Denial::InvalidToken => "invalid bearer token".into(),
            Denial::Forbidden { name, role, needed } => format!(
                "token '{name}' has role '{}' but this route needs '{}' (or 'admin')",
                role.as_str(),
                needed.as_str()
            ),
        }
    }
}

impl IntoResponse for Denial {
    fn into_response(self) -> Response {
        let mut resp = (self.status(), self.message()).into_response();
        if self.status() == StatusCode::UNAUTHORIZED {
            resp.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer realm=\"kura\""));
        }
        resp
    }
}

/// Extract the token from `Authorization: Bearer <token>` (scheme is case-insensitive).
/// Returns `None` when the header is missing, malformed, or sent more than once.
pub fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let raw = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let raw = raw.to_str().ok()?.trim();
    let (scheme, token) = raw.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then_some(token)
}

/// True when a listener bound to `addr` only accepts local connections. `0.0.0.0` / `::`
/// (every interface) is not loopback, so a server bound there enforces tokens.
pub fn listener_is_loopback(addr: &SocketAddr) -> bool {
    addr.ip().to_canonical().is_loopback()
}

/// Checks bearer tokens against the configured CLI tokens and the (re-readable) tokens file.
pub struct Authenticator {
    is_loopback: bool,
    cli: Vec<TokenEntry>,
    file: Option<TokensFile>,
    check_interval: Duration,
    /// Test hook: when set, every access-log line is also appended here.
    access_sink: Option<access_log::AccessSink>,
}

/// Token set already read and validated from flags and `--tokens-file`, ready to be bound to a
/// listener's loopback state without reading `--tokens-file` a second time.
pub struct PreparedAuth {
    cli: Vec<TokenEntry>,
    file: Option<TokensFile>,
}

impl PreparedAuth {
    pub fn into_authenticator(self, is_loopback: bool) -> Arc<Authenticator> {
        Arc::new(Authenticator {
            is_loopback,
            cli: self.cli,
            file: self.file,
            check_interval: TOKENS_FILE_CHECK_INTERVAL,
            access_sink: None,
        })
    }
}

impl Authenticator {
    /// Load and validate all configured tokens once, before opening the engine (which writes a new
    /// fencing nonce to `CURRENT`), so a bad flag or `--tokens-file` aborts before fencing a live
    /// writer and startup never reads `--tokens-file` twice.
    pub fn prepare(cfg: &AuthConfig) -> std::io::Result<PreparedAuth> {
        let invalid = |msg: String| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg);
        let cli = cli_entries(cfg).map_err(invalid)?;
        let file = match &cfg.tokens_file {
            None => None,
            Some(path) => {
                // Build the initial set and its hash from the same bytes, so a write that lands
                // between "read" and "remember what we read" can never be missed.
                let bytes = read_tokens_file(path).map_err(|e| {
                    invalid(format!("cannot read tokens file {}: {e}", path.display()))
                })?;
                let entries = parse_tokens_file(&bytes, &cli)
                    .map_err(|e| invalid(format!("{}: {e}", path.display())))?;
                Some(TokensFile {
                    path: path.clone(),
                    current: ArcSwap::from_pointee(entries),
                    watch: Mutex::new(FileWatch {
                        last_check: Instant::now(),
                        loaded_hash: blake3::hash(&bytes),
                        last_failure: None,
                    }),
                })
            }
        };
        Ok(PreparedAuth { cli, file })
    }

    /// Build an authenticator. Fails (so the server refuses to start) on an invalid CLI token
    /// or a missing/invalid tokens file.
    pub fn new(cfg: &AuthConfig, is_loopback: bool) -> std::io::Result<Arc<Self>> {
        Self::prepare(cfg).map(|p| p.into_authenticator(is_loopback))
    }

    /// Check the token flags and tokens file without starting anything.
    pub fn validate(cfg: &AuthConfig) -> std::io::Result<()> {
        Self::prepare(cfg).map(drop)
    }

    #[cfg(test)]
    pub(crate) fn with_check_interval(
        cfg: &AuthConfig,
        is_loopback: bool,
        check_interval: Duration,
    ) -> std::io::Result<Arc<Self>> {
        Self::build(cfg, is_loopback, check_interval, None)
    }

    #[cfg(test)]
    pub(crate) fn with_access_sink(
        cfg: &AuthConfig,
        is_loopback: bool,
        check_interval: Duration,
        sink: access_log::AccessSink,
    ) -> std::io::Result<Arc<Self>> {
        Self::build(cfg, is_loopback, check_interval, Some(sink))
    }

    #[cfg(test)]
    fn build(
        cfg: &AuthConfig,
        is_loopback: bool,
        check_interval: Duration,
        access_sink: Option<access_log::AccessSink>,
    ) -> std::io::Result<Arc<Self>> {
        let prepared = Self::prepare(cfg)?;
        Ok(Arc::new(Self {
            is_loopback,
            cli: prepared.cli,
            file: prepared.file,
            check_interval,
            access_sink,
        }))
    }

    pub(crate) fn access_sink(&self) -> Option<&access_log::AccessSink> {
        self.access_sink.as_ref()
    }

    /// True when requests to non-public routes need a valid token.
    pub fn enforcing(&self) -> bool {
        !self.is_loopback || !self.cli.is_empty() || self.file.is_some()
    }

    /// Names and roles of the tokens currently loaded in memory without touching disk.
    fn cached_token_names(&self) -> Vec<(String, Role)> {
        let file = self.file.as_ref().map(|f| f.current.load_full()).unwrap_or_default();
        self.cli.iter().chain(file.iter()).map(|e| (e.name.to_string(), e.role)).collect()
    }

    /// Names and roles of the tokens currently accepted (never the secrets).
    pub fn token_names(&self) -> Vec<(String, Role)> {
        self.maybe_reload();
        self.cached_token_names()
    }

    /// Re-read the tokens file (at most once per `check_interval`) and swap in the new token
    /// set when its bytes changed. The file is compared by content hash, not by mtime and size,
    /// so a same-length rotation that keeps the old mtime is still picked up.
    ///
    /// On a read or parse error Kura keeps the last valid token set and logs an error, so a
    /// half-written file never locks every client out or opens the server. The error is logged
    /// once per distinct failure; the next check retries, so fixing the file always recovers.
    fn maybe_reload(&self) {
        let Some(file) = &self.file else { return };
        let Ok(mut watch) = file.watch.try_lock() else { return };
        if watch.last_check.elapsed() < self.check_interval {
            return;
        }
        watch.last_check = Instant::now();
        let bytes = match read_tokens_file(&file.path) {
            Ok(b) => b,
            Err(e) => {
                let failure = ReloadFailure::Io(e.kind());
                if watch.last_failure.as_ref() != Some(&failure) {
                    tracing::error!(path = %file.path.display(), error = %e, "cannot read tokens file; keeping the previous token set");
                    watch.last_failure = Some(failure);
                }
                return;
            }
        };
        let hash = blake3::hash(&bytes);
        if hash == watch.loaded_hash {
            watch.last_failure = None;
            return;
        }
        if watch.last_failure == Some(ReloadFailure::Parse(hash)) {
            return;
        }
        match parse_tokens_file(&bytes, &self.cli) {
            Ok(entries) => {
                tracing::info!(path = %file.path.display(), tokens = entries.len(), "reloaded tokens file");
                file.current.store(Arc::new(entries));
                watch.loaded_hash = hash;
                watch.last_failure = None;
            }
            Err(e) => {
                tracing::error!(
                    path = %file.path.display(),
                    error = %e,
                    "tokens file change rejected; keeping the previous token set"
                );
                watch.last_failure = Some(ReloadFailure::Parse(hash));
            }
        }
    }

    /// True when the token with this digest is still configured and still covers `needed`.
    /// Long-lived responses (the `/v1/tail` stream) call this so a token removed from the
    /// tokens file stops receiving data, not just new requests.
    fn digest_still_authorized(&self, digest: Option<&blake3::Hash>, needed: Role) -> bool {
        if !self.enforcing() {
            return true;
        }
        let Some(digest) = digest else { return false };
        self.maybe_reload();
        let file = self.file.as_ref().map(|f| f.current.load_full()).unwrap_or_default();
        let mut ok = false;
        for e in self.cli.iter().chain(file.iter()) {
            ok |= e.digest == *digest && e.role.covers(needed);
        }
        ok
    }

    /// Identify the caller from request headers.
    pub fn identify(&self, headers: &HeaderMap) -> Result<Caller, Denial> {
        if !self.enforcing() {
            return Ok(Caller { name: Arc::from(LOOPBACK_CALLER_NAME), role: Role::Admin, auth_enforced: false });
        }
        self.maybe_reload();
        let file = self.file.as_ref().map(|f| f.current.load_full()).unwrap_or_default();
        if self.cli.is_empty() && file.is_empty() && self.file.is_none() {
            return Err(Denial::NoTokensConfigured);
        }
        if headers.get_all(header::AUTHORIZATION).iter().nth(1).is_some() {
            return Err(Denial::DuplicateAuthorization);
        }
        let candidate = bearer_token(headers).ok_or(Denial::MissingToken)?;
        let found = find_token(self.cli.iter().chain(file.iter()), candidate).ok_or(Denial::InvalidToken)?;
        Ok(Caller { name: found.name.clone(), role: found.role, auth_enforced: true })
    }

    /// Identify the caller and check their role covers `needed`.
    pub fn authorize(&self, headers: &HeaderMap, needed: Role) -> Result<Caller, Denial> {
        let caller = self.identify(headers)?;
        if caller.role.covers(needed) {
            Ok(caller)
        } else {
            Err(Denial::Forbidden { name: caller.name, role: caller.role, needed })
        }
    }
}

/// Constant-time lookup: hash the candidate once (so its length never matters), then compare
/// the 32-byte digest against every configured token without stopping at the first match.
/// `blake3::Hash` equality is itself constant-time.
fn find_token<'a>(
    entries: impl Iterator<Item = &'a TokenEntry>,
    candidate: &str,
) -> Option<&'a TokenEntry> {
    let digest = blake3::hash(candidate.as_bytes());
    let mut found = None;
    for e in entries {
        let hit = e.digest == digest;
        if hit && found.is_none() {
            found = Some(e);
        }
    }
    found
}

/// Lets a long-lived handler re-check, mid-response, that the token that opened it is still
/// valid. The middleware inserts one into every request to a protected route. It holds the
/// token's hash, never the token itself.
#[derive(Clone)]
pub struct TokenGrant {
    auth: Arc<Authenticator>,
    digest: Option<blake3::Hash>,
    needed: Role,
}

impl TokenGrant {
    /// True while the token is still configured with a role that covers the route.
    pub fn still_authorized(&self) -> bool {
        self.auth.digest_still_authorized(self.digest.as_ref(), self.needed)
    }
}

/// `405` for a known route called with a method it does not support. axum's own method
/// fallback normally answers these before the middleware runs; this is the backstop, so such
/// requests never reach the "unclassified route" error path.
pub(crate) fn method_not_allowed(route: &str) -> Option<Response> {
    let mut methods: Vec<&str> =
        ROUTE_POLICY.iter().filter(|(_, pr, _)| *pr == route).map(|(m, _, _)| *m).collect();
    if methods.is_empty() {
        return None;
    }
    if methods.contains(&"GET") && !methods.contains(&"HEAD") {
        methods.push("HEAD");
    }
    let allow = HeaderValue::from_str(&methods.join(",")).ok()?;
    Some((StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, allow)]).into_response())
}

/// Axum middleware applied with `route_layer`: classifies the matched route, checks the token,
/// inserts [`Caller`] and [`TokenGrant`] into the request, and writes one access-log line for
/// non-public routes.
async fn enforce(State(auth): State<Arc<Authenticator>>, req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let route = req.extensions().get::<MatchedPath>().map(|m| m.as_str().to_owned()).unwrap_or_default();
    let Some(access) = route_access(&method, &route) else {
        if let Some(resp) = method_not_allowed(&route) {
            return resp;
        }
        tracing::error!(%method, %route, "route has no access classification in auth::ROUTE_POLICY; denying");
        return (StatusCode::FORBIDDEN, "route has no access classification").into_response();
    };
    let Some(needed) = access.required_role() else {
        return next.run(req).await;
    };
    let sink = auth.access_sink().cloned();
    let caller = match auth.authorize(req.headers(), needed) {
        Ok(c) => c,
        Err(denial) => {
            access_log::emit_denied(sink.as_ref(), &method, &route, &denial);
            return denial.into_response();
        }
    };
    let digest = bearer_token(req.headers()).map(|t| blake3::hash(t.as_bytes()));
    let grant = TokenGrant { auth, digest, needed };
    let (mut req, details) = match access_log::collect_details(req, &route, needed).await {
        Ok(v) => v,
        Err((status, details, resp)) => {
            access_log::emit_allowed(sink.as_ref(), &caller, &method, &route, status, details);
            return resp;
        }
    };
    req.extensions_mut().insert(caller.clone());
    req.extensions_mut().insert(grant);
    let resp = next.run(req).await;
    access_log::emit_allowed(sink.as_ref(), &caller, &method, &route, resp.status(), details);
    resp
}

/// Router builder that records every `(method, route)` it registers, so the route-by-role
/// test can walk the real route list instead of a hand-maintained copy.
pub struct RouteTable<S> {
    router: Router<S>,
    inventory: Vec<(Method, &'static str)>,
}

impl<S: Clone + Send + Sync + 'static> Default for RouteTable<S> {
    fn default() -> Self {
        Self { router: Router::new(), inventory: Vec::new() }
    }
}

impl<S: Clone + Send + Sync + 'static> RouteTable<S> {
    fn add(mut self, method: Method, path: &'static str, mr: MethodRouter<S>) -> Self {
        self.inventory.push((method, path));
        self.router = self.router.route(path, mr);
        self
    }

    pub fn get<H: Handler<T, S>, T: 'static>(self, path: &'static str, h: H) -> Self {
        self.add(Method::GET, path, axum::routing::get(h))
    }

    pub fn post<H: Handler<T, S>, T: 'static>(self, path: &'static str, h: H) -> Self {
        self.add(Method::POST, path, axum::routing::post(h))
    }

    pub fn head<H: Handler<T, S>, T: 'static>(self, path: &'static str, h: H) -> Self {
        self.add(Method::HEAD, path, axum::routing::head(h))
    }

    pub fn put<H: Handler<T, S>, T: 'static>(self, path: &'static str, h: H) -> Self {
        self.add(Method::PUT, path, axum::routing::put(h))
    }

    pub fn delete<H: Handler<T, S>, T: 'static>(self, path: &'static str, h: H) -> Self {
        self.add(Method::DELETE, path, axum::routing::delete(h))
    }

    pub fn inventory(&self) -> &[(Method, &'static str)] {
        &self.inventory
    }

    /// Finish the router with the auth middleware on every registered route.
    pub fn into_router(self, auth: Arc<Authenticator>) -> Router<S> {
        self.router.route_layer(middleware::from_fn_with_state(auth, enforce))
    }
}

/// Placeholder that generated DuckDB SQL uses instead of a real token.
pub const DUCKDB_TOKEN_PLACEHOLDER: &str = "<KURA_READ_TOKEN>";

/// When the server enforces tokens and the SQL reads over HTTP, prepend a DuckDB HTTP secret
/// that sends `Authorization: Bearer <KURA_READ_TOKEN>` to this Kura server only (`SCOPE`).
/// The caller's real token is never echoed back.
pub fn with_duckdb_auth(sql: String, source: &str, base_url: &str, auth_enforced: bool) -> String {
    if !auth_enforced || source != "http" {
        return sql;
    }
    // The trailing `/` stops a prefix match leaking the header to a sibling path: SCOPE
    // `https://proxy/kura/` matches `https://proxy/kura/v1/...` but not `https://proxy/kura-other/`.
    let scope = format!("{}/", base_url.trim_end_matches('/')).replace('\'', "''");
    format!(
        "-- This Kura server requires a bearer token. Replace {DUCKDB_TOKEN_PLACEHOLDER} with a read or\n\
         -- admin token before running. SCOPE sends the header to this server only.\n\
         CREATE OR REPLACE SECRET kura_http_auth (\n\
         \x20   TYPE http,\n\
         \x20   EXTRA_HTTP_HEADERS MAP {{'Authorization': 'Bearer {DUCKDB_TOKEN_PLACEHOLDER}'}},\n\
         \x20   SCOPE '{scope}'\n\
         );\n\n{sql}"
    )
}

/// Log the listener and auth mode at startup (token names only, never secrets).
pub fn log_startup(auth: &Authenticator, listen_addr: &str, read_only: bool, is_loopback: bool) {
    let names: Vec<String> =
        auth.cached_token_names().into_iter().map(|(n, r)| format!("{n}:{}", r.as_str())).collect();
    tracing::info!(
        addr = %listen_addr,
        read_only,
        loopback = is_loopback,
        auth_enforced = auth.enforcing(),
        tokens = %names.join(","),
        "kura http server listening"
    );
    if !is_loopback && names.is_empty() {
        tracing::warn!(
            addr = %listen_addr,
            "listening off loopback with no tokens configured: every route except /, /v1/healthz and /v1/readyz will return 401 (set --read-token, --ingest-token, --annotate-token, --rules-token, --admin-token or --tokens-file)"
        );
    }
}
