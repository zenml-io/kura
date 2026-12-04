//! Test-only in-process HTTP server that speaks the small part of the S3 REST API `RunIo` uses
//! (conditional PUT, GET, HEAD, DELETE, ListObjectsV2), so tests drive the real
//! `object_store::aws::AmazonS3` client and see exactly the errors it builds from real HTTP
//! status codes (`409 Conflict`, `412 Precondition Failed`, `500`).

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::Response;

use crate::metrics::Metrics;
use crate::store::{RunIo, S3Config};

pub(crate) const BUCKET: &str = "mock-bucket";

/// How the mock answers conditional PUTs (`If-Match` / `If-None-Match: *`).
#[derive(Clone, Copy, Debug)]
pub(crate) enum PutBehavior {
    /// Linearizable conditional writes: exactly one request can match an ETag.
    Compliant,
    /// Like AWS S3 under concurrent conditional writes on one key: while one conditional PUT is
    /// being applied (it holds the key for `hold_ms`), every other one gets `409 Conflict`.
    ConflictWhileBusy { hold_ms: u64 },
    /// A broken store: `ConflictWhileBusy`, but `If-Match` is never compared, so any request that
    /// finds the key idle is stored, whatever ETag it names.
    IgnoreIfMatchConflictWhileBusy { hold_ms: u64 },
    /// A broken store: `ConflictWhileBusy`, but `If-None-Match: *` is never evaluated, so any
    /// create that finds the key idle overwrites it.
    IgnoreIfNoneMatchConflictWhileBusy { hold_ms: u64 },
    /// Every conditional PUT gets this status (409 for a locked bucket, 412, 500, ...).
    FixedStatus(u16),
    /// Every conditional PUT gets this status with this text as the S3 error `<Message>`.
    FixedStatusWithMessage(u16, &'static str),
}

struct Obj {
    bytes: Bytes,
    etag: String,
}

pub(crate) struct MockS3 {
    objects: Mutex<BTreeMap<String, Obj>>,
    busy: Mutex<HashSet<String>>,
    next_etag: AtomicU64,
    behavior: Mutex<PutBehavior>,
    put_statuses: Mutex<BTreeMap<u16, u32>>,
    deny_delete: AtomicBool,
    /// When set, every object GET (not a listing) is answered with this status.
    get_status: Mutex<Option<u16>>,
    object_gets: AtomicU64,
    last_security_token: Mutex<Option<String>>,
    pub(crate) addr: SocketAddr,
}

impl MockS3 {
    /// Bind 127.0.0.1 on a free port and serve until the test's runtime ends.
    pub(crate) async fn start(behavior: PutBehavior) -> Arc<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock = Arc::new(Self {
            objects: Mutex::new(BTreeMap::new()),
            busy: Mutex::new(HashSet::new()),
            next_etag: AtomicU64::new(1),
            behavior: Mutex::new(behavior),
            put_statuses: Mutex::new(BTreeMap::new()),
            deny_delete: AtomicBool::new(false),
            get_status: Mutex::new(None),
            object_gets: AtomicU64::new(0),
            last_security_token: Mutex::new(None),
            addr: listener.local_addr().unwrap(),
        });
        let app = axum::Router::new().fallback(handle).with_state(mock.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        mock
    }

    pub(crate) fn set_behavior(&self, behavior: PutBehavior) {
        *self.behavior.lock().unwrap() = behavior;
    }

    /// Answer every DELETE with `403 AccessDenied` (a key without `s3:DeleteObject`).
    pub(crate) fn deny_deletes(&self) {
        self.deny_delete.store(true, Ordering::SeqCst);
    }

    /// Answer every later object GET with `code` (e.g. `503 SlowDown`, which the client retries).
    pub(crate) fn fail_gets(&self, code: u16) {
        *self.get_status.lock().unwrap() = Some(code);
    }

    /// Object GET requests received so far (each retry is one more).
    pub(crate) fn object_gets(&self) -> u64 {
        self.object_gets.load(Ordering::SeqCst)
    }

    /// How many conditional PUTs got each HTTP status so far.
    pub(crate) fn put_statuses(&self) -> BTreeMap<u16, u32> {
        self.put_statuses.lock().unwrap().clone()
    }

    pub(crate) fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    pub(crate) fn last_security_token(&self) -> Option<String> {
        self.last_security_token.lock().unwrap().clone()
    }

    pub(crate) fn s3_config(&self, max_retries: usize) -> S3Config {
        S3Config {
            endpoint: format!("http://{}", self.addr),
            bucket: BUCKET.into(),
            prefix: "mock".into(),
            max_retries,
            ..S3Config::default()
        }
    }

    /// A `RunIo` over the real object_store S3 client pointed at this mock.
    pub(crate) fn run_io(&self, max_retries: usize) -> RunIo {
        RunIo::s3(&self.s3_config(max_retries), 1 << 20, None, 0, Arc::new(Metrics::default())).unwrap()
    }

    fn count(&self, status: u16) {
        *self.put_statuses.lock().unwrap().entry(status).or_default() += 1;
    }

    async fn put(&self, key: String, headers: &HeaderMap, body: Bytes) -> Response {
        let if_match = header(headers, "if-match");
        let if_none_match = header(headers, "if-none-match");
        let conditional = if_match.is_some() || if_none_match.is_some();
        let behavior = *self.behavior.lock().unwrap();
        if conditional {
            match behavior {
                PutBehavior::FixedStatus(code) => return self.refuse(code),
                PutBehavior::FixedStatusWithMessage(code, message) => {
                    self.count(code);
                    return error_response_with(code, "PreconditionFailed", message);
                }
                PutBehavior::ConflictWhileBusy { hold_ms }
                | PutBehavior::IgnoreIfMatchConflictWhileBusy { hold_ms }
                | PutBehavior::IgnoreIfNoneMatchConflictWhileBusy { hold_ms } => {
                    if !self.busy.lock().unwrap().insert(key.clone()) {
                        return self.refuse(409);
                    }
                    tokio::time::sleep(Duration::from_millis(hold_ms)).await;
                }
                PutBehavior::Compliant => {}
            }
        }
        let res = {
            let mut objects = self.objects.lock().unwrap();
            let current = objects.get(&key).map(|o| o.etag.clone());
            let if_match = if_match.filter(|_| !matches!(behavior, PutBehavior::IgnoreIfMatchConflictWhileBusy { .. }));
            let if_none_match = if_none_match.filter(|_| !matches!(behavior, PutBehavior::IgnoreIfNoneMatchConflictWhileBusy { .. }));
            let refused = match (&if_match, &if_none_match, &current) {
                (_, Some(_), Some(_)) => Some(412),
                (Some(_), _, None) => Some(404),
                (Some(want), _, Some(have)) if want != have => Some(412),
                _ => None,
            };
            match refused {
                Some(code) => Err(code),
                None => {
                    let etag = format!("\"{:032x}\"", self.next_etag.fetch_add(1, Ordering::SeqCst));
                    objects.insert(key.clone(), Obj { bytes: body, etag: etag.clone() });
                    Ok(etag)
                }
            }
        };
        let holds_key = matches!(
            behavior,
            PutBehavior::ConflictWhileBusy { .. }
                | PutBehavior::IgnoreIfMatchConflictWhileBusy { .. }
                | PutBehavior::IgnoreIfNoneMatchConflictWhileBusy { .. }
        );
        if holds_key && conditional {
            self.busy.lock().unwrap().remove(&key);
        }
        match res {
            Ok(etag) => {
                self.count(200);
                Response::builder().status(200).header("ETag", etag).body(Body::empty()).unwrap()
            }
            Err(code) => self.refuse(code),
        }
    }

    fn refuse(&self, code: u16) -> Response {
        self.count(code);
        let s3_code = match code {
            409 => "ConditionalRequestConflict",
            412 => "PreconditionFailed",
            404 => "NoSuchKey",
            _ => "InternalError",
        };
        error_response(code, s3_code)
    }

    fn get(&self, key: &str, head: bool) -> Response {
        let objects = self.objects.lock().unwrap();
        let Some(obj) = objects.get(key) else { return error_response(404, "NoSuchKey") };
        let body = if head { Body::empty() } else { Body::from(obj.bytes.clone()) };
        Response::builder()
            .status(200)
            .header("ETag", &obj.etag)
            .header("Last-Modified", "Wed, 21 Oct 2026 07:28:00 GMT")
            .header("Content-Length", obj.bytes.len())
            .body(body)
            .unwrap()
    }

    fn list(&self, prefix: &str) -> Response {
        let objects = self.objects.lock().unwrap();
        let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>");
        for (k, o) in objects.range(prefix.to_string()..).take_while(|(k, _)| k.starts_with(prefix)) {
            xml.push_str(&format!(
                "<Contents><Key>{k}</Key><LastModified>2026-10-21T07:28:00.000Z</LastModified><ETag>{}</ETag><Size>{}</Size></Contents>",
                o.etag.replace('"', "&quot;"),
                o.bytes.len()
            ));
        }
        xml.push_str("<IsTruncated>false</IsTruncated></ListBucketResult>");
        Response::builder().status(200).header("Content-Type", "application/xml").body(Body::from(xml)).unwrap()
    }
}

async fn handle(State(mock): State<Arc<MockS3>>, method: Method, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    *mock.last_security_token.lock().unwrap() = header(&headers, "x-amz-security-token");
    let path = percent_decode(uri.path());
    let rest = path.trim_start_matches('/').strip_prefix(BUCKET).unwrap_or("");
    let key = rest.trim_start_matches('/').to_string();
    match method {
        Method::GET if key.is_empty() => {
            let prefix = query_param(uri.query().unwrap_or(""), "prefix").unwrap_or_default();
            mock.list(&prefix)
        }
        Method::GET => {
            mock.object_gets.fetch_add(1, Ordering::SeqCst);
            match *mock.get_status.lock().unwrap() {
                Some(code) => error_response(code, "SlowDown"),
                None => mock.get(&key, false),
            }
        }
        Method::HEAD => mock.get(&key, true),
        Method::PUT => mock.put(key, &headers, body).await,
        Method::DELETE if mock.deny_delete.load(Ordering::SeqCst) => error_response(403, "AccessDenied"),
        Method::DELETE => {
            mock.objects.lock().unwrap().remove(&key);
            Response::builder().status(204).body(Body::empty()).unwrap()
        }
        _ => error_response(405, "MethodNotAllowed"),
    }
}

fn error_response(code: u16, s3_code: &str) -> Response {
    error_response_with(code, s3_code, "mock")
}

fn error_response_with(code: u16, s3_code: &str, message: &str) -> Response {
    let xml = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{s3_code}</Code><Message>{message}</Message></Error>");
    Response::builder()
        .status(StatusCode::from_u16(code).unwrap())
        .header("Content-Type", "application/xml")
        .body(Body::from(xml))
        .unwrap()
}

fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_string)
}

fn query_param(query: &str, name: &str) -> Option<String> {
    query.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=')?;
        (k == name).then(|| percent_decode(v))
    })
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len()
            && let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
