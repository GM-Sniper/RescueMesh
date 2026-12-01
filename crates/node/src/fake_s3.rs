//! Tests only: an in-process fake of the SeaweedFS S3 gateway, so `S3Store` (its real HTTP
//! code) can be tested without Docker, and faults can be injected at exact points.
//!
//! Supports exactly what `S3Store` uses:
//! - `PUT /<bucket>` (create bucket);
//! - `PUT /<bucket>/<key>` with `If-None-Match: *` (create-if-absent) or `If-Match: <etag>`
//!   (swap), answering 412 when the condition fails, and 404 for `If-Match` on a missing key
//!   (as SeaweedFS 4.56 and AWS S3 do);
//! - `GET /<bucket>/<key>` (with `ETag`), 404 when absent;
//! - `DELETE /<bucket>/<key>` with optional `If-Match`, 412 on a mismatch, 404 when absent;
//! - `GET /<bucket>?list-type=2&prefix=..&max-keys=..&continuation-token=..` (keys in order).
//!
//! Differences from SeaweedFS, on purpose: one global lock makes every call atomic (the spike
//! measured SeaweedFS's conditional writes as atomic too).
//!
//! ETags are a hash of the body, as in SeaweedFS (an MD5 there): writing the same bytes again
//! gives the same ETag. So an `If-Match` taken before an A -> B -> A change still matches, unless
//! every write's bytes differ (the directory's `write_id`, D-10).
//!
//! Fault injection: [`FakeS3::hold_puts`] parks every PUT whose key starts with a prefix
//! *before* it is applied, and hands the test one [`HeldPut`] per call. The test decides when
//! (and in which order) each one goes through, e.g. "A's commit stalls past its lease".

// The fault-injection helpers (holds, `objects`, the shared client) are used by the D-13 tests on
// p4/f4-check; this branch only needs the gateway itself.
#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::Response;
use tokio::sync::{mpsc, oneshot};

#[derive(Default)]
struct Data {
    /// (bucket, key) -> (etag, body)
    objects: BTreeMap<(String, String), (String, Bytes)>,
}

/// Content hash, like SeaweedFS's MD5 ETag: same bytes, same ETag.
fn content_etag(body: &[u8]) -> String {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    body.hash(&mut h);
    format!("\"{:016x}\"", h.finish())
}

/// One PUT parked by a hold. `release` (or dropping it) lets it through; `fail` answers 503
/// without applying it, like a node that crashed before its write reached the gateway.
pub struct HeldPut {
    pub key: String,
    pub body: Bytes,
    go: Option<oneshot::Sender<bool>>,
}

impl HeldPut {
    pub fn release(mut self) {
        if let Some(go) = self.go.take() {
            let _ = go.send(true);
        }
    }

    pub fn fail(mut self) {
        if let Some(go) = self.go.take() {
            let _ = go.send(false);
        }
    }

    pub fn body_str(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

impl Drop for HeldPut {
    fn drop(&mut self) {
        if let Some(go) = self.go.take() {
            let _ = go.send(true);
        }
    }
}

/// The parked calls for one hold, in arrival order.
pub struct Hold {
    rx: mpsc::UnboundedReceiver<HeldPut>,
}

impl Hold {
    /// Waits for the next PUT that matches this hold.
    pub async fn next(&mut self) -> HeldPut {
        self.rx.recv().await.expect("the fake gateway is gone")
    }
}

#[derive(Default)]
struct Inner {
    data: Mutex<Data>,
    /// key prefix -> where to park matching PUTs (inside any bucket).
    holds: Mutex<Vec<(String, mpsc::UnboundedSender<HeldPut>)>>,
    /// P4 (D-17 tests): the storage is "down": every request answers 503.
    down: std::sync::atomic::AtomicBool,
}

#[derive(Clone)]
pub struct FakeS3 {
    inner: Arc<Inner>,
    pub endpoint: String,
    /// One HTTP client for every store a test makes on this fake: connections are reused, so
    /// 1,000-run tests do not exhaust local ports (Windows keeps closed ones in TIME_WAIT).
    pub client: reqwest::Client,
}

impl FakeS3 {
    /// Starts the fake on 127.0.0.1 (a free port) in this runtime.
    pub async fn start() -> FakeS3 {
        let inner = Arc::new(Inner::default());
        let app = Router::new().fallback(handle).with_state(inner.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr: SocketAddr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        FakeS3 {
            inner,
            endpoint: format!("http://{addr}"),
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_millis(2_500))
                .no_proxy()
                .build()
                .unwrap(),
        }
    }

    /// Parks every later PUT whose key starts with `prefix` until the test releases it.
    pub fn hold_puts(&self, prefix: &str) -> Hold {
        let (tx, rx) = mpsc::unbounded_channel();
        self.inner.holds.lock().unwrap().push((prefix.to_string(), tx));
        Hold { rx }
    }

    /// Removes every hold (later PUTs go straight through).
    /// P4 (D-17 tests): stop or restart the storage (every request answers 503 while down).
    pub fn set_down(&self, down: bool) {
        self.inner.down.store(down, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn clear_holds(&self) {
        self.inner.holds.lock().unwrap().clear();
    }

    /// Every object in `bucket` whose key starts with `prefix`, as (key, body).
    pub fn objects(&self, bucket: &str, prefix: &str) -> Vec<(String, Bytes)> {
        self.inner
            .data
            .lock()
            .unwrap()
            .objects
            .iter()
            .filter(|((b, k), _)| b == bucket && k.starts_with(prefix))
            .map(|((_, k), (_, body))| (k.clone(), body.clone()))
            .collect()
    }
}

fn status(code: StatusCode) -> Response {
    Response::builder().status(code).body(Body::empty()).unwrap()
}

fn header<'a>(h: &'a HeaderMap, name: &str) -> Option<&'a str> {
    h.get(name).and_then(|v| v.to_str().ok())
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_params(q: &str) -> HashMap<String, String> {
    q.split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (percent_decode(k), percent_decode(v))
        })
        .collect()
}

async fn handle(State(inner): State<Arc<Inner>>, req: Request) -> Response {
    if inner.down.load(std::sync::atomic::Ordering::SeqCst) {
        return status(StatusCode::SERVICE_UNAVAILABLE);
    }
    let method = req.method().clone();
    let path = req.uri().path().trim_start_matches('/').to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let headers = req.headers().clone();
    let body = axum::body::to_bytes(req.into_body(), 16 * 1024 * 1024)
        .await
        .unwrap_or_default();

    let (bucket, key) = match path.split_once('/') {
        Some((b, k)) if !k.is_empty() => (b.to_string(), Some(percent_decode(k))),
        _ => (path.trim_end_matches('/').to_string(), None),
    };

    let Some(key) = key else {
        return match method {
            Method::PUT => status(StatusCode::OK),
            Method::GET => list(&inner, &bucket, &query_params(&query)),
            Method::DELETE => {
                inner.data.lock().unwrap().objects.retain(|(b, _), _| *b != bucket);
                status(StatusCode::NO_CONTENT)
            }
            _ => status(StatusCode::METHOD_NOT_ALLOWED),
        };
    };

    if method == Method::PUT {
        // Fault injection: park the call before it is applied.
        let parked = {
            let holds = inner.holds.lock().unwrap();
            holds
                .iter()
                .find(|(prefix, _)| key.starts_with(prefix.as_str()))
                .map(|(_, tx)| tx.clone())
        };
        if let Some(tx) = parked {
            let (go, wait) = oneshot::channel();
            let held = HeldPut {
                key: key.clone(),
                body: body.clone(),
                go: Some(go),
            };
            if tx.send(held).is_ok() && wait.await == Ok(false) {
                return status(StatusCode::SERVICE_UNAVAILABLE);
            }
        }
    }

    let mut data = inner.data.lock().unwrap();
    let id = (bucket, key);
    match method {
        Method::GET => match data.objects.get(&id) {
            Some((etag, body)) => Response::builder()
                .status(StatusCode::OK)
                .header("etag", etag.as_str())
                .body(Body::from(body.clone()))
                .unwrap(),
            None => status(StatusCode::NOT_FOUND),
        },
        Method::PUT => {
            let current = data.objects.get(&id).map(|(e, _)| e.clone());
            if header(&headers, "if-none-match") == Some("*") && current.is_some() {
                return status(StatusCode::PRECONDITION_FAILED);
            }
            if let Some(want) = header(&headers, "if-match") {
                match current.as_deref() {
                    None => return status(StatusCode::NOT_FOUND), // NoSuchKey, as SeaweedFS
                    Some(have) if have != want => return status(StatusCode::PRECONDITION_FAILED),
                    Some(_) => {}
                }
            }
            let etag = content_etag(&body);
            data.objects.insert(id, (etag.clone(), body));
            Response::builder()
                .status(StatusCode::OK)
                .header("etag", etag)
                .body(Body::empty())
                .unwrap()
        }
        Method::DELETE => {
            let current = data.objects.get(&id).map(|(e, _)| e.clone());
            let Some(current) = current else {
                return status(StatusCode::NOT_FOUND);
            };
            if let Some(want) = header(&headers, "if-match") {
                if current != want {
                    return status(StatusCode::PRECONDITION_FAILED);
                }
            }
            data.objects.remove(&id);
            status(StatusCode::NO_CONTENT)
        }
        _ => status(StatusCode::METHOD_NOT_ALLOWED),
    }
}

fn list(inner: &Inner, bucket: &str, q: &HashMap<String, String>) -> Response {
    let prefix = q.get("prefix").cloned().unwrap_or_default();
    let max: usize = q.get("max-keys").and_then(|m| m.parse().ok()).unwrap_or(1000);
    let after = q.get("continuation-token").cloned();
    let data = inner.data.lock().unwrap();
    let mut keys: Vec<&String> = data
        .objects
        .keys()
        .filter(|(b, k)| b == bucket && k.starts_with(&prefix))
        .filter(|(_, k)| after.as_ref().is_none_or(|a| k > a))
        .map(|(_, k)| k)
        .collect();
    let truncated = keys.len() > max;
    keys.truncate(max);
    let mut xml = String::from("<ListBucketResult>");
    xml.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
    for k in &keys {
        xml.push_str(&format!(
            "<Contents><Key>{}</Key></Contents>",
            k.replace('&', "&amp;")
        ));
    }
    if truncated {
        if let Some(last) = keys.last() {
            xml.push_str(&format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                last.replace('&', "&amp;")
            ));
        }
    }
    xml.push_str("</ListBucketResult>");
    Response::builder()
        .status(StatusCode::OK)
        .body(Body::from(xml))
        .unwrap()
}
