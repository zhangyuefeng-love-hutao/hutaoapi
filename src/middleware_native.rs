//! Pure Rust HTTP middleware layer: GZip compression, Prometheus metrics,
//! request timeout, X-Request-ID propagation, per-IP rate limiting,
//! reverse-proxy header resolution, HMAC-SHA256 cookie signing, and
//! structured text/JSON access logs.

use std::collections::{HashMap, HashSet};
use std::io::{self, Write};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::{to_bytes, Body, Bytes, HttpBody};
use axum::extract::Request;
use axum::http::header::{
    HeaderName, HeaderValue, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, VARY,
};
use axum::http::StatusCode;
use axum::response::Response;
#[cfg(feature = "gzip")]
use flate2::write::GzEncoder;
#[cfg(feature = "gzip")]
use flate2::Compression;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use tokio::sync::Semaphore;

use crate::execution::RouteQueues;

const X_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");
const X_FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");
const X_REAL_IP: HeaderName = HeaderName::from_static("x-real-ip");
const X_RATELIMIT_LIMIT: HeaderName = HeaderName::from_static("x-ratelimit-limit");
const X_RATELIMIT_REMAINING: HeaderName = HeaderName::from_static("x-ratelimit-remaining");
const RETRY_AFTER: HeaderName = HeaderName::from_static("retry-after");
const GZIP_VALUE: HeaderValue = HeaderValue::from_static("gzip");
const ACCEPT_ENCODING_VARY: HeaderValue = HeaderValue::from_static("Accept-Encoding");
const PROMETHEUS_CT: HeaderValue = HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8");
const MAX_GZIP_BODY: usize = 32 * 1024 * 1024;
const GZIP_OFFLOAD_AT: usize = 256 * 1024;
static GZIP_BLOCKING_SLOTS: Semaphore = Semaphore::const_new(2);

#[derive(Clone, Copy)]
pub struct GzipConfig {
    pub minimum_size: usize,
    pub compress_level: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
}

pub struct ProxyHeadersConfig {
    pub trust_all: bool,
    pub trusted_ips: HashSet<IpAddr>,
}

impl ProxyHeadersConfig {
    pub fn from_allow_ips(raw: &str) -> Self {
        let mut trust_all = false;
        let mut trusted_ips = HashSet::new();
        for token in raw.split(',') {
            let trimmed = token.trim();
            if trimmed == "*" {
                trust_all = true;
            } else if let Ok(ip) = trimmed.parse::<IpAddr>() {
                trusted_ips.insert(ip);
            }
        }
        Self {
            trust_all,
            trusted_ips,
        }
    }

    pub fn resolve_peer(&self, peer: SocketAddr, request: &Request) -> SocketAddr {
        if !self.trust_all && !self.trusted_ips.contains(&peer.ip()) {
            return peer;
        }
        if let Some(xff) = request
            .headers()
            .get(&X_FORWARDED_FOR)
            .and_then(|v| v.to_str().ok())
        {
            if let Some(first) = xff.split(',').next().map(str::trim) {
                if let Ok(ip) = first.parse::<IpAddr>() {
                    return SocketAddr::new(ip, peer.port());
                }
            }
        }
        if let Some(xri) = request
            .headers()
            .get(&X_REAL_IP)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
        {
            if let Ok(ip) = xri.parse::<IpAddr>() {
                return SocketAddr::new(ip, peer.port());
            }
        }
        peer
    }
}

const RL_SHARDS: usize = 16;

pub struct RateLimiter {
    pub limit: u32,
    pub window_secs: u64,
    started: Instant,
    shards: [Mutex<HashMap<IpAddr, (u64, u32)>>; RL_SHARDS],
}

#[inline]
fn ip_shard(ip: IpAddr) -> usize {
    match ip {
        IpAddr::V4(v4) => {
            let n = u32::from(v4);
            ((n ^ (n >> 16) ^ (n >> 8)) as usize) & (RL_SHARDS - 1)
        }
        IpAddr::V6(v6) => {
            let b = v6.octets();
            ((b[15] ^ b[14] ^ b[7] ^ b[0]) as usize) & (RL_SHARDS - 1)
        }
    }
}

impl RateLimiter {
    pub fn new(limit: u32, window_secs: u64) -> Self {
        Self {
            limit: limit.max(1),
            window_secs: window_secs.max(1),
            started: Instant::now(),
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
        }
    }

    /// Returns `(allowed, remaining, retry_after_secs)`.
    pub fn check(&self, ip: IpAddr) -> (bool, u32, u64) {
        let elapsed = self.started.elapsed().as_secs();
        let window_id = elapsed / self.window_secs;
        let retry_after = self.window_secs - (elapsed % self.window_secs);
        let mut map = self.shards[ip_shard(ip)]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map.len() > 1024 {
            map.retain(|_, (w, _)| *w == window_id);
        }
        let entry = map.entry(ip).or_insert((window_id, 0));
        if entry.0 != window_id {
            *entry = (window_id, 0);
        }
        if entry.1 >= self.limit {
            (false, 0, retry_after.max(1))
        } else {
            entry.1 += 1;
            (true, self.limit - entry.1, retry_after.max(1))
        }
    }
}

pub fn rate_limit_exceeded_response(limit: u32, retry_after: u64) -> Response {
    let mut resp = Response::new(Body::from(Bytes::from_static(
        b"{\"detail\":\"Too Many Requests\"}",
    )));
    *resp.status_mut() = StatusCode::TOO_MANY_REQUESTS;
    let headers = resp.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if let Ok(v) = HeaderValue::from_str(&limit.to_string()) {
        headers.insert(X_RATELIMIT_LIMIT, v);
    }
    headers.insert(X_RATELIMIT_REMAINING, HeaderValue::from_static("0"));
    if let Ok(v) = HeaderValue::from_str(&retry_after.to_string()) {
        headers.insert(RETRY_AFTER, v);
    }
    resp
}

pub fn attach_rate_limit_headers(response: &mut Response, limit: u32, remaining: u32) {
    let headers = response.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&limit.to_string()) {
        headers.insert(X_RATELIMIT_LIMIT, v);
    }
    if let Ok(v) = HeaderValue::from_str(&remaining.to_string()) {
        headers.insert(X_RATELIMIT_REMAINING, v);
    }
}

pub struct Metrics {
    pub requests_total: AtomicU64,
    pub in_flight: AtomicU64,
    pub status_2xx: AtomicU64,
    pub status_3xx: AtomicU64,
    pub status_4xx: AtomicU64,
    pub status_5xx: AtomicU64,
    pub duration_us_sum: AtomicU64,
    // Histogram upper bounds in ms: 1, 5, 25, 100, 500, 2000, +Inf
    pub buckets: [AtomicU64; 7],
    pub req_seq: AtomicU64,
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            requests_total: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            status_2xx: AtomicU64::new(0),
            status_3xx: AtomicU64::new(0),
            status_4xx: AtomicU64::new(0),
            status_5xx: AtomicU64::new(0),
            duration_us_sum: AtomicU64::new(0),
            buckets: Default::default(),
            req_seq: AtomicU64::new(1),
        }
    }

    #[inline]
    pub fn next_request_id(&self) -> String {
        let seq = self.req_seq.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        format!("{nanos:012x}{seq:06x}")
    }

    #[inline]
    pub fn record(&self, status: u16, elapsed_us: u64) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
        self.duration_us_sum.fetch_add(elapsed_us, Ordering::Relaxed);
        match status {
            200..=299 => self.status_2xx.fetch_add(1, Ordering::Relaxed),
            300..=399 => self.status_3xx.fetch_add(1, Ordering::Relaxed),
            400..=499 => self.status_4xx.fetch_add(1, Ordering::Relaxed),
            _ => self.status_5xx.fetch_add(1, Ordering::Relaxed),
        };
        let ms = elapsed_us as f64 / 1000.0;
        let idx = if ms <= 1.0 {
            0
        } else if ms <= 5.0 {
            1
        } else if ms <= 25.0 {
            2
        } else if ms <= 100.0 {
            3
        } else if ms <= 500.0 {
            4
        } else if ms <= 2000.0 {
            5
        } else {
            6
        };
        for slot in &self.buckets[idx..] {
            slot.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn render_prometheus(&self, queues: &[Option<Arc<RouteQueues>>]) -> Response {
        let total = self.requests_total.load(Ordering::Relaxed);
        let in_flight = self.in_flight.load(Ordering::Relaxed);
        let s2 = self.status_2xx.load(Ordering::Relaxed);
        let s3 = self.status_3xx.load(Ordering::Relaxed);
        let s4 = self.status_4xx.load(Ordering::Relaxed);
        let s5 = self.status_5xx.load(Ordering::Relaxed);
        let sum_sec = self.duration_us_sum.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let b: Vec<u64> = self.buckets.iter().map(|c| c.load(Ordering::Relaxed)).collect();
        let mut text = format!(
            "# HELP hutaoapi_http_requests_total Total HTTP requests handled.\n\
             # TYPE hutaoapi_http_requests_total counter\n\
             hutaoapi_http_requests_total{{status=\"2xx\"}} {s2}\n\
             hutaoapi_http_requests_total{{status=\"3xx\"}} {s3}\n\
             hutaoapi_http_requests_total{{status=\"4xx\"}} {s4}\n\
             hutaoapi_http_requests_total{{status=\"5xx\"}} {s5}\n\
             # HELP hutaoapi_http_requests_in_flight Current in-flight HTTP requests.\n\
             # TYPE hutaoapi_http_requests_in_flight gauge\n\
             hutaoapi_http_requests_in_flight {in_flight}\n\
             # HELP hutaoapi_http_request_duration_seconds HTTP request latency histogram.\n\
             # TYPE hutaoapi_http_request_duration_seconds histogram\n\
             hutaoapi_http_request_duration_seconds_bucket{{le=\"0.001\"}} {}\n\
             hutaoapi_http_request_duration_seconds_bucket{{le=\"0.005\"}} {}\n\
             hutaoapi_http_request_duration_seconds_bucket{{le=\"0.025\"}} {}\n\
             hutaoapi_http_request_duration_seconds_bucket{{le=\"0.1\"}} {}\n\
             hutaoapi_http_request_duration_seconds_bucket{{le=\"0.5\"}} {}\n\
             hutaoapi_http_request_duration_seconds_bucket{{le=\"2.0\"}} {}\n\
             hutaoapi_http_request_duration_seconds_bucket{{le=\"+Inf\"}} {}\n\
             hutaoapi_http_request_duration_seconds_sum {sum_sec:.6}\n\
             hutaoapi_http_request_duration_seconds_count {total}\n",
            b[0], b[1], b[2], b[3], b[4], b[5], b[6]
        );
        if !queues.is_empty() {
            text.push_str("# HELP hutaoapi_http_queue_duration_seconds Time waiting in a Python execution queue.\n# TYPE hutaoapi_http_queue_duration_seconds histogram\n");
            for queue in queues.iter().flatten() {
                queue.render(&mut text);
            }
        }
        let mut resp = Response::new(Body::from(text));
        resp.headers_mut().insert(CONTENT_TYPE, PROMETHEUS_CT);
        resp
    }
}

pub struct EdgeConfig {
    pub access_log: bool,
    pub log_format: LogFormat,
    pub gzip: Option<GzipConfig>,
    pub request_timeout: Option<Duration>,
    pub request_id: bool,
    pub metrics_path: Option<String>,
    pub metrics: Arc<Metrics>,
    pub(crate) route_queues: Arc<[Option<Arc<RouteQueues>>]>,
    pub rate_limiter: Option<Arc<RateLimiter>>,
    pub proxy_headers: Option<ProxyHeadersConfig>,
}

pub(crate) struct InFlightGauge<'a>(pub &'a AtomicU64);

impl Drop for InFlightGauge<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl EdgeConfig {
    #[inline]
    pub fn is_active(&self) -> bool {
        self.access_log
            || self.gzip.is_some()
            || self.request_timeout.is_some()
            || self.request_id
            || self.metrics_path.is_some()
            || self.rate_limiter.is_some()
            || self.proxy_headers.is_some()
    }
}

#[inline]
pub fn accepts_gzip(request: &Request) -> bool {
    request
        .headers()
        .get_all(ACCEPT_ENCODING)
        .iter()
        .any(|val| {
            val.to_str().is_ok_and(|s| {
                s.split(',').any(|part| {
                    let mut segs = part.split(';');
                    let coding = segs.next().unwrap_or("").trim();
                    if !coding.eq_ignore_ascii_case("gzip") {
                        return false;
                    }
                    // Reject explicit q=0
                    !segs.any(|param| {
                        let p = param.trim();
                        p.eq_ignore_ascii_case("q=0") || p.eq_ignore_ascii_case("q=0.0")
                    })
                })
            })
        })
}

pub async fn maybe_gzip(response: Response, cfg: GzipConfig) -> Response {
    let status = response.status();
    if status == StatusCode::NO_CONTENT
        || status == StatusCode::NOT_MODIFIED
        || status == StatusCode::PARTIAL_CONTENT
        || status.is_informational()
    {
        return response;
    }
    if response.headers().contains_key(CONTENT_ENCODING) {
        return response;
    }
    if let Some(ct) = response.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()) {
        let lower = ct.to_ascii_lowercase();
        if lower.starts_with("text/event-stream")
            || lower.starts_with("image/")
            || lower.starts_with("video/")
            || lower.starts_with("audio/")
            || lower.starts_with("application/gzip")
            || lower.starts_with("application/zip")
        {
            return response;
        }
    }
    let Some(size) = response.body().size_hint().exact() else {
        return response;
    };
    if size < cfg.minimum_size as u64 || size > MAX_GZIP_BODY as u64 {
        return response;
    }

    // Do not wait on the I/O runtime for large compression jobs or queue up
    // additional copies of their payloads when the compression workers are busy.
    let slot = if size >= GZIP_OFFLOAD_AT as u64 {
        match GZIP_BLOCKING_SLOTS.try_acquire() {
            Ok(slot) => Some(slot),
            Err(_) => return response,
        }
    } else {
        None
    };
    let (mut parts, body) = response.into_parts();
    let raw = match to_bytes(body, MAX_GZIP_BODY).await {
        Ok(raw) => raw,
        Err(error) => {
            let failed = futures_util::stream::once(async move { Err::<Bytes, _>(error) });
            return Response::from_parts(parts, Body::from_stream(failed));
        }
    };
    if raw.len() < cfg.minimum_size {
        return Response::from_parts(parts, Body::from(raw));
    }
    let compressed = if let Some(slot) = slot {
        let source = raw.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            encode_gzip(&source, cfg.compress_level)
        })
        .await
        .ok()
        .flatten()
    } else {
        encode_gzip(&raw, cfg.compress_level)
    };
    let Some(compressed) = compressed else {
        return Response::from_parts(parts, Body::from(raw));
    };
    if compressed.len() >= raw.len() {
        return Response::from_parts(parts, Body::from(raw));
    }
    parts.headers.insert(CONTENT_ENCODING, GZIP_VALUE);
    parts.headers.remove(CONTENT_LENGTH);
    if !parts.headers.get_all(VARY).iter().any(|v| {
        v.to_str()
            .is_ok_and(|s| s.to_ascii_lowercase().contains("accept-encoding"))
    }) {
        parts.headers.append(VARY, ACCEPT_ENCODING_VARY);
    }
    Response::from_parts(parts, Body::from(Bytes::from(compressed)))
}

#[cfg(feature = "gzip")]
fn encode_gzip(raw: &[u8], level: u32) -> Option<Vec<u8>> {
    let level = Compression::new(level.min(9));
    let mut encoder = GzEncoder::new(Vec::with_capacity(raw.len() / 2), level);
    encoder.write_all(raw).ok()?;
    encoder.finish().ok()
}

#[cfg(not(feature = "gzip"))]
fn encode_gzip(_raw: &[u8], _level: u32) -> Option<Vec<u8>> {
    None
}

#[inline]
pub fn extract_or_create_request_id(request: &mut Request, metrics: &Metrics) -> String {
    if let Some(existing) = request
        .headers()
        .get(&X_REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty() && s.len() <= 128)
    {
        return existing.to_owned();
    }
    let id = metrics.next_request_id();
    if let Ok(val) = HeaderValue::from_str(&id) {
        request.headers_mut().insert(X_REQUEST_ID, val);
    }
    id
}

#[inline]
pub fn attach_request_id(response: &mut Response, request_id: &str) {
    if !response.headers().contains_key(&X_REQUEST_ID) {
        if let Ok(val) = HeaderValue::from_str(request_id) {
            response.headers_mut().insert(X_REQUEST_ID, val);
        }
    }
}

pub fn write_access_log(
    format: LogFormat,
    peer: SocketAddr,
    method: &axum::http::Method,
    uri: &axum::http::Uri,
    version: axum::http::Version,
    status: StatusCode,
    started: Instant,
    request_id: Option<&str>,
) {
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let code = status.as_u16();
    let reason = status.canonical_reason().unwrap_or("");
    let mut out = io::stdout().lock();
    match format {
        LogFormat::Text => {
            if let Some(rid) = request_id {
                let _ = writeln!(
                    out,
                    "INFO:     {peer} - \"{method} {uri} {version:?}\" {code} {reason} ({ms:.2}ms) [req={rid}]"
                );
            } else {
                let _ = writeln!(
                    out,
                    "INFO:     {peer} - \"{method} {uri} {version:?}\" {code} {reason} ({ms:.2}ms)"
                );
            }
        }
        LogFormat::Json => {
            let rid = request_id.unwrap_or("");
            // Escape quotes/backslashes in URI if any
            let uri_str = uri.to_string().replace('\\', "\\\\").replace('"', "\\\"");
            let _ = writeln!(
                out,
                "{{\"level\":\"INFO\",\"client\":\"{peer}\",\"method\":\"{method}\",\"path\":\"{uri_str}\",\"status\":{code},\"duration_ms\":{ms:.3},\"request_id\":\"{rid}\"}}"
            );
        }
    }
    let _ = out.flush();
}

pub fn timeout_response() -> Response {
    let mut resp = Response::new(Body::from(Bytes::from_static(
        b"{\"detail\":\"Request Timeout\"}",
    )));
    *resp.status_mut() = StatusCode::GATEWAY_TIMEOUT;
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    resp
}


// ---------------------------------------------------------------------------
// Self-contained FIPS 180-4 SHA-256 + RFC 2104 HMAC-SHA256 session cookie codec
// (zero external crypto crates; replaces `itsdangerous` for SessionMiddleware)
// ---------------------------------------------------------------------------

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(((data.len() + 9 + 63) / 64) * 64);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 64];
    for chunk in padded.chunks_exact(64) {
        for (i, slot) in w[..16].iter_mut().enumerate() {
            let j = i * 4;
            *slot = u32::from_be_bytes([chunk[j], chunk[j + 1], chunk[j + 2], chunk[j + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

pub(crate) fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let digest = sha256(key);
        k_block[..32].copy_from_slice(&digest);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = Vec::with_capacity(64 + msg.len());
    for b in k_block {
        ipad.push(b ^ 0x36);
    }
    ipad.extend_from_slice(msg);
    let inner = sha256(&ipad);

    let mut opad = [0u8; 96];
    for (i, b) in k_block.iter().enumerate() {
        opad[i] = b ^ 0x5c;
    }
    opad[64..96].copy_from_slice(&inner);
    sha256(&opad)
}

#[inline]
pub(crate) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub(crate) fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

const B64_URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn b64url_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity((input.len() * 4).div_ceil(3));
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_URL[((n >> 18) & 63) as usize] as char);
        out.push(B64_URL[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64_URL[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(B64_URL[(n & 63) as usize] as char);
        }
    }
    out
}

pub(crate) fn b64url_decode(input: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity((input.len() * 3) / 4);
    let mut buf: u32 = 0;
    let mut bits: u32 = 0;
    for &b in input {
        if b == b'=' {
            break;
        }
        let val = match b {
            b'A'..=b'Z' => (b - b'A') as u32,
            b'a'..=b'z' => (b - b'a' + 26) as u32,
            b'0'..=b'9' => (b - b'0' + 52) as u32,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        buf = (buf << 6) | val;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xff) as u8);
        }
    }
    Some(out)
}

/// Sign raw session payload bytes with HMAC-SHA256 + timestamp: `<b64_payload>.<ts>.<b64_sig>`.
#[pyfunction]
pub fn sign_session_cookie(payload: &[u8], secret: &[u8]) -> String {
    let encoded = b64url_encode(payload);
    let ts = unix_now_secs();
    let body = format!("{encoded}.{ts}");
    let sig = hmac_sha256(secret, body.as_bytes());
    let sig_b64 = b64url_encode(&sig);
    format!("{body}.{sig_b64}")
}

/// Verify HMAC-SHA256 session token and optional `max_age` seconds; returns payload bytes or `None`.
#[pyfunction]
#[pyo3(signature = (token, secret, max_age=None))]
pub fn verify_session_cookie<'py>(
    py: Python<'py>,
    token: &str,
    secret: &[u8],
    max_age: Option<u64>,
) -> Option<Bound<'py, PyBytes>> {
    let (body, sig_b64) = token.rsplit_once('.')?;
    let (payload_b64, ts_str) = body.rsplit_once('.')?;
    let expected = hmac_sha256(secret, body.as_bytes());
    let provided = b64url_decode(sig_b64.as_bytes())?;
    if !ct_eq(&expected, &provided) {
        return None;
    }
    if let Some(limit) = max_age {
        let ts: u64 = ts_str.parse().ok()?;
        let now = unix_now_secs();
        if now.saturating_sub(ts) > limit {
            return None;
        }
    }
    let payload = b64url_decode(payload_b64.as_bytes())?;
    Some(PyBytes::new(py, &payload))
}

struct SpanEntry {
    id: usize,
    stage: String,
    engine: String,
    status: String,
    detail: String,
    started: Instant,
    duration_us: u64,
    finished: bool,
}

/// Lightweight microsecond-precision request/harness Span recorder backed by Rust monotonic `Instant`.
#[pyclass]
pub struct SpanRecorder {
    origin: Instant,
    spans: Mutex<Vec<SpanEntry>>,
}

#[pymethods]
impl SpanRecorder {
    #[new]
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            spans: Mutex::new(Vec::with_capacity(8)),
        }
    }

    #[pyo3(signature = (stage, engine, detail=""))]
    fn begin(&self, stage: String, engine: String, detail: &str) -> usize {
        let mut guard = self.spans.lock().unwrap_or_else(|e| e.into_inner());
        let id = guard.len() + 1;
        guard.push(SpanEntry {
            id,
            stage,
            engine,
            status: "running".to_string(),
            detail: detail.to_string(),
            started: Instant::now(),
            duration_us: 0,
            finished: false,
        });
        id
    }

    #[pyo3(signature = (span_id, status="done", detail=None))]
    fn end(&self, span_id: usize, status: &str, detail: Option<&str>) -> f64 {
        let mut guard = self.spans.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.iter_mut().find(|s| s.id == span_id) {
            entry.duration_us = entry.started.elapsed().as_micros() as u64;
            entry.status = status.to_string();
            entry.finished = true;
            if let Some(d) = detail {
                entry.detail = d.to_string();
            }
            return (entry.duration_us as f64) / 1000.0;
        }
        0.0
    }

    #[pyo3(signature = (stage, engine, duration_us, status="done", detail=""))]
    fn record(&self, stage: String, engine: String, duration_us: u64, status: &str, detail: &str) -> usize {
        let mut guard = self.spans.lock().unwrap_or_else(|e| e.into_inner());
        let id = guard.len() + 1;
        guard.push(SpanEntry {
            id,
            stage,
            engine,
            status: status.to_string(),
            detail: detail.to_string(),
            started: Instant::now(),
            duration_us,
            finished: true,
        });
        id
    }

    fn total_ms(&self) -> f64 {
        (self.origin.elapsed().as_micros() as f64) / 1000.0
    }

    fn snapshot<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, pyo3::types::PyDict>>> {
        let guard = self.spans.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::with_capacity(guard.len());
        for entry in guard.iter() {
            let d = pyo3::types::PyDict::new(py);
            let dur_us = if entry.finished {
                entry.duration_us
            } else {
                entry.started.elapsed().as_micros() as u64
            };
            d.set_item("id", entry.id)?;
            d.set_item("stage", &entry.stage)?;
            d.set_item("engine", &entry.engine)?;
            d.set_item("status", &entry.status)?;
            d.set_item("duration_us", dur_us)?;
            d.set_item("duration_ms", ((dur_us as f64) / 1000.0 * 100.0).round() / 100.0)?;
            d.set_item("detail", &entry.detail)?;
            out.push(d);
        }
        Ok(out)
    }
}
