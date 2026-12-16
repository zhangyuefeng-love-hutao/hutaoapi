//! Zero-crate off-GIL Rust native edge plugins:
//! - RouteRateLimiter: sharded per-route/method/key rate limiting
//! - PathGuard: traversal and blocked-prefix protection
//! - HeaderRules: declarative prefix + status response header injection
//! - NativeAuthGate: off-GIL HS256 JWT and APIKey verification
//! - NativeResponseCache: byte-bounded TTL cache with Tokio singleflight

use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::header::{HeaderName, HeaderValue, AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, COOKIE, RETRY_AFTER};
use axum::http::StatusCode;
use axum::response::Response;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use tokio::sync::Notify;

use crate::json_fast::write_json_str;
use crate::middleware_native::{b64url_decode, ct_eq, hmac_sha256, unix_now_secs};

const SHARDS: usize = 16;
const JSON_CT: HeaderValue = HeaderValue::from_static("application/json");
const NO_STORE: HeaderValue = HeaderValue::from_static("no-store");

#[inline]
fn fnv1a_64(seed: u64, data: &[u8]) -> u64 {
    let mut hash = seed;
    for &b in data {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x1000_0000_01b3);
    }
    hash
}

fn json_error_response(status: StatusCode, detail: &str, retry_after: Option<u64>) -> Response {
    let mut buf = Vec::with_capacity(detail.len() + 24);
    buf.extend_from_slice(b"{\"detail\":");
    write_json_str(&mut buf, detail);
    buf.push(b'}');
    let mut resp = Response::new(Body::from(Bytes::from(buf)));
    *resp.status_mut() = status;
    let headers = resp.headers_mut();
    headers.insert(CONTENT_TYPE, JSON_CT);
    headers.insert(CACHE_CONTROL, NO_STORE);
    if let Some(secs) = retry_after {
        if let Ok(v) = HeaderValue::from_str(&secs.to_string()) {
            headers.insert(RETRY_AFTER, v);
        }
    }
    resp
}

fn extract_cookie<'a>(request: &'a Request, name: &str) -> Option<&'a str> {
    for val in request.headers().get_all(COOKIE) {
        if let Ok(text) = val.to_str() {
            for part in text.split(';') {
                if let Some((k, v)) = part.split_once('=') {
                    if k.trim() == name {
                        return Some(v.trim().trim_matches('"'));
                    }
                }
            }
        }
    }
    None
}

// ---------------------------------------------------------------------------
// 1. RouteRateLimiter (sharded rule-based rate limiter)
// ---------------------------------------------------------------------------

enum KeySource {
    Ip,
    Header(HeaderName),
    Cookie(String),
}

struct RouteRateRule {
    method: Option<String>,
    prefix: String,
    key_source: KeySource,
    limit: u32,
    window_secs: u64,
    detail: String,
}

pub(crate) struct RouteRateLimiter {
    started: Instant,
    rules: Vec<RouteRateRule>,
    shards: [Mutex<HashMap<u64, (u64, u32)>>; SHARDS],
}

pub(crate) type RouteRateSpec = (Option<String>, String, String, u32, u64, String);

impl RouteRateLimiter {
    pub fn compile(specs: Vec<RouteRateSpec>) -> PyResult<Self> {
        let mut rules = Vec::with_capacity(specs.len());
        for (method, prefix, key_src, limit, window_secs, detail) in specs {
            if limit == 0 || window_secs == 0 {
                return Err(PyValueError::new_err("rate limit and window must be positive"));
            }
            let key_source = if key_src == "ip" || key_src.is_empty() {
                KeySource::Ip
            } else if let Some(h) = key_src.strip_prefix("header:") {
                let name = h
                    .to_ascii_lowercase()
                    .parse::<HeaderName>()
                    .map_err(|_| PyValueError::new_err(format!("invalid rate limit header {h}")))?;
                KeySource::Header(name)
            } else if let Some(c) = key_src.strip_prefix("cookie:") {
                KeySource::Cookie(c.to_owned())
            } else {
                return Err(PyValueError::new_err("key_source must be 'ip', 'header:<name>', or 'cookie:<name>'"));
            };
            rules.push(RouteRateRule {
                method: method.map(|m| m.to_ascii_uppercase()),
                prefix,
                key_source,
                limit,
                window_secs,
                detail,
            });
        }
        Ok(Self {
            started: Instant::now(),
            rules,
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
        })
    }

    pub fn check(&self, request: &Request, peer_ip: IpAddr) -> Result<Option<(u32, u32)>, Response> {
        let method = request.method().as_str();
        let path = request.uri().path();
        let elapsed = self.started.elapsed().as_secs();
        let mut last_meta = None;
        for (rule_idx, rule) in self.rules.iter().enumerate() {
            if let Some(ref m) = rule.method {
                if m != method {
                    continue;
                }
            }
            if !path.starts_with(&rule.prefix) {
                continue;
            }
            let mut key_hash = fnv1a_64(0xcbf2_9ce4_8422_2325, &(rule_idx as u64).to_le_bytes());
            match &rule.key_source {
                KeySource::Ip => match peer_ip {
                    IpAddr::V4(v4) => key_hash = fnv1a_64(key_hash, &v4.octets()),
                    IpAddr::V6(v6) => key_hash = fnv1a_64(key_hash, &v6.octets()),
                },
                KeySource::Header(name) => {
                    let bytes = request.headers().get(name).map_or(&b""[..], HeaderValue::as_bytes);
                    key_hash = fnv1a_64(key_hash, bytes);
                }
                KeySource::Cookie(name) => {
                    let bytes = extract_cookie(request, name).map_or(&b""[..], str::as_bytes);
                    key_hash = fnv1a_64(key_hash, bytes);
                }
            }
            let window_id = elapsed / rule.window_secs;
            let retry_after = (rule.window_secs - (elapsed % rule.window_secs)).max(1);
            let shard_idx = ((key_hash ^ (key_hash >> 32)) as usize) & (SHARDS - 1);
            let mut map = self.shards[shard_idx]
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if map.len() > 2048 {
                map.retain(|_, (w, _)| *w == window_id);
            }
            let entry = map.entry(key_hash).or_insert((window_id, 0));
            if entry.0 != window_id {
                *entry = (window_id, 0);
            }
            if entry.1 >= rule.limit {
                return Err(json_error_response(
                    StatusCode::TOO_MANY_REQUESTS,
                    &rule.detail,
                    Some(retry_after),
                ));
            }
            entry.1 += 1;
            last_meta = Some((rule.limit, rule.limit - entry.1));
        }
        Ok(last_meta)
    }
}

// ---------------------------------------------------------------------------
// 2. PathGuard (traversal and blocked-prefix protection)
// ---------------------------------------------------------------------------

pub(crate) struct PathGuard {
    block_traversal: bool,
    blocked_prefixes: Vec<String>,
}

impl PathGuard {
    pub fn compile(block_traversal: bool, blocked_prefixes: Vec<String>) -> Self {
        Self {
            block_traversal,
            blocked_prefixes: blocked_prefixes
                .into_iter()
                .map(|p| p.to_ascii_lowercase())
                .collect(),
        }
    }

    pub fn check(&self, request: &Request) -> Result<(), Response> {
        let path = request.uri().path();
        if self.block_traversal {
            let bytes = path.as_bytes();
            let bad = path.contains('\\')
                || path.contains("//")
                || path.contains("/..")
                || path.contains("../")
                || path.ends_with("/.")
                || bytes.windows(3).any(|w| {
                    w[0] == b'%'
                        && ((w[1] == b'2' && (w[2] == b'e' || w[2] == b'E' || w[2] == b'f' || w[2] == b'F'))
                            || (w[1] == b'5' && (w[2] == b'c' || w[2] == b'C'))
                            || (w[1] == b'0' && w[2] == b'0'))
                });
            if bad {
                return Err(json_error_response(StatusCode::BAD_REQUEST, "Invalid request path", None));
            }
        }
        if !self.blocked_prefixes.is_empty() {
            let lower = path.to_ascii_lowercase();
            for prefix in &self.blocked_prefixes {
                if lower.starts_with(prefix) {
                    return Err(json_error_response(StatusCode::NOT_FOUND, "Not Found", None));
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 3. HeaderRules (declarative response headers by prefix and status range)
// ---------------------------------------------------------------------------

struct HeaderRule {
    prefix: String,
    status_min: u16,
    status_max: u16,
    headers: Vec<(HeaderName, HeaderValue)>,
}

pub(crate) struct HeaderRules {
    rules: Vec<HeaderRule>,
}

pub(crate) type HeaderRuleSpec = (String, u16, u16, Vec<(String, String)>);

impl HeaderRules {
    pub fn compile(specs: Vec<HeaderRuleSpec>) -> PyResult<Self> {
        let mut rules = Vec::with_capacity(specs.len());
        for (prefix, status_min, status_max, raw_headers) in specs {
            let mut headers = Vec::with_capacity(raw_headers.len());
            for (k, v) in raw_headers {
                let name = k
                    .to_ascii_lowercase()
                    .parse::<HeaderName>()
                    .map_err(|_| PyValueError::new_err(format!("invalid header name {k}")))?;
                let val = HeaderValue::from_str(&v)
                    .map_err(|_| PyValueError::new_err(format!("invalid header value for {k}")))?;
                headers.push((name, val));
            }
            rules.push(HeaderRule {
                prefix,
                status_min,
                status_max,
                headers,
            });
        }
        Ok(Self { rules })
    }

    pub fn apply(&self, path: &str, response: &mut Response) {
        let code = response.status().as_u16();
        let headers = response.headers_mut();
        for rule in &self.rules {
            if code >= rule.status_min && code <= rule.status_max && path.starts_with(&rule.prefix) {
                for (name, value) in &rule.headers {
                    if !headers.contains_key(name) {
                        headers.insert(name.clone(), value.clone());
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 4. NativeAuthGate (off-GIL HS256 JWT + APIKey verification)
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(crate) struct VerifiedAuth {
    pub scheme: &'static str,
    pub claims_json: Option<Bytes>,
    pub principal: Option<String>,
}

enum AuthKind {
    JwtHs256 { secret: Vec<u8> },
    ApiKey { keys: Vec<Vec<u8>> },
}

struct AuthRule {
    prefix: String,
    exclude: Vec<String>,
    header_name: HeaderName,
    bearer: bool,
    cookie_name: Option<String>,
    required: bool,
    kind: AuthKind,
}

pub(crate) struct NativeAuthGate {
    rules: Vec<AuthRule>,
}

pub(crate) type AuthRuleSpec = (
    String,
    Vec<String>,
    String,
    Vec<Vec<u8>>,
    String,
    bool,
    Option<String>,
    bool,
);

/// Minimal off-GIL numeric JSON field finder for JWT `exp` / `nbf` claims and string `alg` / `sub`.
fn find_json_u64(json: &[u8], key: &[u8]) -> Option<u64> {
    let mut i = 0;
    while i + key.len() + 3 < json.len() {
        if json[i] == b'"' && json[i + 1..].starts_with(key) && json[i + 1 + key.len()] == b'"' {
            let mut j = i + 2 + key.len();
            while j < json.len() && matches!(json[j], b' ' | b'\t' | b'\r' | b'\n') {
                j += 1;
            }
            if j < json.len() && json[j] == b':' {
                j += 1;
                while j < json.len() && matches!(json[j], b' ' | b'\t' | b'\r' | b'\n') {
                    j += 1;
                }
                let start = j;
                while j < json.len() && json[j].is_ascii_digit() {
                    j += 1;
                }
                if j > start {
                    return std::str::from_utf8(&json[start..j]).ok()?.parse().ok();
                }
            }
        }
        i += 1;
    }
    None
}

fn find_json_str(json: &[u8], key: &[u8]) -> Option<String> {
    let mut i = 0;
    while i + key.len() + 4 < json.len() {
        if json[i] == b'"' && json[i + 1..].starts_with(key) && json[i + 1 + key.len()] == b'"' {
            let mut j = i + 2 + key.len();
            while j < json.len() && matches!(json[j], b' ' | b'\t' | b'\r' | b'\n') {
                j += 1;
            }
            if j < json.len() && json[j] == b':' {
                j += 1;
                while j < json.len() && matches!(json[j], b' ' | b'\t' | b'\r' | b'\n') {
                    j += 1;
                }
                if j < json.len() && json[j] == b'"' {
                    j += 1;
                    let start = j;
                    while j < json.len() && json[j] != b'"' && json[j] != b'\\' {
                        j += 1;
                    }
                    if j < json.len() && json[j] == b'"' {
                        return std::str::from_utf8(&json[start..j]).ok().map(str::to_owned);
                    }
                }
            }
        }
        i += 1;
    }
    None
}

fn verify_hs256_jwt(token: &str, secret: &[u8]) -> Option<VerifiedAuth> {
    let mut parts = token.split('.');
    let hdr_b64 = parts.next()?;
    let pay_b64 = parts.next()?;
    let sig_b64 = parts.next()?;
    if parts.next().is_some() || hdr_b64.is_empty() || pay_b64.is_empty() || sig_b64.is_empty() {
        return None;
    }
    let header_bytes = b64url_decode(hdr_b64.as_bytes())?;
    if find_json_str(&header_bytes, b"alg").as_deref() != Some("HS256") {
        return None;
    }
    let signed_len = hdr_b64.len() + 1 + pay_b64.len();
    let expected = hmac_sha256(secret, &token.as_bytes()[..signed_len]);
    let provided = b64url_decode(sig_b64.as_bytes())?;
    if !ct_eq(&expected, &provided) {
        return None;
    }
    let payload = b64url_decode(pay_b64.as_bytes())?;
    if payload.first() != Some(&b'{') {
        return None;
    }
    let now = unix_now_secs();
    if let Some(exp) = find_json_u64(&payload, b"exp") {
        if now >= exp {
            return None;
        }
    }
    if let Some(nbf) = find_json_u64(&payload, b"nbf") {
        if now < nbf {
            return None;
        }
    }
    let subject = find_json_str(&payload, b"sub");
    Some(VerifiedAuth {
        scheme: "jwt",
        claims_json: Some(Bytes::from(payload)),
        principal: subject,
    })
}

impl NativeAuthGate {
    pub fn compile(specs: Vec<AuthRuleSpec>) -> PyResult<Self> {
        let mut rules = Vec::with_capacity(specs.len());
        for (prefix, exclude, kind_name, secrets, header_name, bearer, cookie_name, required) in specs {
            let hname = if header_name.is_empty() {
                AUTHORIZATION
            } else {
                header_name
                    .to_ascii_lowercase()
                    .parse::<HeaderName>()
                    .map_err(|_| PyValueError::new_err(format!("invalid auth header {header_name}")))?
            };
            let kind = match kind_name.as_str() {
                "jwt_hs256" => {
                    let secret = secrets
                        .into_iter()
                        .next()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| PyValueError::new_err("jwt_hs256 requires a non-empty secret"))?;
                    AuthKind::JwtHs256 { secret }
                }
                "api_key" => {
                    if secrets.is_empty() {
                        return Err(PyValueError::new_err("api_key requires at least one key"));
                    }
                    AuthKind::ApiKey { keys: secrets }
                }
                _ => return Err(PyValueError::new_err("auth kind must be 'jwt_hs256' or 'api_key'")),
            };
            rules.push(AuthRule {
                prefix,
                exclude,
                header_name: hname,
                bearer,
                cookie_name,
                required,
                kind,
            });
        }
        Ok(Self { rules })
    }

    pub fn verify(&self, request: &Request) -> Result<Option<VerifiedAuth>, Response> {
        let path = request.uri().path();
        for rule in &self.rules {
            if !path.starts_with(&rule.prefix)
                || rule.exclude.iter().any(|ex| path.starts_with(ex))
            {
                continue;
            }
            let raw = request
                .headers()
                .get(&rule.header_name)
                .and_then(|v| v.to_str().ok())
                .and_then(|val| {
                    if rule.bearer {
                        val.strip_prefix("Bearer ").or_else(|| val.strip_prefix("bearer "))
                    } else {
                        Some(val)
                    }
                })
                .or_else(|| rule.cookie_name.as_deref().and_then(|c| extract_cookie(request, c)));
            let Some(token) = raw.filter(|t| !t.is_empty()) else {
                if rule.required {
                    return Err(json_error_response(StatusCode::UNAUTHORIZED, "Not authenticated", None));
                }
                continue;
            };
            match &rule.kind {
                AuthKind::JwtHs256 { secret } => {
                    if let Some(verified) = verify_hs256_jwt(token, secret) {
                        return Ok(Some(verified));
                    }
                    return Err(json_error_response(
                        StatusCode::UNAUTHORIZED,
                        "Invalid or expired credentials",
                        None,
                    ));
                }
                AuthKind::ApiKey { keys } => {
                    if keys.iter().any(|k| ct_eq(k, token.as_bytes())) {
                        return Ok(Some(VerifiedAuth {
                            scheme: "api_key",
                            claims_json: None,
                            principal: Some(token.to_owned()),
                        }));
                    }
                    return Err(json_error_response(
                        StatusCode::UNAUTHORIZED,
                        "Invalid API key",
                        None,
                    ));
                }
            }
        }
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// 5. NativeResponseCache (byte-bounded TTL cache + Tokio singleflight)
// ---------------------------------------------------------------------------

struct CachePolicy {
    prefix: String,
    ttl: Duration,
    vary: Vec<HeaderName>,
    allow_auth: bool,
}

#[derive(Clone)]
struct CachedReply {
    prefix_idx: usize,
    status: StatusCode,
    content_type: HeaderValue,
    body: Bytes,
    expires: Instant,
}

struct CacheStore {
    entries: HashMap<u64, CachedReply>,
    order: VecDeque<u64>,
    total_bytes: usize,
}

pub(crate) struct NativeResponseCache {
    policies: Vec<CachePolicy>,
    max_entries: usize,
    max_bytes: usize,
    store: Mutex<CacheStore>,
    in_flight: Mutex<HashMap<u64, Arc<Notify>>>,
}

pub(crate) type CacheRuleSpec = (String, u64, Vec<String>, bool);

pub(crate) enum CacheLookup {
    Hit(Response),
    Miss(CacheGuard),
}

pub(crate) struct CacheGuard {
    cache: Arc<NativeResponseCache>,
    key: u64,
    policy_idx: usize,
    notify: Arc<Notify>,
}

impl CacheGuard {
    pub fn store_if_cacheable(&self, response: &Response, body: &Bytes) {
        if response.status() != StatusCode::OK {
            return;
        }
        if body.len() > self.cache.max_bytes / 4 {
            return;
        }
        let ct = response
            .headers()
            .get(CONTENT_TYPE)
            .cloned()
            .unwrap_or(JSON_CT);
        let ttl = self.cache.policies[self.policy_idx].ttl;
        self.cache.insert(
            self.key,
            CachedReply {
                prefix_idx: self.policy_idx,
                status: response.status(),
                content_type: ct,
                body: body.clone(),
                expires: Instant::now() + ttl,
            },
        );
    }
}

impl Drop for CacheGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = self.cache.in_flight.lock() {
            map.remove(&self.key);
        }
        self.notify.notify_waiters();
    }
}

impl NativeResponseCache {
    pub fn compile(specs: Vec<CacheRuleSpec>, max_entries: usize, max_bytes: usize) -> PyResult<Self> {
        let mut policies = Vec::with_capacity(specs.len());
        for (prefix, ttl_ms, vary_raw, allow_auth) in specs {
            if ttl_ms == 0 {
                return Err(PyValueError::new_err("cache ttl_ms must be positive"));
            }
            let mut vary = Vec::with_capacity(vary_raw.len());
            for h in vary_raw {
                vary.push(
                    h.to_ascii_lowercase()
                        .parse::<HeaderName>()
                        .map_err(|_| PyValueError::new_err(format!("invalid vary header {h}")))?,
                );
            }
            policies.push(CachePolicy {
                prefix,
                ttl: Duration::from_millis(ttl_ms),
                vary,
                allow_auth,
            });
        }
        Ok(Self {
            policies,
            max_entries: max_entries.max(16),
            max_bytes: max_bytes.max(64 * 1024),
            store: Mutex::new(CacheStore {
                entries: HashMap::new(),
                order: VecDeque::new(),
                total_bytes: 0,
            }),
            in_flight: Mutex::new(HashMap::new()),
        })
    }

    fn build_key(&self, request: &Request) -> Option<(usize, u64)> {
        if request.method() != axum::http::Method::GET {
            return None;
        }
        let path = request.uri().path();
        let (idx, policy) = self
            .policies
            .iter()
            .enumerate()
            .find(|(_, p)| path.starts_with(&p.prefix))?;
        if !policy.allow_auth
            && (request.headers().contains_key(AUTHORIZATION)
                || request.headers().contains_key(COOKIE))
        {
            return None;
        }
        let mut hash = fnv1a_64(0xcbf2_9ce4_8422_2325, path.as_bytes());
        hash = fnv1a_64(hash, b"?");
        if let Some(q) = request.uri().query() {
            hash = fnv1a_64(hash, q.as_bytes());
        }
        for name in &policy.vary {
            hash = fnv1a_64(hash, name.as_str().as_bytes());
            if let Some(val) = request.headers().get(name) {
                hash = fnv1a_64(hash, val.as_bytes());
            }
        }
        Some((idx, hash))
    }

    fn get_cached(&self, key: u64) -> Option<Response> {
        let now = Instant::now();
        let mut store = self.store.lock().unwrap_or_else(|e| e.into_inner());
        let entry = store.entries.get(&key)?;
        if entry.expires <= now {
            if let Some(old) = store.entries.remove(&key) {
                store.total_bytes = store.total_bytes.saturating_sub(old.body.len());
            }
            return None;
        }
        let mut resp = Response::new(Body::from(entry.body.clone()));
        *resp.status_mut() = entry.status;
        resp.headers_mut()
            .insert(CONTENT_TYPE, entry.content_type.clone());
        Some(resp)
    }

    pub fn key_for(&self, request: &Request) -> Option<(usize, u64)> {
        self.build_key(request)
    }

    pub async fn lookup_key(self: &Arc<Self>, policy_idx: usize, key: u64) -> CacheLookup {
        if let Some(hit) = self.get_cached(key) {
            return CacheLookup::Hit(hit);
        }
        loop {
            let waiter = {
                let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(existing) = map.get(&key) {
                    Some(Arc::clone(existing))
                } else {
                    let notify = Arc::new(Notify::new());
                    map.insert(key, Arc::clone(&notify));
                    return CacheLookup::Miss(CacheGuard {
                        cache: Arc::clone(self),
                        key,
                        policy_idx,
                        notify,
                    });
                }
            };
            if let Some(notify) = waiter {
                notify.notified().await;
                if let Some(hit) = self.get_cached(key) {
                    return CacheLookup::Hit(hit);
                }
            }
        }
    }

    fn insert(&self, key: u64, reply: CachedReply) {
        let size = reply.body.len();
        let mut store = self.store.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(prev) = store.entries.remove(&key) {
            store.total_bytes = store.total_bytes.saturating_sub(prev.body.len());
        }
        while (store.entries.len() >= self.max_entries || store.total_bytes + size > self.max_bytes)
            && !store.order.is_empty()
        {
            if let Some(oldest) = store.order.pop_front() {
                if let Some(removed) = store.entries.remove(&oldest) {
                    store.total_bytes = store.total_bytes.saturating_sub(removed.body.len());
                }
            }
        }
        store.total_bytes += size;
        store.entries.insert(key, reply);
        store.order.push_back(key);
    }

    pub fn invalidate(&self, prefix: Option<&str>) {
        let mut store = self.store.lock().unwrap_or_else(|e| e.into_inner());
        match prefix {
            None => {
                store.entries.clear();
                store.order.clear();
                store.total_bytes = 0;
            }
            Some(target) => {
                let matching: Vec<usize> = self
                    .policies
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| p.prefix.starts_with(target) || target.starts_with(&p.prefix))
                    .map(|(i, _)| i)
                    .collect();
                let CacheStore {
                    entries,
                    order,
                    total_bytes,
                } = &mut *store;
                entries.retain(|_, v| !matching.contains(&v.prefix_idx));
                *total_bytes = entries.values().map(|v| v.body.len()).sum();
                order.retain(|k| entries.contains_key(k));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Unified PluginConfig bundled into EdgeConfig
// ---------------------------------------------------------------------------

pub(crate) struct PluginConfig {
    pub route_rate_limiter: Option<RouteRateLimiter>,
    pub path_guard: Option<PathGuard>,
    pub header_rules: Option<HeaderRules>,
    pub auth_gate: Option<NativeAuthGate>,
    pub response_cache: Option<Arc<NativeResponseCache>>,
}

impl PluginConfig {
    #[inline]
    pub fn is_active(&self) -> bool {
        self.route_rate_limiter.is_some()
            || self.path_guard.is_some()
            || self.header_rules.is_some()
            || self.auth_gate.is_some()
            || self.response_cache.is_some()
    }
}
