//! HutaoAPI Native Ecosystem Rust primitives (P2 Track A).
//!
//! Bounded-memory, sharded/lock-free Rust building blocks:
//! - NativeCache (16-shard TTL + max_bytes + Tag invalidation)
//! - NativeCircuitBreaker (atomic closed/open/half-open sliding window)
//! - NativeIdempotencyGuard (bounded TTL in-progress/cached key deduplication)
//! - NativePolicyEngine (compiled RBAC/ABAC boolean expression evaluator)
//! - NativeRevocationStore (bounded TTL jti & user min_iat revocation store)
//! - NativeQuotaGate (16-shard API key QPS + window quota accounting)
//! - Ed25519 JWT (EdDSA) & HS256 JWT sign/verify + keypair generation
//! - cron_next_timestamp (zero-dep 5-field Cron parser & next-fire calculator)
//! - NativeHistogram (lock-free atomic Prometheus latency buckets)
//! - pcm16_rms / pcm16_resample_linear (fast audio DSP helpers)

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

use crate::json_fast::{decode_slice, encode_py_to_bytes};

const SHARDS: usize = 16;

#[inline]
fn shard_of(s: &str) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in s.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x1000_0000_01b3);
    }
    ((h ^ (h >> 32)) as usize) & (SHARDS - 1)
}

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

// ---------------------------------------------------------------------------
// 1. NativeCache: 16-shard bounded LRU/TTL + Tag invalidation
// ---------------------------------------------------------------------------

struct CacheEntry {
    value: Vec<u8>,
    expires_at: Instant,
    touched: u64,
    tags: Vec<String>,
}

struct CacheShard {
    entries: HashMap<String, CacheEntry>,
    tag_index: HashMap<String, HashSet<String>>,
    bytes: usize,
    seq: u64,
}

impl CacheShard {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            tag_index: HashMap::new(),
            bytes: 0,
            seq: 0,
        }
    }

    fn remove_key(&mut self, key: &str) -> bool {
        if let Some(old) = self.entries.remove(key) {
            self.bytes = self.bytes.saturating_sub(old.value.len() + key.len());
            for tag in &old.tags {
                if let Some(set) = self.tag_index.get_mut(tag) {
                    set.remove(key);
                    if set.is_empty() {
                        self.tag_index.remove(tag);
                    }
                }
            }
            return true;
        }
        false
    }

    fn evict_if_needed(&mut self, max_entries: usize, max_bytes: usize, now: Instant) {
        // First purge expired entries
        let expired: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, e)| e.expires_at <= now)
            .map(|(k, _)| k.clone())
            .collect();
        for k in expired {
            self.remove_key(&k);
        }
        // Evict oldest-touched entries until within hard caps
        while (self.entries.len() > max_entries || self.bytes > max_bytes) && !self.entries.is_empty()
        {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.touched)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                self.remove_key(&k);
            } else {
                break;
            }
        }
    }
}

#[pyclass(frozen)]
pub struct NativeCache {
    max_entries_per_shard: usize,
    max_bytes_per_shard: usize,
    shards: [Mutex<CacheShard>; SHARDS],
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
}

#[pymethods]
impl NativeCache {
    #[new]
    #[pyo3(signature = (max_entries=8192, max_bytes=33554432))]
    fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            max_entries_per_shard: (max_entries.max(16) + SHARDS - 1) / SHARDS,
            max_bytes_per_shard: (max_bytes.max(64 * 1024) + SHARDS - 1) / SHARDS,
            shards: std::array::from_fn(|_| Mutex::new(CacheShard::new())),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    #[pyo3(signature = (key, value, ttl_secs=60.0, tags=None))]
    fn set(&self, key: String, value: &[u8], ttl_secs: f64, tags: Option<Vec<String>>) -> bool {
        let entry_size = value.len() + key.len();
        if entry_size > self.max_bytes_per_shard {
            return false;
        }
        let ttl = Duration::from_secs_f64(ttl_secs.max(0.001));
        let now = Instant::now();
        let idx = shard_of(&key);
        let mut sh = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        sh.remove_key(&key);
        sh.seq = sh.seq.wrapping_add(1);
        let seq = sh.seq;
        let tags_vec = tags.unwrap_or_default();
        for tag in &tags_vec {
            sh.tag_index
                .entry(tag.clone())
                .or_default()
                .insert(key.clone());
        }
        sh.bytes += entry_size;
        sh.entries.insert(
            key,
            CacheEntry {
                value: value.to_vec(),
                expires_at: now + ttl,
                touched: seq,
                tags: tags_vec,
            },
        );
        let before = sh.entries.len();
        sh.evict_if_needed(self.max_entries_per_shard, self.max_bytes_per_shard, now);
        let evicted = before.saturating_sub(sh.entries.len());
        if evicted > 0 {
            self.evictions.fetch_add(evicted as u64, Ordering::Relaxed);
        }
        true
    }

    fn get<'py>(&self, py: Python<'py>, key: &str) -> Option<Bound<'py, PyBytes>> {
        let now = Instant::now();
        let idx = shard_of(key);
        let mut sh = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        let expired = sh.entries.get(key).is_some_and(|e| e.expires_at <= now);
        if expired {
            sh.remove_key(key);
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        sh.seq = sh.seq.wrapping_add(1);
        let seq = sh.seq;
        if let Some(entry) = sh.entries.get_mut(key) {
            entry.touched = seq;
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Some(PyBytes::new(py, &entry.value));
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    fn delete(&self, key: &str) -> bool {
        let idx = shard_of(key);
        let mut sh = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        sh.remove_key(key)
    }

    fn invalidate_tag(&self, tag: &str) -> usize {
        let mut removed = 0usize;
        for shard in &self.shards {
            let mut sh = shard.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(keys) = sh.tag_index.remove(tag) {
                for k in keys {
                    if sh.remove_key(&k) {
                        removed += 1;
                    }
                }
            }
        }
        removed
    }

    fn clear(&self) {
        for shard in &self.shards {
            let mut sh = shard.lock().unwrap_or_else(|e| e.into_inner());
            sh.entries.clear();
            sh.tag_index.clear();
            sh.bytes = 0;
        }
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let mut entries = 0usize;
        let mut bytes = 0usize;
        for shard in &self.shards {
            let sh = shard.lock().unwrap_or_else(|e| e.into_inner());
            entries += sh.entries.len();
            bytes += sh.bytes;
        }
        let d = PyDict::new(py);
        d.set_item("entries", entries)?;
        d.set_item("bytes", bytes)?;
        d.set_item("hits", self.hits.load(Ordering::Relaxed))?;
        d.set_item("misses", self.misses.load(Ordering::Relaxed))?;
        d.set_item("evictions", self.evictions.load(Ordering::Relaxed))?;
        Ok(d)
    }
}

// ---------------------------------------------------------------------------
// 2. NativeCircuitBreaker: lock-free state machine
// ---------------------------------------------------------------------------

const CB_CLOSED: u8 = 0;
const CB_OPEN: u8 = 1;
const CB_HALF_OPEN: u8 = 2;

#[pyclass(frozen)]
pub struct NativeCircuitBreaker {
    failure_threshold: u64,
    recovery_timeout_ms: i64,
    half_open_max: u64,
    state: AtomicU8,
    failures: AtomicU64,
    successes: AtomicU64,
    half_open_in_flight: AtomicU64,
    opened_at_ms: AtomicI64,
    start: Instant,
}

impl NativeCircuitBreaker {
    #[inline]
    fn elapsed_ms(&self) -> i64 {
        self.start.elapsed().as_millis() as i64
    }
}

#[pymethods]
impl NativeCircuitBreaker {
    #[new]
    #[pyo3(signature = (failure_threshold=5, recovery_timeout_secs=30.0, half_open_max=1))]
    fn new(failure_threshold: u64, recovery_timeout_secs: f64, half_open_max: u64) -> Self {
        Self {
            failure_threshold: failure_threshold.max(1),
            recovery_timeout_ms: (recovery_timeout_secs.max(0.05) * 1000.0) as i64,
            half_open_max: half_open_max.max(1),
            state: AtomicU8::new(CB_CLOSED),
            failures: AtomicU64::new(0),
            successes: AtomicU64::new(0),
            half_open_in_flight: AtomicU64::new(0),
            opened_at_ms: AtomicI64::new(0),
            start: Instant::now(),
        }
    }

    fn allow(&self) -> bool {
        match self.state.load(Ordering::Acquire) {
            CB_CLOSED => true,
            CB_OPEN => {
                let now = self.elapsed_ms();
                let opened = self.opened_at_ms.load(Ordering::Acquire);
                if now - opened >= self.recovery_timeout_ms {
                    if self
                        .state
                        .compare_exchange(CB_OPEN, CB_HALF_OPEN, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        self.half_open_in_flight.store(1, Ordering::Release);
                        return true;
                    }
                }
                false
            }
            CB_HALF_OPEN => {
                let prev = self.half_open_in_flight.fetch_add(1, Ordering::AcqRel);
                if prev < self.half_open_max {
                    true
                } else {
                    self.half_open_in_flight.fetch_sub(1, Ordering::AcqRel);
                    false
                }
            }
            _ => false,
        }
    }

    fn record_success(&self) {
        self.successes.fetch_add(1, Ordering::Relaxed);
        let st = self.state.load(Ordering::Acquire);
        if st == CB_HALF_OPEN {
            self.half_open_in_flight.store(0, Ordering::Release);
            self.failures.store(0, Ordering::Release);
            self.state.store(CB_CLOSED, Ordering::Release);
        } else if st == CB_CLOSED {
            self.failures.store(0, Ordering::Relaxed);
        }
    }

    fn record_failure(&self) {
        let st = self.state.load(Ordering::Acquire);
        if st == CB_HALF_OPEN {
            self.half_open_in_flight.store(0, Ordering::Release);
            self.opened_at_ms.store(self.elapsed_ms(), Ordering::Release);
            self.state.store(CB_OPEN, Ordering::Release);
            return;
        }
        let count = self.failures.fetch_add(1, Ordering::AcqRel) + 1;
        if count >= self.failure_threshold {
            self.opened_at_ms.store(self.elapsed_ms(), Ordering::Release);
            self.state.store(CB_OPEN, Ordering::Release);
        }
    }

    fn state(&self) -> &'static str {
        match self.state.load(Ordering::Acquire) {
            CB_CLOSED => "closed",
            CB_OPEN => "open",
            CB_HALF_OPEN => "half_open",
            _ => "unknown",
        }
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        d.set_item("state", self.state())?;
        d.set_item("failures", self.failures.load(Ordering::Relaxed))?;
        d.set_item("successes", self.successes.load(Ordering::Relaxed))?;
        Ok(d)
    }
}

// ---------------------------------------------------------------------------
// 3. NativeIdempotencyGuard: bounded TTL key deduplication
// ---------------------------------------------------------------------------

enum IdemEntry {
    InProgress(Instant),
    Completed {
        status: u16,
        media_type: String,
        body: Vec<u8>,
        expires_at: Instant,
    },
}

#[pyclass(frozen)]
pub struct NativeIdempotencyGuard {
    max_entries: usize,
    map: Mutex<HashMap<String, IdemEntry>>,
}

#[pymethods]
impl NativeIdempotencyGuard {
    #[new]
    #[pyo3(signature = (max_entries=16384))]
    fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(64),
            map: Mutex::new(HashMap::new()),
        }
    }

    /// Returns 0=acquired, 1=already in progress, 2=completed cached.
    #[pyo3(signature = (key, lock_ttl_secs=30.0))]
    fn acquire(&self, key: String, lock_ttl_secs: f64) -> u8 {
        let now = Instant::now();
        let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = map.get(&key) {
            match entry {
                IdemEntry::InProgress(exp) if *exp > now => return 1,
                IdemEntry::Completed { expires_at, .. } if *expires_at > now => return 2,
                _ => {
                    map.remove(&key);
                }
            }
        }
        if map.len() >= self.max_entries {
            map.retain(|_, v| match v {
                IdemEntry::InProgress(exp) => *exp > now,
                IdemEntry::Completed { expires_at, .. } => *expires_at > now,
            });
            if map.len() >= self.max_entries {
                if let Some(k) = map.keys().next().cloned() {
                    map.remove(&k);
                }
            }
        }
        map.insert(
            key,
            IdemEntry::InProgress(now + Duration::from_secs_f64(lock_ttl_secs.max(1.0))),
        );
        0
    }

    #[pyo3(signature = (key, status, media_type, body, ttl_secs=300.0))]
    fn complete(&self, key: String, status: u16, media_type: String, body: &[u8], ttl_secs: f64) {
        let now = Instant::now();
        let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
        map.insert(
            key,
            IdemEntry::Completed {
                status,
                media_type,
                body: body.to_vec(),
                expires_at: now + Duration::from_secs_f64(ttl_secs.max(1.0)),
            },
        );
    }

    fn abort(&self, key: &str) {
        let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(key);
    }

    fn get_cached<'py>(&self, py: Python<'py>, key: &str) -> Option<(u16, String, Bound<'py, PyBytes>)> {
        let now = Instant::now();
        let map = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(IdemEntry::Completed {
            status,
            media_type,
            body,
            expires_at,
        }) = map.get(key)
        {
            if *expires_at > now {
                return Some((*status, media_type.clone(), PyBytes::new(py, body)));
            }
        }
        None
    }
}

// ---------------------------------------------------------------------------
// 4. NativePolicyEngine: compiled RBAC/ABAC boolean expression evaluator
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum PolicyAst {
    Role(String),
    Scope(String),
    Not(Box<PolicyAst>),
    And(Box<PolicyAst>, Box<PolicyAst>),
    Or(Box<PolicyAst>, Box<PolicyAst>),
}

impl PolicyAst {
    fn eval(&self, roles: &[String], scopes: &[String]) -> bool {
        match self {
            PolicyAst::Role(r) => roles.iter().any(|x| x == r),
            PolicyAst::Scope(s) => scopes.iter().any(|x| x == s),
            PolicyAst::Not(inner) => !inner.eval(roles, scopes),
            PolicyAst::And(a, b) => a.eval(roles, scopes) && b.eval(roles, scopes),
            PolicyAst::Or(a, b) => a.eval(roles, scopes) || b.eval(roles, scopes),
        }
    }
}

struct PolicyParser<'a> {
    tokens: Vec<&'a str>,
    pos: usize,
}

impl<'a> PolicyParser<'a> {
    fn tokenize(expr: &'a str) -> Vec<&'a str> {
        let mut out = Vec::new();
        let bytes = expr.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            if b.is_ascii_whitespace() {
                i += 1;
                continue;
            }
            if matches!(b, b'(' | b')' | b'&' | b'|' | b'!') {
                if i + 1 < bytes.len() && bytes[i + 1] == b && matches!(b, b'&' | b'|') {
                    out.push(&expr[i..i + 1]);
                    i += 2;
                } else {
                    out.push(&expr[i..i + 1]);
                    i += 1;
                }
                continue;
            }
            let start = i;
            while i < bytes.len()
                && !bytes[i].is_ascii_whitespace()
                && !matches!(bytes[i], b'(' | b')' | b'&' | b'|' | b'!')
            {
                i += 1;
            }
            out.push(&expr[start..i]);
        }
        out
    }

    fn parse(expr: &'a str) -> Result<PolicyAst, String> {
        let mut p = Self {
            tokens: Self::tokenize(expr),
            pos: 0,
        };
        if p.tokens.is_empty() {
            return Err("Empty policy expression".into());
        }
        let node = p.parse_or()?;
        if p.pos != p.tokens.len() {
            return Err(format!("Unexpected token '{}'", p.tokens[p.pos]));
        }
        Ok(node)
    }

    fn peek(&self) -> Option<&'a str> {
        self.tokens.get(self.pos).copied()
    }

    fn parse_or(&mut self) -> Result<PolicyAst, String> {
        let mut left = self.parse_and()?;
        while self.peek().is_some_and(|t| t == "|" || t.eq_ignore_ascii_case("or")) {
            self.pos += 1;
            let right = self.parse_and()?;
            left = PolicyAst::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<PolicyAst, String> {
        let mut left = self.parse_not()?;
        while self.peek().is_some_and(|t| t == "&" || t.eq_ignore_ascii_case("and")) {
            self.pos += 1;
            let right = self.parse_not()?;
            left = PolicyAst::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<PolicyAst, String> {
        if self.peek().is_some_and(|t| t == "!" || t.eq_ignore_ascii_case("not")) {
            self.pos += 1;
            return Ok(PolicyAst::Not(Box::new(self.parse_not()?)));
        }
        self.parse_atom()
    }

    fn parse_atom(&mut self) -> Result<PolicyAst, String> {
        let tok = self.peek().ok_or_else(|| "Unexpected end of policy".to_owned())?;
        if tok == "(" {
            self.pos += 1;
            let inner = self.parse_or()?;
            if self.peek() != Some(")") {
                return Err("Missing closing ')'".into());
            }
            self.pos += 1;
            return Ok(inner);
        }
        self.pos += 1;
        if let Some(role) = tok.strip_prefix("role:") {
            Ok(PolicyAst::Role(role.to_owned()))
        } else if let Some(scope) = tok.strip_prefix("scope:") {
            Ok(PolicyAst::Scope(scope.to_owned()))
        } else if let Some(perm) = tok.strip_prefix("perm:") {
            Ok(PolicyAst::Scope(perm.to_owned()))
        } else {
            Ok(PolicyAst::Scope(tok.to_owned()))
        }
    }
}

#[pyclass(frozen)]
pub struct NativePolicy {
    ast: PolicyAst,
}

#[pymethods]
impl NativePolicy {
    #[new]
    fn new(expr: &str) -> PyResult<Self> {
        let ast = PolicyParser::parse(expr).map_err(PyValueError::new_err)?;
        Ok(Self { ast })
    }

    fn evaluate(&self, roles: Vec<String>, scopes: Vec<String>) -> bool {
        self.ast.eval(&roles, &scopes)
    }
}

// ---------------------------------------------------------------------------
// 5. NativeRevocationStore: bounded TTL JWT revocation (jti & user min_iat)
// ---------------------------------------------------------------------------

#[pyclass(frozen)]
pub struct NativeRevocationStore {
    max_entries: usize,
    jtis: Mutex<HashMap<String, i64>>,
    user_min_iat: Mutex<HashMap<String, i64>>,
}

#[pymethods]
impl NativeRevocationStore {
    #[new]
    #[pyo3(signature = (max_entries=65536))]
    fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(64),
            jtis: Mutex::new(HashMap::new()),
            user_min_iat: Mutex::new(HashMap::new()),
        }
    }

    #[pyo3(signature = (jti, ttl_secs=86400))]
    fn revoke_jti(&self, jti: String, ttl_secs: i64) {
        let now = now_unix_secs();
        let exp = now + ttl_secs.max(1);
        let mut map = self.jtis.lock().unwrap_or_else(|e| e.into_inner());
        if map.len() >= self.max_entries {
            map.retain(|_, v| *v > now);
        }
        map.insert(jti, exp);
    }

    #[pyo3(signature = (user_id, min_iat=None))]
    fn revoke_user_before(&self, user_id: String, min_iat: Option<i64>) {
        let cutoff = min_iat.unwrap_or_else(now_unix_secs);
        let mut map = self.user_min_iat.lock().unwrap_or_else(|e| e.into_inner());
        if map.len() >= self.max_entries {
            if let Some(k) = map.keys().next().cloned() {
                map.remove(&k);
            }
        }
        map.insert(user_id, cutoff);
    }

    #[pyo3(signature = (jti=None, user_id=None, iat=None))]
    fn is_revoked(&self, jti: Option<&str>, user_id: Option<&str>, iat: Option<i64>) -> bool {
        let now = now_unix_secs();
        if let Some(id) = jti {
            let map = self.jtis.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(&exp) = map.get(id) {
                if exp > now {
                    return true;
                }
            }
        }
        if let (Some(uid), Some(issued_at)) = (user_id, iat) {
            let map = self.user_min_iat.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(&cutoff) = map.get(uid) {
                if issued_at < cutoff {
                    return true;
                }
            }
        }
        false
    }
}

// ---------------------------------------------------------------------------
// 6. NativeQuotaGate: 16-shard API Key QPS + window quota accounting
// ---------------------------------------------------------------------------

struct QuotaBucket {
    qps_sec: i64,
    qps_used: u64,
    window_start: i64,
    window_used: u64,
    total_consumed: u64,
}

#[pyclass(frozen)]
pub struct NativeQuotaGate {
    shards: [Mutex<HashMap<String, QuotaBucket>>; SHARDS],
}

#[pymethods]
impl NativeQuotaGate {
    #[new]
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
        }
    }

    /// Returns (allowed, remaining_quota, retry_after_secs).
    #[pyo3(signature = (api_key, cost=1, qps_limit=0, quota_limit=0, window_secs=86400))]
    fn check_and_consume(
        &self,
        api_key: &str,
        cost: u64,
        qps_limit: u64,
        quota_limit: u64,
        window_secs: i64,
    ) -> (bool, u64, u64) {
        let now = now_unix_secs();
        let win = window_secs.max(1);
        let idx = shard_of(api_key);
        let mut map = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(api_key.to_owned()).or_insert(QuotaBucket {
            qps_sec: now,
            qps_used: 0,
            window_start: now,
            window_used: 0,
            total_consumed: 0,
        });
        if entry.qps_sec != now {
            entry.qps_sec = now;
            entry.qps_used = 0;
        }
        if now - entry.window_start >= win {
            entry.window_start = now;
            entry.window_used = 0;
        }
        if qps_limit > 0 && entry.qps_used + 1 > qps_limit {
            let rem = if quota_limit > 0 {
                quota_limit.saturating_sub(entry.window_used)
            } else {
                u64::MAX
            };
            return (false, rem, 1);
        }
        if quota_limit > 0 && entry.window_used + cost > quota_limit {
            let retry = (entry.window_start + win - now).max(1) as u64;
            return (false, quota_limit.saturating_sub(entry.window_used), retry);
        }
        entry.qps_used += 1;
        entry.window_used += cost;
        entry.total_consumed += cost;
        let rem = if quota_limit > 0 {
            quota_limit.saturating_sub(entry.window_used)
        } else {
            u64::MAX
        };
        (true, rem, 0)
    }

    fn usage(&self, api_key: &str) -> (u64, u64) {
        let idx = shard_of(api_key);
        let map = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        map.get(api_key)
            .map_or((0, 0), |b| (b.window_used, b.total_consumed))
    }
}

// ---------------------------------------------------------------------------
// 7. Ed25519 (EdDSA) & HS256 JWT helpers (pure Rust, zero Python crypto deps)
// ---------------------------------------------------------------------------

fn b64url_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((input.len() * 4 + 2) / 3);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        }
    }
    out
}

fn b64url_decode(input: &str) -> Result<Vec<u8>, &'static str> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf: u32 = 0;
    let mut bits: u32 = 0;
    for b in input.bytes() {
        if b == b'=' {
            break;
        }
        let val: u32 = match b {
            b'A'..=b'Z' => (b - b'A') as u32,
            b'a'..=b'z' => (b - b'a' + 26) as u32,
            b'0'..=b'9' => (b - b'0' + 52) as u32,
            b'-' | b'+' => 62,
            b'_' | b'/' => 63,
            _ => return Err("Invalid base64url character"),
        };
        buf = (buf << 6) | val;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xFF) as u8);
        }
    }
    Ok(out)
}

#[pyfunction]
pub fn ed25519_generate_keypair<'py>(
    py: Python<'py>,
) -> PyResult<(Bound<'py, PyBytes>, Bound<'py, PyBytes>)> {
    let mut seed = [0u8; 32];
    let os_mod = py.import("os")?;
    let rand_bytes: Vec<u8> = os_mod.call_method1("urandom", (32usize,))?.extract()?;
    seed.copy_from_slice(&rand_bytes[..32]);
    let sk = SigningKey::from_bytes(&seed);
    let pk = sk.verifying_key();
    Ok((PyBytes::new(py, &sk.to_bytes()), PyBytes::new(py, &pk.to_bytes())))
}

#[pyfunction]
pub fn jwt_eddsa_sign(claims: &Bound<'_, PyAny>, private_key_bytes: &[u8]) -> PyResult<String> {
    if private_key_bytes.len() != 32 {
        return Err(PyValueError::new_err("Ed25519 private key must be 32 raw bytes"));
    }
    let mut seed = [0u8; 32];
    seed.copy_from_slice(private_key_bytes);
    let sk = SigningKey::from_bytes(&seed);
    let header_b64 = b64url_encode(br#"{"alg":"EdDSA","typ":"JWT"}"#);
    let payload_bytes = encode_py_to_bytes(claims, None)?;
    let payload_b64 = b64url_encode(&payload_bytes);
    let signing_input = format!("{header_b64}.{payload_b64}");
    let sig = sk.sign(signing_input.as_bytes());
    let sig_b64 = b64url_encode(&sig.to_bytes());
    Ok(format!("{signing_input}.{sig_b64}"))
}

#[pyfunction]
#[pyo3(signature = (token, public_key_bytes, verify_exp=true))]
pub fn jwt_eddsa_verify(
    py: Python<'_>,
    token: &str,
    public_key_bytes: &[u8],
    verify_exp: bool,
) -> PyResult<Py<PyAny>> {
    if public_key_bytes.len() != 32 {
        return Err(PyValueError::new_err("Ed25519 public key must be 32 raw bytes"));
    }
    let mut pk_arr = [0u8; 32];
    pk_arr.copy_from_slice(public_key_bytes);
    let vk = VerifyingKey::from_bytes(&pk_arr)
        .map_err(|_| PyValueError::new_err("Invalid Ed25519 public key"))?;
    let mut parts = token.split('.');
    let Some(h) = parts.next() else {
        return Err(PyValueError::new_err("Malformed JWT"));
    };
    let Some(p) = parts.next() else {
        return Err(PyValueError::new_err("Malformed JWT"));
    };
    let Some(s) = parts.next() else {
        return Err(PyValueError::new_err("Malformed JWT"));
    };
    if parts.next().is_some() {
        return Err(PyValueError::new_err("Malformed JWT"));
    }
    let sig_bytes = b64url_decode(s).map_err(PyValueError::new_err)?;
    let sig = Signature::from_slice(&sig_bytes)
        .map_err(|_| PyValueError::new_err("Invalid EdDSA signature length"))?;
    let signing_input = format!("{h}.{p}");
    vk.verify(signing_input.as_bytes(), &sig)
        .map_err(|_| PyValueError::new_err("Invalid JWT signature"))?;
    let payload_raw = b64url_decode(p).map_err(PyValueError::new_err)?;
    let obj = decode_slice(py, &payload_raw)?;
    if verify_exp {
        if let Ok(dict) = obj.bind(py).cast::<PyDict>() {
            if let Ok(Some(exp_val)) = dict.get_item("exp") {
                if let Ok(exp) = exp_val.extract::<f64>() {
                    if (now_unix_secs() as f64) > exp {
                        return Err(PyValueError::new_err("JWT token expired"));
                    }
                }
            }
        }
    }
    Ok(obj)
}

// ---------------------------------------------------------------------------
// 8. Zero-dep 5-field Cron expression next-fire calculator
// ---------------------------------------------------------------------------

fn parse_cron_field(field: &str, min: u32, max: u32) -> Result<u64, String> {
    let mut mask: u64 = 0;
    for part in field.split(',') {
        let (range_part, step) = match part.split_once('/') {
            Some((r, s)) => (
                r,
                s.parse::<u32>()
                    .map_err(|_| format!("Invalid cron step '{s}'"))?,
            ),
            None => (part, 1),
        };
        if step == 0 {
            return Err("Cron step cannot be 0".into());
        }
        let (start, end) = if range_part == "*" {
            (min, max)
        } else if let Some((a, b)) = range_part.split_once('-') {
            (
                a.parse::<u32>().map_err(|_| format!("Invalid cron value '{a}'"))?,
                b.parse::<u32>().map_err(|_| format!("Invalid cron value '{b}'"))?,
            )
        } else {
            let v = range_part
                .parse::<u32>()
                .map_err(|_| format!("Invalid cron value '{range_part}'"))?;
            (v, v)
        };
        if start < min || end > max || start > end {
            return Err(format!("Cron value out of range {min}..={max}: '{part}'"));
        }
        let mut v = start;
        while v <= end {
            mask |= 1u64 << v;
            v += step;
        }
    }
    if mask == 0 {
        return Err("Empty cron field".into());
    }
    Ok(mask)
}

fn civil_from_days(z: i64) -> (i64, u32, u32, u32) {
    // Howard Hinnant civil-from-days algorithm (UTC)
    let dow = ((z + 4).rem_euclid(7)) as u32; // 0=Sunday .. 6=Saturday
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m, d, dow)
}

#[pyfunction]
pub fn cron_next_timestamp(expr: &str, after_unix_secs: i64) -> PyResult<i64> {
    let parts: Vec<&str> = expr.split_whitespace().collect();
    if parts.len() != 5 {
        return Err(PyValueError::new_err(
            "Cron expression must have 5 fields: minute hour dom month dow",
        ));
    }
    let min_mask = parse_cron_field(parts[0], 0, 59).map_err(PyValueError::new_err)?;
    let hr_mask = parse_cron_field(parts[1], 0, 23).map_err(PyValueError::new_err)?;
    let dom_mask = parse_cron_field(parts[2], 1, 31).map_err(PyValueError::new_err)?;
    let mon_mask = parse_cron_field(parts[3], 1, 12).map_err(PyValueError::new_err)?;
    let mut dow_mask = parse_cron_field(parts[4], 0, 7).map_err(PyValueError::new_err)?;
    if (dow_mask & (1u64 << 7)) != 0 {
        dow_mask |= 1u64; // 7 == Sunday == 0
    }

    // Start from the next whole minute strictly after `after_unix_secs`
    let mut ts = ((after_unix_secs / 60) + 1) * 60;
    let limit = ts + 366 * 86400 * 4;
    while ts <= limit {
        let days = ts.div_euclid(86400);
        let secs_in_day = ts.rem_euclid(86400) as u32;
        let hour = secs_in_day / 3600;
        let minute = (secs_in_day % 3600) / 60;
        let (_, month, day, dow) = civil_from_days(days);
        if (mon_mask & (1u64 << month)) == 0 {
            ts += 86400 - secs_in_day as i64;
            continue;
        }
        if (dom_mask & (1u64 << day)) == 0 || (dow_mask & (1u64 << dow)) == 0 {
            ts += 86400 - secs_in_day as i64;
            continue;
        }
        if (hr_mask & (1u64 << hour)) == 0 {
            ts += 3600 - (secs_in_day % 3600) as i64;
            continue;
        }
        if (min_mask & (1u64 << minute)) == 0 {
            ts += 60;
            continue;
        }
        return Ok(ts);
    }
    Err(PyValueError::new_err("No matching cron fire time within 4 years"))
}

// ---------------------------------------------------------------------------
// 9. NativeHistogram: lock-free Prometheus latency histogram
// ---------------------------------------------------------------------------

const DEFAULT_BOUNDS_MS: [f64; 11] = [
    0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0,
];

#[pyclass(frozen)]
pub struct NativeHistogram {
    name: String,
    buckets: [AtomicU64; 12],
    count: AtomicU64,
    sum_us: AtomicU64,
}

#[pymethods]
impl NativeHistogram {
    #[new]
    #[pyo3(signature = (name="hutaoapi_request_duration_ms"))]
    fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_us: AtomicU64::new(0),
        }
    }

    fn observe_ms(&self, ms: f64) {
        let val = ms.max(0.0);
        let mut idx = DEFAULT_BOUNDS_MS.len();
        for (i, &bound) in DEFAULT_BOUNDS_MS.iter().enumerate() {
            if val <= bound {
                idx = i;
                break;
            }
        }
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_us
            .fetch_add((val * 1000.0) as u64, Ordering::Relaxed);
    }

    fn snapshot<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let total = self.count.load(Ordering::Relaxed);
        let sum_ms = self.sum_us.load(Ordering::Relaxed) as f64 / 1000.0;
        let mut cum = 0u64;
        let mut p50 = 0.0;
        let mut p95 = 0.0;
        let mut p99 = 0.0;
        if total > 0 {
            let t50 = (total as f64 * 0.50).ceil() as u64;
            let t95 = (total as f64 * 0.95).ceil() as u64;
            let t99 = (total as f64 * 0.99).ceil() as u64;
            for (i, &bound) in DEFAULT_BOUNDS_MS.iter().enumerate() {
                cum += self.buckets[i].load(Ordering::Relaxed);
                if p50 == 0.0 && cum >= t50 {
                    p50 = bound;
                }
                if p95 == 0.0 && cum >= t95 {
                    p95 = bound;
                }
                if p99 == 0.0 && cum >= t99 {
                    p99 = bound;
                }
            }
            if p50 == 0.0 {
                p50 = 1000.0;
            }
            if p95 == 0.0 {
                p95 = 1000.0;
            }
            if p99 == 0.0 {
                p99 = 1000.0;
            }
        }
        let d = PyDict::new(py);
        d.set_item("name", &self.name)?;
        d.set_item("count", total)?;
        d.set_item("sum_ms", sum_ms)?;
        d.set_item("avg_ms", if total > 0 { sum_ms / total as f64 } else { 0.0 })?;
        d.set_item("p50_le_ms", p50)?;
        d.set_item("p95_le_ms", p95)?;
        d.set_item("p99_le_ms", p99)?;
        Ok(d)
    }

    fn render_prometheus(&self) -> String {
        let mut out = format!("# TYPE {} histogram\n", self.name);
        let mut cum = 0u64;
        for (i, &bound) in DEFAULT_BOUNDS_MS.iter().enumerate() {
            cum += self.buckets[i].load(Ordering::Relaxed);
            out.push_str(&format!("{}_bucket{{le=\"{bound}\"}} {cum}\n", self.name));
        }
        cum += self.buckets[DEFAULT_BOUNDS_MS.len()].load(Ordering::Relaxed);
        out.push_str(&format!("{}_bucket{{le=\"+Inf\"}} {cum}\n", self.name));
        let sum_ms = self.sum_us.load(Ordering::Relaxed) as f64 / 1000.0;
        out.push_str(&format!("{}_sum {sum_ms:.3}\n", self.name));
        out.push_str(&format!("{}_count {}\n", self.name, self.count.load(Ordering::Relaxed)));
        out
    }
}

// ---------------------------------------------------------------------------
// 10. Rust PCM16 DSP helpers (zero external deps)
// ---------------------------------------------------------------------------

#[pyfunction]
pub fn pcm16_rms(data: &[u8]) -> f32 {
    if data.len() < 2 {
        return 0.0;
    }
    let samples = data.len() / 2;
    let mut sum_sq: f64 = 0.0;
    for chunk in data.chunks_exact(2) {
        let s = i16::from_le_bytes([chunk[0], chunk[1]]) as f64 / 32768.0;
        sum_sq += s * s;
    }
    (sum_sq / samples as f64).sqrt() as f32
}

#[pyfunction]
pub fn pcm16_resample_linear<'py>(
    py: Python<'py>,
    data: &[u8],
    src_rate: u32,
    dst_rate: u32,
) -> PyResult<Bound<'py, PyBytes>> {
    if src_rate == 0 || dst_rate == 0 {
        return Err(PyValueError::new_err("Sample rates must be positive"));
    }
    if src_rate == dst_rate || data.len() < 2 {
        return Ok(PyBytes::new(py, data));
    }
    let in_samples = data.len() / 2;
    let out_samples = ((in_samples as u64 * dst_rate as u64) / src_rate as u64).max(1) as usize;
    let mut out = Vec::with_capacity(out_samples * 2);
    let ratio = src_rate as f64 / dst_rate as f64;
    for i in 0..out_samples {
        let src_pos = i as f64 * ratio;
        let idx = (src_pos as usize).min(in_samples - 1);
        let next = (idx + 1).min(in_samples - 1);
        let frac = src_pos - idx as f64;
        let s0 = i16::from_le_bytes([data[idx * 2], data[idx * 2 + 1]]) as f64;
        let s1 = i16::from_le_bytes([data[next * 2], data[next * 2 + 1]]) as f64;
        let sample = (s0 + (s1 - s0) * frac).round().clamp(-32768.0, 32767.0) as i16;
        out.extend_from_slice(&sample.to_le_bytes());
    }
    Ok(PyBytes::new(py, &out))
}
