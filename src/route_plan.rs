//! Compiled native route plans:
//! - DirectRouter: all-method matchit router (GET/POST/PUT/PATCH/DELETE/HEAD/OPTIONS)
//! - TemplatePlan: conservative parameterized GET native JSON formatter (guarded by LoopLease)
//! - NativeBodySchema: off-GIL Tokio JSON parser + schema validator with direct 422 response
//! - Scoped filter dynamic bypass when conditional headers are absent

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::http::header::{HeaderName, HeaderValue, CONTENT_TYPE, UPGRADE};
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyString};
use regex_lite::Regex;

use crate::json_fast::{decode_slice, write_json_str, MAX_DEPTH};
use crate::{Route, RouteParams};

const JSON_CT: HeaderValue = HeaderValue::from_static("application/json");

#[inline]
fn method_slot(method: &Method) -> Option<usize> {
    if *method == Method::GET {
        Some(0)
    } else if *method == Method::POST {
        Some(1)
    } else if *method == Method::PUT {
        Some(2)
    } else if *method == Method::PATCH {
        Some(3)
    } else if *method == Method::DELETE {
        Some(4)
    } else if *method == Method::HEAD {
        Some(5)
    } else if *method == Method::OPTIONS {
        Some(6)
    } else {
        None
    }
}

fn method_str_slot(method: &str) -> Option<usize> {
    match method {
        "GET" => Some(0),
        "POST" => Some(1),
        "PUT" => Some(2),
        "PATCH" => Some(3),
        "DELETE" => Some(4),
        "HEAD" => Some(5),
        "OPTIONS" => Some(6),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// 1. TemplatePlan: conservative parameterized GET native JSON formatter
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
pub(crate) enum ParamKind {
    Str,
    Int,
    Float,
    Bool,
}

#[derive(Clone)]
pub(crate) enum DefaultVal {
    None,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

pub(crate) struct TemplateParam {
    name: String,
    is_path: bool,
    kind: ParamKind,
    default: Option<DefaultVal>,
}

pub(crate) enum TemplateEntryVal {
    LiteralJson(Bytes),
    Param(usize),
}

pub(crate) struct TemplatePlan {
    params: Vec<TemplateParam>,
    entries: Vec<(Bytes, TemplateEntryVal)>,
}

/// Tuple passed from Python:
/// `(route_index, params: Vec<(name, is_path, kind_u8, has_default, default_kind_u8, default_str)>, entries: Vec<(key_json_bytes, param_idx_opt, lit_json_bytes)>)`
pub(crate) type TemplateSpec = (
    usize,
    Vec<(String, bool, u8, bool, u8, String)>,
    Vec<(Vec<u8>, Option<usize>, Vec<u8>)>,
);

impl TemplatePlan {
    pub fn compile(
        raw_params: Vec<(String, bool, u8, bool, u8, String)>,
        raw_entries: Vec<(Vec<u8>, Option<usize>, Vec<u8>)>,
    ) -> PyResult<Self> {
        let mut params = Vec::with_capacity(raw_params.len());
        for (name, is_path, kind_code, has_default, def_kind, def_str) in raw_params {
            let kind = match kind_code {
                0 => ParamKind::Str,
                1 => ParamKind::Int,
                2 => ParamKind::Float,
                3 => ParamKind::Bool,
                _ => return Err(PyValueError::new_err("invalid template param kind")),
            };
            let default = if has_default {
                Some(match def_kind {
                    0 => DefaultVal::None,
                    1 => DefaultVal::Bool(def_str == "1"),
                    2 => DefaultVal::Int(
                        def_str
                            .parse()
                            .map_err(|_| PyValueError::new_err("invalid int default"))?,
                    ),
                    3 => DefaultVal::Float(
                        def_str
                            .parse()
                            .map_err(|_| PyValueError::new_err("invalid float default"))?,
                    ),
                    4 => DefaultVal::Str(def_str),
                    _ => return Err(PyValueError::new_err("invalid template default kind")),
                })
            } else {
                None
            };
            params.push(TemplateParam {
                name,
                is_path,
                kind,
                default,
            });
        }
        let mut entries = Vec::with_capacity(raw_entries.len());
        for (key_prefix, param_idx, lit_bytes) in raw_entries {
            let val = match param_idx {
                Some(idx) if idx < params.len() => TemplateEntryVal::Param(idx),
                Some(_) => return Err(PyValueError::new_err("template param index out of range")),
                None => TemplateEntryVal::LiteralJson(Bytes::from(lit_bytes)),
            };
            entries.push((Bytes::from(key_prefix), val));
        }
        Ok(Self { params, entries })
    }

    /// Attempt to render a 200 JSON response purely in Rust.
    /// Returns `None` on any validation error, percent-encoding, or edge case so
    /// the request falls back to Python with 100% identical error/decoding semantics.
    pub fn render(&self, path_params: &[(String, String)], query: &str) -> Option<Bytes> {
        if self.params.len() > 12 || query.len() > 512 {
            return None;
        }
        if query.as_bytes().iter().any(|b| matches!(b, b'%' | b'+')) {
            return None;
        }
        let mut raw_vals: [Option<&str>; 12] = [None; 12];
        for (k, v) in path_params {
            for (idx, param) in self.params.iter().enumerate() {
                if param.is_path && param.name == *k {
                    raw_vals[idx] = Some(v.as_str());
                }
            }
        }
        if !query.is_empty() {
            for pair in query.split('&').filter(|p| !p.is_empty()) {
                let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                for (idx, param) in self.params.iter().enumerate() {
                    if !param.is_path && param.name == k {
                        raw_vals[idx] = Some(v);
                    }
                }
            }
        }
        enum Resolved<'a> {
            Null,
            Bool(bool),
            Int(i64),
            Float(f64),
            Str(&'a str),
        }
        let mut resolved: Vec<Resolved<'_>> = Vec::with_capacity(self.params.len());
        for (idx, param) in self.params.iter().enumerate() {
            let val = match raw_vals[idx] {
                Some(raw) => match param.kind {
                    ParamKind::Str => Resolved::Str(raw),
                    ParamKind::Int => {
                        if raw.len() > 19 || raw.contains('_') {
                            return None;
                        }
                        Resolved::Int(raw.parse::<i64>().ok()?)
                    }
                    ParamKind::Float => {
                        if raw.contains('_') {
                            return None;
                        }
                        let f: f64 = raw.parse().ok()?;
                        if !f.is_finite() {
                            return None;
                        }
                        Resolved::Float(f)
                    }
                    ParamKind::Bool => {
                        if ["true", "1", "yes", "on", "t", "y"]
                            .iter()
                            .any(|w| raw.eq_ignore_ascii_case(w))
                        {
                            Resolved::Bool(true)
                        } else if ["false", "0", "no", "off", "f", "n"]
                            .iter()
                            .any(|w| raw.eq_ignore_ascii_case(w))
                        {
                            Resolved::Bool(false)
                        } else {
                            return None;
                        }
                    }
                },
                None => match param.default.as_ref()? {
                    DefaultVal::None => Resolved::Null,
                    DefaultVal::Bool(b) => Resolved::Bool(*b),
                    DefaultVal::Int(n) => Resolved::Int(*n),
                    DefaultVal::Float(f) => Resolved::Float(*f),
                    DefaultVal::Str(s) => Resolved::Str(s.as_str()),
                },
            };
            resolved.push(val);
        }

        let mut out = Vec::with_capacity(128);
        out.push(b'{');
        let mut itoa_buf = itoa::Buffer::new();
        let mut ryu_buf = ryu::Buffer::new();
        for (i, (key_prefix, val)) in self.entries.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            out.extend_from_slice(key_prefix);
            match val {
                TemplateEntryVal::LiteralJson(lit) => out.extend_from_slice(lit),
                TemplateEntryVal::Param(idx) => match &resolved[*idx] {
                    Resolved::Null => out.extend_from_slice(b"null"),
                    Resolved::Bool(b) => {
                        out.extend_from_slice(if *b { b"true" } else { b"false" })
                    }
                    Resolved::Int(n) => out.extend_from_slice(itoa_buf.format(*n).as_bytes()),
                    Resolved::Float(f) => {
                        out.extend_from_slice(ryu_buf.format_finite(*f).as_bytes())
                    }
                    Resolved::Str(s) => write_json_str(&mut out, s),
                },
            }
        }
        out.push(b'}');
        Some(Bytes::from(out))
    }
}

// ---------------------------------------------------------------------------
// 2. NativeBodySchema: off-GIL Tokio JSON parser & validator (zero Py<...>)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum BodyFieldKind {
    Str,
    Int,
    Float,
    Bool,
    List,
    Dict,
    Any,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExtraMode {
    Ignore,
    Forbid,
    Allow,
}

#[derive(Clone)]
pub(crate) enum NativeVal {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    RawJson(Bytes),
}

impl NativeVal {
    pub fn to_py(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match self {
            NativeVal::Null => Ok(py.None()),
            NativeVal::Bool(b) => Ok(PyBool::new(py, *b).to_owned().into_any().unbind()),
            NativeVal::Int(n) => Ok(PyInt::new(py, *n).into_any().unbind()),
            NativeVal::Float(f) => Ok(PyFloat::new(py, *f).into_any().unbind()),
            NativeVal::Str(s) => Ok(PyString::new(py, s).into_any().unbind()),
            NativeVal::RawJson(raw) => decode_slice(py, raw),
        }
    }
}

pub(crate) struct ValidatedBody {
    pub fields: Vec<(String, NativeVal)>,
}

impl ValidatedBody {
    pub fn into_py_dict<'py>(self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let out = PyDict::new(py);
        for (name, val) in self.fields {
            out.set_item(name, val.to_py(py)?)?;
        }
        Ok(out)
    }
}

struct BodyFieldSpec {
    name: String,
    kind: BodyFieldKind,
    required: bool,
    allow_none: bool,
    default: Option<NativeVal>,
    ge: Option<f64>,
    gt: Option<f64>,
    le: Option<f64>,
    lt: Option<f64>,
    min_length: Option<usize>,
    max_length: Option<usize>,
    pattern: Option<Regex>,
}

pub(crate) struct NativeBodySchema {
    fields: Vec<BodyFieldSpec>,
    key_index: HashMap<String, usize>,
    extra: ExtraMode,
    strip_whitespace: bool,
}

/// Tuple per field passed from Python (8 elements, PyO3 tuple limit <= 12):
/// `(name, alias, kind_str, required, allow_none, default_json_opt, (ge, gt, le, lt), (min_len, max_len, pattern))`
/// where `default_json_opt`: `None` => no default, `Some(b"")` => default is None, `Some(bytes)` => JSON default.
pub(crate) type BodyFieldTuple = (
    String,
    Option<String>,
    String,
    bool,
    bool,
    Option<Vec<u8>>,
    (Option<f64>, Option<f64>, Option<f64>, Option<f64>),
    (Option<usize>, Option<usize>, Option<String>),
);

pub(crate) type BodySchemaSpec = (usize, Vec<BodyFieldTuple>, String, bool);

struct ByteParser<'a> {
    src: &'a [u8],
    pos: usize,
}

impl<'a> ByteParser<'a> {
    fn new(src: &'a [u8]) -> Self {
        Self { src, pos: 0 }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.src.get(self.pos).copied()
    }

    #[inline]
    fn skip_ws(&mut self) {
        while let Some(&b) = self.src.get(self.pos) {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn parse_str(&mut self) -> Result<String, &'static str> {
        if self.peek() != Some(b'"') {
            return Err("Expected string");
        }
        self.pos += 1;
        let start = self.pos;
        let mut has_escape = false;
        while let Some(&b) = self.src.get(self.pos) {
            if b == b'"' {
                if !has_escape {
                    let s = std::str::from_utf8(&self.src[start..self.pos])
                        .map_err(|_| "Invalid UTF-8")?;
                    self.pos += 1;
                    return Ok(s.to_owned());
                }
                break;
            }
            if b == b'\\' {
                has_escape = true;
                self.pos += 1;
                if self.pos >= self.src.len() {
                    return Err("Unterminated escape");
                }
            } else if b < 0x20 {
                return Err("Control character in string");
            }
            self.pos += 1;
        }
        if !has_escape {
            return Err("Unterminated string");
        }
        // Slow path with escapes
        self.pos = start;
        let mut out = String::new();
        while let Some(&b) = self.src.get(self.pos) {
            if b == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            if b == b'\\' {
                self.pos += 1;
                let esc = *self.src.get(self.pos).ok_or("Unterminated escape")?;
                self.pos += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\x08'),
                    b'f' => out.push('\x0c'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        if self.pos + 4 > self.src.len() {
                            return Err("Invalid unicode escape");
                        }
                        let hex = std::str::from_utf8(&self.src[self.pos..self.pos + 4])
                            .map_err(|_| "Invalid unicode escape")?;
                        let code = u16::from_str_radix(hex, 16).map_err(|_| "Invalid unicode escape")?;
                        self.pos += 4;
                        if (0xD800..=0xDBFF).contains(&code) {
                            if self.pos + 6 <= self.src.len()
                                && self.src[self.pos] == b'\\'
                                && self.src[self.pos + 1] == b'u'
                            {
                                let hex2 = std::str::from_utf8(&self.src[self.pos + 2..self.pos + 6])
                                    .map_err(|_| "Invalid surrogate")?;
                                let low = u16::from_str_radix(hex2, 16)
                                    .map_err(|_| "Invalid surrogate")?;
                                if (0xDC00..=0xDFFF).contains(&low) {
                                    self.pos += 6;
                                    let cp = 0x10000
                                        + (((code as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                                    if let Some(ch) = char::from_u32(cp) {
                                        out.push(ch);
                                        continue;
                                    }
                                }
                            }
                            return Err("Invalid surrogate pair");
                        }
                        let ch = char::from_u32(code as u32).ok_or("Invalid codepoint")?;
                        out.push(ch);
                    }
                    _ => return Err("Invalid escape"),
                }
            } else if b < 0x20 {
                return Err("Control character in string");
            } else {
                let seg_start = self.pos;
                while let Some(&c) = self.src.get(self.pos) {
                    if c == b'"' || c == b'\\' || c < 0x20 {
                        break;
                    }
                    self.pos += 1;
                }
                let seg = std::str::from_utf8(&self.src[seg_start..self.pos])
                    .map_err(|_| "Invalid UTF-8")?;
                out.push_str(seg);
            }
        }
        Err("Unterminated string")
    }

    fn scan_number(&mut self) -> Result<(&'a str, bool), &'static str> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    self.pos += 1;
                }
            }
            _ => return Err("Invalid JSON number"),
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !self.peek().is_some_and(|b| b.is_ascii_digit()) {
                return Err("Invalid fraction");
            }
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !self.peek().is_some_and(|b| b.is_ascii_digit()) {
                return Err("Invalid exponent");
            }
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        let token = unsafe { std::str::from_utf8_unchecked(&self.src[start..self.pos]) };
        Ok((token, is_float))
    }

    fn skip_value(&mut self, depth: usize) -> Result<usize, &'static str> {
        if depth > MAX_DEPTH {
            return Err("JSON nesting depth exceeded");
        }
        self.skip_ws();
        let b = self.peek().ok_or("Unexpected EOF")?;
        match b {
            b'{' => {
                self.pos += 1;
                self.skip_ws();
                let mut count = 0usize;
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(0);
                }
                loop {
                    self.skip_ws();
                    let _ = self.parse_str()?;
                    self.skip_ws();
                    if self.peek() != Some(b':') {
                        return Err("Expected ':'");
                    }
                    self.pos += 1;
                    self.skip_value(depth + 1)?;
                    count += 1;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b'}') => {
                            self.pos += 1;
                            return Ok(count);
                        }
                        _ => return Err("Expected ',' or '}'"),
                    }
                }
            }
            b'[' => {
                self.pos += 1;
                self.skip_ws();
                let mut count = 0usize;
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(0);
                }
                loop {
                    self.skip_value(depth + 1)?;
                    count += 1;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(count);
                        }
                        _ => return Err("Expected ',' or ']'"),
                    }
                }
            }
            b'"' => {
                let _ = self.parse_str()?;
                Ok(0)
            }
            b't' => {
                if self.src[self.pos..].starts_with(b"true") {
                    self.pos += 4;
                    Ok(0)
                } else {
                    Err("Invalid literal")
                }
            }
            b'f' => {
                if self.src[self.pos..].starts_with(b"false") {
                    self.pos += 5;
                    Ok(0)
                } else {
                    Err("Invalid literal")
                }
            }
            b'n' => {
                if self.src[self.pos..].starts_with(b"null") {
                    self.pos += 4;
                    Ok(0)
                } else {
                    Err("Invalid literal")
                }
            }
            b'-' | b'0'..=b'9' => {
                let _ = self.scan_number()?;
                Ok(0)
            }
            _ => Err("Unexpected JSON character"),
        }
    }
}

fn check_num(
    val: f64,
    field: &BodyFieldSpec,
    key: &str,
    errors: &mut Vec<(Vec<String>, &'static str, String)>,
) {
    if !val.is_finite() {
        errors.push((vec!["body".into(), key.into()], "finite_number", "Input should be a finite number".into()));
        return;
    }
    if let Some(ge) = field.ge {
        if val < ge {
            errors.push((vec!["body".into(), key.into()], "greater_than_equal", format!("Input should be greater than or equal to {ge}")));
        }
    }
    if let Some(gt) = field.gt {
        if val <= gt {
            errors.push((vec!["body".into(), key.into()], "greater_than", format!("Input should be greater than {gt}")));
        }
    }
    if let Some(le) = field.le {
        if val > le {
            errors.push((vec!["body".into(), key.into()], "less_than_equal", format!("Input should be less than or equal to {le}")));
        }
    }
    if let Some(lt) = field.lt {
        if val >= lt {
            errors.push((vec!["body".into(), key.into()], "less_than", format!("Input should be less than {lt}")));
        }
    }
}

fn check_len(
    len: usize,
    field: &BodyFieldSpec,
    key: &str,
    prefix: &str,
    errors: &mut Vec<(Vec<String>, &'static str, String)>,
) {
    if let Some(min_l) = field.min_length {
        if len < min_l {
            errors.push((vec!["body".into(), key.into()], "too_short", format!("{prefix} should have at least {min_l} items/characters")));
        }
    }
    if let Some(max_l) = field.max_length {
        if len > max_l {
            errors.push((vec!["body".into(), key.into()], "too_long", format!("{prefix} should have at most {max_l} items/characters")));
        }
    }
}

fn build_422_response(errors: &[(Vec<String>, &str, String)]) -> Response {
    let mut buf = Vec::with_capacity(128);
    buf.extend_from_slice(b"{\"detail\":[");
    for (i, (loc, etype, msg)) in errors.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        buf.extend_from_slice(b"{\"type\":");
        write_json_str(&mut buf, etype);
        buf.extend_from_slice(b",\"loc\":[");
        for (j, part) in loc.iter().enumerate() {
            if j > 0 {
                buf.push(b',');
            }
            write_json_str(&mut buf, part);
        }
        buf.extend_from_slice(b"],\"msg\":");
        write_json_str(&mut buf, msg);
        buf.push(b'}');
    }
    buf.extend_from_slice(b"]}");
    let mut resp = Response::new(Body::from(Bytes::from(buf)));
    *resp.status_mut() = StatusCode::UNPROCESSABLE_ENTITY;
    resp.headers_mut().insert(CONTENT_TYPE, JSON_CT);
    resp
}

impl NativeBodySchema {
    pub fn compile(
        raw_fields: Vec<BodyFieldTuple>,
        extra: &str,
        strip_whitespace: bool,
    ) -> PyResult<Self> {
        let extra = match extra {
            "forbid" => ExtraMode::Forbid,
            "allow" => ExtraMode::Allow,
            _ => ExtraMode::Ignore,
        };
        let mut fields = Vec::with_capacity(raw_fields.len());
        let mut key_index = HashMap::with_capacity(raw_fields.len() * 2);
        for (idx, item) in raw_fields.into_iter().enumerate() {
            let (name, alias, kind_s, required, allow_none, def_json, (ge, gt, le, lt), (min_l, max_l, pat)) = item;
            let kind = match kind_s.as_str() {
                "str" => BodyFieldKind::Str,
                "int" => BodyFieldKind::Int,
                "float" => BodyFieldKind::Float,
                "bool" => BodyFieldKind::Bool,
                "list" => BodyFieldKind::List,
                "dict" => BodyFieldKind::Dict,
                "any" => BodyFieldKind::Any,
                _ => return Err(PyValueError::new_err(format!("unsupported body kind {kind_s}"))),
            };
            let pattern = match pat {
                Some(ref p) => Some(Regex::new(p).map_err(|e| PyValueError::new_err(e.to_string()))?),
                None => None,
            };
            let default = def_json.map(|raw| {
                if raw.is_empty() {
                    NativeVal::Null
                } else {
                    NativeVal::RawJson(Bytes::from(raw))
                }
            });
            key_index.insert(name.clone(), idx);
            if let Some(a) = alias {
                key_index.insert(a, idx);
            }
            fields.push(BodyFieldSpec {
                name,
                kind,
                required,
                allow_none,
                default,
                ge,
                gt,
                le,
                lt,
                min_length: min_l,
                max_length: max_l,
                pattern,
            });
        }
        Ok(Self {
            fields,
            key_index,
            extra,
            strip_whitespace,
        })
    }

    /// Parse and validate JSON body off-GIL on a Tokio worker thread.
    pub fn validate(&self, body: &Bytes) -> Result<ValidatedBody, Response> {
        if body.is_empty() {
            return Err(build_422_response(&[(
                vec!["body".into()],
                "missing",
                "Field required".into(),
            )]));
        }
        let mut p = ByteParser::new(body);
        p.skip_ws();
        if p.peek() != Some(b'{') {
            if p.skip_value(0).is_err() {
                return Err(build_422_response(&[(
                    vec!["body".into()],
                    "json_invalid",
                    "JSON decode error".into(),
                )]));
            }
            return Err(build_422_response(&[(
                vec!["body".into()],
                "model_type",
                "Input should be a valid object".into(),
            )]));
        }
        p.pos += 1;
        p.skip_ws();

        let mut seen = vec![false; self.fields.len()];
        let mut out_fields: Vec<(String, NativeVal)> = Vec::with_capacity(self.fields.len());
        let mut errors: Vec<(Vec<String>, &'static str, String)> = Vec::new();

        if p.peek() != Some(b'}') {
            loop {
                p.skip_ws();
                let Ok(key) = p.parse_str() else {
                    return Err(build_422_response(&[(
                        vec!["body".into()],
                        "json_invalid",
                        "JSON decode error".into(),
                    )]));
                };
                p.skip_ws();
                if p.peek() != Some(b':') {
                    return Err(build_422_response(&[(
                        vec!["body".into()],
                        "json_invalid",
                        "JSON decode error".into(),
                    )]));
                }
                p.pos += 1;
                p.skip_ws();

                if let Some(&idx) = self.key_index.get(&key) {
                    seen[idx] = true;
                    let field = &self.fields[idx];
                    let val_start = p.pos;
                    let b = match p.peek() {
                        Some(b) => b,
                        None => {
                            return Err(build_422_response(&[(
                                vec!["body".into()],
                                "json_invalid",
                                "JSON decode error".into(),
                            )]));
                        }
                    };
                    if b == b'n' {
                        if !p.src[p.pos..].starts_with(b"null") {
                            return Err(build_422_response(&[(
                                vec!["body".into()],
                                "json_invalid",
                                "JSON decode error".into(),
                            )]));
                        }
                        p.pos += 4;
                        if field.allow_none {
                            out_fields.push((field.name.clone(), NativeVal::Null));
                        } else {
                            errors.push((
                                vec!["body".into(), key],
                                "none_not_allowed",
                                "Input cannot be null".into(),
                            ));
                        }
                    } else {
                        match field.kind {
                            BodyFieldKind::Str => {
                                if b == b'"' {
                                    let Ok(mut s) = p.parse_str() else {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    };
                                    if self.strip_whitespace {
                                        let trimmed = s.trim();
                                        if trimmed.len() != s.len() {
                                            s = trimmed.to_owned();
                                        }
                                    }
                                    check_len(s.chars().count(), field, &key, "String", &mut errors);
                                    if let Some(ref re) = field.pattern {
                                        if !re.is_match(&s) {
                                            errors.push((
                                                vec!["body".into(), key],
                                                "string_pattern_mismatch",
                                                "String does not match expected pattern".into(),
                                            ));
                                        }
                                    }
                                    out_fields.push((field.name.clone(), NativeVal::Str(s)));
                                } else {
                                    if p.skip_value(0).is_err() {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    }
                                    errors.push((
                                        vec!["body".into(), key],
                                        "string_type",
                                        "Input should be a valid string".into(),
                                    ));
                                }
                            }
                            BodyFieldKind::Int => {
                                if matches!(b, b'-' | b'0'..=b'9') {
                                    let Ok((tok, is_float)) = p.scan_number() else {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    };
                                    if !is_float {
                                        if let Ok(iv) = tok.parse::<i64>() {
                                            check_num(iv as f64, field, &key, &mut errors);
                                            out_fields.push((field.name.clone(), NativeVal::Int(iv)));
                                        } else {
                                            errors.push((
                                                vec!["body".into(), key],
                                                "int_parsing",
                                                "Input should be a valid integer".into(),
                                            ));
                                        }
                                    } else {
                                        errors.push((
                                            vec!["body".into(), key],
                                            "int_type",
                                            "Input should be a valid integer".into(),
                                        ));
                                    }
                                } else if b == b'"' {
                                    let Ok(s) = p.parse_str() else {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    };
                                    if let Ok(iv) = s.trim().parse::<i64>() {
                                        check_num(iv as f64, field, &key, &mut errors);
                                        out_fields.push((field.name.clone(), NativeVal::Int(iv)));
                                    } else {
                                        errors.push((
                                            vec!["body".into(), key],
                                            "int_parsing",
                                            "Input should be a valid integer".into(),
                                        ));
                                    }
                                } else {
                                    if p.skip_value(0).is_err() {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    }
                                    errors.push((
                                        vec!["body".into(), key],
                                        "int_type",
                                        "Input should be a valid integer".into(),
                                    ));
                                }
                            }
                            BodyFieldKind::Float => {
                                if matches!(b, b'-' | b'0'..=b'9') {
                                    let Ok((tok, _)) = p.scan_number() else {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    };
                                    if let Ok(fv) = tok.parse::<f64>() {
                                        check_num(fv, field, &key, &mut errors);
                                        out_fields.push((field.name.clone(), NativeVal::Float(fv)));
                                    } else {
                                        errors.push((
                                            vec!["body".into(), key],
                                            "float_parsing",
                                            "Input should be a valid number".into(),
                                        ));
                                    }
                                } else if b == b'"' {
                                    let Ok(s) = p.parse_str() else {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    };
                                    if let Ok(fv) = s.trim().parse::<f64>() {
                                        check_num(fv, field, &key, &mut errors);
                                        out_fields.push((field.name.clone(), NativeVal::Float(fv)));
                                    } else {
                                        errors.push((
                                            vec!["body".into(), key],
                                            "float_parsing",
                                            "Input should be a valid number".into(),
                                        ));
                                    }
                                } else {
                                    if p.skip_value(0).is_err() {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    }
                                    errors.push((
                                        vec!["body".into(), key],
                                        "float_type",
                                        "Input should be a valid number".into(),
                                    ));
                                }
                            }
                            BodyFieldKind::Bool => {
                                if b == b't' && p.src[p.pos..].starts_with(b"true") {
                                    p.pos += 4;
                                    out_fields.push((field.name.clone(), NativeVal::Bool(true)));
                                } else if b == b'f' && p.src[p.pos..].starts_with(b"false") {
                                    p.pos += 5;
                                    out_fields.push((field.name.clone(), NativeVal::Bool(false)));
                                } else if b == b'"' {
                                    let Ok(s) = p.parse_str() else {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    };
                                    match s.trim().to_ascii_lowercase().as_str() {
                                        "true" | "1" | "yes" | "on" => {
                                            out_fields.push((field.name.clone(), NativeVal::Bool(true)))
                                        }
                                        "false" | "0" | "no" | "off" => {
                                            out_fields.push((field.name.clone(), NativeVal::Bool(false)))
                                        }
                                        _ => errors.push((
                                            vec!["body".into(), key],
                                            "bool_parsing",
                                            "Input should be a valid boolean".into(),
                                        )),
                                    }
                                } else {
                                    if p.skip_value(0).is_err() {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    }
                                    errors.push((
                                        vec!["body".into(), key],
                                        "bool_type",
                                        "Input should be a valid boolean".into(),
                                    ));
                                }
                            }
                            BodyFieldKind::List => {
                                if b == b'[' {
                                    let Ok(count) = p.skip_value(0) else {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    };
                                    check_len(count, field, &key, "List", &mut errors);
                                    out_fields.push((
                                        field.name.clone(),
                                        NativeVal::RawJson(body.slice(val_start..p.pos)),
                                    ));
                                } else {
                                    if p.skip_value(0).is_err() {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    }
                                    errors.push((
                                        vec!["body".into(), key],
                                        "list_type",
                                        "Input should be a valid list".into(),
                                    ));
                                }
                            }
                            BodyFieldKind::Dict => {
                                if b == b'{' {
                                    let Ok(count) = p.skip_value(0) else {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    };
                                    check_len(count, field, &key, "Dictionary", &mut errors);
                                    out_fields.push((
                                        field.name.clone(),
                                        NativeVal::RawJson(body.slice(val_start..p.pos)),
                                    ));
                                } else {
                                    if p.skip_value(0).is_err() {
                                        return Err(build_422_response(&[(
                                            vec!["body".into()],
                                            "json_invalid",
                                            "JSON decode error".into(),
                                        )]));
                                    }
                                    errors.push((
                                        vec!["body".into(), key],
                                        "dict_type",
                                        "Input should be a valid dictionary".into(),
                                    ));
                                }
                            }
                            BodyFieldKind::Any => {
                                if p.skip_value(0).is_err() {
                                    return Err(build_422_response(&[(
                                        vec!["body".into()],
                                        "json_invalid",
                                        "JSON decode error".into(),
                                    )]));
                                }
                                out_fields.push((
                                    field.name.clone(),
                                    NativeVal::RawJson(body.slice(val_start..p.pos)),
                                ));
                            }
                        }
                    }
                } else {
                    let val_start = p.pos;
                    if p.skip_value(0).is_err() {
                        return Err(build_422_response(&[(
                            vec!["body".into()],
                            "json_invalid",
                            "JSON decode error".into(),
                        )]));
                    }
                    match self.extra {
                        ExtraMode::Ignore => {}
                        ExtraMode::Forbid => errors.push((
                            vec!["body".into(), key],
                            "extra_forbidden",
                            "Extra inputs are not permitted".into(),
                        )),
                        ExtraMode::Allow => {
                            out_fields.push((key, NativeVal::RawJson(body.slice(val_start..p.pos))))
                        }
                    }
                }

                p.skip_ws();
                match p.peek() {
                    Some(b',') => p.pos += 1,
                    Some(b'}') => {
                        p.pos += 1;
                        break;
                    }
                    _ => {
                        return Err(build_422_response(&[(
                            vec!["body".into()],
                            "json_invalid",
                            "JSON decode error".into(),
                        )]));
                    }
                }
            }
        } else {
            p.pos += 1;
        }
        p.skip_ws();
        if p.pos != body.len() {
            return Err(build_422_response(&[(
                vec!["body".into()],
                "json_invalid",
                "JSON decode error".into(),
            )]));
        }
        for (idx, field) in self.fields.iter().enumerate() {
            if !seen[idx] {
                if field.required {
                    errors.push((
                        vec!["body".into(), field.name.clone()],
                        "missing",
                        "Field required".into(),
                    ));
                } else if let Some(ref def) = field.default {
                    out_fields.push((field.name.clone(), def.clone()));
                }
            }
        }
        if !errors.is_empty() {
            return Err(build_422_response(&errors));
        }
        Ok(ValidatedBody { fields: out_fields })
    }
}

// ---------------------------------------------------------------------------
// 3. DirectRouter: all-method compiled route plan lookup
// ---------------------------------------------------------------------------

pub(crate) struct FilterBypass {
    pub unfiltered_index: usize,
    pub trigger_headers: Vec<HeaderName>,
    pub literal_body: Option<Bytes>,
    pub template: Option<Arc<TemplatePlan>>,
}

pub(crate) struct RouteSlot {
    pub index: usize,
    pub form: bool,
    pub literal_body: Option<Bytes>,
    pub template: Option<Arc<TemplatePlan>>,
    pub body_schema: Option<Arc<NativeBodySchema>>,
    pub filter_bypass: Option<FilterBypass>,
}

pub(crate) struct DirectMatch {
    pub index: usize,
    pub form: bool,
    pub params: RouteParams,
    pub literal_body: Option<Bytes>,
    pub template: Option<Arc<TemplatePlan>>,
    pub body_schema: Option<Arc<NativeBodySchema>>,
}

pub(crate) struct DirectRouter {
    // Single radix tree across all 7 HTTP methods preserves exact 405 precedence
    // (a literal POST route blocks a dynamic GET wildcard on the same path).
    paths: matchit::Router<[Option<RouteSlot>; 7]>,
}

/// Tuple passed from Python for conditional filter bypass:
/// `(route_index, unfiltered_index, trigger_header_names, optional_literal_bytes)`
pub(crate) type BypassSpec = (usize, usize, Vec<String>, Option<Vec<u8>>);

impl DirectRouter {
    #[allow(clippy::too_many_arguments)]
    pub fn compile(
        routes: &[Route],
        has_mounts: bool,
        literals: &[Option<Bytes>],
        templates: &[Option<Arc<TemplatePlan>>],
        body_schemas: &[Option<Arc<NativeBodySchema>>],
        bypasses: Vec<BypassSpec>,
    ) -> Option<Self> {
        let mut bypass_map: HashMap<usize, FilterBypass> = HashMap::new();
        for (route_idx, unfiltered_idx, hdr_names, lit_bytes) in bypasses {
            let mut headers = Vec::with_capacity(hdr_names.len());
            for h in hdr_names {
                if let Ok(name) = h.to_ascii_lowercase().parse::<HeaderName>() {
                    headers.push(name);
                }
            }
            if !headers.is_empty() {
                bypass_map.insert(
                    route_idx,
                    FilterBypass {
                        unfiltered_index: unfiltered_idx,
                        trigger_headers: headers,
                        literal_body: lit_bytes.map(Bytes::from),
                        template: templates.get(unfiltered_idx).and_then(Clone::clone),
                    },
                );
            }
        }

        let mut table: BTreeMap<String, [Option<RouteSlot>; 7]> = BTreeMap::new();
        for (index, (method, path, socket, fixed, form)) in routes.iter().enumerate() {
            if *socket || (has_mounts && path.contains(['{', '}'])) {
                continue;
            }
            let slots = table.entry(path.clone()).or_default();
            if fixed.is_some() {
                continue;
            }
            let Some(m_slot) = method_str_slot(method) else {
                continue;
            };
            if slots[m_slot].is_none() {
                slots[m_slot] = Some(RouteSlot {
                    index,
                    form: *form,
                    literal_body: literals.get(index).and_then(Clone::clone),
                    template: templates.get(index).and_then(Clone::clone),
                    body_schema: body_schemas.get(index).and_then(Clone::clone),
                    filter_bypass: bypass_map.remove(&index),
                });
            }
        }

        let mut paths = matchit::Router::new();
        for (path, slots) in table {
            paths.insert(path, slots).ok()?;
        }

        Some(Self { paths })
    }

    pub fn lookup(&self, request: &Request<Body>, peer: Option<SocketAddr>) -> Option<DirectMatch> {
        let m_slot = method_slot(request.method())?;
        let path = request.uri().path();
        if path.contains('%') || request.headers().contains_key(UPGRADE) {
            return None;
        }
        let hit = self.paths.at(path).ok()?;
        let slot = hit.value[m_slot].as_ref()?;
        let params: Vec<(String, String)> = hit
            .params
            .iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();

        if let Some(ref bypass) = slot.filter_bypass {
            let triggered = bypass
                .trigger_headers
                .iter()
                .any(|h| request.headers().contains_key(h));
            if !triggered {
                return Some(DirectMatch {
                    index: bypass.unfiltered_index,
                    form: slot.form,
                    params: RouteParams::Matched(params, peer),
                    literal_body: bypass.literal_body.clone(),
                    template: bypass.template.clone(),
                    body_schema: slot.body_schema.clone(),
                });
            }
        }

        Some(DirectMatch {
            index: slot.index,
            form: slot.form,
            params: RouteParams::Matched(params, peer),
            literal_body: slot.literal_body.clone(),
            template: slot.template.clone(),
            body_schema: slot.body_schema.clone(),
        })
    }
}
