//! High-performance native Rust JSON serializer and zero-AST parser for Python objects.
//!
//! Architectural highlights (inspired by `orjson` & `jiter`):
//! - Portable SWAR (8-byte word-at-a-time) scanning for both JSON string escaping and unescaped parsing.
//! - Stack-allocated 64-slot key string cache (`KeyCache`) to avoid reallocating identical
//!   `PyString` keys across arrays of JSON objects.
//! - Exposes `JsonParser` + `skip_value()` for single-pass schema validation without intermediate `PyDict`.

use std::borrow::Cow;

use axum::body::Bytes;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

pub(crate) const MAX_DEPTH: usize = 128;

/// Portable SWAR check: returns true if any byte in an 8-byte word is `< 0x20`, `b'"'`, or `b'\\'`.
#[inline(always)]
fn word_needs_json_escape(word: u64) -> bool {
    const LO: u64 = 0x0101_0101_0101_0101;
    const HI: u64 = 0x8080_8080_8080_8080;
    // Any byte < 0x20: (word - 0x20*LO) & !word & HI != 0
    let has_ctrl = word.wrapping_sub(LO.wrapping_mul(0x20)) & !word & HI;
    // Any byte == b'"' (0x22)
    let xq = word ^ LO.wrapping_mul(b'"' as u64);
    let has_quote = xq.wrapping_sub(LO) & !xq & HI;
    // Any byte == b'\\' (0x5c)
    let xb = word ^ LO.wrapping_mul(b'\\' as u64);
    let has_slash = xb.wrapping_sub(LO) & !xb & HI;
    (has_ctrl | has_quote | has_slash) != 0
}

#[inline]
fn find_next_special(bytes: &[u8], mut i: usize) -> usize {
    let len = bytes.len();
    while i + 8 <= len {
        // SAFETY: i + 8 <= len; unaligned read is safe via from_ne_bytes.
        let word = u64::from_ne_bytes([
            bytes[i],
            bytes[i + 1],
            bytes[i + 2],
            bytes[i + 3],
            bytes[i + 4],
            bytes[i + 5],
            bytes[i + 6],
            bytes[i + 7],
        ]);
        if word_needs_json_escape(word) {
            break;
        }
        i += 8;
    }
    while i < len {
        let b = bytes[i];
        if b < 0x20 || b == b'"' || b == b'\\' {
            return i;
        }
        i += 1;
    }
    len
}

#[inline]
pub(crate) fn write_json_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let bytes = s.as_bytes();
    let len = bytes.len();
    let mut start = 0;
    let mut i = find_next_special(bytes, 0);
    while i < len {
        if start < i {
            out.extend_from_slice(&bytes[start..i]);
        }
        let b = bytes[i];
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\x08' => out.extend_from_slice(b"\\b"),
            b'\x0c' => out.extend_from_slice(b"\\f"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            _ => {
                const HEX: &[u8; 16] = b"0123456789abcdef";
                out.extend_from_slice(&[
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[(b >> 4) as usize],
                    HEX[(b & 0x0f) as usize],
                ]);
            }
        }
        start = i + 1;
        i = find_next_special(bytes, start);
    }
    if start < len {
        out.extend_from_slice(&bytes[start..]);
    }
    out.push(b'"');
}

fn encode_key(out: &mut Vec<u8>, key: &Bound<'_, PyAny>) -> PyResult<()> {
    if let Ok(s) = key.cast::<PyString>() {
        write_json_str(out, s.to_str()?);
        return Ok(());
    }
    if key.is_none() {
        out.extend_from_slice(b"\"null\"");
        return Ok(());
    }
    if let Ok(b) = key.cast::<PyBool>() {
        out.extend_from_slice(if b.is_true() { b"\"true\"" } else { b"\"false\"" });
        return Ok(());
    }
    if let Ok(i) = key.cast::<PyInt>() {
        out.push(b'"');
        if let Ok(v) = i.extract::<i64>() {
            let mut buf = itoa::Buffer::new();
            out.extend_from_slice(buf.format(v).as_bytes());
        } else {
            let text = i.str()?;
            out.extend_from_slice(text.to_str()?.as_bytes());
        }
        out.push(b'"');
        return Ok(());
    }
    if let Ok(f) = key.cast::<PyFloat>() {
        let v = f.value();
        if !v.is_finite() {
            return Err(PyValueError::new_err(
                "Out of range float values are not JSON compliant",
            ));
        }
        out.push(b'"');
        let mut buf = ryu::Buffer::new();
        out.extend_from_slice(buf.format_finite(v).as_bytes());
        out.push(b'"');
        return Ok(());
    }
    Err(PyTypeError::new_err(
        "keys must be str, int, float, bool or None",
    ))
}

fn encode_value(
    out: &mut Vec<u8>,
    value: &Bound<'_, PyAny>,
    default: Option<&Bound<'_, PyAny>>,
    depth: usize,
) -> PyResult<()> {
    if depth > MAX_DEPTH {
        return Err(PyValueError::new_err("Circular reference detected"));
    }
    if value.is_none() {
        out.extend_from_slice(b"null");
        return Ok(());
    }
    // Check bool BEFORE int (PyBool is a subclass of PyInt in Python).
    if let Ok(b) = value.cast::<PyBool>() {
        out.extend_from_slice(if b.is_true() { b"true" } else { b"false" });
        return Ok(());
    }
    if let Ok(s) = value.cast::<PyString>() {
        write_json_str(out, s.to_str()?);
        return Ok(());
    }
    if let Ok(i) = value.cast::<PyInt>() {
        if let Ok(v) = i.extract::<i64>() {
            let mut buf = itoa::Buffer::new();
            out.extend_from_slice(buf.format(v).as_bytes());
        } else if let Ok(v) = i.extract::<u64>() {
            let mut buf = itoa::Buffer::new();
            out.extend_from_slice(buf.format(v).as_bytes());
        } else {
            let text = i.str()?;
            out.extend_from_slice(text.to_str()?.as_bytes());
        }
        return Ok(());
    }
    if let Ok(f) = value.cast::<PyFloat>() {
        let v = f.value();
        if !v.is_finite() {
            return Err(PyValueError::new_err(
                "Out of range float values are not JSON compliant",
            ));
        }
        let mut buf = ryu::Buffer::new();
        out.extend_from_slice(buf.format_finite(v).as_bytes());
        return Ok(());
    }
    if let Ok(d) = value.cast::<PyDict>() {
        out.push(b'{');
        let mut first = true;
        for (k, v) in d.iter() {
            if !first {
                out.push(b',');
            }
            first = false;
            encode_key(out, &k)?;
            out.push(b':');
            encode_value(out, &v, default, depth + 1)?;
        }
        out.push(b'}');
        return Ok(());
    }
    if let Ok(list) = value.cast::<PyList>() {
        out.push(b'[');
        for (idx, item) in list.iter().enumerate() {
            if idx > 0 {
                out.push(b',');
            }
            encode_value(out, &item, default, depth + 1)?;
        }
        out.push(b']');
        return Ok(());
    }
    if let Ok(tuple) = value.cast::<PyTuple>() {
        out.push(b'[');
        for (idx, item) in tuple.iter().enumerate() {
            if idx > 0 {
                out.push(b',');
            }
            encode_value(out, &item, default, depth + 1)?;
        }
        out.push(b']');
        return Ok(());
    }
    if let Some(callback) = default {
        let converted = callback.call1((value,))?;
        return encode_value(out, &converted, None, depth + 1);
    }
    Err(PyTypeError::new_err(format!(
        "Object of type {} is not JSON serializable",
        value.get_type().name()?
    )))
}

pub fn encode_py_to_bytes(
    value: &Bound<'_, PyAny>,
    default: Option<&Bound<'_, PyAny>>,
) -> PyResult<Bytes> {
    let mut out = Vec::with_capacity(128);
    encode_value(&mut out, value, default, 0)?;
    Ok(Bytes::from(out))
}

#[pyfunction]
#[pyo3(signature = (value, default=None))]
pub fn json_dumps_bytes<'py>(
    py: Python<'py>,
    value: &Bound<'py, PyAny>,
    default: Option<&Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyBytes>> {
    let mut out = Vec::with_capacity(128);
    encode_value(&mut out, value, default, 0)?;
    Ok(PyBytes::new(py, &out))
}

/// Tiny direct-mapped cache of PyString keys (zero heap allocation, inspired by `jiter`).
struct KeyCache<'a> {
    slots: [Option<(&'a str, Py<PyString>)>; 64],
}

impl<'a> KeyCache<'a> {
    #[inline]
    fn new() -> Self {
        Self {
            slots: std::array::from_fn(|_| None),
        }
    }

    #[inline]
    fn hash_str(s: &str) -> usize {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in s.as_bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        (h as usize) & 63
    }

    #[inline]
    fn get_or_insert<'py>(&mut self, py: Python<'py>, key: Cow<'a, str>) -> Bound<'py, PyString> {
        if let Cow::Borrowed(s) = key {
            if s.len() <= 48 {
                let idx = Self::hash_str(s);
                if let Some((cached_s, ref py_s)) = self.slots[idx] {
                    if cached_s == s {
                        return py_s.bind(py).clone();
                    }
                }
                let py_s = PyString::new(py, s);
                self.slots[idx] = Some((s, py_s.clone().unbind()));
                return py_s;
            }
            return PyString::new(py, s);
        }
        PyString::new(py, &key)
    }
}

pub(crate) struct JsonParser<'a> {
    pub(crate) src: &'a [u8],
    pub(crate) pos: usize,
    keys: KeyCache<'a>,
}

impl<'a> JsonParser<'a> {
    #[inline]
    pub(crate) fn new(src: &'a [u8]) -> Self {
        let src = src.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(src);
        Self {
            src,
            pos: 0,
            keys: KeyCache::new(),
        }
    }

    #[inline]
    pub(crate) fn skip_ws(&mut self) {
        while self.pos < self.src.len() {
            match self.src[self.pos] {
                b' ' | b'\t' | b'\n' | b'\r' => self.pos += 1,
                _ => break,
            }
        }
    }

    #[inline]
    pub(crate) fn peek(&self) -> Option<u8> {
        self.src.get(self.pos).copied()
    }

    pub(crate) fn err(&self, msg: &str) -> PyErr {
        PyValueError::new_err(format!("{msg} at byte {}", self.pos))
    }

    fn parse_hex4(&mut self) -> PyResult<u16> {
        if self.pos + 4 > self.src.len() {
            return Err(self.err("Truncated \\uXXXX escape"));
        }
        let mut val: u16 = 0;
        for &b in &self.src[self.pos..self.pos + 4] {
            let d = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => return Err(self.err("Invalid hex digit in \\uXXXX escape")),
            };
            val = (val << 4) | d;
        }
        self.pos += 4;
        Ok(val)
    }

    pub(crate) fn parse_str_raw(&mut self) -> PyResult<Cow<'a, str>> {
        // Assumes opening '"' already verified
        self.pos += 1;
        let start = self.pos;
        let next = find_next_special(self.src, start);
        self.pos = next;
        if self.pos < self.src.len() {
            let b = self.src[self.pos];
            if b == b'"' {
                let slice = &self.src[start..self.pos];
                self.pos += 1;
                let s = std::str::from_utf8(slice)
                    .map_err(|e| PyValueError::new_err(format!("Invalid UTF-8 in JSON string: {e}")))?;
                return Ok(Cow::Borrowed(s));
            }
            if b < 0x20 {
                return Err(self.err("Unescaped control character in JSON string"));
            }
        } else {
            return Err(self.err("Unterminated JSON string"));
        }
        // Slow path: escaped string
        let prefix = std::str::from_utf8(&self.src[start..self.pos])
            .map_err(|e| PyValueError::new_err(format!("Invalid UTF-8 in JSON string: {e}")))?;
        let mut out = String::with_capacity(prefix.len() + 16);
        out.push_str(prefix);

        while self.pos < self.src.len() {
            let b = self.src[self.pos];
            if b == b'"' {
                self.pos += 1;
                return Ok(Cow::Owned(out));
            }
            if b == b'\\' {
                self.pos += 1;
                let Some(esc) = self.peek() else {
                    return Err(self.err("Unterminated escape sequence"));
                };
                self.pos += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{0008}'),
                    b'f' => out.push('\u{000c}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        let code = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&code) {
                            if self.pos + 2 <= self.src.len()
                                && self.src[self.pos] == b'\\'
                                && self.src[self.pos + 1] == b'u'
                            {
                                self.pos += 2;
                                let low = self.parse_hex4()?;
                                if (0xDC00..=0xDFFF).contains(&low) {
                                    let cp = 0x10000
                                        + (((code as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                                    if let Some(ch) = char::from_u32(cp) {
                                        out.push(ch);
                                        continue;
                                    }
                                }
                            }
                            return Err(self.err("Invalid UTF-16 surrogate pair"));
                        } else if (0xDC00..=0xDFFF).contains(&code) {
                            return Err(self.err("Unexpected low surrogate"));
                        } else if let Some(ch) = char::from_u32(code as u32) {
                            out.push(ch);
                        } else {
                            return Err(self.err("Invalid Unicode codepoint"));
                        }
                    }
                    _ => return Err(self.err("Invalid escape character")),
                }
            } else if b < 0x20 {
                return Err(self.err("Unescaped control character in JSON string"));
            } else {
                let seg_start = self.pos;
                self.pos = find_next_special(self.src, seg_start);
                let seg = std::str::from_utf8(&self.src[seg_start..self.pos])
                    .map_err(|e| PyValueError::new_err(format!("Invalid UTF-8 in JSON string: {e}")))?;
                out.push_str(seg);
            }
        }
        Err(self.err("Unterminated JSON string"))
    }

    pub(crate) fn scan_number_slice(&mut self) -> PyResult<(&'a str, bool)> {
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
            _ => return Err(self.err("Invalid JSON number")),
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !self.peek().is_some_and(|b| b.is_ascii_digit()) {
                return Err(self.err("Invalid fraction in JSON number"));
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
                return Err(self.err("Invalid exponent in JSON number"));
            }
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        // SAFETY: JSON number grammar only accepts ASCII bytes.
        let token = unsafe { std::str::from_utf8_unchecked(&self.src[start..self.pos]) };
        Ok((token, is_float))
    }

    fn parse_number(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let (token, is_float) = self.scan_number_slice()?;
        if is_float {
            let fv: f64 = token
                .parse()
                .map_err(|_| self.err("Invalid floating point number"))?;
            Ok(PyFloat::new(py, fv).into_any().unbind())
        } else if let Ok(iv) = token.parse::<i64>() {
            Ok(iv.into_pyobject(py)?.into_any().unbind())
        } else {
            let py_int = py.import("builtins")?.getattr("int")?.call1((token,))?;
            Ok(py_int.unbind())
        }
    }

    /// Validate and skip any JSON value in pure Rust without allocating any Python objects.
    pub(crate) fn skip_value(&mut self, depth: usize) -> PyResult<()> {
        if depth > MAX_DEPTH {
            return Err(PyValueError::new_err("JSON nesting depth exceeded"));
        }
        self.skip_ws();
        let Some(b) = self.peek() else {
            return Err(self.err("Unexpected end of JSON input"));
        };
        match b {
            b'{' => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_ws();
                    if self.peek() != Some(b'"') {
                        return Err(self.err("Expected string key in JSON object"));
                    }
                    let _ = self.parse_str_raw()?;
                    self.skip_ws();
                    if self.peek() != Some(b':') {
                        return Err(self.err("Expected ':' after JSON object key"));
                    }
                    self.pos += 1;
                    self.skip_value(depth + 1)?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b'}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(self.err("Expected ',' or '}' in JSON object")),
                    }
                }
            }
            b'[' => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_value(depth + 1)?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(self.err("Expected ',' or ']' in JSON array")),
                    }
                }
            }
            b'"' => {
                let _ = self.parse_str_raw()?;
                Ok(())
            }
            b't' => {
                if self.src[self.pos..].starts_with(b"true") {
                    self.pos += 4;
                    Ok(())
                } else {
                    Err(self.err("Invalid JSON literal"))
                }
            }
            b'f' => {
                if self.src[self.pos..].starts_with(b"false") {
                    self.pos += 5;
                    Ok(())
                } else {
                    Err(self.err("Invalid JSON literal"))
                }
            }
            b'n' => {
                if self.src[self.pos..].starts_with(b"null") {
                    self.pos += 4;
                    Ok(())
                } else {
                    Err(self.err("Invalid JSON literal"))
                }
            }
            b'-' | b'0'..=b'9' => {
                let _ = self.scan_number_slice()?;
                Ok(())
            }
            _ => Err(self.err("Unexpected character in JSON input")),
        }
    }

    pub(crate) fn parse_value(&mut self, py: Python<'_>, depth: usize) -> PyResult<Py<PyAny>> {
        if depth > MAX_DEPTH {
            return Err(PyValueError::new_err("JSON nesting depth exceeded"));
        }
        self.skip_ws();
        let Some(b) = self.peek() else {
            return Err(self.err("Unexpected end of JSON input"));
        };
        match b {
            b'{' => {
                self.pos += 1;
                let dict = PyDict::new(py);
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(dict.into_any().unbind());
                }
                loop {
                    self.skip_ws();
                    if self.peek() != Some(b'"') {
                        return Err(self.err("Expected string key in JSON object"));
                    }
                    let key = self.parse_str_raw()?;
                    self.skip_ws();
                    if self.peek() != Some(b':') {
                        return Err(self.err("Expected ':' after JSON object key"));
                    }
                    self.pos += 1;
                    let py_key = self.keys.get_or_insert(py, key);
                    let val = self.parse_value(py, depth + 1)?;
                    dict.set_item(py_key, val)?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b'}') => {
                            self.pos += 1;
                            return Ok(dict.into_any().unbind());
                        }
                        _ => return Err(self.err("Expected ',' or '}' in JSON object")),
                    }
                }
            }
            b'[' => {
                self.pos += 1;
                let items = PyList::empty(py);
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(items.into_any().unbind());
                }
                loop {
                    items.append(self.parse_value(py, depth + 1)?)?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(items.into_any().unbind());
                        }
                        _ => return Err(self.err("Expected ',' or ']' in JSON array")),
                    }
                }
            }
            b'"' => {
                let s = self.parse_str_raw()?;
                Ok(PyString::new(py, &s).into_any().unbind())
            }
            b't' => {
                if self.src[self.pos..].starts_with(b"true") {
                    self.pos += 4;
                    Ok(PyBool::new(py, true).to_owned().into_any().unbind())
                } else {
                    Err(self.err("Invalid JSON literal"))
                }
            }
            b'f' => {
                if self.src[self.pos..].starts_with(b"false") {
                    self.pos += 5;
                    Ok(PyBool::new(py, false).to_owned().into_any().unbind())
                } else {
                    Err(self.err("Invalid JSON literal"))
                }
            }
            b'n' => {
                if self.src[self.pos..].starts_with(b"null") {
                    self.pos += 4;
                    Ok(py.None())
                } else {
                    Err(self.err("Invalid JSON literal"))
                }
            }
            b'-' | b'0'..=b'9' => self.parse_number(py),
            _ => Err(self.err("Unexpected character in JSON input")),
        }
    }
}

pub(crate) fn decode_slice(py: Python<'_>, raw: &[u8]) -> PyResult<Py<PyAny>> {
    let mut parser = JsonParser::new(raw);
    let val = parser.parse_value(py, 0)?;
    parser.skip_ws();
    if parser.pos != parser.src.len() {
        return Err(parser.err("Extra trailing data after JSON value"));
    }
    Ok(val)
}

#[pyfunction]
pub fn json_loads(py: Python<'_>, raw: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
    if let Ok(b) = raw.cast::<PyBytes>() {
        return decode_slice(py, b.as_bytes());
    }
    if let Ok(s) = raw.cast::<PyString>() {
        return decode_slice(py, s.to_str()?.as_bytes());
    }
    if let Ok(buf) = raw.extract::<Vec<u8>>() {
        return decode_slice(py, &buf);
    }
    Err(PyTypeError::new_err(
        "json_loads expects bytes, bytearray, or str",
    ))
}
