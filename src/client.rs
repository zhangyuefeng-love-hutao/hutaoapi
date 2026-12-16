//! Off-GIL native Rust HTTP/1.1 + HTTPS (TLS 1.2/1.3) Keep-Alive & Streaming Client.
//!
//! Releases the Python GIL (`py.detach`) across TCP connect, TLS handshake, HTTP proxy/CONNECT,
//! Keep-Alive pooling, HTTP framing, chunked decoding, gzip decompression, and streaming reads
//! so 64+ Python threads execute HTTP/HTTPS calls in true parallel without GIL contention.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs};
#[cfg(feature = "tls")]
use std::path::Path;
#[cfg(feature = "tls")]
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use axum::body::Bytes;
#[cfg(feature = "gzip")]
use flate2::read::GzDecoder;
use pyo3::exceptions::{PyOSError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::json_fast::{decode_slice, encode_py_to_bytes};

const POOL_SHARDS: usize = 16;
const IDLE_TTL: Duration = Duration::from_secs(30);

#[inline]
fn host_shard(scheme_tls: bool, host: &str, port: u16) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ (port as u64) ^ (if scheme_tls { 0x9e37 } else { 0 });
    for &b in host.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x1000_0000_01b3);
    }
    ((h ^ (h >> 32)) as usize) & (POOL_SHARDS - 1)
}

enum ClientStream {
    Plain(TcpStream),
    #[cfg(feature = "tls")]
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl ClientStream {
    fn set_timeouts(&self, timeout: Duration) -> io::Result<()> {
        match self {
            ClientStream::Plain(s) => {
                s.set_read_timeout(Some(timeout))?;
                s.set_write_timeout(Some(timeout))
            }
            #[cfg(feature = "tls")]
            ClientStream::Tls(s) => {
                s.sock.set_read_timeout(Some(timeout))?;
                s.sock.set_write_timeout(Some(timeout))
            }
        }
    }
}

impl Read for ClientStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            ClientStream::Plain(s) => s.read(buf),
            #[cfg(feature = "tls")]
            ClientStream::Tls(s) => s.read(buf),
        }
    }
}

impl Write for ClientStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            ClientStream::Plain(s) => s.write(buf),
            #[cfg(feature = "tls")]
            ClientStream::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            ClientStream::Plain(s) => s.flush(),
            #[cfg(feature = "tls")]
            ClientStream::Tls(s) => s.flush(),
        }
    }
}

struct PooledConn {
    stream: ClientStream,
    buf: Vec<u8>,
    last_used: Instant,
}

#[pyclass]
pub struct NativeClientResponse {
    #[pyo3(get)]
    pub status_code: u16,
    #[pyo3(get)]
    pub url: String,
    headers: Vec<(String, String)>,
    body: Bytes,
}

#[pymethods]
impl NativeClientResponse {
    #[getter]
    fn headers(&self) -> Vec<(String, String)> {
        self.headers.clone()
    }

    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    }

    #[getter]
    fn content<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.body)
    }

    #[getter]
    fn text(&self) -> PyResult<String> {
        String::from_utf8(self.body.to_vec())
            .map_err(|e| PyValueError::new_err(format!("Invalid UTF-8 body: {e}")))
    }

    fn json(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        decode_slice(py, &self.body)
    }
}

// ---------------------------------------------------------------------------
// NativeStreamResponse: true off-GIL streaming body & SSE reader
// ---------------------------------------------------------------------------

enum StreamFraming {
    ContentLength(usize),
    Chunked { chunk_rem: usize, done: bool },
    UntilEof,
    Empty,
}

struct StreamState {
    stream: ClientStream,
    buf: Vec<u8>,
    pos: usize,
    framing: StreamFraming,
    closed: bool,
}

fn read_more_parts(stream: &mut ClientStream, buf: &mut Vec<u8>, pos: &mut usize) -> io::Result<usize> {
    if *pos > 0 && *pos == buf.len() {
        buf.clear();
        *pos = 0;
    } else if *pos > 4096 && *pos * 2 >= buf.len() {
        buf.drain(..*pos);
        *pos = 0;
    }
    let mut tmp = [0u8; 8192];
    let n = stream.read(&mut tmp)?;
    if n > 0 {
        buf.extend_from_slice(&tmp[..n]);
    }
    Ok(n)
}

impl StreamState {
    fn next_chunk(&mut self, max_bytes: usize) -> io::Result<Option<Vec<u8>>> {
        if self.closed {
            return Ok(None);
        }
        let limit = max_bytes.max(1);
        let StreamState {
            stream,
            buf,
            pos,
            framing,
            closed,
        } = self;
        match framing {
            StreamFraming::Empty => {
                *closed = true;
                Ok(None)
            }
            StreamFraming::ContentLength(rem) => {
                if *rem == 0 {
                    *closed = true;
                    return Ok(None);
                }
                if *pos == buf.len() {
                    let n = read_more_parts(stream, buf, pos)?;
                    if n == 0 {
                        *closed = true;
                        return Ok(None);
                    }
                }
                let avail = buf.len() - *pos;
                let take = avail.min(*rem).min(limit);
                let out = buf[*pos..*pos + take].to_vec();
                *pos += take;
                *rem -= take;
                if *rem == 0 {
                    *closed = true;
                }
                Ok(Some(out))
            }
            StreamFraming::UntilEof => {
                if *pos == buf.len() {
                    let n = read_more_parts(stream, buf, pos)?;
                    if n == 0 {
                        *closed = true;
                        return Ok(None);
                    }
                }
                let avail = buf.len() - *pos;
                let take = avail.min(limit);
                let out = buf[*pos..*pos + take].to_vec();
                *pos += take;
                Ok(Some(out))
            }
            StreamFraming::Chunked { chunk_rem, done } => {
                if *done {
                    *closed = true;
                    return Ok(None);
                }
                loop {
                    if *chunk_rem > 0 {
                        if *pos == buf.len() {
                            let n = read_more_parts(stream, buf, pos)?;
                            if n == 0 {
                                *done = true;
                                *closed = true;
                                return Ok(None);
                            }
                        }
                        let avail = buf.len() - *pos;
                        let take = avail.min(*chunk_rem).min(limit);
                        let out = buf[*pos..*pos + take].to_vec();
                        *pos += take;
                        *chunk_rem -= take;
                        if *chunk_rem == 0 {
                            while buf.len() - *pos < 2 {
                                if read_more_parts(stream, buf, pos)? == 0 {
                                    break;
                                }
                            }
                            if buf.len() - *pos >= 2 && &buf[*pos..*pos + 2] == b"\r\n" {
                                *pos += 2;
                            }
                        }
                        return Ok(Some(out));
                    }
                    let line_end = loop {
                        if let Some(rel) = buf[*pos..].windows(2).position(|w| w == b"\r\n") {
                            break *pos + rel;
                        }
                        if read_more_parts(stream, buf, pos)? == 0 {
                            *done = true;
                            *closed = true;
                            return Ok(None);
                        }
                    };
                    let size_str = std::str::from_utf8(&buf[*pos..line_end])
                        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Invalid chunk header"))?
                        .split(';')
                        .next()
                        .unwrap_or("")
                        .trim();
                    let sz = usize::from_str_radix(size_str, 16)
                        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Invalid chunk size"))?;
                    *pos = line_end + 2;
                    if sz == 0 {
                        *done = true;
                        *closed = true;
                        return Ok(None);
                    }
                    *chunk_rem = sz;
                }
            }
        }
    }
}

#[pyclass]
pub struct NativeStreamResponse {
    #[pyo3(get)]
    pub status_code: u16,
    #[pyo3(get)]
    pub url: String,
    headers: Vec<(String, String)>,
    state: Mutex<Option<StreamState>>,
}

#[pymethods]
impl NativeStreamResponse {
    #[getter]
    fn headers(&self) -> Vec<(String, String)> {
        self.headers.clone()
    }

    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    }

    #[pyo3(signature = (max_bytes=8192))]
    fn read_chunk<'py>(&self, py: Python<'py>, max_bytes: usize) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let res = py.detach(|| {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(st) = guard.as_mut() else {
                return Ok(None);
            };
            st.next_chunk(max_bytes)
        });
        match res {
            Ok(Some(bytes)) => Ok(Some(PyBytes::new(py, &bytes))),
            Ok(None) => Ok(None),
            Err(e) => Err(PyOSError::new_err(e.to_string())),
        }
    }

    fn close(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        *guard = None;
    }
}

// ---------------------------------------------------------------------------
// URL / HTTP Helpers
// ---------------------------------------------------------------------------

struct ParsedUrl {
    is_tls: bool,
    host: String,
    port: u16,
    target: String,
}

fn parse_url(url: &str) -> Result<ParsedUrl, &'static str> {
    let (is_tls, rest) = if let Some(r) = url.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = url.strip_prefix("http://") {
        (false, r)
    } else {
        return Err("URL must start with http:// or https://");
    };
    let (authority, target) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => match rest.find('?') {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, "/"),
        },
    };
    let path_and_query = if target.starts_with('?') {
        format!("/{target}")
    } else {
        target.to_owned()
    };
    let default_port = if is_tls { 443 } else { 80 };
    let (host, port) = if let Some(after_bracket) = authority.strip_prefix('[') {
        let end = after_bracket.find(']').ok_or("Invalid IPv6 host")?;
        let host = &after_bracket[..end];
        let rem = &after_bracket[end + 1..];
        let port = if let Some(p) = rem.strip_prefix(':') {
            p.parse::<u16>().map_err(|_| "Invalid port")?
        } else {
            default_port
        };
        (host.to_owned(), port)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        let port = p.parse::<u16>().map_err(|_| "Invalid port")?;
        (h.to_owned(), port)
    } else {
        (authority.to_owned(), default_port)
    };
    if host.is_empty() {
        return Err("Empty host in URL");
    }
    Ok(ParsedUrl {
        is_tls,
        host,
        port,
        target: path_and_query,
    })
}

fn resolve_redirect(current: &ParsedUrl, location: &str) -> String {
    if location.starts_with("http://") || location.starts_with("https://") {
        return location.to_owned();
    }
    let scheme = if current.is_tls { "https" } else { "http" };
    let default_port = if current.is_tls { 443 } else { 80 };
    let authority = if current.port == default_port {
        current.host.clone()
    } else {
        format!("{}:{}", current.host, current.port)
    };
    if location.starts_with('/') {
        format!("{scheme}://{authority}{location}")
    } else {
        format!("{scheme}://{authority}/{location}")
    }
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i + 4)
}

fn read_until_headers(stream: &mut ClientStream, buf: &mut Vec<u8>) -> io::Result<usize> {
    buf.clear();
    let mut tmp = [0u8; 4096];
    loop {
        if let Some(end) = find_header_end(buf) {
            return Ok(end);
        }
        if buf.len() > 64 * 1024 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "HTTP headers too large"));
        }
        let n = stream.read(&mut tmp)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF before HTTP headers"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn read_chunked_body(
    stream: &mut ClientStream,
    buf: &mut Vec<u8>,
    mut pos: usize,
    max_bytes: usize,
) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        let line_end = loop {
            if let Some(rel) = buf[pos..].windows(2).position(|w| w == b"\r\n") {
                break pos + rel;
            }
            let n = stream.read(&mut tmp)?;
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF in chunk size"));
            }
            buf.extend_from_slice(&tmp[..n]);
        };
        let size_str = std::str::from_utf8(&buf[pos..line_end])
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Invalid chunk header"))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let chunk_size = usize::from_str_radix(size_str, 16)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Invalid chunk size"))?;
        pos = line_end + 2;
        if chunk_size == 0 {
            while buf.len() < pos + 2 {
                let n = stream.read(&mut tmp)?;
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
            }
            return Ok(out);
        }
        if out.len() + chunk_size > max_bytes {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "Response body too large"));
        }
        let need = pos + chunk_size + 2;
        while buf.len() < need {
            let n = stream.read(&mut tmp)?;
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF in chunk data"));
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        out.extend_from_slice(&buf[pos..pos + chunk_size]);
        pos += chunk_size + 2;
    }
}

fn tcp_connect(host: &str, port: u16, timeout: Duration) -> io::Result<TcpStream> {
    let addr = if let Ok(ip) = host.parse::<IpAddr>() {
        SocketAddr::new(ip, port)
    } else {
        (host, port)
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::AddrNotAvailable, "Unable to resolve host"))?
    };
    let stream = TcpStream::connect_timeout(&addr, timeout)?;
    let _ = stream.set_nodelay(true);
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    Ok(stream)
}

#[pyclass(frozen)]
pub struct NativeHttpClient {
    max_idle_per_host: usize,
    max_response_bytes: usize,
    proxy: Option<(String, u16)>,
    #[cfg(feature = "tls")]
    tls_config: Arc<rustls::ClientConfig>,
    shards: [Mutex<HashMap<(bool, String, u16), Vec<PooledConn>>>; POOL_SHARDS],
}

impl NativeHttpClient {
    fn pop_conn(&self, is_tls: bool, host: &str, port: u16) -> Option<PooledConn> {
        let shard = host_shard(is_tls, host, port);
        let mut map = self.shards[shard].lock().unwrap_or_else(|e| e.into_inner());
        let list = map.get_mut(&(is_tls, host.to_owned(), port))?;
        let now = Instant::now();
        while let Some(conn) = list.pop() {
            if now.duration_since(conn.last_used) <= IDLE_TTL {
                return Some(conn);
            }
        }
        None
    }

    fn put_conn(&self, is_tls: bool, host: String, port: u16, mut conn: PooledConn) {
        let shard = host_shard(is_tls, &host, port);
        conn.last_used = Instant::now();
        let mut map = self.shards[shard].lock().unwrap_or_else(|e| e.into_inner());
        let list = map.entry((is_tls, host, port)).or_default();
        if list.len() < self.max_idle_per_host {
            list.push(conn);
        }
    }

    fn connect(&self, is_tls: bool, host: &str, port: u16, timeout: Duration) -> io::Result<PooledConn> {
        let tcp = if let Some((ref phost, pport)) = self.proxy {
            let mut s = tcp_connect(phost, pport, timeout)?;
            if is_tls {
                let connect_req = format!("CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n");
                s.write_all(connect_req.as_bytes())?;
                let mut resp_buf = Vec::with_capacity(256);
                let mut tmp = [0u8; 512];
                loop {
                    if let Some(end) = find_header_end(&resp_buf) {
                        let first_line = std::str::from_utf8(&resp_buf[..end])
                            .unwrap_or("")
                            .lines()
                            .next()
                            .unwrap_or("");
                        if !first_line.contains(" 200") {
                            return Err(io::Error::new(
                                io::ErrorKind::ConnectionRefused,
                                format!("Proxy CONNECT failed: {first_line}"),
                            ));
                        }
                        break;
                    }
                    let n = s.read(&mut tmp)?;
                    if n == 0 {
                        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "Proxy CONNECT EOF"));
                    }
                    resp_buf.extend_from_slice(&tmp[..n]);
                }
            }
            s
        } else {
            tcp_connect(host, port, timeout)?
        };

        let stream = if is_tls {
            #[cfg(feature = "tls")]
            {
                let server_name = rustls::pki_types::ServerName::try_from(host.to_owned())
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "Invalid TLS server name"))?;
                let conn = rustls::ClientConnection::new(Arc::clone(&self.tls_config), server_name)
                    .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
                ClientStream::Tls(Box::new(rustls::StreamOwned::new(conn, tcp)))
            }
            #[cfg(not(feature = "tls"))]
            {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "HutaoAPI built without 'tls' feature; https:// unavailable",
                ));
            }
        } else {
            ClientStream::Plain(tcp)
        };

        Ok(PooledConn {
            stream,
            buf: Vec::with_capacity(4096),
            last_used: Instant::now(),
        })
    }

    fn build_request_bytes(
        &self,
        parsed: &ParsedUrl,
        method_upper: &str,
        headers: &[(String, String)],
        payload: &[u8],
        is_json: bool,
    ) -> Vec<u8> {
        let mut req_buf = Vec::with_capacity(256 + payload.len());
        req_buf.extend_from_slice(method_upper.as_bytes());
        req_buf.push(b' ');
        if self.proxy.is_some() && !parsed.is_tls {
            req_buf.extend_from_slice(b"http://");
            req_buf.extend_from_slice(parsed.host.as_bytes());
            if parsed.port != 80 {
                req_buf.push(b':');
                let mut itoa_buf = itoa::Buffer::new();
                req_buf.extend_from_slice(itoa_buf.format(parsed.port).as_bytes());
            }
        }
        req_buf.extend_from_slice(parsed.target.as_bytes());
        req_buf.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        req_buf.extend_from_slice(parsed.host.as_bytes());
        let default_port = if parsed.is_tls { 443 } else { 80 };
        if parsed.port != default_port {
            req_buf.push(b':');
            let mut itoa_buf = itoa::Buffer::new();
            req_buf.extend_from_slice(itoa_buf.format(parsed.port).as_bytes());
        }
        req_buf.extend_from_slice(b"\r\nConnection: keep-alive\r\n");

        let mut has_ct = false;
        let mut has_cl = false;
        for (k, v) in headers {
            if k.eq_ignore_ascii_case("content-type") {
                has_ct = true;
            } else if k.eq_ignore_ascii_case("content-length") {
                has_cl = true;
            } else if k.eq_ignore_ascii_case("host") || k.eq_ignore_ascii_case("connection") {
                continue;
            }
            req_buf.extend_from_slice(k.as_bytes());
            req_buf.extend_from_slice(b": ");
            req_buf.extend_from_slice(v.as_bytes());
            req_buf.extend_from_slice(b"\r\n");
        }
        if is_json && !has_ct {
            req_buf.extend_from_slice(b"Content-Type: application/json\r\n");
        }
        if !has_cl && (!payload.is_empty() || matches!(method_upper, "POST" | "PUT" | "PATCH")) {
            req_buf.extend_from_slice(b"Content-Length: ");
            let mut itoa_buf = itoa::Buffer::new();
            req_buf.extend_from_slice(itoa_buf.format(payload.len()).as_bytes());
            req_buf.extend_from_slice(b"\r\n");
        }
        req_buf.extend_from_slice(b"\r\n");
        req_buf.extend_from_slice(payload);
        req_buf
    }

    fn parse_response_headers(
        buf: &[u8],
        hdr_end: usize,
    ) -> io::Result<(u16, Vec<(String, String)>, Option<usize>, bool, bool, bool)> {
        let hdr_text = std::str::from_utf8(&buf[..hdr_end - 4])
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Invalid HTTP header UTF-8"))?;
        let mut lines = hdr_text.split("\r\n");
        let status_line = lines
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Missing status line"))?;
        let status_code: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Invalid status code"))?;

        let mut headers = Vec::new();
        let mut content_length: Option<usize> = None;
        let mut is_chunked = false;
        let mut is_gzip = false;
        let mut close_conn = status_line.starts_with("HTTP/1.0");

        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                let name = k.trim();
                let val = v.trim();
                if name.eq_ignore_ascii_case("content-length") {
                    content_length = val.parse().ok();
                } else if name.eq_ignore_ascii_case("transfer-encoding")
                    && val.to_ascii_lowercase().contains("chunked")
                {
                    is_chunked = true;
                } else if name.eq_ignore_ascii_case("content-encoding")
                    && val.eq_ignore_ascii_case("gzip")
                {
                    is_gzip = true;
                } else if name.eq_ignore_ascii_case("connection") {
                    if val.eq_ignore_ascii_case("close") {
                        close_conn = true;
                    } else if val.eq_ignore_ascii_case("keep-alive") {
                        close_conn = false;
                    }
                }
                headers.push((name.to_ascii_lowercase(), val.to_owned()));
            }
        }
        Ok((status_code, headers, content_length, is_chunked, is_gzip, close_conn))
    }

    fn exchange_once(
        &self,
        conn: &mut PooledConn,
        request_bytes: &[u8],
        is_head: bool,
        timeout: Duration,
    ) -> io::Result<(u16, Vec<(String, String)>, Bytes, bool)> {
        conn.stream.set_timeouts(timeout)?;
        conn.stream.write_all(request_bytes)?;
        conn.stream.flush()?;

        let hdr_end = read_until_headers(&mut conn.stream, &mut conn.buf)?;
        let (status_code, headers, content_length, is_chunked, is_gzip, mut close_conn) =
            Self::parse_response_headers(&conn.buf, hdr_end)?;

        let raw_body: Vec<u8> = if is_head || matches!(status_code, 100..=199 | 204 | 304) {
            Vec::new()
        } else if is_chunked {
            read_chunked_body(&mut conn.stream, &mut conn.buf, hdr_end, self.max_response_bytes)?
        } else if let Some(cl) = content_length {
            if cl > self.max_response_bytes {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "Response body too large"));
            }
            let already = conn.buf.len() - hdr_end;
            let mut body = Vec::with_capacity(cl);
            let take = already.min(cl);
            body.extend_from_slice(&conn.buf[hdr_end..hdr_end + take]);
            if take < cl {
                body.resize(cl, 0);
                conn.stream.read_exact(&mut body[take..])?;
            }
            body
        } else {
            close_conn = true;
            let mut body = conn.buf[hdr_end..].to_vec();
            let mut tmp = [0u8; 8192];
            loop {
                let n = conn.stream.read(&mut tmp)?;
                if n == 0 {
                    break;
                }
                if body.len() + n > self.max_response_bytes {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "Response body too large"));
                }
                body.extend_from_slice(&tmp[..n]);
            }
            body
        };

        let final_body = if is_gzip && !raw_body.is_empty() {
            #[cfg(feature = "gzip")]
            {
                let mut dec = GzDecoder::new(&raw_body[..]);
                let mut out = Vec::new();
                dec.read_to_end(&mut out)?;
                Bytes::from(out)
            }
            #[cfg(not(feature = "gzip"))]
            {
                Bytes::from(raw_body)
            }
        } else {
            Bytes::from(raw_body)
        };

        Ok((status_code, headers, final_body, !close_conn))
    }

    fn execute_single(
        &self,
        parsed: &ParsedUrl,
        req_buf: &[u8],
        is_head: bool,
        timeout: Duration,
    ) -> io::Result<(u16, Vec<(String, String)>, Bytes)> {
        if let Some(mut pooled) = self.pop_conn(parsed.is_tls, &parsed.host, parsed.port) {
            if let Ok((status, hdrs, resp_body, keep)) =
                self.exchange_once(&mut pooled, req_buf, is_head, timeout)
            {
                if keep {
                    self.put_conn(parsed.is_tls, parsed.host.clone(), parsed.port, pooled);
                }
                return Ok((status, hdrs, resp_body));
            }
        }
        let mut fresh = self.connect(parsed.is_tls, &parsed.host, parsed.port, timeout)?;
        let (status, hdrs, resp_body, keep) =
            self.exchange_once(&mut fresh, req_buf, is_head, timeout)?;
        if keep {
            self.put_conn(parsed.is_tls, parsed.host.clone(), parsed.port, fresh);
        }
        Ok((status, hdrs, resp_body))
    }
}

#[pymethods]
impl NativeHttpClient {
    #[new]
    #[pyo3(signature = (max_idle_per_host=64, max_response_bytes=33554432, verify=true, ca_bundle=None, proxy=None))]
    fn new(
        max_idle_per_host: usize,
        max_response_bytes: usize,
        verify: bool,
        ca_bundle: Option<String>,
        proxy: Option<String>,
    ) -> PyResult<Self> {
        let parsed_proxy = if let Some(ref p) = proxy {
            let pu = parse_url(p).map_err(PyValueError::new_err)?;
            Some((pu.host, pu.port))
        } else {
            None
        };
        #[cfg(feature = "tls")]
        let tls_config = crate::tls::build_client_config(verify, ca_bundle.as_deref().map(Path::new))
            .map_err(|e| PyValueError::new_err(format!("TLS config error: {e}")))?;
        #[cfg(not(feature = "tls"))]
        let _ = (verify, ca_bundle);

        Ok(Self {
            max_idle_per_host: max_idle_per_host.max(1),
            max_response_bytes: max_response_bytes.max(64 * 1024),
            proxy: parsed_proxy,
            #[cfg(feature = "tls")]
            tls_config,
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
        })
    }

    #[pyo3(signature = (method, url, headers=None, body=None, json_obj=None, timeout_ms=30000, follow_redirects=false, max_redirects=10))]
    #[allow(clippy::too_many_arguments)]
    fn request(
        &self,
        py: Python<'_>,
        method: &str,
        url: &str,
        headers: Option<Vec<(String, String)>>,
        body: Option<&[u8]>,
        json_obj: Option<&Bound<'_, PyAny>>,
        timeout_ms: u64,
        follow_redirects: bool,
        max_redirects: u8,
    ) -> PyResult<NativeClientResponse> {
        let mut current_method = method.to_ascii_uppercase();
        let mut current_url = url.to_owned();
        let mut payload: Bytes = if let Some(obj) = json_obj {
            encode_py_to_bytes(obj, None)?
        } else if let Some(raw) = body {
            Bytes::copy_from_slice(raw)
        } else {
            Bytes::new()
        };
        let mut is_json = json_obj.is_some();
        let hdrs_vec = headers.unwrap_or_default();
        let timeout = Duration::from_millis(timeout_ms.max(1));

        let outcome = py.detach(|| {
            let mut hops = 0u8;
            loop {
                let parsed = parse_url(&current_url)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
                let req_buf = self.build_request_bytes(
                    &parsed,
                    &current_method,
                    &hdrs_vec,
                    &payload,
                    is_json,
                );
                let is_head = current_method == "HEAD";
                let (status, resp_headers, resp_body) =
                    self.execute_single(&parsed, &req_buf, is_head, timeout)?;
                if follow_redirects
                    && hops < max_redirects
                    && matches!(status, 301 | 302 | 303 | 307 | 308)
                {
                    if let Some((_, loc)) = resp_headers
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("location"))
                    {
                        current_url = resolve_redirect(&parsed, loc);
                        if status == 303 || (matches!(status, 301 | 302) && current_method == "POST") {
                            current_method = "GET".to_owned();
                            payload = Bytes::new();
                            is_json = false;
                        }
                        hops += 1;
                        continue;
                    }
                }
                return Ok::<_, io::Error>((status, current_url, resp_headers, resp_body));
            }
        });

        let (status_code, final_url, resp_headers, resp_body) =
            outcome.map_err(|e| PyOSError::new_err(e.to_string()))?;
        Ok(NativeClientResponse {
            status_code,
            url: final_url,
            headers: resp_headers,
            body: resp_body,
        })
    }

    #[pyo3(signature = (method, url, headers=None, body=None, json_obj=None, timeout_ms=30000))]
    fn stream(
        &self,
        py: Python<'_>,
        method: &str,
        url: &str,
        headers: Option<Vec<(String, String)>>,
        body: Option<&[u8]>,
        json_obj: Option<&Bound<'_, PyAny>>,
        timeout_ms: u64,
    ) -> PyResult<NativeStreamResponse> {
        let method_upper = method.to_ascii_uppercase();
        let parsed = parse_url(url).map_err(PyValueError::new_err)?;
        let payload: Bytes = if let Some(obj) = json_obj {
            encode_py_to_bytes(obj, None)?
        } else if let Some(raw) = body {
            Bytes::copy_from_slice(raw)
        } else {
            Bytes::new()
        };
        let is_json = json_obj.is_some();
        let hdrs_vec = headers.unwrap_or_default();
        let req_buf = self.build_request_bytes(&parsed, &method_upper, &hdrs_vec, &payload, is_json);
        let is_head = method_upper == "HEAD";
        let timeout = Duration::from_millis(timeout_ms.max(1));

        let opened = py.detach(|| {
            let mut conn = self.connect(parsed.is_tls, &parsed.host, parsed.port, timeout)?;
            conn.stream.set_timeouts(timeout)?;
            conn.stream.write_all(&req_buf)?;
            conn.stream.flush()?;
            let hdr_end = read_until_headers(&mut conn.stream, &mut conn.buf)?;
            let (status_code, resp_headers, content_length, is_chunked, _, _) =
                Self::parse_response_headers(&conn.buf, hdr_end)?;
            let framing = if is_head || matches!(status_code, 100..=199 | 204 | 304) {
                StreamFraming::Empty
            } else if is_chunked {
                StreamFraming::Chunked {
                    chunk_rem: 0,
                    done: false,
                }
            } else if let Some(cl) = content_length {
                StreamFraming::ContentLength(cl)
            } else {
                StreamFraming::UntilEof
            };
            Ok::<_, io::Error>((
                status_code,
                resp_headers,
                StreamState {
                    stream: conn.stream,
                    buf: conn.buf,
                    pos: hdr_end,
                    framing,
                    closed: false,
                },
            ))
        });

        let (status_code, resp_headers, state) =
            opened.map_err(|e| PyOSError::new_err(e.to_string()))?;
        Ok(NativeStreamResponse {
            status_code,
            url: url.to_owned(),
            headers: resp_headers,
            state: Mutex::new(Some(state)),
        })
    }

    fn close(&self) {
        for shard in &self.shards {
            if let Ok(mut map) = shard.lock() {
                map.clear();
            }
        }
    }
}
