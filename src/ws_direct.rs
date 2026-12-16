//! Zero-hop single-thread Rust WebSocket engine (RawFd handoff on Unix) + WebSocketHub
//! + off-Python protocol filters (auto-pong, JSON heartbeat, PCM16 silence gate).
//!
//! Zero extra crates: self-contained RFC 6455 SHA-1 handshake, SWAR 8-byte unmasking,
//! non-blocking read/write directly on the Python event loop thread (0 cross-thread hops,
//! 0 eventfd syscalls, 0 Tokio tasks per live connection).

use std::collections::HashMap;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
#[cfg(unix)]
use std::sync::Arc;
use std::sync::Mutex;

use axum::body::Bytes;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
#[cfg(unix)]
use pyo3::types::{PyBytes, PyString};

#[cfg(unix)]
use std::os::fd::{AsRawFd, OwnedFd};

use crate::json_fast::encode_py_to_bytes;

// ---------------------------------------------------------------------------
// Self-contained RFC 6455 SHA-1 + Base64 (for 101 Switching Protocols)
// ---------------------------------------------------------------------------

#[cfg(unix)]
fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(((data.len() + 9 + 63) / 64) * 64);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 80];
    for chunk in msg.chunks_exact(64) {
        for (i, slot) in w[..16].iter_mut().enumerate() {
            let j = i * 4;
            *slot = u32::from_be_bytes([chunk[j], chunk[j + 1], chunk[j + 2], chunk[j + 3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[cfg(unix)]
fn b64_std_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(((input.len() + 2) / 3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 { TABLE[((n >> 6) & 63) as usize] as char } else { '=' });
        out.push(if chunk.len() > 2 { TABLE[(n & 63) as usize] as char } else { '=' });
    }
    out
}

#[cfg(unix)]
pub(crate) fn compute_ws_accept(sec_ws_key: &str) -> String {
    let mut buf = Vec::with_capacity(sec_ws_key.len() + 36);
    buf.extend_from_slice(sec_ws_key.trim().as_bytes());
    buf.extend_from_slice(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    b64_std_encode(&sha1(&buf))
}

// ---------------------------------------------------------------------------
// RFC 6455 Framing & SWAR Unmasking
// ---------------------------------------------------------------------------

#[inline]
pub(crate) fn encode_server_frame(opcode: u8, payload: &[u8], out: &mut Vec<u8>) {
    out.push(0x80 | (opcode & 0x0F));
    let len = payload.len();
    if len <= 125 {
        out.push(len as u8);
    } else if len <= 65535 {
        out.push(126);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
    out.extend_from_slice(payload);
}

#[cfg(unix)]
#[inline]
fn unmask_swar(data: &mut [u8], mask: [u8; 4]) {
    let mask64 = u64::from_ne_bytes([
        mask[0], mask[1], mask[2], mask[3], mask[0], mask[1], mask[2], mask[3],
    ]);
    let mut i = 0;
    let len = data.len();
    while i + 8 <= len {
        let mut word = u64::from_ne_bytes([
            data[i],
            data[i + 1],
            data[i + 2],
            data[i + 3],
            data[i + 4],
            data[i + 5],
            data[i + 6],
            data[i + 7],
        ]);
        word ^= mask64;
        data[i..i + 8].copy_from_slice(&word.to_ne_bytes());
        i += 8;
    }
    while i < len {
        data[i] ^= mask[i & 3];
        i += 1;
    }
}

#[cfg(unix)]
#[inline]
fn pcm16_rms(bytes: &[u8]) -> f32 {
    if bytes.len() < 2 {
        return 0.0;
    }
    let samples = bytes.len() / 2;
    let mut sum_sq: f64 = 0.0;
    for chunk in bytes.chunks_exact(2) {
        let s = i16::from_le_bytes([chunk[0], chunk[1]]) as f64 / 32768.0;
        sum_sq += s * s;
    }
    (sum_sq / samples as f64).sqrt() as f32
}

// ---------------------------------------------------------------------------
// DirectFdHandle: shared non-blocking write handle for WebSocketHub broadcast
// ---------------------------------------------------------------------------

#[cfg(unix)]
pub(crate) struct DirectFdHandle {
    raw_fd: AtomicI32,
    closed: AtomicBool,
    has_pending: AtomicBool,
    write_buf: Mutex<Vec<u8>>,
}

#[cfg(unix)]
impl DirectFdHandle {
    fn new(fd: i32) -> Self {
        Self {
            raw_fd: AtomicI32::new(fd),
            closed: AtomicBool::new(false),
            has_pending: AtomicBool::new(false),
            write_buf: Mutex::new(Vec::new()),
        }
    }

    fn invalidate(&self) {
        self.closed.store(true, Ordering::Release);
        self.raw_fd.store(-1, Ordering::Release);
    }

    /// Write raw pre-framed WS bytes. Returns 1=sent, 0=queued (EAGAIN), -1=closed/error.
    fn write_raw(&self, frame: &[u8]) -> i8 {
        if self.closed.load(Ordering::Acquire) {
            return -1;
        }
        let fd = self.raw_fd.load(Ordering::Acquire);
        if fd < 0 {
            return -1;
        }
        if !self.has_pending.load(Ordering::Acquire) {
            let mut written = 0;
            while written < frame.len() {
                let n = unsafe {
                    libc::send(
                        fd,
                        frame[written..].as_ptr() as *const libc::c_void,
                        frame.len() - written,
                        libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT,
                    )
                };
                if n > 0 {
                    written += n as usize;
                } else if n < 0 {
                    let err = std::io::Error::last_os_error();
                    if err.kind() == std::io::ErrorKind::WouldBlock {
                        let mut pending = self.write_buf.lock().unwrap_or_else(|e| e.into_inner());
                        pending.extend_from_slice(&frame[written..]);
                        self.has_pending.store(true, Ordering::Release);
                        return 0;
                    }
                    if err.kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    self.closed.store(true, Ordering::Release);
                    return -1;
                } else {
                    self.closed.store(true, Ordering::Release);
                    return -1;
                }
            }
            return 1;
        }
        let mut pending = self.write_buf.lock().unwrap_or_else(|e| e.into_inner());
        if pending.len() + frame.len() > 8 * 1024 * 1024 {
            self.closed.store(true, Ordering::Release);
            return -1;
        }
        pending.extend_from_slice(frame);
        self.drain_locked(fd, &mut pending)
    }

    fn drain_locked(&self, fd: i32, pending: &mut Vec<u8>) -> i8 {
        let mut written = 0;
        while written < pending.len() {
            let n = unsafe {
                libc::send(
                    fd,
                    pending[written..].as_ptr() as *const libc::c_void,
                    pending.len() - written,
                    libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT,
                )
            };
            if n > 0 {
                written += n as usize;
            } else if n < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::WouldBlock {
                    if written > 0 {
                        pending.drain(..written);
                    }
                    return 0;
                }
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                pending.clear();
                self.has_pending.store(false, Ordering::Release);
                self.closed.store(true, Ordering::Release);
                return -1;
            } else {
                pending.clear();
                self.has_pending.store(false, Ordering::Release);
                self.closed.store(true, Ordering::Release);
                return -1;
            }
        }
        pending.clear();
        self.has_pending.store(false, Ordering::Release);
        1
    }

    fn flush(&self) -> i8 {
        if self.closed.load(Ordering::Acquire) {
            return -1;
        }
        if !self.has_pending.load(Ordering::Acquire) {
            return 1;
        }
        let fd = self.raw_fd.load(Ordering::Acquire);
        if fd < 0 {
            return -1;
        }
        let mut pending = self.write_buf.lock().unwrap_or_else(|e| e.into_inner());
        if pending.is_empty() {
            self.has_pending.store(false, Ordering::Release);
            return 1;
        }
        self.drain_locked(fd, &mut pending)
    }
}

// ---------------------------------------------------------------------------
// DirectWebSocket: zero-hop single-thread WS state machine on Unix
// ---------------------------------------------------------------------------

#[cfg(unix)]
pub struct DirectHandover {
    pub protocol: Option<String>,
    pub tx: tokio::sync::oneshot::Sender<(OwnedFd, Bytes)>,
    pub wake: Py<PyAny>,
}

#[cfg(unix)]
#[pyclass]
pub struct DirectSocket {
    pending_fd: Option<tokio::sync::oneshot::Receiver<(OwnedFd, Bytes)>>,
    fd: Option<OwnedFd>,
    handle: Option<Arc<DirectFdHandle>>,
    read_buf: Vec<u8>,
    read_pos: usize,
    frame_scratch: Vec<u8>,
    frag_opcode: u8,
    frag_buf: Vec<u8>,
    max_message_size: usize,
    closed: bool,
    heartbeat_ping: Option<Vec<u8>>,
    heartbeat_pong: Option<Vec<u8>>,
    silence_rms: Option<f32>,
}

#[cfg(unix)]
impl DirectSocket {
    pub(crate) fn new(
        rx: tokio::sync::oneshot::Receiver<(OwnedFd, Bytes)>,
        max_message_size: usize,
    ) -> Self {
        Self {
            pending_fd: Some(rx),
            fd: None,
            handle: None,
            read_buf: Vec::with_capacity(8192),
            read_pos: 0,
            frame_scratch: Vec::with_capacity(512),
            frag_opcode: 0,
            frag_buf: Vec::new(),
            max_message_size: max_message_size.max(64 * 1024),
            closed: false,
            heartbeat_ping: None,
            heartbeat_pong: None,
            silence_rms: None,
        }
    }

    fn attach_fd(&mut self, owned: OwnedFd, initial: Bytes) {
        let raw = owned.as_raw_fd();
        unsafe {
            let flags = libc::fcntl(raw, libc::F_GETFL);
            if flags >= 0 {
                libc::fcntl(raw, libc::F_SETFL, flags | libc::O_NONBLOCK);
            }
            let one: libc::c_int = 1;
            libc::setsockopt(
                raw,
                libc::IPPROTO_TCP,
                libc::TCP_NODELAY,
                &one as *const libc::c_int as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
        if !initial.is_empty() {
            self.read_buf.extend_from_slice(&initial);
        }
        self.handle = Some(Arc::new(DirectFdHandle::new(raw)));
        self.fd = Some(owned);
    }

    fn send_control(&mut self, opcode: u8, payload: &[u8]) {
        if let Some(ref handle) = self.handle {
            self.frame_scratch.clear();
            encode_server_frame(opcode, payload, &mut self.frame_scratch);
            let _ = handle.write_raw(&self.frame_scratch);
        }
    }

    fn try_parse_frame<'py>(
        &mut self,
        py: Python<'py>,
    ) -> PyResult<Option<(u8, Py<PyAny>, u16)>> {
        loop {
            let avail = self.read_buf.len() - self.read_pos;
            if avail < 2 {
                return Ok(None);
            }
            let slice = &self.read_buf[self.read_pos..];
            let b0 = slice[0];
            let b1 = slice[1];
            let fin = (b0 & 0x80) != 0;
            let opcode = b0 & 0x0F;
            let masked = (b1 & 0x80) != 0;
            let len_code = (b1 & 0x7F) as usize;

            let mut hdr_len = 2usize;
            let payload_len = if len_code <= 125 {
                len_code
            } else if len_code == 126 {
                if avail < 4 {
                    return Ok(None);
                }
                hdr_len = 4;
                u16::from_be_bytes([slice[2], slice[3]]) as usize
            } else {
                if avail < 10 {
                    return Ok(None);
                }
                hdr_len = 10;
                u64::from_be_bytes([
                    slice[2], slice[3], slice[4], slice[5], slice[6], slice[7], slice[8], slice[9],
                ]) as usize
            };

            if payload_len > self.max_message_size {
                self.send_control(8, &1009u16.to_be_bytes());
                self.closed = true;
                return Ok(Some((0, PyString::new(py, "Message too big").into_any().unbind(), 1009)));
            }
            let mask_offset = hdr_len;
            if masked {
                hdr_len += 4;
            }
            let total = hdr_len + payload_len;
            if avail < total {
                return Ok(None);
            }

            let mask = if masked {
                [
                    slice[mask_offset],
                    slice[mask_offset + 1],
                    slice[mask_offset + 2],
                    slice[mask_offset + 3],
                ]
            } else {
                [0; 4]
            };

            let data_start = self.read_pos + hdr_len;
            let data_end = data_start + payload_len;
            if masked && payload_len > 0 {
                unmask_swar(&mut self.read_buf[data_start..data_end], mask);
            }
            self.read_pos = data_end;

            match opcode {
                // Control: Close
                8 => {
                    let payload = &self.read_buf[data_start..data_end];
                    let (code, reason) = if payload.len() >= 2 {
                        let c = u16::from_be_bytes([payload[0], payload[1]]);
                        let r = std::str::from_utf8(&payload[2..]).unwrap_or("").to_owned();
                        (c, r)
                    } else {
                        (1005, String::new())
                    };
                    if !self.closed {
                        let echo = payload.to_vec();
                        self.send_control(8, &echo);
                        self.closed = true;
                    }
                    self.compact_read_buf();
                    return Ok(Some((0, PyString::new(py, &reason).into_any().unbind(), code)));
                }
                // Control: Ping -> auto-Pong in Rust!
                9 => {
                    let ping_data = self.read_buf[data_start..data_end].to_vec();
                    self.send_control(10, &ping_data);
                    self.compact_read_buf();
                    continue;
                }
                // Control: Pong -> ignore in Rust
                10 => {
                    self.compact_read_buf();
                    continue;
                }
                // Text (1) or Binary (2) or Continuation (0)
                1 | 2 | 0 => {
                    if !fin {
                        if opcode != 0 {
                            self.frag_opcode = opcode;
                            self.frag_buf.clear();
                        }
                        if self.frag_buf.len() + payload_len > self.max_message_size {
                            self.send_control(8, &1009u16.to_be_bytes());
                            self.closed = true;
                            return Ok(Some((0, PyString::new(py, "Message too big").into_any().unbind(), 1009)));
                        }
                        self.frag_buf.extend_from_slice(&self.read_buf[data_start..data_end]);
                        self.compact_read_buf();
                        continue;
                    }
                    let (final_op, is_frag) = if opcode == 0 {
                        self.frag_buf.extend_from_slice(&self.read_buf[data_start..data_end]);
                        (self.frag_opcode, true)
                    } else {
                        (opcode, false)
                    };
                    let bytes: &[u8] = if is_frag {
                        &self.frag_buf
                    } else {
                        &self.read_buf[data_start..data_end]
                    };

                    if final_op == 1 {
                        // Optional Rust heartbeat auto-reply (zero Python wakeup)
                        if let Some(ref ping_pat) = self.heartbeat_ping {
                            if bytes == ping_pat.as_slice() {
                                if let Some(pong_data) = self.heartbeat_pong.clone() {
                                    self.send_control(1, &pong_data);
                                }
                                if is_frag {
                                    self.frag_buf.clear();
                                    self.frag_opcode = 0;
                                }
                                self.compact_read_buf();
                                continue;
                            }
                        }
                        let Ok(text) = std::str::from_utf8(bytes) else {
                            self.send_control(8, &1007u16.to_be_bytes());
                            self.closed = true;
                            return Ok(Some((0, PyString::new(py, "Invalid UTF-8").into_any().unbind(), 1007)));
                        };
                        let py_str = PyString::new(py, text).into_any().unbind();
                        if is_frag {
                            self.frag_buf.clear();
                            self.frag_opcode = 0;
                        }
                        self.compact_read_buf();
                        return Ok(Some((1, py_str, 0)));
                    } else if final_op == 2 {
                        // Optional Rust PCM16 silence gate (zero Python wakeup)
                        if let Some(threshold) = self.silence_rms {
                            if pcm16_rms(bytes) < threshold {
                                if is_frag {
                                    self.frag_buf.clear();
                                    self.frag_opcode = 0;
                                }
                                self.compact_read_buf();
                                continue;
                            }
                        }
                        let py_bytes = PyBytes::new(py, bytes).into_any().unbind();
                        if is_frag {
                            self.frag_buf.clear();
                            self.frag_opcode = 0;
                        }
                        self.compact_read_buf();
                        return Ok(Some((2, py_bytes, 0)));
                    } else {
                        self.send_control(8, &1002u16.to_be_bytes());
                        self.closed = true;
                        return Ok(Some((0, PyString::new(py, "Protocol error").into_any().unbind(), 1002)));
                    }
                }
                _ => {
                    self.send_control(8, &1002u16.to_be_bytes());
                    self.closed = true;
                    return Ok(Some((0, PyString::new(py, "Unsupported opcode").into_any().unbind(), 1002)));
                }
            }
        }
    }

    #[inline]
    fn compact_read_buf(&mut self) {
        if self.read_pos == self.read_buf.len() {
            self.read_buf.clear();
            self.read_pos = 0;
        } else if self.read_pos > 4096 && self.read_pos * 2 >= self.read_buf.len() {
            self.read_buf.drain(..self.read_pos);
            self.read_pos = 0;
        }
    }
}

#[cfg(unix)]
#[pymethods]
impl DirectSocket {
    /// Non-blocking check whether Hyper has handed over the upgraded RawFd.
    /// Returns 1=ready, 0=pending, -1=failed/closed.
    fn try_attach(&mut self) -> i8 {
        if self.fd.is_some() {
            return 1;
        }
        let Some(ref mut rx) = self.pending_fd else {
            return -1;
        };
        match rx.try_recv() {
            Ok((owned, initial)) => {
                self.pending_fd = None;
                self.attach_fd(owned, initial);
                1
            }
            Err(tokio::sync::oneshot::error::TryRecvError::Empty) => 0,
            Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                self.pending_fd = None;
                self.closed = true;
                -1
            }
        }
    }

    /// Wait for Hyper to hand over the upgraded RawFd (blocking fallback).
    fn wait_ready(&mut self, py: Python<'_>) -> bool {
        if self.fd.is_some() {
            return true;
        }
        let Some(rx) = self.pending_fd.take() else {
            return false;
        };
        let handed = py.detach(|| rx.blocking_recv().ok());
        match handed {
            Some((owned, initial)) => {
                self.attach_fd(owned, initial);
                true
            }
            None => {
                self.closed = true;
                false
            }
        }
    }

    fn fileno(&self) -> i32 {
        self.fd.as_ref().map_or(-1, AsRawFd::as_raw_fd)
    }

    #[pyo3(signature = (heartbeat_ping=None, heartbeat_pong=None, silence_rms_threshold=None))]
    fn configure_filters(
        &mut self,
        heartbeat_ping: Option<&str>,
        heartbeat_pong: Option<&str>,
        silence_rms_threshold: Option<f32>,
    ) {
        self.heartbeat_ping = heartbeat_ping.map(|s| s.as_bytes().to_vec());
        self.heartbeat_pong = heartbeat_pong.map(|s| s.as_bytes().to_vec());
        self.silence_rms = silence_rms_threshold.filter(|&t| t > 0.0);
    }

    fn has_filters(&self) -> bool {
        self.heartbeat_ping.is_some() || self.silence_rms.is_some()
    }

    /// Pure userspace buffer check (0 syscalls): returns next buffered frame or None.
    fn try_buffered_frame<'py>(&mut self, py: Python<'py>) -> PyResult<Option<(u8, Py<PyAny>, u16)>> {
        if let Some(frame) = self.try_parse_frame(py)? {
            return Ok(Some(frame));
        }
        if self.closed {
            return Ok(Some((0, PyString::new(py, "").into_any().unbind(), 1006)));
        }
        Ok(None)
    }

    /// Non-blocking single-thread receive: returns (kind, value, code) or None on EAGAIN.
    fn recv_frame<'py>(&mut self, py: Python<'py>) -> PyResult<Option<(u8, Py<PyAny>, u16)>> {
        if let Some(frame) = self.try_parse_frame(py)? {
            return Ok(Some(frame));
        }
        if self.closed {
            return Ok(Some((0, PyString::new(py, "").into_any().unbind(), 1006)));
        }
        let Some(ref fd) = self.fd else {
            return Ok(Some((0, PyString::new(py, "").into_any().unbind(), 1006)));
        };
        let raw_fd = fd.as_raw_fd();
        loop {
            self.read_buf.reserve(8192);
            let old_len = self.read_buf.len();
            let spare_cap = self.read_buf.capacity() - old_len;
            let ask = spare_cap.min(16384);
            let n = unsafe {
                libc::recv(
                    raw_fd,
                    self.read_buf.as_mut_ptr().add(old_len) as *mut libc::c_void,
                    ask,
                    libc::MSG_DONTWAIT,
                )
            };
            if n > 0 {
                unsafe {
                    self.read_buf.set_len(old_len + n as usize);
                }
                if let Some(frame) = self.try_parse_frame(py)? {
                    return Ok(Some(frame));
                }
                if (n as usize) < ask {
                    return Ok(None);
                }
            } else if n == 0 {
                self.closed = true;
                return Ok(Some((0, PyString::new(py, "").into_any().unbind(), 1006)));
            } else {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::WouldBlock {
                    return Ok(None);
                }
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                self.closed = true;
                return Ok(Some((0, PyString::new(py, "").into_any().unbind(), 1006)));
            }
        }
    }

    /// Burst frame batching (L3): read up to `max_frames` ready frames in a single call.
    #[pyo3(signature = (max_frames=32))]
    fn recv_batch<'py>(&mut self, py: Python<'py>, max_frames: usize) -> PyResult<Vec<(u8, Py<PyAny>, u16)>> {
        let cap = max_frames.clamp(1, 256);
        let mut out = Vec::new();
        while out.len() < cap {
            if let Some(frame) = self.try_parse_frame(py)? {
                let is_close = frame.0 == 0;
                out.push(frame);
                if is_close {
                    return Ok(out);
                }
            } else {
                break;
            }
        }
        if !out.is_empty() {
            return Ok(out);
        }
        if let Some(first) = self.recv_frame(py)? {
            let is_close = first.0 == 0;
            out.push(first);
            if !is_close {
                while out.len() < cap {
                    if let Some(frame) = self.try_parse_frame(py)? {
                        let done = frame.0 == 0;
                        out.push(frame);
                        if done {
                            break;
                        }
                    } else {
                        break;
                    }
                }
            }
        }
        Ok(out)
    }

    /// Direct non-blocking send on the event-loop thread: 1=sent, 0=queued (needs add_writer), -1=closed.
    fn send_text(&mut self, text: &str) -> i8 {
        let Some(ref handle) = self.handle else {
            return -1;
        };
        self.frame_scratch.clear();
        encode_server_frame(1, text.as_bytes(), &mut self.frame_scratch);
        handle.write_raw(&self.frame_scratch)
    }

    fn send_bytes(&mut self, data: &[u8]) -> i8 {
        let Some(ref handle) = self.handle else {
            return -1;
        };
        self.frame_scratch.clear();
        encode_server_frame(2, data, &mut self.frame_scratch);
        handle.write_raw(&self.frame_scratch)
    }

    fn flush_write(&mut self) -> i8 {
        self.handle.as_ref().map_or(-1, |h| h.flush())
    }

    fn close(&mut self, code: u16, reason: &str) -> PyResult<bool> {
        if reason.len() > 123 || !matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999) {
            return Err(PyValueError::new_err("Invalid WebSocket close code or reason"));
        }
        if !self.closed {
            let mut payload = Vec::with_capacity(2 + reason.len());
            payload.extend_from_slice(&code.to_be_bytes());
            payload.extend_from_slice(reason.as_bytes());
            self.send_control(8, &payload);
            self.closed = true;
        }
        Ok(true)
    }

    fn drop_fd(&mut self) {
        self.closed = true;
        if let Some(ref handle) = self.handle {
            handle.invalidate();
        }
        if let Some(ref fd) = self.fd {
            let raw = fd.as_raw_fd();
            unsafe {
                let mut sink = [0u8; 2048];
                while libc::recv(
                    raw,
                    sink.as_mut_ptr() as *mut libc::c_void,
                    sink.len(),
                    libc::MSG_DONTWAIT,
                ) > 0
                {}
            }
        }
        self.fd = None;
    }
}

#[cfg(unix)]
impl Drop for DirectSocket {
    fn drop(&mut self) {
        if let Some(ref handle) = self.handle {
            handle.invalidate();
        }
    }
}

// ---------------------------------------------------------------------------
// WebSocketHub: 1-encode N-fanout native broadcast room engine
// ---------------------------------------------------------------------------

enum HubTarget {
    #[cfg(unix)]
    Direct(Arc<DirectFdHandle>),
    #[cfg(feature = "ws")]
    Channel(tokio::sync::mpsc::Sender<axum::extract::ws::Message>),
}

struct HubMember {
    conn_id: u64,
    target: HubTarget,
    meta: Option<String>,
    tags: Vec<String>,
}

#[pyclass(frozen)]
pub struct WebSocketHub {
    rooms: Mutex<HashMap<String, Vec<HubMember>>>,
}

#[pymethods]
impl WebSocketHub {
    #[new]
    fn new() -> Self {
        Self {
            rooms: Mutex::new(HashMap::new()),
        }
    }

    #[pyo3(signature = (room, conn_id, channel, meta=None, tags=None))]
    fn join(
        &self,
        room: String,
        conn_id: u64,
        channel: &Bound<'_, PyAny>,
        meta: Option<String>,
        tags: Option<Vec<String>>,
    ) -> PyResult<bool> {
        let tags_vec = tags.unwrap_or_default();
        #[cfg(unix)]
        if let Ok(direct) = channel.cast::<DirectSocket>() {
            let guard = direct.borrow();
            let Some(ref handle) = guard.handle else {
                return Ok(false);
            };
            let mut rooms = self.rooms.lock().unwrap_or_else(|e| e.into_inner());
            let list = rooms.entry(room).or_default();
            if let Some(existing) = list.iter_mut().find(|m| m.conn_id == conn_id) {
                existing.meta = meta;
                existing.tags = tags_vec;
            } else {
                list.push(HubMember {
                    conn_id,
                    target: HubTarget::Direct(Arc::clone(handle)),
                    meta,
                    tags: tags_vec,
                });
            }
            return Ok(true);
        }
        #[cfg(feature = "ws")]
        if let Ok(sock) = channel.cast::<crate::transport::SocketChannel>() {
            let sender = sock.borrow().clone_sender();
            let mut rooms = self.rooms.lock().unwrap_or_else(|e| e.into_inner());
            let list = rooms.entry(room).or_default();
            if let Some(existing) = list.iter_mut().find(|m| m.conn_id == conn_id) {
                existing.meta = meta;
                existing.tags = tags_vec;
            } else {
                list.push(HubMember {
                    conn_id,
                    target: HubTarget::Channel(sender),
                    meta,
                    tags: tags_vec,
                });
            }
            return Ok(true);
        }
        Ok(false)
    }

    fn leave(&self, room: &str, conn_id: u64) {
        let mut rooms = self.rooms.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(list) = rooms.get_mut(room) {
            list.retain(|m| m.conn_id != conn_id);
            if list.is_empty() {
                rooms.remove(room);
            }
        }
    }

    fn leave_all(&self, conn_id: u64) {
        let mut rooms = self.rooms.lock().unwrap_or_else(|e| e.into_inner());
        rooms.retain(|_, list| {
            list.retain(|m| m.conn_id != conn_id);
            !list.is_empty()
        });
    }

    fn room_size(&self, room: &str) -> usize {
        self.rooms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(room)
            .map_or(0, Vec::len)
    }

    fn rooms(&self) -> Vec<String> {
        self.rooms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    /// Presence: list (conn_id, meta, tags) for every member currently in `room`.
    fn members(&self, room: &str) -> Vec<(u64, Option<String>, Vec<String>)> {
        let rooms = self.rooms.lock().unwrap_or_else(|e| e.into_inner());
        rooms
            .get(room)
            .map(|list| {
                list.iter()
                    .map(|m| (m.conn_id, m.meta.clone(), m.tags.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    #[pyo3(signature = (room, text, tag=None, exclude_id=None))]
    fn broadcast_text(
        &self,
        room: &str,
        text: &str,
        tag: Option<&str>,
        exclude_id: Option<u64>,
    ) -> (usize, usize) {
        self.broadcast_inner(room, 1, text.as_bytes(), Some(text), tag, exclude_id)
    }

    #[pyo3(signature = (room, data, tag=None, exclude_id=None))]
    fn broadcast_bytes(
        &self,
        room: &str,
        data: &[u8],
        tag: Option<&str>,
        exclude_id: Option<u64>,
    ) -> (usize, usize) {
        self.broadcast_inner(room, 2, data, None, tag, exclude_id)
    }

    #[pyo3(signature = (room, value, default=None, tag=None, exclude_id=None))]
    fn broadcast_json(
        &self,
        room: &str,
        value: &Bound<'_, PyAny>,
        default: Option<&Bound<'_, PyAny>>,
        tag: Option<&str>,
        exclude_id: Option<u64>,
    ) -> PyResult<(usize, usize)> {
        let encoded = encode_py_to_bytes(value, default)?;
        let text = std::str::from_utf8(&encoded)
            .map_err(|_| PyValueError::new_err("JSON output is not valid UTF-8"))?;
        Ok(self.broadcast_inner(room, 1, &encoded, Some(text), tag, exclude_id))
    }
}

impl WebSocketHub {
    fn broadcast_inner(
        &self,
        room: &str,
        opcode: u8,
        payload: &[u8],
        text_opt: Option<&str>,
        tag_filter: Option<&str>,
        exclude_id: Option<u64>,
    ) -> (usize, usize) {
        let mut frame = Vec::with_capacity(payload.len() + 10);
        encode_server_frame(opcode, payload, &mut frame);
        let mut rooms = self.rooms.lock().unwrap_or_else(|e| e.into_inner());
        let Some(list) = rooms.get_mut(room) else {
            return (0, 0);
        };
        let mut sent = 0usize;
        let mut dropped = 0usize;
        list.retain(|m| {
            if exclude_id.is_some_and(|ex| ex == m.conn_id) {
                return true;
            }
            if let Some(req_tag) = tag_filter {
                if !m.tags.iter().any(|t| t == req_tag) {
                    return true;
                }
            }
            match &m.target {
                #[cfg(unix)]
                HubTarget::Direct(handle) => {
                    if handle.write_raw(&frame) >= 0 {
                        sent += 1;
                        true
                    } else {
                        dropped += 1;
                        false
                    }
                }
                #[cfg(feature = "ws")]
                HubTarget::Channel(tx) => {
                    let msg = match text_opt {
                        Some(t) => axum::extract::ws::Message::Text(t.into()),
                        None => axum::extract::ws::Message::Binary(Bytes::copy_from_slice(payload)),
                    };
                    if tx.try_send(msg).is_ok() {
                        sent += 1;
                        true
                    } else {
                        dropped += 1;
                        false
                    }
                }
            }
        });
        if list.is_empty() {
            rooms.remove(room);
        }
        (sent, dropped)
    }
}
