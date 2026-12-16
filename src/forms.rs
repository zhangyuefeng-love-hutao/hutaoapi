use std::borrow::Cow;
use std::io::{self, BufReader, Cursor, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use axum::body::{to_bytes, Body, Bytes};
use axum::http::StatusCode;
use futures_util::{stream, Stream};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::bridge::Headers;

const DISK_WRITE_BUFFER: usize = 128 * 1024;
const DISK_READ_BUFFER: usize = 64 * 1024;
const MULTIPART_POLL_BYTES: usize = 64 * 1024;
const DIRECT_DISK_PERMIT_FLOOR: usize = 16 * 1024;
const LARGE_DISK_READ_THRESHOLD: usize = 256 * 1024;
const MAX_CONCURRENT_LARGE_DISK_READS: usize = 12;

struct LargeReadGate {
    in_flight: Mutex<usize>,
    ready: std::sync::Condvar,
}

struct LargeReadPermit(&'static LargeReadGate);

impl Drop for LargeReadPermit {
    fn drop(&mut self) {
        let mut count = self
            .0
            .in_flight
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *count = count.saturating_sub(1);
        self.0.ready.notify_one();
    }
}

fn large_read_gate() -> &'static LargeReadGate {
    static GATE: std::sync::OnceLock<LargeReadGate> = std::sync::OnceLock::new();
    GATE.get_or_init(|| LargeReadGate {
        in_flight: Mutex::new(0),
        ready: std::sync::Condvar::new(),
    })
}

fn try_acquire_large_read_permit() -> Option<LargeReadPermit> {
    let gate = large_read_gate();
    let mut count = gate
        .in_flight
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    if *count < MAX_CONCURRENT_LARGE_DISK_READS {
        *count += 1;
        Some(LargeReadPermit(gate))
    } else {
        None
    }
}

fn acquire_large_read_permit() -> LargeReadPermit {
    let gate = large_read_gate();
    let mut count = gate
        .in_flight
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    while *count >= MAX_CONCURRENT_LARGE_DISK_READS {
        count = gate
            .ready
            .wait(count)
            .unwrap_or_else(|poison| poison.into_inner());
    }
    *count += 1;
    LargeReadPermit(gate)
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn maybe_trim_glibc_heap() {
    use std::time::{SystemTime, UNIX_EPOCH};
    static LAST_TRIM_MS: AtomicU64 = AtomicU64::new(0);
    extern "C" {
        fn malloc_trim(pad: libc::size_t) -> libc::c_int;
    }
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let interval_ms = if MP_ACTIVE_PARSERS.load(Ordering::Relaxed) == 0 {
        250
    } else {
        2000
    };
    let prev = LAST_TRIM_MS.load(Ordering::Relaxed);
    if now_ms.saturating_sub(prev) >= interval_ms
        && LAST_TRIM_MS
            .compare_exchange(prev, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        unsafe {
            malloc_trim(0);
        }
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
#[inline]
fn maybe_trim_glibc_heap() {}

// Lock-free multipart phase counters for memory/I/O attribution.
static MP_ACTIVE_PARSERS: AtomicU64 = AtomicU64::new(0);
static MP_MEMORY_STAGED_BYTES: AtomicU64 = AtomicU64::new(0);
static MP_PEAK_MEMORY_STAGED_BYTES: AtomicU64 = AtomicU64::new(0);
static MP_DISK_SPOOLED_FILES: AtomicU64 = AtomicU64::new(0);
static MP_DIRECT_DISK_FILES: AtomicU64 = AtomicU64::new(0);
static MP_DISK_BYTES_WRITTEN: AtomicU64 = AtomicU64::new(0);
static MP_INPUT_FRAMES: AtomicU64 = AtomicU64::new(0);

#[inline]
fn record_staged_add(delta: usize) {
    if delta == 0 {
        return;
    }
    let current = MP_MEMORY_STAGED_BYTES.fetch_add(delta as u64, Ordering::Relaxed) + delta as u64;
    let mut peak = MP_PEAK_MEMORY_STAGED_BYTES.load(Ordering::Relaxed);
    while current > peak {
        match MP_PEAK_MEMORY_STAGED_BYTES.compare_exchange_weak(
            peak,
            current,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(actual) => peak = actual,
        }
    }
}

#[inline]
fn record_staged_sub(delta: usize) {
    if delta > 0 {
        let mut current = MP_MEMORY_STAGED_BYTES.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(delta as u64);
            match MP_MEMORY_STAGED_BYTES.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
    }
}

#[pyfunction]
pub fn multipart_stats<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    d.set_item("active_parsers", MP_ACTIVE_PARSERS.load(Ordering::Relaxed))?;
    d.set_item("memory_staged_bytes", MP_MEMORY_STAGED_BYTES.load(Ordering::Relaxed))?;
    d.set_item(
        "peak_memory_staged_bytes",
        MP_PEAK_MEMORY_STAGED_BYTES.load(Ordering::Relaxed),
    )?;
    d.set_item("disk_spooled_files", MP_DISK_SPOOLED_FILES.load(Ordering::Relaxed))?;
    d.set_item("direct_disk_files", MP_DIRECT_DISK_FILES.load(Ordering::Relaxed))?;
    d.set_item("disk_bytes_written", MP_DISK_BYTES_WRITTEN.load(Ordering::Relaxed))?;
    d.set_item("input_frames", MP_INPUT_FRAMES.load(Ordering::Relaxed))?;
    Ok(d)
}

#[pyfunction]
pub fn reset_multipart_stats() {
    MP_PEAK_MEMORY_STAGED_BYTES.store(
        MP_MEMORY_STAGED_BYTES.load(Ordering::Relaxed),
        Ordering::Relaxed,
    );
    MP_DISK_SPOOLED_FILES.store(0, Ordering::Relaxed);
    MP_DIRECT_DISK_FILES.store(0, Ordering::Relaxed);
    MP_DISK_BYTES_WRITTEN.store(0, Ordering::Relaxed);
    MP_INPUT_FRAMES.store(0, Ordering::Relaxed);
}

struct ActiveParserGuard;
impl ActiveParserGuard {
    fn enter() -> Self {
        MP_ACTIVE_PARSERS.fetch_add(1, Ordering::Relaxed);
        Self
    }
}
impl Drop for ActiveParserGuard {
    fn drop(&mut self) {
        MP_ACTIVE_PARSERS.fetch_sub(1, Ordering::Relaxed);
    }
}

fn multipart_stream(body: Body) -> impl Stream<Item = Result<Bytes, axum::Error>> {
    let mut stream = body.into_data_stream();
    let mut retained = Bytes::new();
    let mut remaining = MULTIPART_POLL_BYTES;
    stream::poll_fn(move |cx| {
        // Multer drains every immediately available frame before parsing the field.
        if remaining == 0 {
            remaining = MULTIPART_POLL_BYTES;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if retained.is_empty() {
            match Pin::new(&mut stream).poll_next(cx) {
                Poll::Ready(Some(Ok(frame))) => {
                    MP_INPUT_FRAMES.fetch_add(1, Ordering::Relaxed);
                    retained = frame;
                }
                Poll::Pending => {
                    remaining = MULTIPART_POLL_BYTES;
                    return Poll::Pending;
                }
                other => return other,
            }
        }
        let length = remaining.min(retained.len());
        remaining -= length;
        Poll::Ready(Some(Ok(retained.split_to(length))))
    })
}

pub fn pairs(raw: &str) -> impl Iterator<Item = (Cow<'_, str>, Cow<'_, str>)> {
    raw.split('&').filter(|part| !part.is_empty()).map(|part| {
        let (key, value) = part.split_once('=').unwrap_or((part, ""));
        (decode_query_component(key), decode_query_component(value))
    })
}

pub fn decode_path(value: &str) -> Cow<'_, str> {
    decode_raw(value, false)
}

pub(crate) fn decode_query_component(value: &str) -> Cow<'_, str> {
    decode_raw(value, true)
}

fn decode_raw(value: &str, plus: bool) -> Cow<'_, str> {
    if !value
        .as_bytes()
        .iter()
        .any(|byte| *byte == b'%' || (plus && *byte == b'+'))
    {
        return Cow::Borrowed(value);
    }
    let mut output = Vec::with_capacity(value.len());
    let mut input = value.as_bytes().iter().copied().peekable();
    while let Some(byte) = input.next() {
        match byte {
            b'+' if plus => output.push(b' '),
            b'%' => {
                let mut hex = input.clone();
                let decoded = hex
                    .next()
                    .and_then(|n| char::from(n).to_digit(16))
                    .zip(hex.next().and_then(|n| char::from(n).to_digit(16)));
                if let Some((a, b)) = decoded {
                    output.push(((a << 4) | b) as u8);
                    input = hex;
                } else {
                    output.push(byte);
                }
            }
            _ => output.push(byte),
        }
    }
    Cow::Owned(String::from_utf8_lossy(&output).into_owned())
}

struct DiskSpool {
    reader: BufReader<std::fs::File>,
    temp_path: tempfile::TempPath,
    pos: u64,
}

enum Spool {
    Memory {
        cursor: Cursor<Vec<u8>>,
        staged_bytes: usize,
        _reservation: Option<OwnedSemaphorePermit>,
    },
    Disk(DiskSpool),
}

impl Drop for Spool {
    fn drop(&mut self) {
        if let Spool::Memory { staged_bytes, .. } = self {
            record_staged_sub(*staged_bytes);
            *staged_bytes = 0;
        }
    }
}

/// Reusable fixed-capacity blocking writer that batches writes into 128 KiB
/// syscalls, lazily creates the temp file on first flush, and avoids per-chunk
/// `Vec` allocations and excess `spawn_blocking` thread hops.
struct StreamingDiskWriter {
    file: Option<(std::fs::File, tempfile::TempPath)>,
    buf: Vec<u8>,
}

impl StreamingDiskWriter {
    fn new_lazy() -> Self {
        Self {
            file: None,
            buf: Vec::with_capacity(DISK_WRITE_BUFFER),
        }
    }

    async fn create(mut initial: Vec<u8>) -> io::Result<Self> {
        if initial.is_empty() {
            return Ok(Self::new_lazy());
        }
        if initial.len() < DISK_WRITE_BUFFER {
            initial.reserve(DISK_WRITE_BUFFER - initial.len());
            return Ok(Self {
                file: None,
                buf: initial,
            });
        }
        let initial_len = initial.len();
        let (file, temp_path) = tokio::task::spawn_blocking(move || {
            let named = tempfile::NamedTempFile::new()?;
            let (mut file, temp_path) = named.into_parts();
            file.write_all(&initial)?;
            drop(initial);
            Ok::<_, io::Error>((file, temp_path))
        })
        .await
        .map_err(|_| io::Error::other("Disk spool task failed"))??;
        MP_DISK_BYTES_WRITTEN.fetch_add(initial_len as u64, Ordering::Relaxed);
        Ok(Self {
            file: Some((file, temp_path)),
            buf: Vec::with_capacity(DISK_WRITE_BUFFER),
        })
    }

    async fn flush_buf(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let existing = self.file.take();
        let mut buf = std::mem::take(&mut self.buf);
        let written = buf.len() as u64;
        let ((file, temp_path), buf) = tokio::task::spawn_blocking(move || {
            let (mut file, temp_path) = match existing {
                Some(pair) => pair,
                None => tempfile::NamedTempFile::new()?.into_parts(),
            };
            file.write_all(&buf)?;
            buf.clear();
            Ok::<_, io::Error>(((file, temp_path), buf))
        })
        .await
        .map_err(|_| io::Error::other("Disk write task failed"))??;
        MP_DISK_BYTES_WRITTEN.fetch_add(written, Ordering::Relaxed);
        self.file = Some((file, temp_path));
        self.buf = buf;
        Ok(())
    }

    async fn write_chunk(&mut self, mut chunk: &[u8]) -> io::Result<()> {
        while !chunk.is_empty() {
            let space = DISK_WRITE_BUFFER.saturating_sub(self.buf.len());
            if chunk.len() < space {
                self.buf.extend_from_slice(chunk);
                return Ok(());
            }
            if space > 0 {
                self.buf.extend_from_slice(&chunk[..space]);
                chunk = &chunk[space..];
            }
            self.flush_buf().await?;
        }
        Ok(())
    }

    async fn finish(mut self) -> io::Result<DiskSpool> {
        let buf = std::mem::take(&mut self.buf);
        let existing = self.file.take();
        if buf.is_empty() {
            if let Some((mut file, temp_path)) = existing {
                file.seek(SeekFrom::Start(0))?;
                return Ok(DiskSpool {
                    reader: BufReader::with_capacity(DISK_READ_BUFFER, file),
                    temp_path,
                    pos: 0,
                });
            }
        }
        let written = buf.len() as u64;
        let (file, temp_path) = tokio::task::spawn_blocking(move || {
            let (mut file, temp_path) = match existing {
                Some(pair) => pair,
                None => tempfile::NamedTempFile::new()?.into_parts(),
            };
            if !buf.is_empty() {
                file.write_all(&buf)?;
            }
            file.seek(SeekFrom::Start(0))?;
            Ok::<_, io::Error>((file, temp_path))
        })
        .await
        .map_err(|_| io::Error::other("Disk finish task failed"))??;
        if written > 0 {
            MP_DISK_BYTES_WRITTEN.fetch_add(written, Ordering::Relaxed);
        }
        Ok(DiskSpool {
            reader: BufReader::with_capacity(DISK_READ_BUFFER, file),
            temp_path,
            pos: 0,
        })
    }
}

#[derive(Clone)]
#[pyclass(frozen)]
pub struct Upload {
    #[pyo3(get)]
    filename: String,
    #[pyo3(get)]
    content_type: Option<String>,
    #[pyo3(get)]
    headers: Headers,
    threshold: usize,
    storage: Arc<Mutex<Option<(Spool, u64)>>>,
}

impl Upload {
    fn with_storage<T>(
        &self,
        op: impl FnOnce(&mut Spool, &mut u64) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut storage = self
            .storage
            .lock()
            .map_err(|_| io::Error::other("Upload lock poisoned"))?;
        let (data, size) = storage
            .as_mut()
            .ok_or_else(|| io::Error::other("Upload is closed"))?;
        op(data, size)
    }

    pub fn is_rolled(&self) -> bool {
        self.storage
            .lock()
            .ok()
            .and_then(|guard| guard.as_ref().map(|(data, _)| matches!(data, Spool::Disk(_))))
            .unwrap_or(false)
    }

    pub fn close_with_py(&self, py: Python<'_>) {
        let taken = self.storage.lock().ok().and_then(|mut storage| storage.take());
        if matches!(taken, Some((Spool::Disk(_), _))) {
            py.detach(move || {
                drop(taken);
                maybe_trim_glibc_heap();
            });
        }
    }
}

#[pymethods]
impl Upload {
    #[getter]
    fn size(&self) -> PyResult<u64> {
        Ok(self.with_storage(|_, size| Ok(*size))?)
    }

    #[getter]
    fn rolled(&self) -> PyResult<bool> {
        Ok(self.with_storage(|data, _| Ok(matches!(data, Spool::Disk(_))))?)
    }

    fn readable(&self) -> bool {
        true
    }

    fn seekable(&self) -> bool {
        true
    }

    fn tell(&self) -> PyResult<u64> {
        Ok(self.with_storage(|data, _| match data {
            Spool::Memory { cursor, .. } => Ok(cursor.position()),
            Spool::Disk(disk) => Ok(disk.pos),
        })?)
    }

    /// Save uploaded file to `path` with zero extra copy when already spooled to disk
    /// (uses O(1) hard link on same filesystem, falling back to kernel-accelerated copy).
    fn save_to(&self, py: Python<'_>, path: PathBuf) -> PyResult<u64> {
        Ok(py.detach(move || {
            self.with_storage(|data, size| {
                let total = *size;
                match data {
                    Spool::Memory { cursor, .. } => {
                        std::fs::write(&path, cursor.get_ref())?;
                        Ok(total)
                    }
                    Spool::Disk(disk) => {
                        if path.exists() {
                            let _ = std::fs::remove_file(&path);
                        }
                        if std::fs::hard_link(&disk.temp_path, &path).is_ok() {
                            return Ok(total);
                        }
                        std::fs::copy(&disk.temp_path, &path)?;
                        Ok(total)
                    }
                }
            })
        })?)
    }

    #[pyo3(signature = (size=-1))]
    fn read<'py>(&self, py: Python<'py>, size: i64) -> PyResult<Bound<'py, PyBytes>> {
        // Fast path: in-memory uploads copy directly into PyBytes without GIL detach or extra Vec allocation.
        let disk_limit: usize;
        {
            let mut storage = self
                .storage
                .lock()
                .map_err(|_| io::Error::other("Upload lock poisoned"))?;
            let (data, total_size) = storage
                .as_mut()
                .ok_or_else(|| io::Error::other("Upload is closed"))?;
            match data {
                Spool::Memory { cursor, .. } => {
                    let len = cursor.get_ref().len();
                    let pos = (cursor.position() as usize).min(len);
                    let end = if size < 0 {
                        len
                    } else {
                        pos.saturating_add(size as usize).min(len)
                    };
                    cursor.set_position(end as u64);
                    return Ok(PyBytes::new(py, &cursor.get_ref()[pos..end]));
                }
                Spool::Disk(disk) => {
                    let pos = disk.pos;
                    let remaining = (*total_size).saturating_sub(pos);
                    let limit = if size < 0 {
                        remaining
                    } else {
                        remaining.min(size as u64)
                    };
                    if limit == 0 {
                        return Ok(PyBytes::new(py, b""));
                    }
                    disk_limit = (limit as usize).min(64 * 1024 * 1024);
                }
            }
        }
        // Pace concurrent large disk-file reads so 64-way bursts do not allocate
        // dozens of multi-megabyte PyBytes buffers simultaneously before I/O completes.
        let _large_permit = if disk_limit >= LARGE_DISK_READ_THRESHOLD {
            Some(
                try_acquire_large_read_permit()
                    .unwrap_or_else(|| py.detach(acquire_large_read_permit)),
            )
        } else {
            None
        };
        // Zero-copy disk read: allocate PyBytes once under GIL, then fill directly while GIL is detached.
        // Eliminates the 2x transient memory spike (Rust Vec + Python PyBytes) at high upload concurrency.
        struct SendPtr(*mut u8);
        unsafe impl Send for SendPtr {}

        let raw_obj = unsafe {
            pyo3::ffi::PyBytes_FromStringAndSize(std::ptr::null(), disk_limit as pyo3::ffi::Py_ssize_t)
        };
        if raw_obj.is_null() {
            return Err(PyErr::fetch(py));
        }
        let buf_ptr = SendPtr(unsafe { pyo3::ffi::PyBytes_AsString(raw_obj) as *mut u8 });
        let read_res = py.detach(move || {
            let ptr = buf_ptr;
            self.with_storage(|data, _| {
                let dst = unsafe { std::slice::from_raw_parts_mut(ptr.0, disk_limit) };
                let mut filled = 0usize;
                match data {
                    Spool::Memory { cursor, .. } => {
                        let len = cursor.get_ref().len();
                        let pos = (cursor.position() as usize).min(len);
                        let end = pos.saturating_add(disk_limit).min(len);
                        let n = end - pos;
                        dst[..n].copy_from_slice(&cursor.get_ref()[pos..end]);
                        cursor.set_position(end as u64);
                        return Ok(n);
                    }
                    Spool::Disk(disk) => {
                        while filled < disk_limit {
                            match disk.reader.read(&mut dst[filled..]) {
                                Ok(0) => break,
                                Ok(n) => filled += n,
                                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                                Err(err) => {
                                    disk.pos += filled as u64;
                                    return Err(err);
                                }
                            }
                        }
                        disk.pos += filled as u64;
                    }
                }
                Ok(filled)
            })
        });
        match read_res {
            Ok(filled) if filled == disk_limit => {
                Ok(unsafe { Bound::from_owned_ptr(py, raw_obj).cast_into_unchecked::<PyBytes>() })
            }
            Ok(filled) => {
                let out = unsafe {
                    let slice = std::slice::from_raw_parts(
                        pyo3::ffi::PyBytes_AsString(raw_obj) as *const u8,
                        filled,
                    );
                    PyBytes::new(py, slice)
                };
                unsafe { pyo3::ffi::Py_DECREF(raw_obj) };
                Ok(out)
            }
            Err(err) => {
                unsafe { pyo3::ffi::Py_DECREF(raw_obj) };
                Err(err.into())
            }
        }
    }

    fn write(&self, py: Python<'_>, bytes: &[u8]) -> PyResult<usize> {
        // Keep small in-memory writes on the fast path without GIL churn when not rolling to disk.
        {
            let mut storage = self
                .storage
                .lock()
                .map_err(|_| io::Error::other("Upload lock poisoned"))?;
            let (data, size) = storage
                .as_mut()
                .ok_or_else(|| io::Error::other("Upload is closed"))?;
            if let Spool::Memory {
                cursor: memory,
                staged_bytes,
                ..
            } = data
            {
                let position = memory.position();
                if position.saturating_add(bytes.len() as u64) <= self.threshold as u64 {
                    let prev_len = memory.get_ref().len();
                    let count = Write::write(memory, bytes)?;
                    let new_len = memory.get_ref().len();
                    if new_len > prev_len {
                        let diff = new_len - prev_len;
                        *staged_bytes += diff;
                        record_staged_add(diff);
                    }
                    *size = (*size).max(memory.position());
                    return Ok(count);
                }
            }
        }
        Ok(py.detach(|| {
            self.with_storage(|data, size| {
                if let Spool::Memory {
                    cursor: memory,
                    staged_bytes,
                    ..
                } = data
                {
                    let position = memory.position();
                    if position.saturating_add(bytes.len() as u64) > self.threshold as u64 {
                        let named = tempfile::NamedTempFile::new()?;
                        let (mut file, temp_path) = named.into_parts();
                        file.write_all(memory.get_ref())?;
                        file.seek(SeekFrom::Start(position))?;
                        record_staged_sub(*staged_bytes);
                        *staged_bytes = 0;
                        *data = Spool::Disk(DiskSpool {
                            reader: BufReader::with_capacity(DISK_READ_BUFFER, file),
                            temp_path,
                            pos: position,
                        });
                    }
                }
                let (count, position) = match data {
                    Spool::Memory {
                        cursor,
                        staged_bytes,
                        ..
                    } => {
                        let prev = cursor.get_ref().len();
                        let count = Write::write(cursor, bytes)?;
                        let new_len = cursor.get_ref().len();
                        if new_len > prev {
                            let diff = new_len - prev;
                            *staged_bytes += diff;
                            record_staged_add(diff);
                        }
                        (count, cursor.position())
                    }
                    Spool::Disk(disk) => {
                        let pos = disk.pos;
                        disk.reader.seek(SeekFrom::Start(pos))?;
                        let file = disk.reader.get_mut();
                        let count = file.write(bytes)?;
                        let new_pos = pos + count as u64;
                        disk.pos = new_pos;
                        (count, new_pos)
                    }
                };
                *size = (*size).max(position);
                Ok(count)
            })
        })?)
    }

    #[pyo3(signature = (offset, whence=0))]
    fn seek(&self, py: Python<'_>, offset: i64, whence: u8) -> PyResult<u64> {
        let seek = match whence {
            0 if offset >= 0 => SeekFrom::Start(offset as u64),
            1 => SeekFrom::Current(offset),
            2 => SeekFrom::End(offset),
            _ => {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "Invalid seek offset or origin",
                ))
            }
        };
        // Fast path: in-memory cursor seek never needs GIL detach.
        {
            let mut storage = self
                .storage
                .lock()
                .map_err(|_| io::Error::other("Upload lock poisoned"))?;
            let (data, _) = storage
                .as_mut()
                .ok_or_else(|| io::Error::other("Upload is closed"))?;
            if let Spool::Memory { cursor, .. } = data {
                return Ok(cursor.seek(seek)?);
            }
        }
        Ok(py.detach(|| {
            self.with_storage(|data, size| match data {
                Spool::Memory { cursor, .. } => cursor.seek(seek),
                Spool::Disk(disk) => {
                    let reader = &mut disk.reader;
                    // Validate target before BufReader::seek so a failed seek never
                    // discards the read buffer or desynchronizes the underlying fd.
                    let target = match seek {
                        SeekFrom::Start(pos) => Some(pos),
                        SeekFrom::Current(delta) => disk.pos.checked_add_signed(delta),
                        SeekFrom::End(delta) => (*size).checked_add_signed(delta),
                    };
                    match target {
                        Some(pos) if pos <= i64::MAX as u64 => {
                            let new_pos = reader.seek(seek)?;
                            disk.pos = new_pos;
                            Ok(new_pos)
                        }
                        _ => Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "Invalid seek offset or origin",
                        )),
                    }
                }
            })
        })?)
    }

    pub fn close(&self, py: Python<'_>) {
        self.close_with_py(py);
    }
}

#[derive(Default)]
pub struct FormData {
    pub fields: Vec<(String, String)>,
    pub files: Vec<(String, Upload)>,
}

fn reserve_staging(
    budget: Option<&Arc<Semaphore>>,
    held: &mut Option<OwnedSemaphorePermit>,
    bytes: usize,
) -> bool {
    let Some(budget) = budget.filter(|_| bytes > 0) else {
        return true;
    };
    let Ok(bytes) = u32::try_from(bytes) else {
        return false;
    };
    let Ok(permit) = Arc::clone(budget).try_acquire_many_owned(bytes) else {
        return false;
    };
    if let Some(held) = held {
        held.merge(permit);
    } else {
        *held = Some(permit);
    }
    true
}

fn parse_error(error: multer::Error) -> StatusCode {
    match error {
        multer::Error::StreamSizeExceeded { .. } | multer::Error::FieldSizeExceeded { .. } => {
            StatusCode::PAYLOAD_TOO_LARGE
        }
        _ => StatusCode::BAD_REQUEST,
    }
}

pub async fn parse(
    body: Body,
    content_type: &str,
    maximum: usize,
    threshold: usize,
    staging_budget: Option<&Arc<Semaphore>>,
) -> Result<FormData, StatusCode> {
    let _active_guard = ActiveParserGuard::enter();
    let mut output = FormData::default();
    if content_type.split(';').next().is_some_and(|kind| {
        kind.trim()
            .eq_ignore_ascii_case("application/x-www-form-urlencoded")
    }) {
        let bytes = to_bytes(body, maximum.min(8 * 1024 * 1024))
            .await
            .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
        output.fields = pairs(&String::from_utf8_lossy(&bytes))
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
        return Ok(output);
    }
    let prefer_direct_disk = threshold == 0
        || staging_budget
            .is_some_and(|b| b.available_permits() < DIRECT_DISK_PERMIT_FLOOR.min(threshold));

    let boundary = multer::parse_boundary(content_type).map_err(parse_error)?;
    if boundary.is_empty() || boundary.len() > 200 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let limits = multer::Constraints::new()
        .size_limit(multer::SizeLimit::new().whole_stream(maximum as u64));
    let mut parser = multer::Multipart::with_constraints(multipart_stream(body), boundary, limits);
    let mut text_total = 0usize;
    let mut buffered_files = 0usize;
    while let Some(mut field) = parser.next_field().await.map_err(parse_error)? {
        if output.fields.len() + output.files.len() >= 1024 {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        let name = field.name().ok_or(StatusCode::BAD_REQUEST)?.to_owned();
        let filename = field.file_name().map(str::to_owned);
        let mut memory: Vec<u8> = Vec::new();
        let mut staged_for_field: usize = 0;
        let mut reservation = None;
        let mut disk: Option<StreamingDiskWriter> = None;
        let mut length = 0u64;

        // Direct-to-disk fast path for known-large file uploads avoids temporary RAM buildup.
        if filename.is_some() && prefer_direct_disk {
            MP_DIRECT_DISK_FILES.fetch_add(1, Ordering::Relaxed);
            MP_DISK_SPOOLED_FILES.fetch_add(1, Ordering::Relaxed);
            disk = Some(StreamingDiskWriter::new_lazy());
        }

        let parse_field_res: Result<(), StatusCode> = async {
            while let Some(chunk) = field.chunk().await.map_err(parse_error)? {
                length += chunk.len() as u64;
                if filename.is_none() {
                    text_total += chunk.len();
                    if length > 1024 * 1024 || text_total > 8 * 1024 * 1024 {
                        return Err(StatusCode::PAYLOAD_TOO_LARGE);
                    }
                    memory.extend_from_slice(&chunk);
                    continue;
                }
                if disk.is_none()
                    && (length.saturating_add(buffered_files as u64) > threshold as u64
                        || !reserve_staging(staging_budget, &mut reservation, chunk.len()))
                {
                    let initial = std::mem::take(&mut memory);
                    record_staged_sub(staged_for_field);
                    staged_for_field = 0;
                    reservation = None;
                    let writer = StreamingDiskWriter::create(initial)
                        .await
                        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                    MP_DISK_SPOOLED_FILES.fetch_add(1, Ordering::Relaxed);
                    disk = Some(writer);
                }
                if let Some(writer) = &mut disk {
                    writer
                        .write_chunk(&chunk)
                        .await
                        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                } else {
                    // Geometric growth (capped cleanly by threshold) instead of O(N^2) per-chunk reserve_exact.
                    memory.extend_from_slice(&chunk);
                    staged_for_field += chunk.len();
                    record_staged_add(chunk.len());
                }
            }
            Ok(())
        }
        .await;

        if let Err(code) = parse_field_res {
            record_staged_sub(staged_for_field);
            return Err(code);
        }

        if let Some(filename) = filename {
            let data = if let Some(writer) = disk {
                let spool = writer
                    .finish()
                    .await
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                Spool::Disk(spool)
            } else {
                memory.shrink_to_fit();
                buffered_files += memory.len();
                Spool::Memory {
                    cursor: Cursor::new(memory),
                    staged_bytes: staged_for_field,
                    _reservation: reservation,
                }
            };
            output.files.push((
                name,
                Upload {
                    filename,
                    threshold,
                    content_type: field.content_type().map(ToString::to_string),
                    headers: field
                        .headers()
                        .iter()
                        .map(|(name, value)| {
                            (
                                name.to_string(),
                                value.as_bytes().iter().copied().map(char::from).collect(),
                            )
                        })
                        .collect(),
                    storage: Arc::new(Mutex::new(Some((data, length)))),
                },
            ));
        } else {
            output
                .fields
                .push((name, String::from_utf8_lossy(&memory).into_owned()));
        }
    }
    Ok(output)
}
