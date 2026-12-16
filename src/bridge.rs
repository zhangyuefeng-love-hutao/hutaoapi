use std::collections::VecDeque;
use std::io;
#[cfg(not(target_os = "linux"))]
use std::io::Write;
#[cfg(all(unix, not(target_os = "linux")))]
use std::io::Read;
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(target_os = "linux")]
use std::os::fd::{FromRawFd, OwnedFd};
#[cfg(all(unix, not(target_os = "linux")))]
use std::os::unix::net::UnixStream;
#[cfg(not(unix))]
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;
#[cfg(not(unix))]
use std::sync::{Arc, Condvar};
use std::sync::{Mutex, OnceLock};
#[cfg(not(unix))]
use std::thread;

use axum::body::Bytes;
use axum::http::request::Parts;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyTuple};
use tokio::sync::oneshot;

use crate::binding::QueryParameters;
use crate::execution::JobExecution;
use crate::files::{file_source, FileReply};
use crate::forms::{FormData, Upload};
use crate::json_fast::encode_py_to_bytes;
#[cfg(feature = "ws")]
use crate::transport::{socket_channel, SocketChannel, SocketTransport};
use crate::transport::{stream_channel, Stream, StreamWriter};

pub type Headers = Vec<(String, String)>;

pub enum ReplyBody {
    Buffered(Bytes),
    Streaming(Stream),
}

pub enum HandlerResponse {
    Http(u16, Option<String>, ReplyBody, Option<Headers>),
    AsgiHttp(u16, axum::http::HeaderMap, ReplyBody),
    #[cfg(feature = "ws")]
    WebSocket(SocketTransport),
    #[cfg(all(unix, feature = "ws"))]
    DirectWebSocket(crate::ws_direct::DirectHandover),
    #[cfg(not(feature = "ws"))]
    #[allow(dead_code)]
    WebSocket(()),
    File(Box<FileReply>),
}

// Only the allocation is reused. PyO3 drops all request fields on deallocation.
#[pyclass(freelist = 64)]
pub struct Job {
    #[pyo3(get)]
    pub route: usize,
    pub peer: Option<std::net::SocketAddr>,
    pub parts: Parts,
    pub path_parameters: Vec<(String, String)>,
    pub(crate) query_parameters: OnceLock<QueryParameters>,
    pub body: Bytes,
    pub form: Option<Box<FormData>>,
    pub(crate) validated_body: Option<Box<crate::route_plan::ValidatedBody>>,
    pub(crate) verified_auth: Option<Box<crate::plugins::VerifiedAuth>>,
    pub(crate) direct_ws: bool,
    #[allow(dead_code)]
    pub(crate) ws_max_message: usize,
    pub reply: Option<oneshot::Sender<HandlerResponse>>,
    pub(crate) execution: Option<Box<JobExecution>>,
}

impl Job {
    fn mark_dequeued(&self) {
        if let Some((metrics, start)) = self.execution.as_ref().and_then(|job| job.queue.as_ref()) {
            metrics.bridge.record(start.elapsed().as_micros() as u64);
        }
    }

    fn query_parameters(&self) -> impl DoubleEndedIterator<Item = (&str, &str)> {
        let query = self.parts.uri.query().unwrap_or_default();
        self.query_parameters.get_or_init(|| QueryParameters::new(query)).iter(query)
    }

    pub fn last_scalar(&self, path: bool, name: &str) -> Option<&str> {
        if path {
            self.path_parameters
                .iter()
                .rfind(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        } else {
            self.query_parameters().rfind(|(key, _)| *key == name).map(|(_, value)| value)
        }
    }
}

// Borrow large immutable Python buffers until Hyper releases the last chunk.
// Small replies are cheaper to copy than to box and defer the Python decref.
fn response_bytes(body: &Bound<'_, PyBytes>) -> Bytes {
    if body.as_bytes().len() < 4096 {
        Bytes::copy_from_slice(body.as_bytes())
    } else {
        Bytes::from_owner(pyo3::pybacked::PyBackedBytes::from(body.clone()))
    }
}

#[pymethods]
impl Job {
    fn parameter_scalar(&self, source: &str, name: &str) -> Option<&str> {
        self.last_scalar(source == "path", name)
    }

    fn bind_scalar_arguments<'py>(
        &self,
        py: Python<'py>,
        plan: &crate::binding::ScalarBindings,
    ) -> PyResult<Bound<'py, PyDict>> {
        plan.bind(py, self)
    }

    fn parameter_values(&self, source: &str, name: &str) -> Vec<String> {
        match source {
            "path" => self
                .path_parameters
                .iter()
                .filter(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
                .collect(),
            "query" => self
                .query_parameters()
                .filter(|(key, _)| *key == name)
                .map(|(_, value)| value.to_owned())
                .collect(),
            "header" => self
                .parts
                .headers
                .get_all(name)
                .iter()
                .map(|value| value.as_bytes().iter().copied().map(char::from).collect())
                .collect(),
            "cookie" => self
                .parts
                .headers
                .get_all(axum::http::header::COOKIE)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .flat_map(|value| value.split(';'))
                .filter_map(|part| part.trim().split_once('='))
                .filter(|(key, _)| *key == name)
                .map(|(_, value)| value.trim().trim_matches('"').to_owned())
                .collect(),
            "form" => self
                .form
                .as_deref()
                .into_iter()
                .flat_map(|form| &form.fields)
                .filter(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
                .collect(),
            _ => Vec::new(),
        }
    }

    fn uploaded_files(&self, name: &str) -> Vec<Upload> {
        self.form
            .as_deref()
            .into_iter()
            .flat_map(|form| &form.files)
            .filter(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
            .collect()
    }

    fn form_items(&self, py: Python<'_>) -> PyResult<Option<Vec<(String, Py<PyAny>)>>> {
        let Some(form) = self.form.as_deref() else {
            return Ok(None);
        };
        let mut items = Vec::with_capacity(form.fields.len() + form.files.len());
        for (key, value) in &form.fields {
            items.push((key.clone(), value.into_pyobject(py)?.into_any().unbind()));
        }
        for (key, upload) in &form.files {
            items.push((key.clone(), Py::new(py, upload.clone())?.into_any()));
        }
        Ok(Some(items))
    }

    fn has_rolled_files(&self) -> bool {
        self.form
            .as_deref()
            .is_some_and(|form| form.files.iter().any(|(_, upload)| upload.is_rolled()))
    }

    fn close_files(&self, py: Python<'_>) {
        if let Some(form) = &self.form {
            for (_, upload) in &form.files {
                upload.close_with_py(py);
            }
        }
    }
    #[pyo3(signature = (path, status, media_type, filename, disposition, headers))]
    fn send_file(
        &mut self,
        path: &Bound<'_, PyAny>,
        status: u16,
        media_type: Option<String>,
        filename: Option<String>,
        disposition: String,
        headers: Headers,
    ) -> PyResult<()> {
        let (path, opened) = file_source(path)?;
        let mut file = FileReply {
            path,
            opened,
            status,
            media_type,
            filename,
            disposition,
            headers,
            head: false,
            range: None,
            if_none_match: None,
            if_modified_since: None,
            if_range: None,
        };
        file.request_headers(&self.parts.method, &self.parts.headers);
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(HandlerResponse::File(Box::new(file)));
        }
        Ok(())
    }
    fn metadata(&self) -> (&str, &str, &str) {
        (
            self.parts.method.as_str(),
            self.parts.uri.path(),
            self.parts.uri.query().unwrap_or_default(),
        )
    }

    fn path_params<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let result = PyDict::new(py);
        for (key, value) in &self.path_parameters {
            result.set_item(key, value)?;
        }
        Ok(result)
    }

    fn headers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        let headers = self
            .parts
            .headers
            .iter()
            .map(|(key, value)| (key.as_str(), PyBytes::new(py, value.as_bytes())))
            .collect::<Vec<_>>();
        PyTuple::new(py, headers)
    }

    fn header_get(&self, name: &str) -> Option<String> {
        self.parts
            .headers
            .get(name)
            .map(|v| v.as_bytes().iter().copied().map(char::from).collect())
    }

    fn header_get_all(&self, name: &str) -> Vec<String> {
        self.parts
            .headers
            .get_all(name)
            .iter()
            .map(|v| v.as_bytes().iter().copied().map(char::from).collect())
            .collect()
    }

    fn cookies<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let out = PyDict::new(py);
        for value in self.parts.headers.get_all(axum::http::header::COOKIE) {
            if let Ok(text) = value.to_str() {
                for part in text.split(';') {
                    if let Some((key, val)) = part.split_once('=') {
                        let k = key.trim();
                        if !k.is_empty() {
                            out.set_item(k, val.trim().trim_matches('"'))?;
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    fn body<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.body)
    }

    fn has_body(&self) -> bool {
        !self.body.is_empty()
    }

    fn decode_json(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        crate::json_fast::decode_slice(py, &self.body)
    }

    fn take_validated_body<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        match self.validated_body.take() {
            Some(validated) => Ok(Some(validated.into_py_dict(py)?)),
            None => Ok(None),
        }
    }

    fn verified_auth<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(auth) = self.verified_auth.as_deref() else {
            return Ok(None);
        };
        let out = PyDict::new(py);
        out.set_item("scheme", auth.scheme)?;
        if let Some(ref sub) = auth.principal {
            out.set_item("sub", sub)?;
        }
        if let Some(ref raw) = auth.claims_json {
            out.set_item("claims", crate::json_fast::decode_slice(py, raw)?)?;
        }
        Ok(Some(out))
    }

    fn cancelled(&self) -> bool {
        self.execution.as_ref().and_then(|execution| execution.signal.as_ref())
            .is_some_and(|signal| signal.cancelled.load(Ordering::Acquire))
            || self.reply.as_ref().is_none_or(oneshot::Sender::is_closed)
    }

    fn execution_id(&self) -> Option<u64> {
        Some(self.execution.as_ref()?.signal.as_ref()?.id)
    }

    fn finish_execution(&mut self) {
        self.execution = None;
    }

    fn observe_sync_wait(&self, micros: u64) {
        if let Some((metrics, _)) = self.execution.as_ref().and_then(|job| job.queue.as_ref()) {
            metrics.sync.record(micros);
        }
    }

    fn client(&self) -> Option<(String, u16)> {
        self.peer
            .map(|addr| (addr.ip().to_string(), addr.port()))
    }

    fn http_version(&self) -> &'static str {
        match self.parts.version {
            axum::http::Version::HTTP_10 => "1.0",
            axum::http::Version::HTTP_2 => "2",
            axum::http::Version::HTTP_3 => "3",
            _ => "1.1",
        }
    }

    #[pyo3(signature = (status, media_type, body, headers=None))]
    fn respond(&mut self, status: u16, media_type: String, body: &Bound<'_, PyBytes>, headers: Option<Headers>) {
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(HandlerResponse::Http(
                status,
                Some(media_type),
                ReplyBody::Buffered(response_bytes(body)),
                headers,
            ));
        }
    }

    fn respond_asgi(&mut self, status: u16, headers: &crate::asgi::AsgiHeaders, body: &Bound<'_, PyBytes>) {
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(HandlerResponse::AsgiHttp(
                status, headers.0.clone(), ReplyBody::Buffered(response_bytes(body)),
            ));
        }
    }

    fn stream_asgi(&mut self, status: u16, headers: &crate::asgi::AsgiHeaders, wake: Py<PyAny>) -> Option<StreamWriter> {
        let (writer, stream) = stream_channel(wake);
        self.reply.take()?.send(HandlerResponse::AsgiHttp(status, headers.0.clone(), ReplyBody::Streaming(stream))).ok()?;
        Some(writer)
    }

    #[pyo3(signature = (status, body, headers=None))]
    fn respond_json(&mut self, status: u16, body: &Bound<'_, PyBytes>, headers: Option<Headers>) {
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(HandlerResponse::Http(
                status,
                None,
                ReplyBody::Buffered(response_bytes(body)),
                headers,
            ));
        }
    }

    #[pyo3(signature = (status, value, default=None, headers=None))]
    fn respond_py_json(
        &mut self,
        status: u16,
        value: &Bound<'_, PyAny>,
        default: Option<&Bound<'_, PyAny>>,
        headers: Option<Headers>,
    ) -> PyResult<()> {
        let encoded = encode_py_to_bytes(value, default)?;
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(HandlerResponse::Http(
                status,
                None,
                ReplyBody::Buffered(encoded),
                headers,
            ));
        }
        Ok(())
    }

    #[pyo3(signature = (status, media_type, headers, wake))]
    fn stream(
        &mut self,
        status: u16,
        media_type: String,
        headers: Option<Headers>,
        wake: Py<PyAny>,
    ) -> Option<StreamWriter> {
        let (writer, stream) = stream_channel(wake);
        self.reply
            .take()?
            .send(HandlerResponse::Http(
                status,
                Some(media_type),
                ReplyBody::Streaming(stream),
                headers,
            ))
            .ok()?;
        Some(writer)
    }

    fn supports_direct_ws(&self) -> bool {
        self.direct_ws
    }

    #[cfg(all(unix, feature = "ws"))]
    #[pyo3(signature = (protocol, wake))]
    fn upgrade_direct(
        &mut self,
        protocol: Option<String>,
        wake: Py<PyAny>,
    ) -> Option<crate::ws_direct::DirectSocket> {
        if !self.direct_ws {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        self.reply
            .take()?
            .send(HandlerResponse::DirectWebSocket(
                crate::ws_direct::DirectHandover {
                    protocol,
                    tx,
                    wake,
                },
            ))
            .ok()?;
        Some(crate::ws_direct::DirectSocket::new(rx, self.ws_max_message))
    }

    #[cfg(feature = "ws")]
    #[pyo3(signature = (protocol, wake))]
    fn upgrade(&mut self, protocol: Option<String>, wake: Py<PyAny>) -> Option<SocketChannel> {
        let (socket, transport) = socket_channel(protocol, wake);
        self.reply
            .take()?
            .send(HandlerResponse::WebSocket(transport))
            .ok()?;
        Some(socket)
    }
}

#[cfg(not(unix))]
struct WakeState {
    notified: Mutex<bool>,
    closed: AtomicBool,
    condvar: Condvar,
}

#[cfg(not(unix))]
struct WakeNotifier {
    state: Arc<WakeState>,
    handle: Mutex<Option<thread::JoinHandle<()>>>,
}

#[cfg(not(unix))]
impl WakeNotifier {
    fn new(wake: Py<PyAny>) -> io::Result<Self> {
        let state = Arc::new(WakeState {
            notified: Mutex::new(false),
            closed: AtomicBool::new(false),
            condvar: Condvar::new(),
        });
        let worker_state = Arc::clone(&state);
        let handle = thread::Builder::new()
            .name("hutaoapi-wake".into())
            .spawn(move || {
                loop {
                    let mut notified = worker_state
                        .notified
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner());
                    while !*notified && !worker_state.closed.load(Ordering::Acquire) {
                        notified = worker_state
                            .condvar
                            .wait(notified)
                            .unwrap_or_else(|poison| poison.into_inner());
                    }
                    if worker_state.closed.load(Ordering::Acquire) {
                        break;
                    }
                    *notified = false;
                    drop(notified);
                    Python::attach(|py| {
                        if let Err(error) = wake.call0(py) {
                            error.write_unraisable(py, None);
                        }
                    });
                }
                Python::attach(|_| drop(wake));
            })?;
        Ok(Self {
            state,
            handle: Mutex::new(Some(handle)),
        })
    }

    fn notify(&self) {
        let mut notified = self
            .state
            .notified
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if !*notified {
            *notified = true;
            self.state.condvar.notify_one();
        }
    }

    fn signal_close(&self) {
        self.state.closed.store(true, Ordering::Release);
        let _guard = self
            .state
            .notified
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        self.state.condvar.notify_one();
    }

    fn close(&self, py: Python<'_>) {
        self.signal_close();
        let handle = self
            .handle
            .lock()
            .ok()
            .and_then(|mut slot| slot.take());
        if let Some(handle) = handle {
            let _ = py.detach(|| handle.join());
        }
    }
}

#[cfg(not(unix))]
impl Drop for WakeNotifier {
    fn drop(&mut self) {
        self.signal_close();
    }
}

#[cfg(not(unix))]
enum WinWake {
    /// Zero-GIL wakeup via non-blocking loopback TCP socket pair with atomic coalescing.
    Socket {
        stream: Mutex<Option<TcpStream>>,
        armed: AtomicBool,
    },
    /// Fallback dedicated wakeup thread when no socket fd is supplied.
    Thread(WakeNotifier),
}

#[cfg(not(unix))]
impl WinWake {
    fn notify(&self) {
        match self {
            WinWake::Socket { stream, armed } => {
                if !armed.swap(true, Ordering::AcqRel) {
                    if let Ok(mut guard) = stream.lock() {
                        if let Some(s) = guard.as_mut() {
                            let _ = s.write(&[1]);
                        }
                    }
                }
            }
            WinWake::Thread(notifier) => notifier.notify(),
        }
    }

    fn reset_armed(&self) {
        if let WinWake::Socket { armed, .. } = self {
            armed.store(false, Ordering::Release);
        }
    }

    fn close(&self, py: Python<'_>) {
        match self {
            WinWake::Socket { stream, .. } => {
                if let Ok(mut guard) = stream.lock() {
                    guard.take();
                }
            }
            WinWake::Thread(notifier) => notifier.close(py),
        }
    }
}

#[pyclass(frozen)]
pub struct Bridge {
    pending: Mutex<Pending>,
    last_lag_us: AtomicU64,
    adaptive_batch: AtomicBool,
    #[cfg(target_os = "linux")]
    event_fd: OwnedFd,
    #[cfg(all(unix, not(target_os = "linux")))]
    reader: UnixStream,
    #[cfg(all(unix, not(target_os = "linux")))]
    writer: UnixStream,
    #[cfg(not(unix))]
    wake: WinWake,
}

#[derive(Default)]
struct Pending {
    #[cfg(all(target_os = "linux", feature = "ws"))]
    sockets: Vec<std::sync::Arc<crate::transport::SocketWake>>,
    jobs: VecDeque<Job>,
    cancelled: Vec<u64>,
    oldest_enqueued: Option<Instant>,
}

impl Pending {
    fn is_empty(&self) -> bool {
        #[cfg(all(target_os = "linux", feature = "ws"))]
        if !self.sockets.is_empty() {
            return false;
        }
        self.jobs.is_empty() && self.cancelled.is_empty()
    }
}

#[cfg(target_os = "linux")]
#[inline]
fn eventfd_write(fd: i32) -> io::Result<()> {
    let val: u64 = 1;
    let ret = unsafe { libc::write(fd, &val as *const u64 as *const libc::c_void, 8) };
    if ret == 8 {
        Ok(())
    } else {
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::WouldBlock {
            Ok(())
        } else {
            Err(err)
        }
    }
}

#[cfg(target_os = "linux")]
#[inline]
fn eventfd_drain(fd: i32) {
    let mut buf: u64 = 0;
    let _ = unsafe { libc::read(fd, &mut buf as *mut u64 as *mut libc::c_void, 8) };
}

#[pymethods]
impl Bridge {
    #[new]
    #[pyo3(signature = (wake, writer_socket=None))]
    fn new(wake: Py<PyAny>, writer_socket: Option<u64>) -> PyResult<Self> {
        #[cfg(target_os = "linux")]
        {
            let _ = (wake, writer_socket);
            let raw = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
            if raw < 0 {
                return Err(io::Error::last_os_error().into());
            }
            let event_fd = unsafe { OwnedFd::from_raw_fd(raw) };
            Ok(Self {
                pending: Mutex::new(Pending::default()),
                last_lag_us: AtomicU64::new(0),
                adaptive_batch: AtomicBool::new(false),
                event_fd,
            })
        }
        #[cfg(all(unix, not(target_os = "linux")))]
        {
            let _ = (wake, writer_socket);
            let (reader, writer) = UnixStream::pair()?;
            reader.set_nonblocking(true)?;
            writer.set_nonblocking(true)?;
            Ok(Self {
                pending: Mutex::new(Pending::default()),
                last_lag_us: AtomicU64::new(0),
                adaptive_batch: AtomicBool::new(false),
                reader,
                writer,
            })
        }
        #[cfg(not(unix))]
        {
            #[cfg(windows)]
            if let Some(raw_socket) = writer_socket {
                use std::os::windows::io::{FromRawSocket, RawSocket};
                let stream = unsafe { TcpStream::from_raw_socket(raw_socket as RawSocket) };
                let _ = stream.set_nodelay(true);
                stream.set_nonblocking(true)?;
                drop(wake);
                return Ok(Self {
                    pending: Mutex::new(Pending::default()),
                    last_lag_us: AtomicU64::new(0),
                    adaptive_batch: AtomicBool::new(false),
                    wake: WinWake::Socket {
                        stream: Mutex::new(Some(stream)),
                        armed: AtomicBool::new(false),
                    },
                });
            }
            let _ = writer_socket;
            Ok(Self {
                pending: Mutex::new(Pending::default()),
                last_lag_us: AtomicU64::new(0),
                adaptive_batch: AtomicBool::new(false),
                wake: WinWake::Thread(WakeNotifier::new(wake)?),
            })
        }
    }

    #[cfg(unix)]
    fn fileno(&self) -> i32 {
        #[cfg(target_os = "linux")]
        {
            self.event_fd.as_raw_fd()
        }
        #[cfg(not(target_os = "linux"))]
        {
            self.reader.as_raw_fd()
        }
    }

    fn close(&self, py: Python<'_>) {
        #[cfg(unix)]
        let _ = py;
        #[cfg(not(unix))]
        self.wake.close(py);
    }

    fn lag_us(&self) -> u64 {
        self.last_lag_us.load(Ordering::Relaxed)
    }

    fn set_adaptive_batch(&self, enabled: bool) {
        self.adaptive_batch.store(enabled, Ordering::Relaxed);
    }

    #[pyo3(signature = (limit=None, metrics=false, skip_closed=false))]
    fn take(&self, py: Python<'_>, limit: Option<usize>, metrics: bool, skip_closed: bool) -> PyResult<(Vec<Job>, bool)> {
        let (jobs, pending, _) = self.take_events_inner(py, limit, metrics, skip_closed)?;
        Ok((jobs, pending))
    }

    #[pyo3(signature = (limit=None, metrics=false))]
    fn take_events(&self, py: Python<'_>, limit: Option<usize>, metrics: bool) -> PyResult<(Vec<Job>, bool, Vec<u64>)> {
        self.take_events_inner(py, limit, metrics, false)
    }
}

impl Bridge {
    #[cfg(all(target_os = "linux", feature = "ws"))]
    pub(crate) fn socket_ready(&self, wake: std::sync::Arc<crate::transport::SocketWake>) -> bool {
        let Ok(mut pending) = self.pending.lock() else { return false };
        // Bound retained callbacks. Overflow falls back to thread-safe notification.
        if pending.sockets.len() >= 4096 {
            return false;
        }
        if pending.is_empty() && eventfd_write(self.event_fd.as_raw_fd()).is_err() {
            return false;
        }
        pending.sockets.push(wake);
        true
    }

    fn take_events_inner(
        &self,
        py: Python<'_>,
        limit: Option<usize>,
        metrics: bool,
        skip_closed: bool,
    ) -> PyResult<(Vec<Job>, bool, Vec<u64>)> {
        let mut pending = self
            .pending
            .lock()
            .map_err(|_| PyRuntimeError::new_err("HTTP request queue poisoned"))?;
        let queue_len = pending.jobs.len();
        if let Some(oldest) = pending.oldest_enqueued {
            let lag = oldest.elapsed().as_micros() as u64;
            let prev = self.last_lag_us.load(Ordering::Relaxed);
            let next = if prev == 0 { lag } else { (prev * 3 + lag) / 4 };
            self.last_lag_us.store(next, Ordering::Relaxed);
        }
        let effective_limit = match limit {
            Some(l) => Some(l),
            None if self.adaptive_batch.load(Ordering::Relaxed) && queue_len > 16 => {
                Some(if queue_len <= 64 { 32 } else { 64 })
            }
            None => None,
        };
        let drain_all = effective_limit.is_none_or(|l| queue_len <= l);
        #[cfg(target_os = "linux")]
        if !pending.is_empty() && drain_all {
            eventfd_drain(self.event_fd.as_raw_fd());
        }
        #[cfg(all(unix, not(target_os = "linux")))]
        if !pending.is_empty() && drain_all {
            (&self.reader).read_exact(&mut [0])?;
        }
        #[cfg(not(unix))]
        if drain_all {
            self.wake.reset_armed();
        }
        let count = effective_limit.unwrap_or(queue_len).min(queue_len);
        let mut jobs: Vec<Job> = if count == queue_len {
            pending.oldest_enqueued = None;
            std::mem::take(&mut pending.jobs).into()
        } else {
            let drained = pending.jobs.drain(..count).collect();
            if pending.jobs.is_empty() {
                pending.oldest_enqueued = None;
            }
            drained
        };
        let more = !pending.jobs.is_empty();
        let cancelled = std::mem::take(&mut pending.cancelled);
        #[cfg(all(target_os = "linux", feature = "ws"))]
        let sockets = std::mem::take(&mut pending.sockets);
        drop(pending);
        #[cfg(all(target_os = "linux", feature = "ws"))]
        for wake in sockets {
            wake.fire_with_py(py);
        }
        #[cfg(not(all(target_os = "linux", feature = "ws")))]
        let _ = py;
        if skip_closed {
            jobs.retain(|job| job.reply.as_ref().is_some_and(|r| !r.is_closed()));
        }
        if metrics {
            for job in &jobs {
                job.mark_dequeued();
            }
        }
        Ok((jobs, more, cancelled))
    }

    pub fn submit(&self, job: Job) -> io::Result<()> {
        let mut pending = self
            .pending
            .lock()
            .map_err(|_| io::Error::other("HTTP request queue poisoned"))?;
        let first = pending.is_empty();
        if pending.oldest_enqueued.is_none() {
            pending.oldest_enqueued = Some(Instant::now());
        }
        pending.jobs.push_back(job);
        if first {
            #[cfg(target_os = "linux")]
            if let Err(error) = eventfd_write(self.event_fd.as_raw_fd()) {
                pending.jobs.clear();
                pending.oldest_enqueued = None;
                return Err(error);
            }
            #[cfg(all(unix, not(target_os = "linux")))]
            if let Err(error) = (&self.writer).write_all(&[1]) {
                pending.jobs.clear();
                pending.oldest_enqueued = None;
                return Err(error);
            }
            #[cfg(not(unix))]
            {
                drop(pending);
                self.wake.notify();
            }
        }
        Ok(())
    }

    pub(crate) fn cancel(&self, id: u64) {
        if let Ok(mut pending) = self.pending.lock() {
            let first = pending.is_empty();
            pending.cancelled.push(id);
            if first {
                #[cfg(target_os = "linux")]
                if eventfd_write(self.event_fd.as_raw_fd()).is_err() {
                    pending.cancelled.clear();
                }
                #[cfg(all(unix, not(target_os = "linux")))]
                if (&self.writer).write_all(&[1]).is_err() {
                    pending.cancelled.clear();
                }
                #[cfg(not(unix))]
                {
                    drop(pending);
                    self.wake.notify();
                }
            }
        }
    }
}

/// Drive the first step without materializing StopIteration on immediate completion.
/// Only take the job borrow after Python code has returned.
#[pyfunction]
pub fn start_scalar<'py>(
    job: &Bound<'py, Job>,
    coro: &Bound<'py, PyAny>,
    status: u16,
    default: &Bound<'py, PyAny>,
) -> PyResult<Option<(bool, Bound<'py, PyAny>)>> {
    use pyo3::ffi::{self, PySendResult::*};
    let py = coro.py();
    let mut ptr = std::ptr::null_mut();
    // SAFETY: both arguments are live under the GIL. PyIter_Send returns
    // a new reference on NEXT or RETURN, and sets an exception on ERROR.
    let state = unsafe { ffi::PyIter_Send(coro.as_ptr(), ffi::Py_None(), &mut ptr) };
    if matches!(state, PYGEN_ERROR) {
        return Err(PyErr::fetch(py));
    }
    let value = unsafe { Bound::from_owned_ptr_or_err(py, ptr)? };
    if matches!(state, PYGEN_NEXT) {
        return Ok(Some((false, value)));
    }
    if !value.is_exact_instance_of::<PyDict>() {
        return Ok(Some((true, value)));
    }
    job.try_borrow_mut()?.respond_py_json(status, &value, Some(default), None)?;
    Ok(None)
}

/// Single-FFI scalar bind + positional call + PyIter_Send first step + native JSON reply.
/// Eliminates PyDict allocation and multiple Python/Rust boundary crossings on scalar async routes.
#[pyfunction]
pub fn call_scalar_fast<'py>(
    job: &Bound<'py, Job>,
    handler: &Bound<'py, PyAny>,
    plan: &crate::binding::ScalarBindings,
    positional: bool,
    status: u16,
    default: &Bound<'py, PyAny>,
) -> PyResult<Option<(bool, Bound<'py, PyAny>, Bound<'py, PyAny>)>> {
    use pyo3::ffi::{self, PySendResult::*};
    let py = handler.py();
    let coro = {
        let job_ref = job.try_borrow()?;
        if positional {
            if let Some(args) = plan.bind_tuple(py, &job_ref)? {
                drop(job_ref);
                handler.call1(args)?
            } else {
                let kwargs = plan.bind(py, &job_ref)?;
                drop(job_ref);
                handler.call((), Some(&kwargs))?
            }
        } else {
            let kwargs = plan.bind(py, &job_ref)?;
            drop(job_ref);
            handler.call((), Some(&kwargs))?
        }
    };
    let mut ptr = std::ptr::null_mut();
    let state = unsafe { ffi::PyIter_Send(coro.as_ptr(), ffi::Py_None(), &mut ptr) };
    if matches!(state, PYGEN_ERROR) {
        return Err(PyErr::fetch(py));
    }
    let value = unsafe { Bound::from_owned_ptr_or_err(py, ptr)? };
    if matches!(state, PYGEN_NEXT) {
        return Ok(Some((false, value, coro)));
    }
    if !value.is_exact_instance_of::<PyDict>() {
        return Ok(Some((true, value, coro)));
    }
    job.try_borrow_mut()?.respond_py_json(status, &value, Some(default), None)?;
    Ok(None)
}
