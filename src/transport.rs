use std::io;
use std::sync::Mutex;
use std::time::Duration;

use axum::body::{Body, Bytes};
#[cfg(feature = "ws")]
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::stream;
#[cfg(feature = "ws")]
use futures_util::SinkExt;
#[cfg(feature = "ws")]
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
#[cfg(feature = "ws")]
use pyo3::types::PyBytes;
#[cfg(feature = "ws")]
use tokio::sync::watch;
use tokio::sync::mpsc;

const CHANNEL_CAPACITY: usize = 32;
const SSE_COALESCE_TRIGGER_BYTES: usize = 256;
const SSE_COALESCE_MAX_BYTES: usize = 4096;
const SSE_COALESCE_WINDOW: Duration = Duration::from_micros(1500);

fn is_coalesceable_sse(chunk: &[u8]) -> bool {
    if chunk.len() >= SSE_COALESCE_TRIGGER_BYTES || !chunk.starts_with(b"data:") {
        return false;
    }
    // Flush control / terminal / trace frames immediately with zero delay.
    !(chunk.windows(6).any(|w| w == b"\"done\"")
        || chunk.windows(7).any(|w| w == b"\"error\"")
        || chunk.windows(7).any(|w| w == b"\"trace\"")
        || chunk.windows(9).any(|w| w == b"\"control\""))
}

pub struct Stream {
    incoming: mpsc::Receiver<Bytes>,
    wake: Py<PyAny>,
}

#[pyclass(frozen)]
pub struct StreamWriter {
    outgoing: Mutex<Option<mpsc::Sender<Bytes>>>,
}

pub fn stream_channel(wake: Py<PyAny>) -> (StreamWriter, Stream) {
    let (outgoing, incoming) = mpsc::channel(CHANNEL_CAPACITY);
    (
        StreamWriter {
            outgoing: Mutex::new(Some(outgoing)),
        },
        Stream { incoming, wake },
    )
}

impl Stream {
    pub fn into_body(self) -> Body {
        Body::from_stream(stream::unfold(self, |mut stream| async {
            let first = stream.incoming.recv().await?;
            if !is_coalesceable_sse(&first) {
                return Some((Ok::<Bytes, io::Error>(first), stream));
            }
            let mut merged = Vec::with_capacity(first.len() * 2);
            merged.extend_from_slice(&first);
            // 1. Drain any already-queued chunks without waiting.
            while merged.len() < SSE_COALESCE_MAX_BYTES {
                match stream.incoming.try_recv() {
                    Ok(next) => {
                        let keep_going = is_coalesceable_sse(&next);
                        merged.extend_from_slice(&next);
                        if !keep_going {
                            return Some((Ok::<Bytes, io::Error>(Bytes::from(merged)), stream));
                        }
                    }
                    Err(_) => break,
                }
            }
            // 2. Micro-batch tiny SSE delta bursts within a 1.5ms window to cut syscalls & GIL churn.
            if merged.len() < SSE_COALESCE_TRIGGER_BYTES {
                if let Ok(Some(next)) =
                    tokio::time::timeout(SSE_COALESCE_WINDOW, stream.incoming.recv()).await
                {
                    merged.extend_from_slice(&next);
                    while merged.len() < SSE_COALESCE_MAX_BYTES {
                        match stream.incoming.try_recv() {
                            Ok(more) => merged.extend_from_slice(&more),
                            Err(_) => break,
                        }
                    }
                }
            }
            Some((Ok::<Bytes, io::Error>(Bytes::from(merged)), stream))
        }))
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        notify(&self.wake);
    }
}

#[pymethods]
impl StreamWriter {
    fn try_send(&self, chunk: &[u8]) -> i8 {
        let Ok(outgoing) = self.outgoing.lock() else {
            return -1;
        };
        outgoing.as_ref().map_or(-1, |sender| {
            send_status(sender.try_send(Bytes::copy_from_slice(chunk)))
        })
    }

    fn send(&self, py: Python<'_>, chunk: &[u8]) -> bool {
        let chunk = Bytes::copy_from_slice(chunk);
        let outgoing = self.outgoing.lock().ok().and_then(|sender| sender.clone());
        py.detach(|| outgoing.is_some_and(|sender| sender.blocking_send(chunk).is_ok()))
    }

    fn close(&self) {
        if let Ok(mut outgoing) = self.outgoing.lock() {
            outgoing.take();
        }
    }
}

#[cfg(feature = "ws")]
pub(crate) struct SocketWake {
    callback: Py<PyAny>,
    queued: std::sync::atomic::AtomicBool,
}

#[cfg(feature = "ws")]
impl SocketWake {
    fn signal(self: &std::sync::Arc<Self>, bridge: &crate::Bridge) {
        #[cfg(target_os = "linux")]
        {
            if self.queued.swap(true, std::sync::atomic::Ordering::AcqRel) {
                return;
            }
            if bridge.socket_ready(self.clone()) {
                return;
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = bridge;
        self.fire();
    }

    pub(crate) fn fire(&self) {
        // Re-arm before calling Python so a concurrent arrival can schedule another wake.
        self.queued.store(false, std::sync::atomic::Ordering::Release);
        notify(&self.callback);
    }

    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) fn fire_with_py(&self, py: Python<'_>) {
        self.queued.store(false, std::sync::atomic::Ordering::Release);
        if let Err(error) = self.callback.call0(py) {
            error.write_unraisable(py, None);
        }
    }
}

#[cfg(feature = "ws")]
pub struct SocketTransport {
    to_socket: mpsc::Receiver<Message>,
    to_python: mpsc::Sender<Message>,
    pub protocol: Option<String>,
    wake: std::sync::Arc<SocketWake>,
}

#[cfg(feature = "ws")]
#[pyclass(frozen)]
pub struct SocketChannel {
    outgoing: mpsc::Sender<Message>,
    incoming: Mutex<mpsc::Receiver<Message>>,
}

#[cfg(feature = "ws")]
pub fn socket_channel(
    protocol: Option<String>,
    wake: Py<PyAny>,
) -> (SocketChannel, SocketTransport) {
    let (outgoing, to_socket) = mpsc::channel(CHANNEL_CAPACITY);
    let (to_python, incoming) = mpsc::channel(CHANNEL_CAPACITY);
    (
        SocketChannel {
            outgoing,
            incoming: Mutex::new(incoming),
        },
        SocketTransport {
            to_socket,
            to_python,
            protocol,
            wake: std::sync::Arc::new(SocketWake {
                callback: wake,
                queued: false.into(),
            }),
        },
    )
}

#[cfg(feature = "ws")]
impl SocketTransport {
    pub async fn run(mut self, mut socket: WebSocket, mut shutdown: watch::Receiver<bool>, bridge: &crate::Bridge) {
        loop {
            tokio::select! {
                _ = async { let _ = shutdown.wait_for(|stopping| *stopping).await; } => {
                    let _ = socket.send(close_message(1001, "Server shutting down".into())).await;
                    break;
                }
                outgoing = self.to_socket.recv() => {
                    let Some(message) = outgoing else {
                        break;
                    };
                    let mut closing = matches!(message, Message::Close(_));
                    if socket.feed(message).await.is_err() {
                        break;
                    }
                    if !closing {
                        let mut batched = 1usize;
                        while batched < 16 {
                            match self.to_socket.try_recv() {
                                Ok(next) => {
                                    closing = matches!(next, Message::Close(_));
                                    if socket.feed(next).await.is_err() {
                                        closing = true;
                                        break;
                                    }
                                    batched += 1;
                                    if closing {
                                        break;
                                    }
                                }
                                Err(_) => break,
                            }
                        }
                    }
                    if socket.flush().await.is_err() || closing {
                        break;
                    }
                }
                incoming = socket.recv() => {
                    match incoming {
                        Some(Ok(message @ (Message::Text(_) | Message::Binary(_) | Message::Close(_)))) => {
                            let closing = matches!(message, Message::Close(_));
                            if self.to_python.try_send(message).is_err() {
                                let _ = socket.send(close_message(1013, "Receive queue full".into())).await;
                                break;
                            }
                            self.wake.signal(bridge);
                            if closing {
                                let _ = socket.flush().await;
                                break;
                            }
                        }
                        Some(Ok(_)) => (),
                        Some(Err(_)) | None => break,
                    }
                }
            }
        }
        drop(self.to_python);
        self.wake.signal(bridge);
    }
}

fn notify(wake: &Py<PyAny>) {
    Python::attach(|py| {
        if let Err(error) = wake.call0(py) {
            error.write_unraisable(py, None);
        }
    });
}

fn send_status<T>(result: Result<(), mpsc::error::TrySendError<T>>) -> i8 {
    match result {
        Ok(()) => 1,
        Err(mpsc::error::TrySendError::Full(_)) => 0,
        Err(mpsc::error::TrySendError::Closed(_)) => -1,
    }
}

#[cfg(feature = "ws")]
fn close_message(code: u16, reason: String) -> Message {
    Message::Close(Some(CloseFrame {
        code,
        reason: reason.into(),
    }))
}

#[cfg(feature = "ws")]
impl SocketChannel {
    pub(crate) fn clone_sender(&self) -> mpsc::Sender<Message> {
        self.outgoing.clone()
    }
}

#[cfg(feature = "ws")]
#[pymethods]
impl SocketChannel {
    fn try_send_text(&self, text: String) -> i8 {
        send_status(self.outgoing.try_send(Message::Text(text.into())))
    }

    fn try_send_bytes(&self, data: &[u8]) -> i8 {
        send_status(
            self.outgoing
                .try_send(Message::Binary(Bytes::copy_from_slice(data))),
        )
    }

    fn send_text(&self, py: Python<'_>, text: String) -> bool {
        py.detach(|| {
            self.outgoing
                .blocking_send(Message::Text(text.into()))
                .is_ok()
        })
    }

    fn send_bytes(&self, py: Python<'_>, data: &[u8]) -> bool {
        let data = Bytes::copy_from_slice(data);
        py.detach(|| self.outgoing.blocking_send(Message::Binary(data)).is_ok())
    }

    fn close(&self, py: Python<'_>, code: u16, reason: String) -> PyResult<bool> {
        if reason.len() > 123 || !matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999) {
            return Err(PyValueError::new_err(
                "Invalid WebSocket close code or reason",
            ));
        }
        Ok(py.detach(|| {
            self.outgoing
                .blocking_send(close_message(code, reason))
                .is_ok()
        }))
    }

    fn poll_receive(&self, py: Python<'_>) -> PyResult<Option<(u8, Py<PyAny>, u16)>> {
        let mut incoming = self
            .incoming
            .lock()
            .map_err(|_| PyRuntimeError::new_err("WebSocket receive queue poisoned"))?;
        let message = match incoming.try_recv() {
            Ok(message) => Some(message),
            Err(mpsc::error::TryRecvError::Empty) => return Ok(None),
            Err(mpsc::error::TryRecvError::Disconnected) => None,
        };
        let result = match message {
            Some(Message::Text(text)) => (
                1,
                text.as_str().into_pyobject(py)?.into_any().unbind(),
                0,
            ),
            Some(Message::Binary(data)) => (2, PyBytes::new(py, &data).into_any().unbind(), 0),
            Some(Message::Close(frame)) => match frame {
                Some(frame) => (
                    0,
                    frame
                        .reason
                        .to_string()
                        .into_pyobject(py)?
                        .into_any()
                        .unbind(),
                    frame.code,
                ),
                None => (0, py.None(), 1005),
            },
            _ => (0, py.None(), 1006),
        };
        Ok(Some(result))
    }
}
