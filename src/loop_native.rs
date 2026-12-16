//! Native Rust event loop primitives (`hutaoloop`):
//! - `DoneAwaitable`: zero-allocation pre-completed awaitable singleton for synchronous WS sends
//! - `NativeWaiter`: reusable single-slot Rust Future/Awaitable eliminating per-frame Future allocation
//! - `NativeEpoll`: O(1) fd-indexed Linux epoll selector backend for `asyncio.SelectorEventLoop`
//! - `NativeLoopCore`: Rust-driven epoll + ready callback queue + min-heap timer dispatcher (Linux)

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, VecDeque};
#[cfg(target_os = "linux")]
use std::io;
#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::time::Instant;

#[cfg(target_os = "linux")]
use pyo3::exceptions::{PyKeyError, PyOSError, PyValueError};
use pyo3::exceptions::{PyRuntimeError, PyStopIteration};
use pyo3::prelude::*;

// ---------------------------------------------------------------------------
// L1: Zero-allocation DoneAwaitable & reusable NativeWaiter (cross-platform)
// ---------------------------------------------------------------------------

#[pyclass(frozen)]
pub struct DoneAwaitable;

#[pymethods]
impl DoneAwaitable {
    #[new]
    fn new() -> Self {
        Self
    }

    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self) -> PyResult<Option<()>> {
        Err(PyStopIteration::new_err(()))
    }
}

/// Reusable single-slot Rust Future compatible with CPython's C `asyncio.Task.__step`.
#[pyclass]
pub struct NativeWaiter {
    loop_obj: Py<PyAny>,
    call_soon: Py<PyAny>,
    #[pyo3(get, set)]
    _asyncio_future_blocking: bool,
    done: bool,
    cancelled: bool,
    yielded: bool,
    result_val: Option<Py<PyAny>>,
    callbacks: Vec<(Py<PyAny>, Option<Py<PyAny>>)>,
}

#[pymethods]
impl NativeWaiter {
    #[new]
    fn new(py: Python<'_>, loop_obj: Py<PyAny>) -> PyResult<Self> {
        let call_soon = loop_obj.bind(py).getattr("call_soon")?.unbind();
        Ok(Self {
            loop_obj,
            call_soon,
            _asyncio_future_blocking: false,
            done: false,
            cancelled: false,
            yielded: false,
            result_val: None,
            callbacks: Vec::with_capacity(2),
        })
    }

    /// Reset this waiter for reuse on the next frame (0 heap allocations!).
    fn reset(&mut self) {
        self._asyncio_future_blocking = false;
        self.done = false;
        self.cancelled = false;
        self.yielded = false;
        self.result_val = None;
        self.callbacks.clear();
    }

    fn get_loop(&self, py: Python<'_>) -> Py<PyAny> {
        self.loop_obj.clone_ref(py)
    }

    fn done(&self) -> bool {
        self.done
    }

    fn cancelled(&self) -> bool {
        self.cancelled
    }

    #[pyo3(signature = (msg=None))]
    fn cancel(mut slf: PyRefMut<'_, Self>, py: Python<'_>, msg: Option<Py<PyAny>>) -> PyResult<bool> {
        let _ = msg;
        if slf.done {
            return Ok(false);
        }
        slf.done = true;
        slf.cancelled = true;
        slf._asyncio_future_blocking = false;
        let cbs = std::mem::take(&mut slf.callbacks);
        let call_soon = slf.call_soon.clone_ref(py);
        let self_obj = slf.into_pyobject(py)?.into_any().unbind();
        for (cb, ctx) in cbs {
            if let Some(c) = ctx {
                let kwargs = pyo3::types::PyDict::new(py);
                kwargs.set_item("context", c)?;
                call_soon.bind(py).call((cb, self_obj.clone_ref(py)), Some(&kwargs))?;
            } else {
                call_soon.bind(py).call1((cb, self_obj.clone_ref(py)))?;
            }
        }
        Ok(true)
    }

    fn set_result(mut slf: PyRefMut<'_, Self>, py: Python<'_>, value: Py<PyAny>) -> PyResult<()> {
        if slf.done {
            return Err(PyRuntimeError::new_err("NativeWaiter is already done"));
        }
        slf.done = true;
        slf.result_val = Some(value);
        let cbs = std::mem::take(&mut slf.callbacks);
        let call_soon = slf.call_soon.clone_ref(py);
        let self_obj = slf.into_pyobject(py)?.into_any().unbind();
        for (cb, ctx) in cbs {
            if let Some(c) = ctx {
                let kwargs = pyo3::types::PyDict::new(py);
                kwargs.set_item("context", c)?;
                call_soon.bind(py).call((cb, self_obj.clone_ref(py)), Some(&kwargs))?;
            } else {
                call_soon.bind(py).call1((cb, self_obj.clone_ref(py)))?;
            }
        }
        Ok(())
    }

    fn result(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if self.cancelled {
            let ce = py.import("asyncio")?.getattr("CancelledError")?;
            return Err(PyErr::from_value(ce.call0()?));
        }
        if !self.done {
            return Err(PyRuntimeError::new_err("Result is not set"));
        }
        Ok(self
            .result_val
            .as_ref()
            .map_or_else(|| py.None(), |v| v.clone_ref(py)))
    }

    fn exception(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if self.cancelled {
            let ce = py.import("asyncio")?.getattr("CancelledError")?;
            return Err(PyErr::from_value(ce.call0()?));
        }
        if !self.done {
            return Err(PyRuntimeError::new_err("Exception is not set"));
        }
        Ok(py.None())
    }

    #[pyo3(signature = (cb, *, context=None))]
    fn add_done_callback(
        mut slf: PyRefMut<'_, Self>,
        py: Python<'_>,
        cb: Py<PyAny>,
        context: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        if slf.done {
            let call_soon = slf.call_soon.clone_ref(py);
            let self_obj = slf.into_pyobject(py)?.into_any().unbind();
            if let Some(c) = context {
                let kwargs = pyo3::types::PyDict::new(py);
                kwargs.set_item("context", c)?;
                call_soon.bind(py).call((cb, self_obj), Some(&kwargs))?;
            } else {
                call_soon.bind(py).call1((cb, self_obj))?;
            }
        } else {
            slf.callbacks.push((cb, context));
        }
        Ok(())
    }

    fn remove_done_callback(&mut self, py: Python<'_>, cb: &Bound<'_, PyAny>) -> usize {
        let before = self.callbacks.len();
        self.callbacks.retain(|(existing, _)| {
            existing
                .bind(py)
                .eq(cb)
                .map_or(true, |is_eq| !is_eq)
        });
        before - self.callbacks.len()
    }

    fn __await__(mut slf: PyRefMut<'_, Self>) -> PyRefMut<'_, Self> {
        if !slf.done {
            slf._asyncio_future_blocking = true;
            slf.yielded = false;
        }
        slf
    }

    fn __iter__(slf: PyRefMut<'_, Self>) -> PyRefMut<'_, Self> {
        Self::__await__(slf)
    }

    fn __next__(mut slf: PyRefMut<'_, Self>, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if !slf.done {
            if !slf.yielded {
                slf.yielded = true;
                slf._asyncio_future_blocking = true;
                return Ok(slf.into_pyobject(py)?.into_any().unbind());
            }
            return Err(PyRuntimeError::new_err("NativeWaiter awaited before completion"));
        }
        if slf.cancelled {
            let ce = py.import("asyncio")?.getattr("CancelledError")?;
            return Err(PyErr::from_value(ce.call0()?));
        }
        let val = slf.result_val.take().unwrap_or_else(|| py.None());
        Err(PyStopIteration::new_err((val,)))
    }
}

// ---------------------------------------------------------------------------
// L2: Linux NativeEpoll + NativeLoopCore (Rust epoll + ready queue + timers)
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
const EVENT_READ: u8 = 1;
#[cfg(target_os = "linux")]
const EVENT_WRITE: u8 = 2;

#[cfg(target_os = "linux")]
#[inline]
fn to_epoll_events(mask: u8) -> u32 {
    let mut ev: u32 = 0;
    if (mask & EVENT_READ) != 0 {
        ev |= libc::EPOLLIN as u32;
    }
    if (mask & EVENT_WRITE) != 0 {
        ev |= libc::EPOLLOUT as u32;
    }
    ev
}

#[cfg(target_os = "linux")]
#[inline]
fn from_epoll_events(ev: u32) -> u8 {
    let mut mask = 0u8;
    if (ev & !(libc::EPOLLOUT as u32)) != 0 {
        mask |= EVENT_READ;
    }
    if (ev & !(libc::EPOLLIN as u32)) != 0 {
        mask |= EVENT_WRITE;
    }
    mask
}

#[cfg(target_os = "linux")]
#[pyclass]
pub struct NativeEpoll {
    epfd: Option<OwnedFd>,
    slots: Vec<Option<(u8, Py<PyAny>)>>,
    count: usize,
}

#[cfg(target_os = "linux")]
#[pymethods]
impl NativeEpoll {
    #[new]
    fn new() -> PyResult<Self> {
        let raw = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if raw < 0 {
            return Err(PyOSError::new_err(io::Error::last_os_error().to_string()));
        }
        Ok(Self {
            epfd: Some(unsafe { OwnedFd::from_raw_fd(raw) }),
            slots: Vec::with_capacity(128),
            count: 0,
        })
    }

    fn fileno(&self) -> PyResult<i32> {
        self.epfd
            .as_ref()
            .map(AsRawFd::as_raw_fd)
            .ok_or_else(|| PyValueError::new_err("NativeEpoll is closed"))
    }

    fn register(&mut self, fd: i32, events: u8, key: Py<PyAny>) -> PyResult<()> {
        if fd < 0 {
            return Err(PyValueError::new_err("Invalid file descriptor"));
        }
        let epfd = self.fileno()?;
        let idx = fd as usize;
        if idx < self.slots.len() && self.slots[idx].is_some() {
            return Err(PyKeyError::new_err(format!("fd {fd} is already registered")));
        }
        let mut ev = libc::epoll_event {
            events: to_epoll_events(events),
            u64: fd as u64,
        };
        let rc = unsafe { libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, fd, &mut ev) };
        if rc < 0 {
            return Err(PyOSError::new_err(io::Error::last_os_error().to_string()));
        }
        if idx >= self.slots.len() {
            self.slots.resize_with(idx + 1, || None);
        }
        self.slots[idx] = Some((events, key));
        self.count += 1;
        Ok(())
    }

    fn modify(&mut self, fd: i32, events: u8, key: Py<PyAny>) -> PyResult<()> {
        let epfd = self.fileno()?;
        let idx = fd as usize;
        if idx >= self.slots.len() || self.slots[idx].is_none() {
            return Err(PyKeyError::new_err(format!("fd {fd} is not registered")));
        }
        let mut ev = libc::epoll_event {
            events: to_epoll_events(events),
            u64: fd as u64,
        };
        let rc = unsafe { libc::epoll_ctl(epfd, libc::EPOLL_CTL_MOD, fd, &mut ev) };
        if rc < 0 {
            return Err(PyOSError::new_err(io::Error::last_os_error().to_string()));
        }
        self.slots[idx] = Some((events, key));
        Ok(())
    }

    fn unregister(&mut self, py: Python<'_>, fd: i32) -> PyResult<Py<PyAny>> {
        let idx = fd as usize;
        let entry = if idx < self.slots.len() {
            self.slots[idx].take()
        } else {
            None
        };
        let Some((_, key)) = entry else {
            return Err(PyKeyError::new_err(format!("fd {fd} is not registered")));
        };
        self.count = self.count.saturating_sub(1);
        if let Some(ref epfd) = self.epfd {
            unsafe {
                let _ = libc::epoll_ctl(epfd.as_raw_fd(), libc::EPOLL_CTL_DEL, fd, std::ptr::null_mut());
            }
        }
        let _ = py;
        Ok(key)
    }

    fn get_key(&self, py: Python<'_>, fd: i32) -> Option<Py<PyAny>> {
        if fd < 0 {
            return None;
        }
        self.slots
            .get(fd as usize)
            .and_then(|s| s.as_ref())
            .map(|(_, k)| k.clone_ref(py))
    }

    #[pyo3(signature = (timeout=None))]
    fn select<'py>(&self, py: Python<'py>, timeout: Option<f64>) -> PyResult<Bound<'py, pyo3::types::PyList>> {
        let timeout_ms: i32 = match timeout {
            None => -1,
            Some(t) if t <= 0.0 => 0,
            Some(t) => {
                let ms = (t * 1000.0).ceil();
                if ms >= 2_147_483_647.0 {
                    2_147_483_647
                } else {
                    (ms as i32).max(1)
                }
            }
        };
        self.poll_list(py, timeout_ms)
    }

    fn poll<'py>(&self, py: Python<'py>, timeout_ms: i32) -> PyResult<Bound<'py, pyo3::types::PyList>> {
        self.poll_list(py, timeout_ms)
    }

    fn len(&self) -> usize {
        self.count
    }

    fn keys(&self, py: Python<'_>) -> Vec<(i32, Py<PyAny>)> {
        let mut out = Vec::with_capacity(self.count);
        for (idx, slot) in self.slots.iter().enumerate() {
            if let Some((_, key)) = slot {
                out.push((idx as i32, key.clone_ref(py)));
            }
        }
        out
    }

    fn close(&mut self) {
        self.slots.clear();
        self.count = 0;
        self.epfd = None;
    }
}

#[cfg(target_os = "linux")]
impl NativeEpoll {
    fn poll_list<'py>(&self, py: Python<'py>, timeout_ms: i32) -> PyResult<Bound<'py, pyo3::types::PyList>> {
        let epfd = self.fileno()?;
        let mut events = std::mem::MaybeUninit::<[libc::epoll_event; 64]>::uninit();
        let n = py.detach(|| {
            let ptr = events.as_mut_ptr() as *mut libc::epoll_event;
            let rc = unsafe { libc::epoll_wait(epfd, ptr, 64, timeout_ms) };
            if rc < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    return Ok(0);
                }
                return Err(err);
            }
            Ok(rc as usize)
        });
        let ready_count = n.map_err(|e| PyOSError::new_err(e.to_string()))?;
        let out = pyo3::types::PyList::empty(py);
        if ready_count == 0 {
            return Ok(out);
        }
        let slice = unsafe {
            std::slice::from_raw_parts(events.as_ptr() as *const libc::epoll_event, ready_count)
        };
        for ev in slice {
            let idx = ev.u64 as usize;
            if let Some(Some((reg_mask, key))) = self.slots.get(idx) {
                let mask = from_epoll_events(ev.events) & *reg_mask;
                let ready = if mask == 0 { *reg_mask } else { mask };
                let pair = pyo3::types::PyTuple::new(
                    py,
                    [key.bind(py).as_any(), &ready.into_pyobject(py)?.into_any()],
                )?;
                out.append(pair)?;
            }
        }
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// NativeLoopCore: Rust ready queue + min-heap timers + Linux epoll dispatcher
// ---------------------------------------------------------------------------

struct TimerItem {
    when_ns: u64,
    seq: u64,
    callback: Py<PyAny>,
}

impl PartialEq for TimerItem {
    fn eq(&self, other: &Self) -> bool {
        self.when_ns == other.when_ns && self.seq == other.seq
    }
}
impl Eq for TimerItem {}
impl PartialOrd for TimerItem {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}
impl Ord for TimerItem {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        // Min-heap ordering
        other
            .when_ns
            .cmp(&self.when_ns)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

/// Rust-accelerated callback queue + min-heap timer wheel (cross-platform core).
#[pyclass]
pub struct NativeLoopCore {
    origin: Instant,
    seq: u64,
    ready: VecDeque<Py<PyAny>>,
    timers: BinaryHeap<TimerItem>,
}

#[pymethods]
impl NativeLoopCore {
    #[new]
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            seq: 0,
            ready: VecDeque::with_capacity(256),
            timers: BinaryHeap::with_capacity(64),
        }
    }

    fn now_secs(&self) -> f64 {
        self.origin.elapsed().as_secs_f64()
    }

    fn push_ready(&mut self, handle: Py<PyAny>) {
        self.ready.push_back(handle);
    }

    fn push_timer(&mut self, delay_secs: f64, handle: Py<PyAny>) {
        let now_ns = self.origin.elapsed().as_nanos() as u64;
        let delay_ns = (delay_secs.max(0.0) * 1e9) as u64;
        self.seq = self.seq.wrapping_add(1);
        self.timers.push(TimerItem {
            when_ns: now_ns.saturating_add(delay_ns),
            seq: self.seq,
            callback: handle,
        });
    }

    fn next_timeout_secs(&self) -> Option<f64> {
        if !self.ready.is_empty() {
            return Some(0.0);
        }
        let top = self.timers.peek()?;
        let now_ns = self.origin.elapsed().as_nanos() as u64;
        if top.when_ns <= now_ns {
            Some(0.0)
        } else {
            Some((top.when_ns - now_ns) as f64 / 1e9)
        }
    }

    /// Move due timers to ready queue and run current batch of ready handles in Rust.
    fn drain_ready(&mut self, py: Python<'_>) -> PyResult<usize> {
        let now_ns = self.origin.elapsed().as_nanos() as u64;
        while let Some(top) = self.timers.peek() {
            if top.when_ns <= now_ns {
                let item = self.timers.pop().unwrap();
                self.ready.push_back(item.callback);
            } else {
                break;
            }
        }
        let count = self.ready.len();
        for _ in 0..count {
            if let Some(handle) = self.ready.pop_front() {
                let bound = handle.bind(py);
                if bound.getattr("_cancelled").and_then(|v| v.extract::<bool>()).unwrap_or(false) {
                    continue;
                }
                let _ = bound.call_method0("_run");
            }
        }
        Ok(count)
    }

    fn pending_count(&self) -> (usize, usize) {
        (self.ready.len(), self.timers.len())
    }

    fn clear(&mut self) {
        self.ready.clear();
        self.timers.clear();
    }
}
