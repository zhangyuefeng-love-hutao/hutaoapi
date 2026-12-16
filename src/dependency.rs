use std::collections::VecDeque;

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

/// FIFO admission for one asyncio loop. Python schedules the futures and owns cancellation.
#[pyclass]
pub(crate) struct DependencyGate {
    limit: usize,
    used: usize,
    waiting: VecDeque<Py<PyAny>>,
}

#[pymethods]
impl DependencyGate {
    #[new]
    fn new(limit: usize) -> PyResult<Self> {
        if limit == 0 {
            return Err(PyValueError::new_err(
                "dependency capacity must be positive",
            ));
        }
        Ok(Self {
            limit,
            used: 0,
            waiting: VecDeque::new(),
        })
    }

    fn acquire(&mut self, future: Bound<'_, PyAny>) -> PyResult<()> {
        if self.used == self.limit {
            self.waiting.push_back(future.unbind());
        } else {
            future.call_method1("set_result", ((),))?;
            self.used += 1;
        }
        Ok(())
    }

    fn discard(&mut self, future: &Bound<'_, PyAny>) {
        self.waiting
            .retain(|entry| entry.as_ptr() != future.as_ptr());
    }

    fn release(&mut self, py: Python<'_>) -> PyResult<()> {
        if self.used == 0 {
            return Err(PyRuntimeError::new_err(
                "dependency capacity already released",
            ));
        }
        while let Some(next) = self.waiting.pop_front() {
            let next = next.bind(py);
            if !next.call_method0("done")?.is_truthy()? {
                next.call_method1("set_result", ((),))?;
                return Ok(());
            }
        }
        self.used -= 1;
        Ok(())
    }
}
