use std::collections::HashMap;

use pyo3::prelude::*;
use pyo3::types::{PyTuple, PyType};

#[pyclass]
#[derive(Default)]
pub struct ExceptionHandlers {
    statuses: HashMap<u16, usize>,
    classes: HashMap<usize, usize>,
}

#[pymethods]
impl ExceptionHandlers {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    fn register_status(&mut self, status: u16, slot: usize) -> usize {
        self.statuses.insert(status, slot);
        slot
    }

    fn register_class(&mut self, class: &Bound<'_, PyType>, slot: usize) -> usize {
        self.classes.insert(class.as_ptr() as usize, slot);
        slot
    }

    fn resolve(&self, error: &Bound<'_, PyAny>, status: Option<u16>) -> PyResult<Option<usize>> {
        if let Some(handler) = status.and_then(|status| self.statuses.get(&status)) {
            return Ok(Some(*handler));
        }
        if !self.classes.is_empty() {
            for class in error
                .get_type()
                .getattr("__mro__")?
                .cast::<PyTuple>()?
                .iter()
            {
                if let Some(handler) = self.classes.get(&(class.as_ptr() as usize)) {
                    return Ok(Some(*handler));
                }
            }
        }
        Ok(if status.is_none() {
            self.statuses.get(&500).copied()
        } else {
            None
        })
    }
}
