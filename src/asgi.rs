use axum::http::{HeaderMap, HeaderName, HeaderValue};
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

#[pyclass]
pub(crate) struct AsgiHttpResponse {
    started: bool,
    finished: bool,
}

fn latin1(value: &[u8]) -> String {
    value.iter().map(|&byte| char::from(byte)).collect()
}

#[pyclass(frozen)]
pub(crate) struct AsgiHeaders(pub(crate) HeaderMap);

#[pymethods]
impl AsgiHeaders {
    fn pairs(&self) -> Vec<(String, String)> {
        self.0
            .iter()
            .map(|(key, value)| (key.as_str().to_owned(), latin1(value.as_bytes())))
            .collect()
    }
}

#[pymethods]
impl AsgiHttpResponse {
    #[new]
    fn new() -> Self {
        Self {
            started: false,
            finished: false,
        }
    }

    fn start(&mut self, message: &Bound<'_, PyDict>) -> PyResult<(u16, AsgiHeaders)> {
        if self.started {
            return Err(PyRuntimeError::new_err("ASGI response already started"));
        }
        let status: u16 = message
            .get_item("status")?
            .ok_or_else(|| PyValueError::new_err("ASGI HTTP response requires a status"))?
            .extract()?;
        if !(200..=599).contains(&status) {
            return Err(PyValueError::new_err("invalid ASGI HTTP status"));
        }
        let mut headers = HeaderMap::new();
        if let Some(items) = message.get_item("headers")? {
            for item in items.try_iter()? {
                let item = item?;
                let (name, value): (Bound<'_, PyBytes>, Bound<'_, PyBytes>) = item.extract()?;
                let name = HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| PyValueError::new_err("invalid ASGI header name"))?;
                let value = HeaderValue::from_bytes(value.as_bytes())
                    .map_err(|_| PyValueError::new_err("invalid ASGI header value"))?;
                headers.append(name, value);
            }
        }
        if message
            .get_item("trailers")?
            .map(|flag| flag.is_truthy())
            .transpose()?
            .unwrap_or(false)
        {
            return Err(PyValueError::new_err(
                "ASGI response trailers are unavailable",
            ));
        }
        self.started = true;
        Ok((status, AsgiHeaders(headers)))
    }

    fn body(&mut self, more_body: bool) -> PyResult<()> {
        if !self.started || self.finished {
            return Err(PyRuntimeError::new_err("unexpected ASGI HTTP body message"));
        }
        self.finished = !more_body;
        Ok(())
    }

    #[getter]
    fn finished(&self) -> bool {
        self.finished
    }
}

#[pyfunction]
pub(crate) fn module_export<'py>(
    py: Python<'py>,
    reference: &Bound<'py, PyAny>,
    default: &str,
) -> PyResult<Bound<'py, PyAny>> {
    if let Ok(reference) = reference.extract::<String>() {
        let (module, attribute) = reference.split_once(':').unwrap_or((&reference, default));
        let identifier = |value: &str| -> PyResult<bool> {
            value
                .into_pyobject(py)?
                .call_method0("isidentifier")?
                .is_truthy()
        };
        if !identifier(attribute)? {
            return Err(PyValueError::new_err(
                "expected an export in module[:attribute]",
            ));
        }
        for part in module.split('.') {
            if !identifier(part)? {
                return Err(PyValueError::new_err(
                    "expected an absolute Python module name",
                ));
            }
        }
        py.import("importlib")?
            .call_method1("import_module", (module,))?
            .getattr(attribute)
    } else if reference.is_instance(&py.import("types")?.getattr("ModuleType")?)? {
        reference.getattr(default)
    } else if reference.is_callable() {
        Ok(reference.clone())
    } else {
        Err(PyTypeError::new_err(
            "expected a callable, module, or module[:attribute]",
        ))
    }
}
