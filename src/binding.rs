use std::borrow::Cow;
use std::ops::Range;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyString, PyTuple};

use crate::bridge::Job;
use crate::forms::decode_query_component;

/// Offsets keep unescaped fields in the request URI without per-field allocations.
enum QueryValue {
    Uri(Range<usize>),
    Decoded(String),
}

impl QueryValue {
    fn new(query: &str, range: Range<usize>) -> Self {
        match decode_query_component(&query[range.clone()]) {
            Cow::Borrowed(_) => Self::Uri(range),
            Cow::Owned(value) => Self::Decoded(value),
        }
    }

    fn as_str<'a>(&'a self, query: &'a str) -> &'a str {
        match self {
            Self::Uri(range) => &query[range.clone()],
            Self::Decoded(value) => value,
        }
    }
}

pub(crate) struct QueryParameters(Vec<(QueryValue, QueryValue)>);

impl QueryParameters {
    pub(crate) fn new(query: &str) -> Self {
        // Count only a bounded prefix. Very long queries retain normal Vec growth.
        let capacity = if query.is_empty() { 0 } else {
            1 + query.as_bytes().iter().take(256).filter(|&&b| b == b'&').count().min(15)
        };
        let mut pairs = Vec::with_capacity(capacity);
        let mut start = 0;
        for pair in query.split('&') {
            let end = start + pair.len();
            if !pair.is_empty() {
                let separator = pair.find('=').map(|offset| start + offset);
                let key = start..separator.unwrap_or(end);
                let value = separator.map_or(end, |equals| equals + 1)..end;
                pairs.push((QueryValue::new(query, key), QueryValue::new(query, value)));
            }
            start = end + 1;
        }
        Self(pairs)
    }

    pub(crate) fn iter<'a>(
        &'a self,
        query: &'a str,
    ) -> impl DoubleEndedIterator<Item = (&'a str, &'a str)> {
        self.0
            .iter()
            .map(move |(key, value)| (key.as_str(query), value.as_str(query)))
    }
}

enum Kind {
    String,
    Integer,
    Float,
    Boolean,
}

// Bind short unescaped queries in a single pass without a heap index.
// All escaped, long and wider requests retain the shared decoder.
fn inline_query<'a>(query: &'a str, fields: &[Field]) -> Option<[Option<&'a str>; 8]> {
    if fields.len() > 8 || query.len() > 256
        || query.as_bytes().iter().any(|b| matches!(b, b'%' | b'+')) {
        return None;
    }
    let mut values = [None; 8];
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        for (index, field) in fields.iter().enumerate() {
            if !field.path && field.key == name {
                values[index] = Some(value);
            }
        }
    }
    Some(values)
}

struct Field {
    key: String,
    name: Py<PyString>,
    path: bool,
    kind: Kind,
    required: bool,
}

/// Precompiled path and query bindings for plain typed handler arguments.
#[pyclass(frozen)]
pub struct ScalarBindings {
    fields: Vec<Field>,
}

#[pymethods]
impl ScalarBindings {
    #[new]
    fn new(py: Python<'_>, specs: Vec<(Py<PyString>, bool, u8, bool)>) -> PyResult<Self> {
        let fields = specs
            .into_iter()
            .map(|(name, path, kind, required)| {
                let kind = match kind {
                    0 => Kind::String,
                    1 => Kind::Integer,
                    2 => Kind::Float,
                    3 => Kind::Boolean,
                    _ => return Err(PyValueError::new_err("Unsupported scalar binding")),
                };
                Ok(Field {
                    key: name.bind(py).to_str()?.to_owned(),
                    name,
                    path,
                    kind,
                    required,
                })
            })
            .collect::<PyResult<_>>()?;
        Ok(Self { fields })
    }
}

impl ScalarBindings {
    pub fn bind<'py>(&self, py: Python<'py>, job: &Job) -> PyResult<Bound<'py, PyDict>> {
        let values = PyDict::new(py);
        let inline = inline_query(job.parts.uri.query().unwrap_or_default(), &self.fields);
        for (index, field) in self.fields.iter().enumerate() {
            let name = field.name.bind(py);
            let raw = match &inline {
                Some(values) if !field.path => values[index],
                _ => job.last_scalar(field.path, &field.key),
            };
            let Some(raw) = raw else {
                if field.required {
                    return Err(PyValueError::new_err((index, true)));
                }
                continue;
            };
            match field.kind {
                Kind::String => values.set_item(name, raw)?,
                Kind::Integer => {
                    if let Some(value) =
                        (raw.len() <= 20).then(|| raw.parse::<i64>().ok()).flatten()
                    {
                        values.set_item(name, value)?;
                    } else {
                        // Python integers also accept arbitrary precision, Unicode digits and underscores.
                        let value = py
                            .get_type::<PyInt>()
                            .call1((raw,))
                            .map_err(|error| scalar_error(py, error, index))?;
                        values.set_item(name, value)?;
                    }
                }
                Kind::Float => {
                    let value = py
                        .get_type::<PyFloat>()
                        .call1((raw,))
                        .map_err(|error| scalar_error(py, error, index))?;
                    values.set_item(name, value)?;
                }
                Kind::Boolean => {
                    let value = if ["true", "1", "yes", "on", "t", "y"]
                        .iter()
                        .any(|word| raw.eq_ignore_ascii_case(word))
                    {
                        true
                    } else if ["false", "0", "no", "off", "f", "n"]
                        .iter()
                        .any(|word| raw.eq_ignore_ascii_case(word))
                    {
                        false
                    } else {
                        return Err(PyValueError::new_err((index, false)));
                    };
                    values.set_item(name, value)?;
                }
            }
        }
        Ok(values)
    }

    /// Bind all fields into a positional PyTuple when every parameter is present in order.
    /// Returns `Ok(None)` if an optional parameter is omitted before a present one (caller falls back to dict).
    pub fn bind_tuple<'py>(&self, py: Python<'py>, job: &Job) -> PyResult<Option<Bound<'py, PyTuple>>> {
        let inline = inline_query(job.parts.uri.query().unwrap_or_default(), &self.fields);
        let mut items: Vec<Py<PyAny>> = Vec::with_capacity(self.fields.len());
        let mut saw_missing = false;
        for (index, field) in self.fields.iter().enumerate() {
            let raw = match &inline {
                Some(values) if !field.path => values[index],
                _ => job.last_scalar(field.path, &field.key),
            };
            let Some(raw) = raw else {
                if field.required {
                    return Err(PyValueError::new_err((index, true)));
                }
                saw_missing = true;
                continue;
            };
            if saw_missing {
                return Ok(None);
            }
            let obj: Py<PyAny> = match field.kind {
                Kind::String => PyString::new(py, raw).into_any().unbind(),
                Kind::Integer => {
                    if let Some(value) =
                        (raw.len() <= 20).then(|| raw.parse::<i64>().ok()).flatten()
                    {
                        PyInt::new(py, value).into_any().unbind()
                    } else {
                        py.get_type::<PyInt>()
                            .call1((raw,))
                            .map_err(|error| scalar_error(py, error, index))?
                            .unbind()
                    }
                }
                Kind::Float => {
                    if let Some(value) = (!raw.contains('_'))
                        .then(|| raw.parse::<f64>().ok())
                        .flatten()
                        .filter(|v| v.is_finite())
                    {
                        PyFloat::new(py, value).into_any().unbind()
                    } else {
                        py.get_type::<PyFloat>()
                            .call1((raw,))
                            .map_err(|error| scalar_error(py, error, index))?
                            .unbind()
                    }
                }
                Kind::Boolean => {
                    let value = if ["true", "1", "yes", "on", "t", "y"]
                        .iter()
                        .any(|word| raw.eq_ignore_ascii_case(word))
                    {
                        true
                    } else if ["false", "0", "no", "off", "f", "n"]
                        .iter()
                        .any(|word| raw.eq_ignore_ascii_case(word))
                    {
                        false
                    } else {
                        return Err(PyValueError::new_err((index, false)));
                    };
                    PyBool::new(py, value).to_owned().into_any().unbind()
                }
            };
            items.push(obj);
        }
        Ok(Some(PyTuple::new(py, items)?))
    }
}

fn scalar_error(py: Python<'_>, error: PyErr, index: usize) -> PyErr {
    if error.is_instance_of::<PyValueError>(py) {
        PyValueError::new_err((index, false))
    } else {
        error
    }
}
