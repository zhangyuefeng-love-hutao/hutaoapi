use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

enum Node {
    Leaf(Py<PyAny>),
    Text,
    Int,
    Float,
    Bool,
    List(Box<Node>),
    Map(Box<Node>, Box<Node>),
    Union(Vec<Node>),
    Optional(Box<Node>),
    Literal(Py<PyTuple>),
    Tagged(String, Py<PyDict>),
}

impl Node {
    fn compile(spec: &Bound<'_, PyTuple>) -> PyResult<Self> {
        let kind = spec.get_item(0)?.extract::<String>()?;
        let child = |index| -> PyResult<Box<Node>> {
            Ok(Box::new(Self::compile(spec.get_item(index)?.cast()?)?))
        };
        Ok(match kind.as_str() {
            "leaf" => Self::Leaf(spec.get_item(1)?.unbind()),
            "str" => Self::Text,
            "int" => Self::Int,
            "float" => Self::Float,
            "bool" => Self::Bool,
            "list" => Self::List(child(1)?),
            "map" => Self::Map(child(1)?, child(2)?),
            "union" => Self::Union(
                spec.get_item(1)?
                    .cast::<PyTuple>()?
                    .iter()
                    .map(|member| Self::compile(member.cast()?))
                    .collect::<PyResult<_>>()?,
            ),
            "optional" => Self::Optional(child(1)?),
            "literal" => Self::Literal(spec.get_item(1)?.cast_into::<PyTuple>()?.unbind()),
            "tagged" => Self::Tagged(
                spec.get_item(1)?.extract()?,
                spec.get_item(2)?.cast_into::<PyDict>()?.unbind(),
            ),
            _ => return Err(PyValueError::new_err("unknown native model plan node")),
        })
    }
}

#[pyclass]
pub(crate) struct ModelPlan {
    node: Node,
    leaf: Py<PyAny>,
    error: Py<PyAny>,
}

#[pymethods]
impl ModelPlan {
    #[new]
    fn new(spec: &Bound<'_, PyTuple>, leaf: Py<PyAny>, error: Py<PyAny>) -> PyResult<Self> {
        Ok(Self {
            node: Node::compile(spec)?,
            leaf,
            error,
        })
    }

    fn validate<'py>(
        &self,
        value: Bound<'py, PyAny>,
        location: &Bound<'py, PyTuple>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.value(&self.node, value, location)
    }
}

fn extend<'py>(
    location: &Bound<'py, PyTuple>,
    part: Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyTuple>> {
    let mut path: Vec<_> = location.iter().collect();
    path.push(part);
    PyTuple::new(location.py(), path)
}

impl ModelPlan {
    fn leaf<'py>(
        &self,
        value: Bound<'py, PyAny>,
        annotation: &Bound<'py, PyAny>,
        location: &Bound<'py, PyTuple>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.leaf
            .bind(value.py())
            .call1((value, annotation, location))
    }

    fn error(&self, location: &Bound<'_, PyTuple>, kind: &str, message: &str) -> PyErr {
        let py = location.py();
        let result = (|| {
            let detail = PyDict::new(py);
            detail.set_item("loc", location)?;
            detail.set_item("type", kind)?;
            detail.set_item("msg", message)?;
            self.error.bind(py).call1((vec![detail],))
        })();
        match result {
            Ok(value) => PyErr::from_value(value),
            Err(error) => error,
        }
    }

    fn collect<'py>(
        &self,
        result: PyResult<Bound<'py, PyAny>>,
        errors: &Bound<'py, PyList>,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        let py = errors.py();
        match result {
            Ok(value) => Ok(Some(value)),
            Err(err) if err.matches(py, self.error.bind(py))? => {
                for detail in err.value(py).call_method0("errors")?.try_iter()? {
                    errors.append(detail?)?;
                }
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    fn finish<'py>(
        &self,
        value: Bound<'py, PyAny>,
        errors: Bound<'py, PyList>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if errors.is_empty() {
            Ok(value)
        } else {
            Err(PyErr::from_value(
                self.error.bind(errors.py()).call1((errors,))?,
            ))
        }
    }

    fn value<'py>(
        &self,
        node: &Node,
        value: Bound<'py, PyAny>,
        location: &Bound<'py, PyTuple>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let py = value.py();
        match node {
            Node::Leaf(annotation) => self.leaf(value, annotation.bind(py), location),
            Node::Text => {
                if value.is_instance_of::<PyString>() {
                    Ok(value)
                } else {
                    Err(self.error(location, "string_type", "Input should be a valid string"))
                }
            }
            Node::Int | Node::Float => {
                let (target, type_error, parse_error, message) = if matches!(node, Node::Int) {
                    (
                        py.get_type::<PyInt>(),
                        "int_type",
                        "int_parsing",
                        "Input should be a valid integer",
                    )
                } else {
                    (
                        py.get_type::<PyFloat>(),
                        "float_type",
                        "float_parsing",
                        "Input should be a valid number",
                    )
                };
                if value.is_instance_of::<PyBool>() {
                    return Err(self.error(location, type_error, message));
                }
                match target.call1((value,)) {
                    Err(err)
                        if err.is_instance_of::<PyTypeError>(py)
                            || err.is_instance_of::<PyValueError>(py) =>
                    {
                        Err(self.error(location, parse_error, message))
                    }
                    result => result,
                }
            }
            Node::Bool => {
                if value.is_instance_of::<PyBool>() {
                    return Ok(value);
                }
                let parsed = if let Ok(text) = value.cast::<PyString>() {
                    match text.to_str()?.to_lowercase().as_str() {
                        "true" | "1" | "yes" | "on" => Some(true),
                        "false" | "0" | "no" | "off" => Some(false),
                        _ => None,
                    }
                } else if value.is_instance_of::<PyInt>() {
                    match value.extract::<i64>() {
                        Ok(0) => Some(false),
                        Ok(1) => Some(true),
                        _ => None,
                    }
                } else {
                    None
                };
                match parsed {
                    Some(value) => Ok(PyBool::new(py, value).to_owned().into_any()),
                    None => {
                        Err(self.error(location, "bool_parsing", "Input should be a valid boolean"))
                    }
                }
            }
            Node::List(item) => {
                if !value.is_instance_of::<PyList>() && !value.is_instance_of::<PyTuple>() {
                    return Err(self.error(location, "list_type", "Input should be a valid list"));
                }
                let output = PyList::empty(py);
                let errors = PyList::empty(py);
                for (index, raw) in value.try_iter()?.enumerate() {
                    let loc = extend(location, index.into_pyobject(py)?.into_any())?;
                    if let Some(child) = self.collect(self.value(item, raw?, &loc), &errors)? {
                        output.append(child)?;
                    }
                }
                self.finish(output.into_any(), errors)
            }
            Node::Map(key, item) => {
                let Ok(mapping) = value.cast::<PyDict>() else {
                    return Err(self.error(
                        location,
                        "dict_type",
                        "Input should be a valid dictionary",
                    ));
                };
                let output = PyDict::new(py);
                let errors = PyList::empty(py);
                for (raw_key, raw_value) in mapping.iter() {
                    let loc = extend(location, raw_key.clone())?;
                    if let Some(key) = self.collect(self.value(key, raw_key, &loc), &errors)? {
                        if let Some(item) =
                            self.collect(self.value(item, raw_value, &loc), &errors)?
                        {
                            output.set_item(key, item)?;
                        }
                    }
                }
                self.finish(output.into_any(), errors)
            }
            Node::Union(members) => {
                let mut last = None;
                for member in members {
                    match self.value(member, value.clone(), location) {
                        Ok(result) => return Ok(result),
                        Err(err) if err.matches(py, self.error.bind(py))? => last = Some(err),
                        Err(err) => return Err(err),
                    }
                }
                Err(last.unwrap_or_else(|| {
                    self.error(location, "union_tag_invalid", "Invalid union value")
                }))
            }
            Node::Optional(member) => {
                if value.is_none() {
                    Ok(value)
                } else {
                    self.value(member, value, location)
                }
            }
            Node::Literal(choices) => {
                let choices = choices.bind(py);
                if choices.contains(&value)? {
                    Ok(value)
                } else {
                    let message = format!(
                        "Input should be one of {}",
                        PyList::new(py, choices.iter())?.repr()?
                    );
                    Err(self.error(location, "literal_error", &message))
                }
            }
            Node::Tagged(tag, cases) => {
                let Ok(object) = value.cast::<PyDict>() else {
                    // Model instances use the original Python type to select the member.
                    for (_, member) in cases.bind(py).iter() {
                        if value.is_instance(&member)? {
                            return Ok(value);
                        }
                    }
                    return Err(self.error(
                        location,
                        "model_type",
                        "Input should be a valid object",
                    ));
                };
                let tag_location = extend(location, tag.into_pyobject(py)?.into_any())?;
                let Some(label) = object.get_item(tag)? else {
                    return Err(self.error(
                        &tag_location,
                        "union_tag_missing",
                        "Discriminator field required",
                    ));
                };
                let case = cases.bind(py).get_item(&label).ok().flatten();
                let Some(member) = case else {
                    return Err(self.error(
                        &tag_location,
                        "union_tag_invalid",
                        "Unknown discriminator value",
                    ));
                };
                self.leaf(value, &member, location)
            }
        }
    }
}
