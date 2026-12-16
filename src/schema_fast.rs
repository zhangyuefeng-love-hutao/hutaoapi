//! Single-pass compiled Rust schema validator (zero-bloat alternative to `pydantic-core`).
//!
//! Validates JSON bytes directly into a target field `PyDict` in a single streaming pass
//! (skipping ignored unknown keys in Rust without allocating Python objects), and also
//! validates Python `dict` payloads using the same compiled field table.

use std::collections::HashMap;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyList, PyString, PyTuple};
use regex_lite::Regex;

use crate::json_fast::JsonParser;

#[derive(Clone, Copy, PartialEq, Eq)]
enum FieldKind {
    Str,
    Int,
    Float,
    Bool,
    List,
    Dict,
    Any,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExtraMode {
    Ignore,
    Forbid,
    Allow,
}

struct CompiledField {
    name: String,
    py_name: Py<PyString>,
    alias: Option<String>,
    kind: FieldKind,
    required: bool,
    allow_none: bool,
    default: Option<Py<PyAny>>,
    ge: Option<f64>,
    gt: Option<f64>,
    le: Option<f64>,
    lt: Option<f64>,
    min_length: Option<usize>,
    max_length: Option<usize>,
    pattern: Option<Regex>,
}

type ErrorTuple = (Vec<String>, String, String);

#[pyclass]
pub struct SchemaValidator {
    fields: Vec<CompiledField>,
    /// O(1) lookup from incoming key (field name or alias) -> (field index, is_alias).
    key_index: HashMap<String, (usize, bool)>,
    extra: ExtraMode,
    strip_whitespace: bool,
}

fn check_numeric_bounds(
    val: f64,
    field: &CompiledField,
    key: &str,
    errors: &mut Vec<ErrorTuple>,
) -> bool {
    if !val.is_finite() {
        errors.push((
            vec![key.to_owned()],
            "Input should be a finite number".to_owned(),
            "finite_number".to_owned(),
        ));
        return false;
    }
    let before = errors.len();
    if let Some(ge) = field.ge {
        if val < ge {
            errors.push((
                vec![key.to_owned()],
                format!("Input should be greater than or equal to {ge}"),
                "greater_than_equal".to_owned(),
            ));
        }
    }
    if let Some(gt) = field.gt {
        if val <= gt {
            errors.push((
                vec![key.to_owned()],
                format!("Input should be greater than {gt}"),
                "greater_than".to_owned(),
            ));
        }
    }
    if let Some(le) = field.le {
        if val > le {
            errors.push((
                vec![key.to_owned()],
                format!("Input should be less than or equal to {le}"),
                "less_than_equal".to_owned(),
            ));
        }
    }
    if let Some(lt) = field.lt {
        if val >= lt {
            errors.push((
                vec![key.to_owned()],
                format!("Input should be less than {lt}"),
                "less_than".to_owned(),
            ));
        }
    }
    errors.len() == before
}

fn check_len_bounds(
    len: usize,
    field: &CompiledField,
    key: &str,
    err_prefix: &str,
    errors: &mut Vec<ErrorTuple>,
) -> bool {
    let before = errors.len();
    if let Some(min_l) = field.min_length {
        if len < min_l {
            errors.push((
                vec![key.to_owned()],
                format!("{err_prefix} should have at least {min_l} items/characters"),
                "too_short".to_owned(),
            ));
        }
    }
    if let Some(max_l) = field.max_length {
        if len > max_l {
            errors.push((
                vec![key.to_owned()],
                format!("{err_prefix} should have at most {max_l} items/characters"),
                "too_long".to_owned(),
            ));
        }
    }
    errors.len() == before
}

impl SchemaValidator {
    fn validate_field_py<'py>(
        &self,
        py: Python<'py>,
        field: &CompiledField,
        key: &str,
        raw: &Bound<'py, PyAny>,
        out: &Bound<'py, PyDict>,
        errors: &mut Vec<ErrorTuple>,
    ) -> PyResult<()> {
        let py_name = field.py_name.bind(py);
        if raw.is_none() {
            if field.allow_none {
                out.set_item(py_name, py.None())?;
            } else {
                errors.push((
                    vec![key.to_owned()],
                    "Input cannot be null".to_owned(),
                    "none_not_allowed".to_owned(),
                ));
            }
            return Ok(());
        }

        match field.kind {
            FieldKind::Str => {
                let Ok(s) = raw.cast::<PyString>() else {
                    errors.push((
                        vec![key.to_owned()],
                        "Input should be a valid string".to_owned(),
                        "string_type".to_owned(),
                    ));
                    return Ok(());
                };
                let text = s.to_str()?;
                let val = if self.strip_whitespace { text.trim() } else { text };
                let char_len = val.chars().count();
                let ok_len = check_len_bounds(char_len, field, key, "String", errors);
                let mut ok_pat = true;
                if let Some(ref re) = field.pattern {
                    if !re.is_match(val) {
                        errors.push((
                            vec![key.to_owned()],
                            format!("String should match pattern '{}'", re.as_str()),
                            "string_pattern_mismatch".to_owned(),
                        ));
                        ok_pat = false;
                    }
                }
                if ok_len && ok_pat {
                    if !self.strip_whitespace || val.len() == text.len() {
                        out.set_item(py_name, s)?;
                    } else {
                        out.set_item(py_name, PyString::new(py, val))?;
                    }
                }
            }
            FieldKind::Int => {
                let parsed: Option<i64> = if raw.is_instance_of::<PyBool>() {
                    None
                } else if let Ok(v) = raw.extract::<i64>() {
                    Some(v)
                } else if let Ok(s) = raw.cast::<PyString>() {
                    s.to_str().ok().and_then(|t| t.trim().parse::<i64>().ok())
                } else if let Ok(f) = raw.cast::<PyFloat>() {
                    let fv = f.value();
                    if fv.is_finite()
                        && fv.fract() == 0.0
                        && fv >= i64::MIN as f64
                        && fv <= i64::MAX as f64
                    {
                        Some(fv as i64)
                    } else {
                        None
                    }
                } else {
                    None
                };
                match parsed {
                    Some(iv) => {
                        if check_numeric_bounds(iv as f64, field, key, errors) {
                            out.set_item(py_name, iv)?;
                        }
                    }
                    None => errors.push((
                        vec![key.to_owned()],
                        "Input should be a valid integer".to_owned(),
                        "int_parsing".to_owned(),
                    )),
                }
            }
            FieldKind::Float => {
                let parsed: Option<f64> = if raw.is_instance_of::<PyBool>() {
                    None
                } else if let Ok(v) = raw.extract::<f64>() {
                    Some(v)
                } else if let Ok(s) = raw.cast::<PyString>() {
                    s.to_str().ok().and_then(|t| t.trim().parse::<f64>().ok())
                } else {
                    None
                };
                match parsed {
                    Some(fv) => {
                        if check_numeric_bounds(fv, field, key, errors) {
                            out.set_item(py_name, fv)?;
                        }
                    }
                    None => errors.push((
                        vec![key.to_owned()],
                        "Input should be a valid number".to_owned(),
                        "float_parsing".to_owned(),
                    )),
                }
            }
            FieldKind::Bool => {
                let parsed: Option<bool> = if let Ok(b) = raw.cast::<PyBool>() {
                    Some(b.is_true())
                } else if let Ok(iv) = raw.extract::<i64>() {
                    match iv {
                        0 => Some(false),
                        1 => Some(true),
                        _ => None,
                    }
                } else if let Ok(s) = raw.cast::<PyString>() {
                    match s.to_str().unwrap_or("").trim().to_ascii_lowercase().as_str() {
                        "true" | "1" | "yes" | "on" => Some(true),
                        "false" | "0" | "no" | "off" => Some(false),
                        _ => None,
                    }
                } else {
                    None
                };
                match parsed {
                    Some(bv) => out.set_item(py_name, bv)?,
                    None => errors.push((
                        vec![key.to_owned()],
                        "Input should be a valid boolean".to_owned(),
                        "bool_parsing".to_owned(),
                    )),
                }
            }
            FieldKind::List => {
                if let Ok(lst) = raw.cast::<PyList>() {
                    if check_len_bounds(lst.len(), field, key, "List", errors) {
                        out.set_item(py_name, lst)?;
                    }
                } else {
                    errors.push((
                        vec![key.to_owned()],
                        "Input should be a valid list".to_owned(),
                        "list_type".to_owned(),
                    ));
                }
            }
            FieldKind::Dict => {
                if let Ok(d) = raw.cast::<PyDict>() {
                    if check_len_bounds(d.len(), field, key, "Dictionary", errors) {
                        out.set_item(py_name, d)?;
                    }
                } else {
                    errors.push((
                        vec![key.to_owned()],
                        "Input should be a valid dictionary".to_owned(),
                        "dict_type".to_owned(),
                    ));
                }
            }
            FieldKind::Any => {
                out.set_item(py_name, raw)?;
            }
        }
        Ok(())
    }

    fn validate_dict_inner<'py>(
        &self,
        py: Python<'py>,
        data: &Bound<'py, PyDict>,
    ) -> PyResult<(Option<Py<PyDict>>, Vec<ErrorTuple>)> {
        let out = PyDict::new(py);
        let mut errors: Vec<ErrorTuple> = Vec::new();

        if self.extra != ExtraMode::Ignore {
            for (k, v) in data.iter() {
                if let Ok(ks) = k.extract::<String>() {
                    if !self.key_index.contains_key(&ks) {
                        if self.extra == ExtraMode::Forbid {
                            errors.push((
                                vec![ks],
                                "Extra inputs are not permitted".to_owned(),
                                "extra_forbidden".to_owned(),
                            ));
                        } else if self.extra == ExtraMode::Allow {
                            out.set_item(k, v)?;
                        }
                    }
                }
            }
        }

        for field in &self.fields {
            let key = field.alias.as_deref().unwrap_or(&field.name);
            let raw_opt = match data.get_item(key)? {
                Some(v) => Some(v),
                None => {
                    if field.alias.is_some() {
                        data.get_item(&field.name)?
                    } else {
                        None
                    }
                }
            };

            let Some(raw) = raw_opt else {
                if let Some(ref def) = field.default {
                    out.set_item(field.py_name.bind(py), def.bind(py))?;
                } else if field.required {
                    errors.push((
                        vec![key.to_owned()],
                        "Field required".to_owned(),
                        "missing".to_owned(),
                    ));
                } else {
                    out.set_item(field.py_name.bind(py), py.None())?;
                }
                continue;
            };

            self.validate_field_py(py, field, key, &raw, &out, &mut errors)?;
        }

        if errors.is_empty() {
            Ok((Some(out.unbind()), errors))
        } else {
            Ok((None, errors))
        }
    }

    /// Direct single-pass UTF-8 JSON -> validated field `PyDict` (skips ignored extra values in Rust).
    fn validate_json_bytes<'py>(
        &self,
        py: Python<'py>,
        src: &[u8],
    ) -> PyResult<(Option<Py<PyDict>>, Vec<ErrorTuple>)> {
        let mut parser = JsonParser::new(src);
        parser.skip_ws();
        let Some(first) = parser.peek() else {
            return Ok((
                None,
                vec![(
                    vec![],
                    "Invalid JSON: Unexpected end of JSON input".to_owned(),
                    "json_invalid".to_owned(),
                )],
            ));
        };
        if first != b'{' {
            // Validate JSON syntax before reporting model_type vs json_invalid.
            if let Err(err) = parser.skip_value(0) {
                return Ok((
                    None,
                    vec![(vec![], format!("Invalid JSON: {err}"), "json_invalid".to_owned())],
                ));
            }
            parser.skip_ws();
            if parser.pos != parser.src.len() {
                return Ok((
                    None,
                    vec![(
                        vec![],
                        "Invalid JSON: Extra trailing data after JSON value".to_owned(),
                        "json_invalid".to_owned(),
                    )],
                ));
            }
            return Ok((
                None,
                vec![(
                    vec![],
                    "Input should be a valid object".to_owned(),
                    "model_type".to_owned(),
                )],
            ));
        }

        parser.pos += 1;
        let out = PyDict::new(py);
        let mut errors: Vec<ErrorTuple> = Vec::new();
        // 0 = unseen, 1 = seen by field name, 2 = seen by alias (alias wins over name).
        let mut seen: Vec<u8> = vec![0; self.fields.len()];
        let mut field_error_start: Vec<Option<(usize, usize)>> = vec![None; self.fields.len()];

        parser.skip_ws();
        if parser.peek() == Some(b'}') {
            parser.pos += 1;
        } else {
            loop {
                parser.skip_ws();
                if parser.peek() != Some(b'"') {
                    return Ok((
                        None,
                        vec![(
                            vec![],
                            "Invalid JSON: Expected string key in JSON object".to_owned(),
                            "json_invalid".to_owned(),
                        )],
                    ));
                }
                let key_cow = match parser.parse_str_raw() {
                    Ok(k) => k,
                    Err(err) => {
                        return Ok((
                            None,
                            vec![(vec![], format!("Invalid JSON: {err}"), "json_invalid".to_owned())],
                        ));
                    }
                };
                parser.skip_ws();
                if parser.peek() != Some(b':') {
                    return Ok((
                        None,
                        vec![(
                            vec![],
                            "Invalid JSON: Expected ':' after JSON object key".to_owned(),
                            "json_invalid".to_owned(),
                        )],
                    ));
                }
                parser.pos += 1;
                parser.skip_ws();

                let lookup = self.key_index.get(key_cow.as_ref()).copied();
                match lookup {
                    None => match self.extra {
                        ExtraMode::Ignore => {
                            if let Err(err) = parser.skip_value(1) {
                                return Ok((
                                    None,
                                    vec![(vec![], format!("Invalid JSON: {err}"), "json_invalid".to_owned())],
                                ));
                            }
                        }
                        ExtraMode::Forbid => {
                            if let Err(err) = parser.skip_value(1) {
                                return Ok((
                                    None,
                                    vec![(vec![], format!("Invalid JSON: {err}"), "json_invalid".to_owned())],
                                ));
                            }
                            errors.push((
                                vec![key_cow.into_owned()],
                                "Extra inputs are not permitted".to_owned(),
                                "extra_forbidden".to_owned(),
                            ));
                        }
                        ExtraMode::Allow => {
                            let val = match parser.parse_value(py, 1) {
                                Ok(v) => v,
                                Err(err) => {
                                    return Ok((
                                        None,
                                        vec![(vec![], format!("Invalid JSON: {err}"), "json_invalid".to_owned())],
                                    ));
                                }
                            };
                            out.set_item(key_cow.as_ref(), val)?;
                        }
                    },
                    Some((idx, is_alias)) => {
                        let rank: u8 = if is_alias { 2 } else { 1 };
                        if seen[idx] > rank {
                            // Alias already populated this field; skip lower-priority name value.
                            if let Err(err) = parser.skip_value(1) {
                                return Ok((
                                    None,
                                    vec![(vec![], format!("Invalid JSON: {err}"), "json_invalid".to_owned())],
                                ));
                            }
                        } else {
                            let field = &self.fields[idx];
                            let err_key = field.alias.as_deref().unwrap_or(&field.name);
                            // If a prior name-based attempt produced errors and alias overrides it, clear those errors.
                            if let Some((s, e)) = field_error_start[idx].take() {
                                if e <= errors.len() {
                                    errors.drain(s..e);
                                }
                            }
                            let before_err = errors.len();
                            if let Err(err) = self.parse_and_validate_field_json(
                                py,
                                &mut parser,
                                field,
                                err_key,
                                &out,
                                &mut errors,
                            ) {
                                return Ok((
                                    None,
                                    vec![(vec![], format!("Invalid JSON: {err}"), "json_invalid".to_owned())],
                                ));
                            }
                            if errors.len() > before_err {
                                field_error_start[idx] = Some((before_err, errors.len()));
                            }
                            seen[idx] = rank;
                        }
                    }
                }

                parser.skip_ws();
                match parser.peek() {
                    Some(b',') => parser.pos += 1,
                    Some(b'}') => {
                        parser.pos += 1;
                        break;
                    }
                    _ => {
                        return Ok((
                            None,
                            vec![(
                                vec![],
                                "Invalid JSON: Expected ',' or '}' in JSON object".to_owned(),
                                "json_invalid".to_owned(),
                            )],
                        ));
                    }
                }
            }
        }

        parser.skip_ws();
        if parser.pos != parser.src.len() {
            return Ok((
                None,
                vec![(
                    vec![],
                    "Invalid JSON: Extra trailing data after JSON value".to_owned(),
                    "json_invalid".to_owned(),
                )],
            ));
        }

        // Fill defaults / report missing required fields in declaration order.
        for (idx, field) in self.fields.iter().enumerate() {
            if seen[idx] != 0 {
                continue;
            }
            let key = field.alias.as_deref().unwrap_or(&field.name);
            if let Some(ref def) = field.default {
                out.set_item(field.py_name.bind(py), def.bind(py))?;
            } else if field.required {
                errors.push((
                    vec![key.to_owned()],
                    "Field required".to_owned(),
                    "missing".to_owned(),
                ));
            } else {
                out.set_item(field.py_name.bind(py), py.None())?;
            }
        }

        if errors.is_empty() {
            Ok((Some(out.unbind()), errors))
        } else {
            Ok((None, errors))
        }
    }

    /// Direct JSON token -> validated field fast path (zero intermediate Python object for scalars).
    fn parse_and_validate_field_json<'py>(
        &self,
        py: Python<'py>,
        parser: &mut JsonParser<'_>,
        field: &CompiledField,
        key: &str,
        out: &Bound<'py, PyDict>,
        errors: &mut Vec<ErrorTuple>,
    ) -> PyResult<()> {
        let Some(b) = parser.peek() else {
            return Err(parser.err("Unexpected end of JSON input"));
        };
        let py_name = field.py_name.bind(py);

        // Fast path: null
        if b == b'n' {
            if parser.src[parser.pos..].starts_with(b"null") {
                parser.pos += 4;
                if field.allow_none {
                    out.set_item(py_name, py.None())?;
                } else {
                    errors.push((
                        vec![key.to_owned()],
                        "Input cannot be null".to_owned(),
                        "none_not_allowed".to_owned(),
                    ));
                }
                return Ok(());
            }
            return Err(parser.err("Invalid JSON literal"));
        }

        match field.kind {
            FieldKind::Str if b == b'"' => {
                let s = parser.parse_str_raw()?;
                let val = if self.strip_whitespace {
                    s.as_ref().trim()
                } else {
                    s.as_ref()
                };
                let char_len = val.chars().count();
                let ok_len = check_len_bounds(char_len, field, key, "String", errors);
                let mut ok_pat = true;
                if let Some(ref re) = field.pattern {
                    if !re.is_match(val) {
                        errors.push((
                            vec![key.to_owned()],
                            format!("String should match pattern '{}'", re.as_str()),
                            "string_pattern_mismatch".to_owned(),
                        ));
                        ok_pat = false;
                    }
                }
                if ok_len && ok_pat {
                    out.set_item(py_name, PyString::new(py, val))?;
                }
                return Ok(());
            }
            FieldKind::Int if matches!(b, b'-' | b'0'..=b'9') => {
                let (token, is_float) = parser.scan_number_slice()?;
                let parsed = if !is_float {
                    token.parse::<i64>().ok()
                } else {
                    token.parse::<f64>().ok().and_then(|fv| {
                        if fv.is_finite()
                            && fv.fract() == 0.0
                            && fv >= i64::MIN as f64
                            && fv <= i64::MAX as f64
                        {
                            Some(fv as i64)
                        } else {
                            None
                        }
                    })
                };
                match parsed {
                    Some(iv) => {
                        if check_numeric_bounds(iv as f64, field, key, errors) {
                            out.set_item(py_name, iv)?;
                        }
                    }
                    None => errors.push((
                        vec![key.to_owned()],
                        "Input should be a valid integer".to_owned(),
                        "int_parsing".to_owned(),
                    )),
                }
                return Ok(());
            }
            FieldKind::Float if matches!(b, b'-' | b'0'..=b'9') => {
                let (token, _) = parser.scan_number_slice()?;
                match token.parse::<f64>() {
                    Ok(fv) => {
                        if check_numeric_bounds(fv, field, key, errors) {
                            out.set_item(py_name, fv)?;
                        }
                    }
                    Err(_) => errors.push((
                        vec![key.to_owned()],
                        "Input should be a valid number".to_owned(),
                        "float_parsing".to_owned(),
                    )),
                }
                return Ok(());
            }
            FieldKind::Bool if b == b't' || b == b'f' => {
                if b == b't' && parser.src[parser.pos..].starts_with(b"true") {
                    parser.pos += 4;
                    out.set_item(py_name, true)?;
                    return Ok(());
                }
                if b == b'f' && parser.src[parser.pos..].starts_with(b"false") {
                    parser.pos += 5;
                    out.set_item(py_name, false)?;
                    return Ok(());
                }
                return Err(parser.err("Invalid JSON literal"));
            }
            _ => {}
        }

        // General path (coercions like "123" -> int, containers, type errors).
        let raw = parser.parse_value(py, 1)?;
        self.validate_field_py(py, field, key, raw.bind(py), out, errors)
    }
}

#[pymethods]
impl SchemaValidator {
    #[new]
    #[pyo3(signature = (fields, extra="ignore", strip_whitespace=false))]
    fn new(
        py: Python<'_>,
        fields: &Bound<'_, PyList>,
        extra: &str,
        strip_whitespace: bool,
    ) -> PyResult<Self> {
        let extra_mode = match extra {
            "ignore" => ExtraMode::Ignore,
            "forbid" => ExtraMode::Forbid,
            "allow" => ExtraMode::Allow,
            _ => {
                return Err(PyValueError::new_err(
                    "extra must be 'ignore', 'forbid', or 'allow'",
                ))
            }
        };
        let mut compiled = Vec::with_capacity(fields.len());
        let mut key_index: HashMap<String, (usize, bool)> = HashMap::with_capacity(fields.len() * 2);
        for (idx, item) in fields.iter().enumerate() {
            let tup = item.cast::<PyTuple>()?;
            if tup.len() != 13 {
                return Err(PyValueError::new_err("Each field spec must be a 13-tuple"));
            }
            let name: String = tup.get_item(0)?.extract()?;
            let alias: Option<String> = tup.get_item(1)?.extract()?;
            let kind_str: String = tup.get_item(2)?.extract()?;
            let required: bool = tup.get_item(3)?.extract()?;
            let allow_none: bool = tup.get_item(4)?.extract()?;
            let def_obj = tup.get_item(5)?;
            let default = if def_obj.is_none() {
                None
            } else {
                Some(def_obj.unbind())
            };
            let ge: Option<f64> = tup.get_item(6)?.extract()?;
            let gt: Option<f64> = tup.get_item(7)?.extract()?;
            let le: Option<f64> = tup.get_item(8)?.extract()?;
            let lt: Option<f64> = tup.get_item(9)?.extract()?;
            let min_length: Option<usize> = tup.get_item(10)?.extract()?;
            let max_length: Option<usize> = tup.get_item(11)?.extract()?;
            let pattern_str: Option<String> = tup.get_item(12)?.extract()?;

            let kind = match kind_str.as_str() {
                "str" => FieldKind::Str,
                "int" => FieldKind::Int,
                "float" => FieldKind::Float,
                "bool" => FieldKind::Bool,
                "list" => FieldKind::List,
                "dict" => FieldKind::Dict,
                _ => FieldKind::Any,
            };
            let pattern = match pattern_str {
                Some(ref pat) => Some(
                    Regex::new(pat)
                        .map_err(|e| PyValueError::new_err(format!("Invalid regex {pat:?}: {e}")))?,
                ),
                None => None,
            };
            let py_name = PyString::new(py, &name).unbind();
            key_index.entry(name.clone()).or_insert((idx, false));
            if let Some(ref a) = alias {
                key_index.insert(a.clone(), (idx, true));
            }
            compiled.push(CompiledField {
                name,
                py_name,
                alias,
                kind,
                required,
                allow_none,
                default,
                ge,
                gt,
                le,
                lt,
                min_length,
                max_length,
                pattern,
            });
        }
        Ok(Self {
            fields: compiled,
            key_index,
            extra: extra_mode,
            strip_whitespace,
        })
    }

    fn validate_dict<'py>(
        &self,
        py: Python<'py>,
        data: &Bound<'py, PyDict>,
    ) -> PyResult<(Option<Py<PyDict>>, Vec<ErrorTuple>)> {
        self.validate_dict_inner(py, data)
    }

    fn validate_json<'py>(
        &self,
        py: Python<'py>,
        raw: &Bound<'py, PyAny>,
    ) -> PyResult<(Option<Py<PyDict>>, Vec<ErrorTuple>)> {
        if let Ok(b) = raw.cast::<PyBytes>() {
            return self.validate_json_bytes(py, b.as_bytes());
        }
        if let Ok(s) = raw.cast::<PyString>() {
            let text = s.to_str()?;
            return self.validate_json_bytes(py, text.as_bytes());
        }
        if let Ok(buf) = raw.extract::<Vec<u8>>() {
            return self.validate_json_bytes(py, &buf);
        }
        Ok((
            None,
            vec![(
                vec![],
                "Invalid JSON: expected bytes or str".to_owned(),
                "json_invalid".to_owned(),
            )],
        ))
    }
}
