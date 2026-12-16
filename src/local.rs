use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};

use axum::body::{Body, Bytes};
use axum::http::{HeaderName, HeaderValue, Method, Request, Uri};
use http_body_util::BodyExt;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::bridge::Headers;
use crate::bridge::Job;
use crate::files::{file_source, FileReply};
use crate::{forms, Route, RouteParams};
use std::net::SocketAddr;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot};

type Parsed = Result<forms::FormData, axum::http::StatusCode>;
static FORM_RUNTIME: OnceLock<Result<Runtime, std::io::Error>> = OnceLock::new();

#[pyclass(frozen)]
pub struct FormInput {
    sender: Mutex<Option<mpsc::Sender<Bytes>>>,
    result: Mutex<Option<oneshot::Receiver<Parsed>>>,
}

#[pymethods]
impl FormInput {
    fn send(&self, py: Python<'_>, bytes: &[u8]) -> PyResult<bool> {
        let chunk = Bytes::copy_from_slice(bytes);
        let sender = self
            .sender
            .lock()
            .map_err(|_| PyRuntimeError::new_err("Form sender poisoned"))?
            .clone();
        Ok(py.detach(|| sender.is_some_and(|sender| sender.blocking_send(chunk).is_ok())))
    }

    fn close(&self) {
        if let Ok(mut sender) = self.sender.lock() {
            sender.take();
        }
    }

    fn finish(&self, py: Python<'_>, job: &mut Job) -> PyResult<u16> {
        self.close();
        let result = self
            .result
            .lock()
            .map_err(|_| PyRuntimeError::new_err("Form worker poisoned"))?
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("Form input already consumed"))?;
        match py
            .detach(|| result.blocking_recv())
            .map_err(|_| PyRuntimeError::new_err("Form worker failed"))?
        {
            Ok(form) => {
                job.form = Some(Box::new(form));
                Ok(0)
            }
            Err(status) => Ok(status.as_u16()),
        }
    }
}

#[pyfunction]
pub fn begin_form(content_type: String, maximum: usize, threshold: usize) -> PyResult<FormInput> {
    let (sender, receiver) = mpsc::channel(2);
    let runtime = FORM_RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("hutaoapi-asgi-form")
                .build()
        })
        .as_ref()
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    let (result, parsed) = oneshot::channel();
    runtime.spawn(async move {
        let body = Body::from_stream(futures_util::stream::unfold(
            receiver,
            |mut receiver| async {
                receiver
                    .recv()
                    .await
                    .map(|data| (Ok::<_, std::io::Error>(data), receiver))
            },
        ));
        let _ = result.send(forms::parse(body, &content_type, maximum, threshold, None).await);
    });
    Ok(FormInput {
        sender: Mutex::new(Some(sender)),
        result: Mutex::new(Some(parsed)),
    })
}

type Methods = Vec<(String, usize, bool)>;
type Registry = BTreeMap<String, Methods>;
fn tree(entries: Registry) -> PyResult<matchit::Router<Methods>> {
    let mut router = matchit::Router::new();
    for (path, methods) in entries {
        router
            .insert(path, methods)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
    }
    Ok(router)
}

// Index the same HTTP path set (including methods other than GET so a literal
// POST route still blocks a dynamic GET). Axum remains the fallback for encoded
// paths, non-GET methods, upgrades and mounts with overlapping wildcards.
#[allow(dead_code)]
pub(crate) struct DirectGet {
    paths: matchit::Router<Methods>,
}

#[allow(dead_code)]
impl DirectGet {
    pub(crate) fn compile(routes: &[Route], has_mounts: bool) -> Option<Self> {
        let mut specs = Registry::new();
        for (index, (method, path, socket, fixed, form)) in routes.iter().enumerate() {
            if *socket || (has_mounts && path.contains(['{', '}'])) {
                continue;
            }
            let slot = specs.entry(path.clone()).or_default();
            if method == "GET" && fixed.is_none() {
                slot.push((method.clone(), index, *form));
            }
        }
        Some(Self { paths: tree(specs).ok()? })
    }

    pub(crate) fn lookup(
        &self, request: &Request<Body>, peer: Option<SocketAddr>,
    ) -> Option<(usize, bool, RouteParams)> {
        let path = request.uri().path();
        if request.method() != axum::http::Method::GET || path.contains('%')
            || request.headers().contains_key(axum::http::header::UPGRADE)
        {
            return None;
        }
        let hit = self.paths.at(path).ok()?;
        let (_, index, form) = hit.value.first()?;
        let params = hit.params.iter().map(|(key, value)| (key.to_owned(), value.to_owned())).collect();
        Some((*index, *form, RouteParams::Matched(params, peer)))
    }
}

#[pyclass(frozen)]
pub struct RouteSelector {
    http: matchit::Router<Methods>,
    websocket: matchit::Router<Methods>,
}

#[pymethods]
impl RouteSelector {
    #[new]
    fn new(routes: Vec<Route>, mounts: Vec<String>) -> PyResult<Self> {
        let mut http = Registry::new();
        let mut websocket = Registry::new();
        let count = routes.len();
        for (index, (method, path, upgrade, _, form)) in routes.into_iter().enumerate() {
            (if upgrade { &mut websocket } else { &mut http })
                .entry(path)
                .or_default()
                .push((method, index, form));
        }
        for (number, mount) in mounts.into_iter().enumerate() {
            let path = if mount.is_empty() { "/" } else { &mount };
            for (tree, index) in [
                (&mut http, count + number * 2),
                (&mut websocket, count + number * 2 + 1),
            ] {
                let mut patterns = vec![path.to_owned(), format!("{mount}/{{*hutao_mount}}")];
                if !mount.is_empty() {
                    patterns.push(format!("{mount}/"));
                }
                for pattern in patterns {
                    tree.entry(pattern)
                        .or_default()
                        .push(("*".to_owned(), index, false));
                }
            }
        }
        Ok(Self {
            http: tree(http)?,
            websocket: tree(websocket)?,
        })
    }

    #[allow(clippy::type_complexity)]
    fn select(
        &self,
        path: &str,
        method: &str,
        websocket: bool,
    ) -> (Option<usize>, Vec<(String, String)>, Vec<String>) {
        let tree = if websocket {
            &self.websocket
        } else {
            &self.http
        };
        let Ok(matched) = tree.at(path) else {
            return (None, Vec::new(), Vec::new());
        };
        let find = |method: &str| {
            matched
                .value
                .iter()
                .find(|(known, _, _)| known == method)
                .map(|entry| entry.1)
        };
        if let Some(index) = find(method)
            .or_else(|| if method == "HEAD" { find("GET") } else { None })
            .or_else(|| find("*"))
        {
            let parameters = matched
                .params
                .iter()
                .filter(|(name, _)| *name != "hutao_mount")
                .map(|(name, value)| (name.to_owned(), forms::decode_path(value).into_owned()))
                .collect();
            (Some(index), parameters, Vec::new())
        } else {
            let mut allowed: Vec<_> = matched
                .value
                .iter()
                .map(|(method, _, _)| method.clone())
                .collect();
            if allowed.iter().any(|method| method == "GET")
                && !allowed.iter().any(|method| method == "HEAD")
            {
                allowed.push("HEAD".to_owned());
            }
            (None, Vec::new(), allowed)
        }
    }
}

#[pyfunction]
pub fn local_request(
    method: &str,
    path: &str,
    query: &str,
    headers: Vec<(Vec<u8>, Vec<u8>)>,
    path_parameters: Vec<(String, String)>,
    body: &[u8],
) -> PyResult<Job> {
    let uri: Uri = if query.is_empty() {
        path.parse()
    } else {
        format!("{path}?{query}").parse()
    }
    .map_err(|_| PyValueError::new_err("Invalid request target"))?;
    let method: Method = method
        .parse()
        .map_err(|_| PyValueError::new_err("Invalid request method"))?;
    let (mut parts, _) = Request::new(()).into_parts();
    parts.method = method;
    parts.uri = uri;
    for (name, value) in headers {
        let name = HeaderName::from_bytes(&name)
            .map_err(|_| PyValueError::new_err("Invalid header name"))?;
        let value = HeaderValue::from_bytes(&value)
            .map_err(|_| PyValueError::new_err("Invalid header value"))?;
        parts.headers.append(name, value);
    }
    Ok(Job {
        route: 0,
        peer: None,
        parts,
        path_parameters,
        query_parameters: Default::default(),
        body: Bytes::copy_from_slice(body),
        form: None,
        validated_body: None,
        verified_auth: None,
        direct_ws: false,
        ws_max_message: 0,
        reply: None,
        execution: None,
    })
}

#[pyclass(frozen)]
pub struct LocalBody {
    inner: Mutex<(tokio::runtime::Runtime, Body)>,
}

#[pymethods]
impl LocalBody {
    fn next<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let value = py
            .detach(|| {
                let mut lock = self
                    .inner
                    .lock()
                    .map_err(|_| "File body queue poisoned".to_owned())?;
                let (runtime, body) = &mut *lock;
                while let Some(frame) = runtime.block_on(body.frame()) {
                    if let Ok(data) = frame.map_err(|error| error.to_string())?.into_data() {
                        return Ok::<_, String>(Some(data));
                    }
                }
                Ok(None)
            })
            .map_err(PyRuntimeError::new_err)?;
        Ok(value.map(|value| PyBytes::new(py, &value)))
    }
}

#[pyfunction]
#[pyo3(signature = (job, path, status, media_type, filename, disposition, headers))]
pub fn local_file(
    py: Python<'_>,
    job: &Job,
    path: &Bound<'_, PyAny>,
    status: u16,
    media_type: Option<String>,
    filename: Option<String>,
    disposition: String,
    headers: Headers,
) -> PyResult<(u16, Vec<(String, Vec<u8>)>, LocalBody)> {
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
    file.request_headers(&job.parts.method, &job.parts.headers);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    let response = py.detach(|| runtime.block_on(file.response()));
    let (parts, body) = response.into_parts();
    Ok((
        parts.status.as_u16(),
        parts
            .headers
            .iter()
            .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
            .collect(),
        LocalBody {
            inner: Mutex::new((runtime, body)),
        },
    ))
}
