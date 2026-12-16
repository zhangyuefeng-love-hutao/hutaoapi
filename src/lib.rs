use std::future::ready;
use std::io;
use std::net::{SocketAddr, TcpListener, ToSocketAddrs};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body, Bytes, HttpBody};
#[cfg(feature = "ws")]
use axum::extract::WebSocketUpgrade;
use axum::extract::{FromRequestParts, RawPathParams, Request};
use axum::http::header::{
    HeaderName, HeaderValue, CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, TRANSFER_ENCODING, UPGRADE,
};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, MethodFilter, MethodRouter};
use axum::Router;
use futures_util::future::Either;
use hyper_util::rt::TokioIo;
use pyo3::exceptions::{PyOSError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::runtime::Builder;
use tokio::sync::{oneshot, watch, Semaphore};
use tower::{service_fn, ServiceExt};

mod asgi;
mod binding;
mod bridge;
mod client;
mod cors;
mod dependency;
mod env_fast;
mod exceptions;
mod execution;
mod files;
mod forms;
mod json_fast;
mod local;
mod loop_native;
mod middleware_native;
mod model_plan;
mod native_eco;
mod plugins;
mod route_plan;
mod schema_fast;
mod staticfiles;
#[cfg(feature = "tls")]
mod tls;
mod transport;
#[cfg(feature = "watcher")]
mod watcher;
#[cfg(feature = "ws")]
mod ws_direct;

use bridge::{Bridge, HandlerResponse, Job, ReplyBody};
use execution::{CancelOnDrop, JobExecution, RouteQueues, Signal};
use middleware_native::{EdgeConfig, GzipConfig, LogFormat, Metrics, ProxyHeadersConfig, RateLimiter};

type Route = (String, String, bool, Option<(u16, Vec<u8>)>, bool);
type StaticMount = (String, String, bool);

struct DispatchState {
    bridge: Py<Bridge>,
    body_limit: usize,
    #[cfg(feature = "ws")]
    shutdown: watch::Receiver<bool>,
    admissions: Option<Arc<Semaphore>>,
    body_budget: Option<Arc<Semaphore>>,
    cancel_requests: bool,
    next_execution: AtomicU64,
    route_queues: Arc<[Option<Arc<RouteQueues>>]>,
    max_upload_bytes: usize,
    spool_threshold: usize,
    upload_staging_budget: Option<Arc<Semaphore>>,
    #[cfg_attr(not(all(unix, feature = "ws")), allow(dead_code))]
    is_tls: bool,
}

const JSON_CONTENT_TYPE: HeaderValue = HeaderValue::from_static("application/json");

async fn buffered_json(
    request: Request,
    status: StatusCode,
    body: Bytes,
    limit: usize,
) -> Response {
    if request.body().size_hint().lower() > limit as u64 {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, JSON_CONTENT_TYPE);
    response
}

// Native replies must stop when Python stops servicing its event loop.
struct LoopLease {
    start: Instant,
    until_ms: AtomicU64,
}

impl LoopLease {
    fn now(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }
    fn live(&self) -> bool {
        self.now() < self.until_ms.load(Ordering::Relaxed)
    }
}

#[pyclass]
struct Server {
    lease: Arc<LoopLease>,
    cache: Option<Arc<plugins::NativeResponseCache>>,
    #[pyo3(get)]
    port: u16,
    shutdown: Option<watch::Sender<bool>>,
    worker: Option<JoinHandle<io::Result<()>>>,
}

#[pymethods]
impl Server {
    fn renew_literals(&self) {
        self.lease.until_ms.store(self.lease.now() + 500, Ordering::Relaxed);
    }

    #[pyo3(signature = (prefix=None))]
    fn invalidate_cache(&self, prefix: Option<&str>) {
        if let Some(ref cache) = self.cache {
            cache.invalidate(prefix);
        }
    }

    fn stop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
    }

    fn join(&mut self, py: Python<'_>) -> PyResult<()> {
        if let Some(worker) = self.worker.take() {
            py.detach(|| worker.join())
                .map_err(|_| PyRuntimeError::new_err("HTTP server thread panicked"))?
                .map_err(|error| PyOSError::new_err(error.to_string()))?;
        }
        Ok(())
    }
}

enum RouteParams {
    Extract,
    Matched(Vec<(String, String)>, Option<SocketAddr>),
}

async fn dispatch(
    request: Request,
    route: usize,
    parameters: RouteParams,
    websocket: bool,
    form_route: bool,
    body_schema: Option<Arc<route_plan::NativeBodySchema>>,
    state: Arc<DispatchState>,
) -> Response {
    let admission = match state.admissions.as_ref().map(|limit| Arc::clone(limit).try_acquire_owned()) {
        Some(Ok(permit)) => Some(permit),
        Some(Err(_)) => {
            return (StatusCode::SERVICE_UNAVAILABLE, [("retry-after", "1")]).into_response();
        }
        None => None,
    };
    let body_limit = state.body_limit;
    let (mut parts, body) = request.into_parts();
    #[cfg(all(unix, feature = "ws"))]
    let direct_upgrade = if websocket
        && !state.is_tls
        && parts.version == axum::http::Version::HTTP_11
        && parts.method == axum::http::Method::GET
    {
        let version_ok = parts
            .headers
            .get("sec-websocket-version")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.trim() == "13");
        let ws_key = parts
            .headers
            .get("sec-websocket-key")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned);
        if version_ok {
            if let Some(key) = ws_key {
                if let Some(on_upgrade) = parts.extensions.remove::<hyper::upgrade::OnUpgrade>() {
                    let client_protocols: Vec<String> = parts
                        .headers
                        .get_all("sec-websocket-protocol")
                        .iter()
                        .filter_map(|v| v.to_str().ok())
                        .flat_map(|s| s.split(','))
                        .map(|p| p.trim().to_owned())
                        .filter(|p| !p.is_empty())
                        .collect();
                    Some((on_upgrade, key, client_protocols))
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };
    #[cfg(feature = "ws")]
    let direct_ws_ready = {
        #[cfg(unix)]
        {
            direct_upgrade.is_some()
        }
        #[cfg(not(unix))]
        {
            false
        }
    };
    #[cfg(not(feature = "ws"))]
    let direct_ws_ready = false;
    #[cfg(feature = "ws")]
    let upgrade = if websocket && !direct_ws_ready {
        match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
            Ok(upgrade) => Some(
                upgrade
                    .max_message_size(body_limit)
                    .max_frame_size(body_limit),
            ),
            Err(rejection) => return rejection.into_response(),
        }
    } else {
        None
    };
    #[cfg(not(feature = "ws"))]
    if websocket {
        return StatusCode::NOT_IMPLEMENTED.into_response();
    }
    let (path_parameters, peer) = match parameters {
        RouteParams::Matched(values, peer) => (values, peer),
        RouteParams::Extract => match RawPathParams::from_request_parts(&mut parts, &()).await {
            Ok(parameters) => {
                let values = parameters
                    .iter()
                    .map(|(key, value)| (key.to_owned(), value.to_owned()))
                    .collect();
                (values, None)
            }
            Err(rejection) => return rejection.into_response(),
        },
    };
    let mut form = None;
    let raw_content_type = parts
        .headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok());
    let mime = raw_content_type.map(|value| value.split(';').next().unwrap_or("").trim());
    let is_multipart = mime.is_some_and(|m| m.eq_ignore_ascii_case("multipart/form-data"));
    let is_urlencoded =
        mime.is_some_and(|m| m.eq_ignore_ascii_case("application/x-www-form-urlencoded"));
    let allowance = if is_multipart || (form_route && is_urlencoded) {
        if is_urlencoded { state.max_upload_bytes.min(8 * 1024 * 1024) } else { state.max_upload_bytes }
    } else {
        body_limit
    };
    let body_reservation = if let Some(budget) = &state.body_budget {
        // Unknown-length requests reserve their entire permitted size before reading any frames.
        let size = body.size_hint().exact().unwrap_or(allowance as u64);
        if size > allowance as u64 {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        if size == 0 {
            None
        } else {
            match u32::try_from(size).ok().and_then(|size| Arc::clone(budget).try_acquire_many_owned(size).ok()) {
                Some(permit) => Some(permit),
                None => return (StatusCode::SERVICE_UNAVAILABLE, [("retry-after", "1")]).into_response(),
            }
        }
    } else {
        None
    };
    let body = if form_route && (is_multipart || is_urlencoded) {
        let content_type = raw_content_type.unwrap_or_default();
        if body.size_hint().lower() > state.max_upload_bytes as u64 {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        match Box::pin(forms::parse(
            body,
            content_type,
            state.max_upload_bytes,
            state.spool_threshold,
            state.upload_staging_budget.as_ref(),
        ))
        .await
        {
            Ok(data) => form = Some(Box::new(data)),
            Err(status) => return status.into_response(),
        }
        Bytes::new()
    } else if body.size_hint().exact() == Some(0) {
        Bytes::new()
    } else {
        let effective_limit = allowance;
        match to_bytes(body, effective_limit).await {
            Ok(body) => body,
            Err(error) => {
                if std::error::Error::source(&error)
                    .is_some_and(|source| source.is::<http_body_util::LengthLimitError>())
                {
                    return StatusCode::PAYLOAD_TOO_LARGE.into_response();
                }
                return StatusCode::BAD_REQUEST.into_response();
            }
        }
    };

    let validated_body = if !form_route {
        if let Some(schema) = body_schema {
            match schema.validate(&body) {
                Ok(valid) => Some(Box::new(valid)),
                Err(resp_422) => return resp_422,
            }
        } else {
            None
        }
    } else {
        None
    };

    // Request routing extensions (including decoded path params) are no longer
    // needed across the bridge. Keep only the effective peer and optional native auth.
    let peer = peer.or_else(|| parts.extensions.get::<SocketAddr>().copied());
    let verified_auth = parts
        .extensions
        .remove::<plugins::VerifiedAuth>()
        .map(Box::new);
    parts.extensions = Default::default();
    let (reply, response) = oneshot::channel();
    let bridge = state.bridge.get();
    let signal = state.cancel_requests.then(|| Arc::new(Signal {
        id: state.next_execution.fetch_add(1, Ordering::Relaxed),
        cancelled: AtomicBool::new(false),
    }));
    let execution = if state.cancel_requests
        || !state.route_queues.is_empty()
        || admission.is_some()
        || body_reservation.is_some()
    {
        let queue = state.route_queues.get(route).and_then(Option::as_ref)
            .map(|metrics| (Arc::clone(metrics), Instant::now()));
        Some(Box::new(JobExecution { signal: signal.clone(), _request: admission, _bytes: body_reservation, queue }))
    } else {
        None
    };
    if bridge
        .submit(Job {
            route,
            peer,
            parts,
            path_parameters,
            query_parameters: Default::default(),
            body,
            form,
            validated_body,
            verified_auth,
            reply: Some(reply),
            execution,
            direct_ws: direct_ws_ready,
            ws_max_message: body_limit,
        })
        .is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }

    let mut cancel = CancelOnDrop { bridge, signal };
    let result = response.await;
    cancel.signal = None;
    match result {
        Ok(HandlerResponse::Http(status, content_type, body, headers)) => {
            if content_type.is_none() && headers.is_none() {
                if let ReplyBody::Buffered(data) = body {
                    let mut response = Response::new(Body::from(data));
                    let Ok(status) = StatusCode::from_u16(status) else {
                        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    };
                    *response.status_mut() = status;
                    response.headers_mut().insert(CONTENT_TYPE, JSON_CONTENT_TYPE);
                    return response;
                }
            }
            let mut response = Response::builder().status(status);
            response = if let Some(content_type) = content_type {
                response.header(CONTENT_TYPE, content_type)
            } else {
                response.header(CONTENT_TYPE, JSON_CONTENT_TYPE)
            };
            for (name, value) in headers.into_iter().flatten() {
                match name.parse::<HeaderName>() {
                    Ok(name) if name == CONTENT_LENGTH || name == TRANSFER_ENCODING => (),
                    Ok(name) => response = response.header(name, value),
                    Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                }
            }
            let body = match body {
                ReplyBody::Buffered(body) => Body::from(body),
                ReplyBody::Streaming(stream) => stream.into_body(),
            };
            response
                .body(body)
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Ok(HandlerResponse::File(file)) => Box::pin(file.response()).await,
        Ok(HandlerResponse::AsgiHttp(status, mut headers, body)) => {
            headers.remove(TRANSFER_ENCODING);
            let body = match body {
                ReplyBody::Buffered(body) => Body::from(body),
                ReplyBody::Streaming(stream) => stream.into_body(),
            };
            let mut response = Response::new(body);
            let Ok(status) = StatusCode::from_u16(status) else {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            };
            *response.status_mut() = status;
            *response.headers_mut() = headers;
            response
        }
        #[cfg(all(unix, feature = "ws"))]
        Ok(HandlerResponse::DirectWebSocket(handover)) => {
            let Some((on_upgrade, ws_key, client_protocols)) = direct_upgrade else {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            };
            let accept = ws_direct::compute_ws_accept(&ws_key);
            let mut builder = Response::builder()
                .status(StatusCode::SWITCHING_PROTOCOLS)
                .header(UPGRADE, "websocket")
                .header(CONNECTION, "Upgrade")
                .header("sec-websocket-accept", accept);
            if let Some(proto) = handover.protocol {
                if client_protocols.iter().any(|p| p == &proto) {
                    builder = builder.header("sec-websocket-protocol", proto);
                }
            }
            tokio::spawn(async move {
                let handed = match on_upgrade.await {
                    Ok(upgraded) => match upgraded.downcast::<TokioIo<tokio::net::TcpStream>>() {
                        Ok(parts) => match parts.io.into_inner().into_std() {
                            Ok(std_stream) => {
                                Some((std::os::fd::OwnedFd::from(std_stream), parts.read_buf))
                            }
                            Err(_) => None,
                        },
                        Err(_) => None,
                    },
                    Err(_) => None,
                };
                if let Some(pair) = handed {
                    let _ = handover.tx.send(pair);
                } else {
                    drop(handover.tx);
                }
                Python::attach(|py| {
                    let _ = handover.wake.call0(py);
                });
            });
            builder
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        #[cfg(feature = "ws")]
        Ok(HandlerResponse::WebSocket(mut transport)) => {
            let Some(mut upgrade) = upgrade else {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            };
            if let Some(protocol) = transport.protocol.take() {
                upgrade = upgrade.protocols([protocol]);
            }
            let shutdown = state.shutdown.clone();
            let state = Arc::clone(&state);
            upgrade.on_upgrade(move |socket| async move {
                transport.run(socket, shutdown, state.bridge.get()).await
            })
        }
        #[cfg(not(feature = "ws"))]
        Ok(HandlerResponse::WebSocket(_)) => StatusCode::NOT_IMPLEMENTED.into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

fn is_upgrade(request: &Request) -> bool {
    fn has_token(request: &Request, name: HeaderName, token: &str) -> bool {
        request.headers().get_all(name).iter().any(|value| {
            value.to_str().is_ok_and(|value| {
                value
                    .split(',')
                    .any(|entry| entry.trim().eq_ignore_ascii_case(token))
            })
        })
    }
    has_token(request, UPGRADE, "websocket") && has_token(request, CONNECTION, "upgrade")
}

fn add_route(router: Router, path: &str, route: MethodRouter) -> PyResult<Router> {
    catch_unwind(AssertUnwindSafe(|| router.route(path, route)))
        .map_err(|_| PyValueError::new_err(format!("conflicting or invalid route {path}")))
}

fn make_router(
    routes: Vec<Route>,
    mounts: Vec<String>,
    static_mounts: Vec<StaticMount>,
    state: Arc<DispatchState>,
    error_routes: Option<(usize, usize)>,
) -> PyResult<Router> {
    let mut router = Router::new();
    let mut socket_router = Router::new();
    let protocols = !mounts.is_empty() || routes.iter().any(|route| route.2);
    let mount_start = routes.len();
    for (index, (method, path, websocket, static_json, form_route)) in
        routes.into_iter().enumerate()
    {
        let filter = match method.as_str() {
            "GET" => MethodFilter::GET,
            "POST" => MethodFilter::POST,
            "PUT" => MethodFilter::PUT,
            "PATCH" => MethodFilter::PATCH,
            "DELETE" => MethodFilter::DELETE,
            "HEAD" => MethodFilter::HEAD,
            "OPTIONS" => MethodFilter::OPTIONS,
            _ => {
                return Err(PyValueError::new_err(format!(
                    "unsupported method {method}"
                )))
            }
        };
        let route = if let Some((status, body)) = static_json {
            let body = Bytes::from(body);
            let status = StatusCode::from_u16(status)
                .map_err(|_| PyValueError::new_err("Invalid fixed JSON status"))?;
            let limit = state.body_limit;
            MethodRouter::new().on(filter, move |request: Request| {
                buffered_json(request, status, body.clone(), limit)
            })
        } else {
            let state = Arc::clone(&state);
            let has_parameters = path.contains('{');
            MethodRouter::new().on(filter, move |request: Request| {
                dispatch(
                    request,
                    index,
                    if has_parameters {
                        RouteParams::Extract
                    } else {
                        RouteParams::Matched(Vec::new(), None)
                    },
                    websocket,
                    form_route,
                    None,
                    Arc::clone(&state),
                )
            })
        };
        if websocket {
            socket_router = add_route(socket_router, &path, route)?;
        } else {
            router = add_route(router, &path, route)?;
        }
    }
    for (index, path) in mounts.into_iter().enumerate() {
        let path = path.trim_end_matches('/');
        for (websocket, target) in [(false, &mut router), (true, &mut socket_router)] {
            let state = Arc::clone(&state);
            let slot = mount_start + index * 2 + usize::from(websocket);
            let handler = any(move |request: Request| {
                dispatch(
                    request, slot, RouteParams::Matched(Vec::new(), None),
                    websocket, false, None, Arc::clone(&state),
                )
            });
            let current = std::mem::take(target);
            *target = add_route(
                current,
                if path.is_empty() { "/" } else { path },
                handler.clone(),
            )?;
            if !path.is_empty() {
                let current = std::mem::take(target);
                *target = add_route(current, &format!("{path}/"), handler.clone())?;
            }
            let current = std::mem::take(target);
            *target = add_route(current, &format!("{path}/{{*hutao_mount}}"), handler)?;
        }
    }
    for (prefix, directory, html) in static_mounts {
        let path = prefix.trim_end_matches('/');
        let prefix_arc: Arc<str> = Arc::from(path);
        let dir = Arc::new(
            staticfiles::StaticDirectory::open_root(directory.into(), html)
                .map_err(|error| PyOSError::new_err(error.to_string()))?,
        );
        let handler = any(move |request: Request| {
            staticfiles::serve_native(request, Arc::clone(&prefix_arc), Arc::clone(&dir))
        });
        let current = std::mem::take(&mut router);
        router = add_route(
            current,
            if path.is_empty() { "/" } else { path },
            handler.clone(),
        )?;
        if !path.is_empty() {
            let current = std::mem::take(&mut router);
            router = add_route(current, &format!("{path}/"), handler.clone())?;
        }
        let current = std::mem::take(&mut router);
        router = add_route(current, &format!("{path}/{{*hutao_mount}}"), handler)?;
    }
    if let Some((not_found, not_allowed)) = error_routes {
        let fallback_state = Arc::clone(&state);
        router = router
            .fallback(move |request: Request| {
                dispatch(
                    request,
                    not_found,
                    RouteParams::Matched(Vec::new(), None),
                    false,
                    false,
                    None,
                    Arc::clone(&fallback_state),
                )
            })
            .method_not_allowed_fallback(move |request: Request| {
                dispatch(
                    request,
                    not_allowed,
                    RouteParams::Matched(Vec::new(), None),
                    false,
                    false,
                    None,
                    Arc::clone(&state),
                )
            });
    }
    if protocols {
        return Ok(
            Router::new().fallback_service(service_fn(move |request: Request| {
                if is_upgrade(&request) {
                    socket_router.clone().oneshot(request)
                } else {
                    router.clone().oneshot(request)
                }
            })),
        );
    }
    Ok(router)
}

fn bind_tcp_listener(host: &str, port: u16, reuse_port: bool) -> io::Result<TcpListener> {
    let addr = (host, port)
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Unable to resolve bind address"))?;
    let domain = match addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    let _ = socket.set_reuse_address(true);
    #[cfg(unix)]
    if reuse_port {
        socket.set_reuse_port(true)?;
    }
    #[cfg(not(unix))]
    let _ = reuse_port;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(4096)?;
    Ok(socket.into())
}

/// Bound Hyper's per-connection HTTP/1 read buffer to 64 KiB (down from Hyper's 400 KiB default)
/// so 64+ concurrent large uploads do not retain ~50+ MiB of idle TCP read slabs in userspace.
const HTTP1_MAX_BUF_SIZE: usize = 64 * 1024;

async fn serve_hyper_io<I, S>(
    io: I,
    conn_svc: S,
    mut conn_shutdown: watch::Receiver<bool>,
    enable_http2: bool,
) where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
    S: tower::Service<Request, Response = Response, Error = std::convert::Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    let hyper_svc = hyper::service::service_fn(
        move |req: hyper::Request<hyper::body::Incoming>| {
            conn_svc.clone().oneshot(req.map(|body| {
                if body.is_end_stream() {
                    Body::empty()
                } else {
                    Body::new(body)
                }
            }))
        },
    );
    #[cfg(feature = "http2")]
    if enable_http2 {
        let mut builder = hyper_util::server::conn::auto::Builder::new(
            hyper_util::rt::TokioExecutor::new(),
        );
        builder.http1().max_buf_size(HTTP1_MAX_BUF_SIZE);
        let mut conn = std::pin::pin!(builder.serve_connection_with_upgrades(io, hyper_svc));
        tokio::select! {
            _ = conn.as_mut() => {}
            _ = async { let _ = conn_shutdown.wait_for(|stopping| *stopping).await; } => {
                conn.as_mut().graceful_shutdown();
                let _ = conn.await;
            }
        }
        return;
    }
    #[cfg(not(feature = "http2"))]
    let _ = enable_http2;
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder.max_buf_size(HTTP1_MAX_BUF_SIZE);
    let mut conn = std::pin::pin!(builder.serve_connection(io, hyper_svc).with_upgrades());
    tokio::select! {
        _ = conn.as_mut() => {}
        _ = async { let _ = conn_shutdown.wait_for(|stopping| *stopping).await; } => {
            conn.as_mut().graceful_shutdown();
            let _ = conn.await;
        }
    }
}

#[cfg(feature = "tls")]
type OptionalTls = Option<tls::TlsServerState>;
#[cfg(not(feature = "tls"))]
type OptionalTls = Option<()>;

async fn serve_bounded<F, S>(
    listener: tokio::net::TcpListener,
    make_conn_svc: F,
    mut shutdown: watch::Receiver<bool>,
    tls: OptionalTls,
    enable_http2: bool,
) -> io::Result<()>
where
    F: Fn(SocketAddr) -> S + Send + Sync + 'static,
    S: tower::Service<Request, Response = Response, Error = std::convert::Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    let (close_tx, mut close_rx) = tokio::sync::mpsc::channel::<()>(1);
    loop {
        let accepted = tokio::select! {
            biased;
            _ = shutdown.wait_for(|stopping| *stopping) => break,
            res = listener.accept() => res,
        };
        let (stream, peer) = match accepted {
            Ok(pair) => pair,
            Err(err) => {
                if matches!(
                    err.kind(),
                    io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::ConnectionReset
                ) {
                    continue;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let conn_svc = make_conn_svc(peer);
        let conn_shutdown = shutdown.clone();
        let guard = close_tx.clone();
        let conn_tls = tls.clone();
        tokio::spawn(async move {
            let _guard = guard;
            #[cfg(feature = "tls")]
            if let Some(tls_state) = conn_tls {
                let acceptor = tls_state.acceptor();
                let Ok(tls_stream) = acceptor.accept(stream).await else {
                    return;
                };
                serve_hyper_io(TokioIo::new(tls_stream), conn_svc, conn_shutdown, enable_http2).await;
                return;
            }
            #[cfg(not(feature = "tls"))]
            let _ = conn_tls;
            serve_hyper_io(TokioIo::new(stream), conn_svc, conn_shutdown, false).await;
        });
    }
    drop(close_tx);
    let _ = close_rx.recv().await;
    Ok(())
}

async fn serve_with_peer<S>(
    listener: tokio::net::TcpListener,
    service: S,
    shutdown: watch::Receiver<bool>,
    tls: OptionalTls,
    enable_http2: bool,
) -> io::Result<()>
where
    S: tower::Service<Request, Response = Response, Error = std::convert::Infallible>
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    serve_bounded(
        listener,
        move |peer: SocketAddr| {
            let inner = service.clone();
            service_fn(move |mut request: Request| {
                request.extensions_mut().insert(peer);
                inner.clone().oneshot(request)
            })
        },
        shutdown,
        tls,
        enable_http2,
    )
    .await
}

async fn serve_with_edge<S>(
    listener: tokio::net::TcpListener,
    service: S,
    edge: Arc<EdgeConfig>,
    plugins: Option<Arc<plugins::PluginConfig>>,
    shutdown: watch::Receiver<bool>,
    tls: OptionalTls,
    enable_http2: bool,
) -> io::Result<()>
where
    S: tower::Service<Request, Response = Response, Error = std::convert::Infallible>
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    serve_bounded(
        listener,
        move |peer: SocketAddr| {
            let inner = service.clone();
            let edge = Arc::clone(&edge);
            let plugins = plugins.clone();
            service_fn(move |mut request: Request| {
                let inner = inner.clone();
                let edge = Arc::clone(&edge);
                let plugins = plugins.clone();
                async move {
                    let effective_peer = if let Some(ref proxy) = edge.proxy_headers {
                        proxy.resolve_peer(peer, &request)
                    } else {
                        peer
                    };
                    request.extensions_mut().insert(effective_peer);
                    if let Some(ref metrics_path) = edge.metrics_path {
                        if request.method() == axum::http::Method::GET
                            && request.uri().path() == metrics_path
                        {
                            return Ok::<Response, std::convert::Infallible>(
                                edge.metrics.render_prometheus(&edge.route_queues),
                            );
                        }
                    }
                    let method = request.method().clone();
                    let uri = request.uri().clone();
                    let version = request.version();
                    let want_gzip = edge.gzip.is_some() && middleware_native::accepts_gzip(&request);
                    let req_id = if edge.request_id {
                        Some(middleware_native::extract_or_create_request_id(
                            &mut request,
                            &edge.metrics,
                        ))
                    } else {
                        None
                    };
                    let started = Instant::now();
                    let mut rl_meta: Option<(u32, u32)> = None;
                    let finalize_early = |mut resp: Response| -> Response {
                        if let Some(ref p) = plugins {
                            if let Some(ref rules) = p.header_rules {
                                rules.apply(uri.path(), &mut resp);
                            }
                        }
                        if let Some(ref rid) = req_id {
                            middleware_native::attach_request_id(&mut resp, rid);
                        }
                        if edge.metrics_path.is_some() {
                            edge.metrics.record(
                                resp.status().as_u16(),
                                started.elapsed().as_micros() as u64,
                            );
                        }
                        if edge.access_log {
                            middleware_native::write_access_log(
                                edge.log_format,
                                effective_peer,
                                &method,
                                &uri,
                                version,
                                resp.status(),
                                started,
                                req_id.as_deref(),
                            );
                        }
                        resp
                    };

                    if let Some(ref p) = plugins {
                        if let Some(ref guard) = p.path_guard {
                            if let Err(resp) = guard.check(&request) {
                                return Ok(finalize_early(resp));
                            }
                        }
                        if let Some(ref rrl) = p.route_rate_limiter {
                            match rrl.check(&request, effective_peer.ip()) {
                                Ok(meta) => {
                                    if meta.is_some() {
                                        rl_meta = meta;
                                    }
                                }
                                Err(resp) => return Ok(finalize_early(resp)),
                            }
                        }
                        if let Some(ref auth) = p.auth_gate {
                            match auth.verify(&request) {
                                Ok(Some(verified)) => {
                                    request.extensions_mut().insert(verified);
                                }
                                Ok(None) => {}
                                Err(resp) => return Ok(finalize_early(resp)),
                            }
                        }
                    }

                    if let Some(ref limiter) = edge.rate_limiter {
                        let (allowed, remaining, retry_after) = limiter.check(effective_peer.ip());
                        if !allowed {
                            let resp = middleware_native::rate_limit_exceeded_response(
                                limiter.limit,
                                retry_after,
                            );
                            return Ok(finalize_early(resp));
                        }
                        if rl_meta.is_none() {
                            rl_meta = Some((limiter.limit, remaining));
                        }
                    }

                    let cache_key = plugins
                        .as_ref()
                        .and_then(|p| p.response_cache.as_ref())
                        .and_then(|cache| cache.key_for(&request).map(|k| (Arc::clone(cache), k)));
                    let cache_guard = if let Some((cache, (policy_idx, key))) = cache_key {
                        match cache.lookup_key(policy_idx, key).await {
                            plugins::CacheLookup::Hit(mut resp) => {
                                if want_gzip {
                                    if let Some(gz) = edge.gzip {
                                        resp = middleware_native::maybe_gzip(resp, gz).await;
                                    }
                                }
                                if let Some((limit, remaining)) = rl_meta {
                                    middleware_native::attach_rate_limit_headers(&mut resp, limit, remaining);
                                }
                                return Ok(finalize_early(resp));
                            }
                            plugins::CacheLookup::Miss(guard) => Some(guard),
                        }
                    } else {
                        None
                    };

                    let track_metrics = edge.metrics_path.is_some();
                    let _in_flight = track_metrics.then(|| {
                        edge.metrics.in_flight.fetch_add(1, Ordering::Relaxed);
                        middleware_native::InFlightGauge(&edge.metrics.in_flight)
                    });
                    let mut resp = if let Some(limit) = edge.request_timeout {
                        match tokio::time::timeout(limit, inner.oneshot(request)).await {
                            Ok(Ok(response)) => response,
                            Err(_) => middleware_native::timeout_response(),
                        }
                    } else {
                        let Ok(response) = inner.oneshot(request).await;
                        response
                    };
                    if let Some(guard) = cache_guard {
                        if resp.status() == StatusCode::OK {
                            if let Some(size) = resp.body().size_hint().exact() {
                                if size <= 256 * 1024 {
                                    let (parts, body) = resp.into_parts();
                                    if let Ok(raw) = to_bytes(body, 256 * 1024).await {
                                        let rebuilt = Response::from_parts(parts, Body::from(raw.clone()));
                                        guard.store_if_cacheable(&rebuilt, &raw);
                                        resp = rebuilt;
                                    } else {
                                        resp = StatusCode::INTERNAL_SERVER_ERROR.into_response();
                                    }
                                }
                            }
                        }
                    }
                    if let Some(ref p) = plugins {
                        if let Some(ref rules) = p.header_rules {
                            rules.apply(uri.path(), &mut resp);
                        }
                    }
                    if want_gzip {
                        if let Some(gz) = edge.gzip {
                            resp = middleware_native::maybe_gzip(resp, gz).await;
                        }
                    }
                    if let Some((limit, remaining)) = rl_meta {
                        middleware_native::attach_rate_limit_headers(&mut resp, limit, remaining);
                    }
                    if let Some(ref rid) = req_id {
                        middleware_native::attach_request_id(&mut resp, rid);
                    }
                    if track_metrics {
                        edge.metrics
                            .record(resp.status().as_u16(), started.elapsed().as_micros() as u64);
                    }
                    if edge.access_log {
                        middleware_native::write_access_log(
                            edge.log_format,
                            effective_peer,
                            &method,
                            &uri,
                            version,
                            resp.status(),
                            started,
                            req_id.as_deref(),
                        );
                    }
                    Ok(resp)
                }
            })
        },
        shutdown,
        tls,
        enable_http2,
    )
    .await
}

#[pyfunction]
#[pyo3(signature = (
    host,
    port,
    routes,
    body_limit,
    bridge,
    io_workers,
    max_in_flight,
    mounts,
    max_upload_bytes,
    spool_threshold,
    cors_options,
    error_routes=None,
    static_mounts=None,
    access_log=false,
    log_format="text",
    gzip_min_size=None,
    gzip_level=6,
    request_timeout_ms=None,
    request_id=false,
    metrics_path=None,
    reuse_port=false,
    graceful_timeout_ms=10000,
    rate_limit_requests=None,
    rate_limit_window_secs=60,
    proxy_headers=false,
    forwarded_allow_ips="127.0.0.1,::1",
    max_request_bytes_in_flight=None,
    cancel_on_disconnect=false,
    max_upload_buffer_bytes_in_flight=None,
    literal_gets=None,
    template_gets=None,
    body_schemas=None,
    filter_bypasses=None,
    route_rate_limits=None,
    path_guard=None,
    header_rules=None,
    native_auth=None,
    response_cache=None,
    ssl_certfile=None,
    ssl_keyfile=None,
    ssl_reload=false,
    http2=true
))]
#[allow(clippy::too_many_arguments)]
fn start(
    host: &str,
    port: u16,
    routes: Vec<Route>,
    body_limit: usize,
    bridge: Py<Bridge>,
    io_workers: usize,
    max_in_flight: Option<usize>,
    mounts: Vec<String>,
    max_upload_bytes: usize,
    spool_threshold: usize,
    cors_options: Option<cors::Options>,
    error_routes: Option<(usize, usize)>,
    static_mounts: Option<Vec<StaticMount>>,
    access_log: bool,
    log_format: &str,
    gzip_min_size: Option<usize>,
    gzip_level: u32,
    request_timeout_ms: Option<u64>,
    request_id: bool,
    metrics_path: Option<String>,
    reuse_port: bool,
    graceful_timeout_ms: u64,
    rate_limit_requests: Option<u32>,
    rate_limit_window_secs: u64,
    proxy_headers: bool,
    forwarded_allow_ips: &str,
    max_request_bytes_in_flight: Option<usize>,
    cancel_on_disconnect: bool,
    max_upload_buffer_bytes_in_flight: Option<usize>,
    literal_gets: Option<Vec<(usize, Vec<u8>)>>,
    template_gets: Option<Vec<route_plan::TemplateSpec>>,
    body_schemas: Option<Vec<route_plan::BodySchemaSpec>>,
    filter_bypasses: Option<Vec<route_plan::BypassSpec>>,
    route_rate_limits: Option<Vec<plugins::RouteRateSpec>>,
    path_guard: Option<(bool, Vec<String>)>,
    header_rules: Option<Vec<plugins::HeaderRuleSpec>>,
    native_auth: Option<Vec<plugins::AuthRuleSpec>>,
    response_cache: Option<(Vec<plugins::CacheRuleSpec>, usize, usize)>,
    ssl_certfile: Option<String>,
    ssl_keyfile: Option<String>,
    ssl_reload: bool,
    http2: bool,
) -> PyResult<Server> {
    let (shutdown, stopped) = watch::channel(false);
    let tls_state: OptionalTls = match (ssl_certfile, ssl_keyfile) {
        (Some(cert), Some(key)) => {
            #[cfg(feature = "tls")]
            {
                let loaded = tls::TlsServerState::load(cert.into(), key.into(), http2)
                    .map_err(|e| PyValueError::new_err(format!("TLS load failed: {e}")))?;
                Some(loaded)
            }
            #[cfg(not(feature = "tls"))]
            {
                let _ = (cert, key);
                return Err(PyValueError::new_err("HutaoAPI built without 'tls' feature"));
            }
        }
        (None, None) => None,
        _ => {
            return Err(PyValueError::new_err(
                "Both ssl_certfile and ssl_keyfile must be provided together",
            ));
        }
    };
    let is_tls = tls_state.is_some();
    if max_in_flight.is_some_and(|limit| limit > Semaphore::MAX_PERMITS) {
        return Err(PyValueError::new_err(
            "max_in_flight exceeds the runtime limit",
        ));
    }
    if max_request_bytes_in_flight.is_some_and(|limit| limit == 0 || limit > Semaphore::MAX_PERMITS || limit > u32::MAX as usize) {
        return Err(PyValueError::new_err("max_request_bytes_in_flight is outside the runtime limit"));
    }
    if max_upload_buffer_bytes_in_flight.is_some_and(|limit| limit > Semaphore::MAX_PERMITS || limit > u32::MAX as usize) {
        return Err(PyValueError::new_err("max_upload_buffer_bytes_in_flight is outside the runtime limit"));
    }
    let route_queues: Arc<[Option<Arc<RouteQueues>>]> = if metrics_path.is_some() {
        let mut rows: Vec<_> = routes.iter().map(|(method, path, _, fixed, _)| {
            fixed.is_none().then(|| Arc::new(RouteQueues::new(method, path)))
        }).collect();
        for mount in &mounts {
            rows.push(Some(Arc::new(RouteQueues::new("*", mount))));
            rows.push(Some(Arc::new(RouteQueues::new("WEBSOCKET", mount))));
        }
        if let Some((not_found, not_allowed)) = error_routes {
            rows.resize_with(not_found.max(not_allowed) + 1, || None);
            rows[not_found] = Some(Arc::new(RouteQueues::new("*", "<404>")));
            rows[not_allowed] = Some(Arc::new(RouteQueues::new("*", "<405>")));
        }
        rows.into()
    } else {
        Arc::from([])
    };
    let parsed_format = match log_format {
        "json" => LogFormat::Json,
        "text" | "" => LogFormat::Text,
        _ => return Err(PyValueError::new_err("log_format must be 'text' or 'json'")),
    };
    let edge = Arc::new(EdgeConfig {
        access_log,
        log_format: parsed_format,
        gzip: gzip_min_size.map(|minimum_size| GzipConfig {
            minimum_size,
            compress_level: gzip_level.min(9),
        }),
        request_timeout: request_timeout_ms
            .filter(|&ms| ms > 0)
            .map(Duration::from_millis),
        request_id,
        metrics_path,
        metrics: Arc::new(Metrics::new()),
        route_queues: Arc::clone(&route_queues),
        rate_limiter: rate_limit_requests
            .filter(|&r| r > 0)
            .map(|limit| Arc::new(RateLimiter::new(limit, rate_limit_window_secs))),
        proxy_headers: if proxy_headers {
            Some(ProxyHeadersConfig::from_allow_ips(forwarded_allow_ips))
        } else {
            None
        },
    });
    let state = Arc::new(DispatchState {
        bridge,
        body_limit,
        #[cfg(feature = "ws")]
        shutdown: stopped.clone(),
        admissions: max_in_flight.map(|limit| Arc::new(Semaphore::new(limit))),
        body_budget: max_request_bytes_in_flight.map(|limit| Arc::new(Semaphore::new(limit))),
        cancel_requests: cancel_on_disconnect || request_timeout_ms.is_some() || max_in_flight.is_some() || max_request_bytes_in_flight.is_some(),
        next_execution: AtomicU64::new(0),
        route_queues,
        max_upload_bytes,
        spool_threshold,
        upload_staging_budget: max_upload_buffer_bytes_in_flight.map(|limit| Arc::new(Semaphore::new(limit))),
        is_tls,
    });
    let compiled_cache = match response_cache {
        Some((specs, max_entries, max_bytes)) if !specs.is_empty() => Some(Arc::new(
            plugins::NativeResponseCache::compile(specs, max_entries, max_bytes)?,
        )),
        _ => None,
    };
    let plugin_cfg = plugins::PluginConfig {
        route_rate_limiter: match route_rate_limits {
            Some(specs) if !specs.is_empty() => Some(plugins::RouteRateLimiter::compile(specs)?),
            _ => None,
        },
        path_guard: path_guard.map(|(trav, blocked)| plugins::PathGuard::compile(trav, blocked)),
        header_rules: match header_rules {
            Some(specs) if !specs.is_empty() => Some(plugins::HeaderRules::compile(specs)?),
            _ => None,
        },
        auth_gate: match native_auth {
            Some(specs) if !specs.is_empty() => Some(plugins::NativeAuthGate::compile(specs)?),
            _ => None,
        },
        response_cache: compiled_cache.clone(),
    };
    let plugins = plugin_cfg.is_active().then(|| Arc::new(plugin_cfg));

    // Only unguarded, bodyless requests can complete without a Python job.
    // Keep the ordinary route in Axum for HEAD, upgrades and encoded paths.
    let allow_native_plans = state.admissions.is_none()
        && state.body_budget.is_none()
        && state.route_queues.is_empty()
        && !state.cancel_requests;
    let mut literals = Vec::new();
    if allow_native_plans {
        if let Some(entries) = literal_gets.filter(|v| !v.is_empty()) {
            literals.resize(routes.len(), None);
            for (index, data) in entries {
                if let Some((method, path, false, None, false)) = routes.get(index) {
                    if method == "GET" && !path.contains('{') {
                        literals[index] = Some(Bytes::from(data));
                    }
                }
            }
        }
    }
    let mut templates = Vec::new();
    if allow_native_plans {
        if let Some(entries) = template_gets.filter(|v| !v.is_empty()) {
            let max_idx = entries.iter().map(|e| e.0).max().unwrap_or(0);
            templates.resize(routes.len().max(max_idx + 1), None);
            for (index, raw_params, raw_entries) in entries {
                if let Ok(plan) = route_plan::TemplatePlan::compile(raw_params, raw_entries) {
                    templates[index] = Some(Arc::new(plan));
                }
            }
        }
    }
    let mut compiled_schemas = Vec::new();
    if let Some(entries) = body_schemas.filter(|v| !v.is_empty()) {
        compiled_schemas.resize(routes.len(), None);
        for (index, raw_fields, extra, strip_ws) in entries {
            if index < routes.len() {
                let schema = route_plan::NativeBodySchema::compile(raw_fields, &extra, strip_ws)?;
                compiled_schemas[index] = Some(Arc::new(schema));
            }
        }
    }
    let direct = route_plan::DirectRouter::compile(
        &routes,
        !mounts.is_empty() || static_mounts.as_ref().is_some_and(|m| !m.is_empty()),
        &literals,
        &templates,
        &compiled_schemas,
        filter_bypasses.unwrap_or_default(),
    );
    let fallback = make_router(
        routes,
        mounts,
        static_mounts.unwrap_or_default(),
        Arc::clone(&state),
        error_routes,
    )?;
    let lease = Arc::new(LoopLease { start: Instant::now(), until_ms: AtomicU64::new(0) });
    let routing = Arc::new((direct, fallback, state, Arc::clone(&lease)));
    let route = move |mut request: Request, peer: Option<SocketAddr>| {
        if let Some(m) = routing.0.as_ref().and_then(|d| d.lookup(&request, peer)) {
            if let Some(data) = m.literal_body {
                if request.body().size_hint().exact() == Some(0) && routing.3.live() {
                    let mut reply = Response::new(Body::from(data));
                    reply.headers_mut().insert(CONTENT_TYPE, JSON_CONTENT_TYPE);
                    return Either::Left(Either::Left(std::future::ready(Ok(reply))));
                }
            } else if let Some(tpl) = m.template {
                if request.body().size_hint().exact() == Some(0) && routing.3.live() {
                    if let RouteParams::Matched(ref params, _) = m.params {
                        if let Some(data) = tpl.render(params, request.uri().query().unwrap_or_default()) {
                            let mut reply = Response::new(Body::from(data));
                            reply.headers_mut().insert(CONTENT_TYPE, JSON_CONTENT_TYPE);
                            return Either::Left(Either::Left(std::future::ready(Ok(reply))));
                        }
                    }
                }
            }
            let state = Arc::clone(&routing.2);
            Either::Left(Either::Right(Box::pin(async move {
                Ok::<_, std::convert::Infallible>(
                    dispatch(request, m.index, m.params, false, m.form, m.body_schema, state).await,
                )
            })))
        } else {
            if let Some(peer) = peer {
                request.extensions_mut().insert(peer);
            }
            Either::Right(routing.1.clone().oneshot(request))
        }
    };
    let layered = route.clone();
    let router = service_fn(move |request| layered(request, None));
    let cors = cors_options
        .map(cors::Cors::compile)
        .transpose()?
        .map(Arc::new);
    let listener = bind_tcp_listener(host, port, reuse_port)?;
    let port = listener.local_addr()?.port();
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        static ARENA_TUNED: std::sync::Once = std::sync::Once::new();
        ARENA_TUNED.call_once(|| {
            if std::env::var_os("MALLOC_ARENA_MAX").is_none() {
                // M_ARENA_MAX = -8 in glibc <malloc.h>; bounds per-thread heap arenas.
                const M_ARENA_MAX: libc::c_int = -8;
                extern "C" {
                    fn mallopt(param: libc::c_int, value: libc::c_int) -> libc::c_int;
                }
                unsafe {
                    mallopt(M_ARENA_MAX, 4);
                }
            }
        });
    }
    let blocking_cap = (io_workers.max(2) * 6).min(24);
    let runtime = if io_workers == 1 {
        Builder::new_current_thread()
            .max_blocking_threads(blocking_cap)
            .thread_keep_alive(Duration::from_secs(10))
            .enable_all()
            .build()?
    } else {
        Builder::new_multi_thread()
            .worker_threads(io_workers)
            .max_blocking_threads(blocking_cap)
            .thread_keep_alive(Duration::from_secs(10))
            .enable_all()
            .build()?
    };
    let worker = thread::Builder::new()
        .name("hutaoapi-http".into())
        .spawn(move || {
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener)?;
                let mut stopped_for_drain = stopped.clone();
                #[cfg(feature = "tls")]
                if ssl_reload {
                    if let Some(ref ts) = tls_state {
                        ts.spawn_reloader(stopped.clone());
                    }
                }
                #[cfg(not(feature = "tls"))]
                let _ = ssl_reload;
                let edge_active = edge.is_active() || plugins.is_some();
                let serve_fut = async move {
                    if let Some(cors) = cors {
                        let service = service_fn(move |request: Request| {
                            match cors::preflight(&cors, request.method(), request.headers()) {
                                Some((response, _)) => Either::Left(ready(Ok(response))),
                                None => Either::Right(cors::actual(
                                    Arc::clone(&cors),
                                    router.clone(),
                                    request,
                                )),
                            }
                        });
                        if edge_active {
                            serve_with_edge(listener, service, edge, plugins, stopped, tls_state, http2).await
                        } else {
                            serve_with_peer(listener, service, stopped, tls_state, http2).await
                        }
                    } else if edge_active {
                        serve_with_edge(listener, router, edge, plugins, stopped, tls_state, http2).await
                    } else {
                        // No proxy or edge layers to rewrite peer metadata. Pass it
                        // directly to dispatch without allocating HTTP extensions.
                        serve_bounded(listener, move |peer| {
                            let route = route.clone();
                            service_fn(move |request| route(request, Some(peer)))
                        }, stopped, tls_state, http2).await
                    }
                };
                let drain_fut = async move {
                    let _ = stopped_for_drain.wait_for(|stopping| *stopping).await;
                    tokio::time::sleep(Duration::from_millis(graceful_timeout_ms.max(100))).await;
                };
                tokio::select! {
                    res = serve_fut => res,
                    _ = drain_fut => Ok(()),
                }
            })
        })?;
    Ok(Server {
        lease,
        cache: compiled_cache,
        port,
        shutdown: Some(shutdown),
        worker: Some(worker),
    })
}

#[pyfunction]
fn build_features() -> Vec<&'static str> {
    #[allow(unused_mut)]
    let mut out = Vec::with_capacity(6);
    #[cfg(feature = "ws")]
    out.push("ws");
    #[cfg(feature = "gzip")]
    out.push("gzip");
    #[cfg(feature = "watcher")]
    out.push("watcher");
    #[cfg(feature = "http2")]
    out.push("http2");
    #[cfg(feature = "tls")]
    out.push("tls");
    out
}

#[pymodule(gil_used = false)]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<asgi::AsgiHttpResponse>()?;
    module.add_class::<asgi::AsgiHeaders>()?;
    module.add_function(wrap_pyfunction!(asgi::module_export, module)?)?;
    module.add_class::<staticfiles::StaticDirectory>()?;
    module.add_class::<exceptions::ExceptionHandlers>()?;
    module.add_class::<Bridge>()?;
    module.add_class::<Job>()?;
    module.add_class::<binding::ScalarBindings>()?;
    module.add_class::<local::RouteSelector>()?;
    module.add_class::<cors::CorsPolicy>()?;
    module.add_class::<dependency::DependencyGate>()?;
    module.add_class::<schema_fast::SchemaValidator>()?;
    module.add_class::<model_plan::ModelPlan>()?;
    #[cfg(all(unix, feature = "ws"))]
    module.add_class::<ws_direct::DirectSocket>()?;
    #[cfg(feature = "ws")]
    module.add_class::<ws_direct::WebSocketHub>()?;
    module.add_class::<client::NativeHttpClient>()?;
    module.add_class::<client::NativeClientResponse>()?;
    module.add_class::<client::NativeStreamResponse>()?;
    module.add_class::<loop_native::DoneAwaitable>()?;
    module.add_class::<loop_native::NativeWaiter>()?;
    module.add_class::<loop_native::NativeLoopCore>()?;
    #[cfg(target_os = "linux")]
    module.add_class::<loop_native::NativeEpoll>()?;
    module.add_class::<native_eco::NativeCache>()?;
    module.add_class::<native_eco::NativeCircuitBreaker>()?;
    module.add_class::<native_eco::NativeIdempotencyGuard>()?;
    module.add_class::<native_eco::NativePolicy>()?;
    module.add_class::<native_eco::NativeRevocationStore>()?;
    module.add_class::<native_eco::NativeQuotaGate>()?;
    module.add_class::<native_eco::NativeHistogram>()?;
    module.add_function(wrap_pyfunction!(native_eco::ed25519_generate_keypair, module)?)?;
    module.add_function(wrap_pyfunction!(native_eco::jwt_eddsa_sign, module)?)?;
    module.add_function(wrap_pyfunction!(native_eco::jwt_eddsa_verify, module)?)?;
    module.add_function(wrap_pyfunction!(native_eco::cron_next_timestamp, module)?)?;
    module.add_function(wrap_pyfunction!(native_eco::pcm16_rms, module)?)?;
    module.add_function(wrap_pyfunction!(native_eco::pcm16_resample_linear, module)?)?;
    module.add_function(wrap_pyfunction!(bridge::start_scalar, module)?)?;
    module.add_function(wrap_pyfunction!(bridge::call_scalar_fast, module)?)?;
    module.add_function(wrap_pyfunction!(local::local_request, module)?)?;
    module.add_function(wrap_pyfunction!(local::local_file, module)?)?;
    module.add_function(wrap_pyfunction!(local::begin_form, module)?)?;
    module.add_function(wrap_pyfunction!(json_fast::json_dumps_bytes, module)?)?;
    module.add_function(wrap_pyfunction!(json_fast::json_loads, module)?)?;
    module.add_function(wrap_pyfunction!(env_fast::parse_dotenv, module)?)?;
    #[cfg(feature = "watcher")]
    module.add_function(wrap_pyfunction!(watcher::scan_tree, module)?)?;
    #[cfg(feature = "watcher")]
    module.add_function(wrap_pyfunction!(watcher::watch_changes, module)?)?;
    module.add_function(wrap_pyfunction!(forms::multipart_stats, module)?)?;
    module.add_function(wrap_pyfunction!(forms::reset_multipart_stats, module)?)?;
    module.add_function(wrap_pyfunction!(middleware_native::sign_session_cookie, module)?)?;
    module.add_function(wrap_pyfunction!(middleware_native::verify_session_cookie, module)?)?;
    module.add_class::<middleware_native::SpanRecorder>()?;
    module.add_function(wrap_pyfunction!(build_features, module)?)?;
    module.add_function(wrap_pyfunction!(start, module)?)?;
    Ok(())
}
