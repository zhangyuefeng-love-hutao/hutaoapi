use std::convert::Infallible;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{header as h, HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use tower::ServiceExt;

const OK_BODY: Bytes = Bytes::from_static(b"OK");
const DENIED_BODY: Bytes = Bytes::from_static(b"Disallowed CORS preflight");

pub type Options = (
    Vec<String>,
    Vec<String>,
    Vec<String>,
    bool,
    Option<String>,
    Vec<String>,
    u32,
);

pub struct Cors {
    origin_bytes: Vec<Box<[u8]>>,
    methods: Vec<Method>,
    headers: Vec<HeaderName>,
    any_origin: bool,
    any_header: bool,
    credentials: bool,
    regex: Option<regex_lite::Regex>,
    expose: Option<HeaderValue>,
    preflight_headers: HeaderMap,
    preflight_ok_headers: Option<HeaderMap>,
}

impl Cors {
    pub fn compile(
        (origins, mut methods, headers, credentials, regex, expose, age): Options,
    ) -> PyResult<Self> {
        let any_origin = origins.iter().any(|origin| origin == "*");
        let any_header = headers.iter().any(|header| header == "*");
        if methods.iter().any(|method| method == "*") {
            methods = ["DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT"]
                .map(str::to_owned)
                .to_vec();
        }
        let invalid = |_| PyValueError::new_err("Invalid CORS header value");
        let methods_header = HeaderValue::from_str(&methods.join(", ")).map_err(invalid)?;
        let methods = methods
            .into_iter()
            .map(|method| {
                Method::from_bytes(method.as_bytes())
                    .map_err(|_| PyValueError::new_err("Invalid CORS method"))
            })
            .collect::<PyResult<_>>()?;
        let mut headers = headers.into_iter().filter(|name| name != "*");
        let headers = headers
            .by_ref()
            .map(|name| {
                name.parse::<HeaderName>()
                    .map_err(|_| PyValueError::new_err("Invalid CORS header name"))
            })
            .collect::<PyResult<Vec<_>>>()?;
        let mut headers = headers;
        for header in [
            h::ACCEPT,
            h::ACCEPT_LANGUAGE,
            h::CONTENT_LANGUAGE,
            h::CONTENT_TYPE,
        ] {
            if !headers.contains(&header) {
                headers.push(header);
            }
        }
        let allow_headers = HeaderValue::from_str(
            &headers
                .iter()
                .map(HeaderName::as_str)
                .collect::<Vec<_>>()
                .join(", "),
        )
        .map_err(invalid)?;
        let mut preflight_headers = HeaderMap::with_capacity(8);
        preflight_headers.insert(
            h::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        );
        preflight_headers.insert(
            h::VARY,
            HeaderValue::from_static(
                "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
            ),
        );
        preflight_headers.insert(h::ACCESS_CONTROL_ALLOW_METHODS, methods_header);
        preflight_headers.insert(h::ACCESS_CONTROL_ALLOW_HEADERS, allow_headers);
        preflight_headers.insert(h::ACCESS_CONTROL_MAX_AGE, HeaderValue::from(age));
        let compiled_regex = regex
            .map(|pattern| {
                regex_lite::Regex::new(&format!("\\A(?:{pattern})\\z"))
                    .map_err(|error| PyValueError::new_err(error.to_string()))
            })
            .transpose()?;
        let preflight_ok_headers = if !any_header {
            if any_origin && !credentials {
                let mut ok_headers = preflight_headers.clone();
                ok_headers.insert(h::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
                Some(ok_headers)
            } else if !any_origin && origins.len() == 1 && compiled_regex.is_none() {
                HeaderValue::from_str(&origins[0]).ok().map(|origin_val| {
                    let mut ok_headers = preflight_headers.clone();
                    ok_headers.insert(h::ACCESS_CONTROL_ALLOW_ORIGIN, origin_val);
                    if credentials {
                        ok_headers.insert(
                            h::ACCESS_CONTROL_ALLOW_CREDENTIALS,
                            HeaderValue::from_static("true"),
                        );
                    }
                    ok_headers
                })
            } else {
                None
            }
        } else {
            None
        };
        let origin_bytes = origins
            .into_iter()
            .map(|origin| origin.into_bytes().into_boxed_slice())
            .collect();
        Ok(Self {
            origin_bytes,
            methods,
            headers,
            any_origin,
            any_header,
            credentials,
            regex: compiled_regex,
            expose: (!expose.is_empty())
                .then(|| HeaderValue::from_str(&expose.join(", ")).map_err(invalid))
                .transpose()?,
            preflight_headers,
            preflight_ok_headers,
        })
    }

    #[inline]
    fn permits(&self, origin: &HeaderValue) -> bool {
        if self.any_origin {
            return origin.to_str().is_ok();
        }
        let raw = origin.as_bytes();
        if self
            .origin_bytes
            .iter()
            .any(|allowed| allowed.as_ref() == raw)
        {
            return true;
        }
        self.regex
            .as_ref()
            .is_some_and(|pattern| origin.to_str().is_ok_and(|text| pattern.is_match(text)))
    }

    fn vary(response: &mut Response) {
        let headers = response.headers_mut();
        if !headers.get_all(h::VARY).iter().any(|value| {
            value.to_str().is_ok_and(|value| {
                value.split(',').any(|part| {
                    matches!(part.trim(), "*") || part.trim().eq_ignore_ascii_case("origin")
                })
            })
        }) {
            headers.append(h::VARY, HeaderValue::from_static("Origin"));
        }
    }

    fn set_allowed_origin(&self, headers: &mut HeaderMap, origin: &HeaderValue) {
        let allow = if self.any_origin && !self.credentials {
            HeaderValue::from_static("*")
        } else {
            origin.clone()
        };
        headers.insert(h::ACCESS_CONTROL_ALLOW_ORIGIN, allow);
        if self.credentials {
            headers.insert(
                h::ACCESS_CONTROL_ALLOW_CREDENTIALS,
                HeaderValue::from_static("true"),
            );
        }
    }
}

pub fn preflight(
    config: &Cors,
    method: &Method,
    headers: &HeaderMap,
) -> Option<(Response, &'static str)> {
    if method != Method::OPTIONS {
        return None;
    }
    let origin = headers.get(h::ORIGIN)?;
    let method = headers.get(h::ACCESS_CONTROL_REQUEST_METHOD)?;
    let wanted = headers.get(h::ACCESS_CONTROL_REQUEST_HEADERS);
    let good_headers = wanted.is_none_or(|value| {
        value.to_str().is_ok_and(|value| {
            value.split(',').all(|entry| {
                let name = entry.trim();
                !name.is_empty()
                    && (config.any_header
                        || config
                            .headers
                            .iter()
                            .any(|allowed| allowed.as_str().eq_ignore_ascii_case(name)))
            })
        })
    });
    let okay = good_headers
        && config.permits(origin)
        && config
            .methods
            .iter()
            .any(|allowed| allowed.as_str().as_bytes() == method.as_bytes());
    let (status, body, body_bytes) = if okay {
        (StatusCode::OK, "OK", OK_BODY.clone())
    } else {
        (
            StatusCode::BAD_REQUEST,
            "Disallowed CORS preflight",
            DENIED_BODY.clone(),
        )
    };
    let mut response = Response::new(Body::from(body_bytes));
    *response.status_mut() = status;
    let headers = if okay {
        if let Some(preflight_ok) = &config.preflight_ok_headers {
            preflight_ok.clone()
        } else {
            let mut headers = config.preflight_headers.clone();
            if let Some(wanted) = wanted.filter(|_| config.any_header) {
                headers.insert(h::ACCESS_CONTROL_ALLOW_HEADERS, wanted.clone());
            }
            config.set_allowed_origin(&mut headers, origin);
            headers
        }
    } else {
        let mut headers = config.preflight_headers.clone();
        if let Some(wanted) = wanted.filter(|_| config.any_header) {
            headers.insert(h::ACCESS_CONTROL_ALLOW_HEADERS, wanted.clone());
        }
        headers
    };
    *response.headers_mut() = headers;
    Some((response, body))
}

fn add_actual(config: &Cors, response: &mut Response, origin: HeaderValue) {
    if !config.any_origin || config.credentials {
        Cors::vary(response);
    }
    if !config.permits(&origin) {
        return;
    }
    config.set_allowed_origin(response.headers_mut(), &origin);
    if let Some(expose) = &config.expose {
        response
            .headers_mut()
            .insert(h::ACCESS_CONTROL_EXPOSE_HEADERS, expose.clone());
    }
}

pub async fn actual(
    config: Arc<Cors>,
    router: impl tower::Service<Request, Response = Response, Error = Infallible>,
    request: Request,
) -> Result<Response, Infallible> {
    let origin = request.headers().get(h::ORIGIN).cloned();
    let mut response = router.oneshot(request).await?;
    if let Some(origin) = origin {
        add_actual(&config, &mut response, origin);
    }
    Ok(response)
}

type WireHeaders = Vec<(Vec<u8>, Vec<u8>)>;
type Preflight = (u16, WireHeaders, &'static str);

fn parse_headers(raw: WireHeaders) -> PyResult<HeaderMap> {
    let mut headers = HeaderMap::with_capacity(raw.len());
    for (name, value) in raw {
        let name = HeaderName::from_bytes(&name)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let value = HeaderValue::from_bytes(&value)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        headers.append(name, value);
    }
    Ok(headers)
}

fn wire(headers: &HeaderMap) -> WireHeaders {
    headers
        .iter()
        .map(|(name, value)| (name.as_str().as_bytes().to_vec(), value.as_bytes().to_vec()))
        .collect()
}

#[pyclass(frozen)]
pub struct CorsPolicy(Cors);

#[pymethods]
impl CorsPolicy {
    #[new]
    fn new(options: Options) -> PyResult<Self> {
        Cors::compile(options).map(Self)
    }

    fn preflight(&self, method: &str, headers: WireHeaders) -> PyResult<Option<Preflight>> {
        let method = Method::from_bytes(method.as_bytes())
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let headers = parse_headers(headers)?;
        Ok(preflight(&self.0, &method, &headers)
            .map(|(response, body)| (response.status().as_u16(), wire(response.headers()), body)))
    }

    fn actual(&self, origin: &[u8], headers: WireHeaders) -> PyResult<WireHeaders> {
        let origin = HeaderValue::from_bytes(origin)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let mut response = ().into_response();
        *response.headers_mut() = parse_headers(headers)?;
        add_actual(&self.0, &mut response, origin);
        Ok(wire(response.headers()))
    }
}
