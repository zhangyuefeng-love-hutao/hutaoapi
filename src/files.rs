use std::io::{self, Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use axum::body::{Body, Bytes};
use axum::http::{header as h, HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::stream;
use pyo3::prelude::*;
use tokio::fs::File;
use tokio::io::AsyncReadExt;

use crate::bridge::Headers;
use crate::staticfiles::StaticAsset;

pub fn file_source(source: &Bound<'_, PyAny>) -> PyResult<(PathBuf, Option<Arc<std::fs::File>>)> {
    if let Ok(asset) = source.cast::<StaticAsset>() {
        let asset = asset.get();
        return Ok((asset.path.clone(), Some(Arc::clone(&asset.file))));
    }
    Ok((source.extract()?, None))
}

pub struct FileReply {
    pub path: PathBuf,
    pub opened: Option<Arc<std::fs::File>>,
    pub status: u16,
    pub media_type: Option<String>,
    pub filename: Option<String>,
    pub disposition: String,
    pub headers: Headers,
    pub head: bool,
    pub range: Option<String>,
    pub if_none_match: Option<String>,
    pub if_modified_since: Option<String>,
    pub if_range: Option<String>,
}

impl FileReply {
    pub fn request_headers(&mut self, method: &Method, headers: &HeaderMap) {
        let value = |name| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
        };
        self.head = method == Method::HEAD;
        self.range = value(h::RANGE);
        self.if_none_match = value(h::IF_NONE_MATCH);
        self.if_modified_since = value(h::IF_MODIFIED_SINCE);
        self.if_range = value(h::IF_RANGE);
    }

    pub async fn response(self) -> Response {
        // Open, stat and serve at most one normal chunk on the same blocking worker.
        // Retain the already verified descriptor for private/static mounts.
        tokio::task::spawn_blocking(move || self.prepare())
            .await
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }

    fn prepare(self) -> Response {
        let opened = match self.opened {
            Some(file) => file.try_clone(),
            None => std::fs::File::open(&self.path),
        };
        let mut file = match opened {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return StatusCode::NOT_FOUND.into_response()
            }
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
        let metadata = match file.metadata() {
            Ok(metadata) if metadata.is_file() => metadata,
            Ok(_) => return StatusCode::NOT_FOUND.into_response(),
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
        let length = metadata.len();
        let modified = metadata.modified().unwrap_or(UNIX_EPOCH);
        let timestamp = modified.duration_since(UNIX_EPOCH).unwrap_or_default();
        let tag = format!(
            "\"{:x}-{:x}-{:x}\"",
            length,
            timestamp.as_secs(),
            timestamp.subsec_nanos()
        );
        let last_modified = httpdate::fmt_http_date(
            UNIX_EPOCH + std::time::Duration::from_secs(timestamp.as_secs()),
        );
        let matching = match self.if_none_match.as_deref() {
            Some(value) => value.split(',').any(|item| {
                let item = item.trim();
                item == "*" || item.strip_prefix("W/").unwrap_or(item) == tag
            }),
            None => self.if_modified_since.as_deref().is_some_and(|value| {
                httpdate::parse_http_date(value).is_ok_and(|date| {
                    date >= UNIX_EPOCH + std::time::Duration::from_secs(timestamp.as_secs())
                })
            }),
        };
        let mut response = Response::builder()
            .header(h::ETAG, &tag)
            .header(h::LAST_MODIFIED, &last_modified)
            .header(h::ACCEPT_RANGES, "bytes");
        for (name, value) in self.headers {
            let Ok(name) = h::HeaderName::try_from(name) else {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            };
            if !matches!(
                name,
                h::CONTENT_LENGTH
                    | h::TRANSFER_ENCODING
                    | h::CONTENT_RANGE
                    | h::ETAG
                    | h::LAST_MODIFIED
                    | h::ACCEPT_RANGES
            ) {
                response = response.header(name, value);
            }
        }
        let finish = |response: axum::http::response::Builder, body| {
            response
                .body(body)
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        };
        if matching && self.status == 200 {
            return finish(response.status(304), Body::empty());
        }
        let range_allowed = self.if_range.as_deref().is_none_or(|value| {
            value == tag
                || httpdate::parse_http_date(value).is_ok_and(|date| {
                    date >= UNIX_EPOCH + std::time::Duration::from_secs(timestamp.as_secs())
                })
        });
        let range = if self.status == 200 && range_allowed {
            self.range
                .as_deref()
                .and_then(|range| parse_range(range, length))
        } else {
            None
        };
        let (offset, count) = match range {
            Some(Ok((start, end))) => {
                response = response
                    .status(206)
                    .header(h::CONTENT_RANGE, format!("bytes {start}-{end}/{length}"));
                (start, end - start + 1)
            }
            Some(Err(())) => {
                return finish(
                    response
                        .status(416)
                        .header(h::CONTENT_RANGE, format!("bytes */{length}")),
                    Body::empty(),
                )
            }
            None => {
                response = response.status(self.status);
                (0, length)
            }
        };
        if !response
            .headers_ref()
            .is_some_and(|headers| headers.contains_key(h::CONTENT_TYPE))
        {
            response = response.header(
                h::CONTENT_TYPE,
                self.media_type
                    .as_deref()
                    .unwrap_or_else(|| mime(&self.path)),
            );
        }
        if let Some(filename) = self.filename {
            response = response.header(
                h::CONTENT_DISPOSITION,
                disposition(&self.disposition, &filename),
            );
        }
        response = response.header(h::CONTENT_LENGTH, count);
        if self.head || count == 0 || matches!(self.status, 204 | 205 | 304) {
            return finish(response, Body::empty());
        }
        if offset != 0 && file.seek(io::SeekFrom::Start(offset)).is_err() {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        if count <= 64 * 1024 {
            let mut bytes = vec![0; count as usize];
            if file.read_exact(&mut bytes).is_err() {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
            return finish(response, Body::from(bytes));
        }
        let file = File::from_std(file);
        let body = Body::from_stream(stream::try_unfold(
            (file, count),
            |(mut file, left)| async move {
                if left == 0 {
                    return Ok::<_, io::Error>(None);
                }
                let mut chunk = vec![0; left.min(64 * 1024) as usize];
                let read = file.read(&mut chunk).await?;
                if read == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "File was truncated",
                    ));
                }
                chunk.truncate(read);
                Ok(Some((Bytes::from(chunk), (file, left - read as u64))))
            },
        ));
        finish(response, body)
    }
}

fn parse_range(value: &str, size: u64) -> Option<Result<(u64, u64), ()>> {
    let (unit, value) = value.split_once('=')?;
    if !unit.trim().eq_ignore_ascii_case("bytes") || value.contains(',') {
        return None;
    }
    Some((|| {
        let (first, last) = value.trim().split_once('-').ok_or(())?;
        if size == 0 {
            return Err(());
        }
        if first.is_empty() {
            let suffix: u64 = last.parse().map_err(|_| ())?;
            return if suffix == 0 {
                Err(())
            } else {
                Ok((size.saturating_sub(suffix), size - 1))
            };
        }
        let start: u64 = first.parse().map_err(|_| ())?;
        let end = if last.is_empty() {
            size - 1
        } else {
            last.parse::<u64>().map_err(|_| ())?.min(size - 1)
        };
        if start > end {
            Err(())
        } else {
            Ok((start, end))
        }
    })())
}

fn mime(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|part| part.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("txt") => "text/plain",
        Some("html" | "htm") => "text/html",
        Some("css") => "text/css",
        Some("js" | "mjs") => "text/javascript",
        Some("json") => "application/json",
        Some("pdf") => "application/pdf",
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("webp") => "image/webp",
        Some("svg") => "image/svg+xml",
        Some("ico") => "image/x-icon",
        Some("gif") => "image/gif",
        Some("wasm") => "application/wasm",
        Some("woff") => "font/woff",
        Some("woff2") => "font/woff2",
        Some("zip") => "application/zip",
        Some("wav") => "audio/wav",
        Some("mp3") => "audio/mpeg",
        Some("mp4") => "video/mp4",
        _ => "application/octet-stream",
    }
}

fn disposition(kind: &str, filename: &str) -> String {
    let mut encoded = String::new();
    for byte in filename.bytes() {
        if byte.is_ascii_alphanumeric() || b"!#$&+-.^_`|~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            use std::fmt::Write;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    if encoded == filename {
        format!("{kind}; filename=\"{filename}\"")
    } else {
        format!("{kind}; filename*=UTF-8''{encoded}")
    }
}
