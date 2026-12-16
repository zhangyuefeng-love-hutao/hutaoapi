use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::{header as h, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use pyo3::prelude::*;

use crate::files::FileReply;
use crate::forms::decode_path;

#[cfg(unix)]
use std::ffi::CString;
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

#[pyclass(frozen)]
pub struct StaticAsset {
    pub path: PathBuf,
    pub file: Arc<File>,
}

#[pyclass(frozen)]
pub struct StaticDirectory {
    #[cfg(not(unix))]
    directory: PathBuf,
    #[cfg(unix)]
    root_fd: OwnedFd,
    html: bool,
}

#[cfg(unix)]
fn open_dir_fd(path: &Path) -> io::Result<OwnedFd> {
    let bytes = std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str());
    let c_path = CString::new(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL byte in path"))?;
    let fd = unsafe { libc::open(c_path.as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(unix)]
fn open_confined_unix(root_fd: &OwnedFd, segments: &[&str]) -> Option<File> {
    if segments.is_empty() {
        return None;
    }
    let mut current_owned: Option<OwnedFd> = None;
    let last_idx = segments.len() - 1;
    for (idx, seg) in segments.iter().enumerate() {
        let dir_fd = current_owned
            .as_ref()
            .map_or(root_fd.as_raw_fd(), AsRawFd::as_raw_fd);
        let c_seg = CString::new(*seg).ok()?;
        let is_last = idx == last_idx;
        let flags = if is_last {
            libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK
        } else {
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW
        };
        let fd = unsafe { libc::openat(dir_fd, c_seg.as_ptr(), flags) };
        if fd < 0 {
            return None;
        }
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        if is_last {
            let file = File::from(owned);
            return file.metadata().ok()?.is_file().then_some(file);
        }
        current_owned = Some(owned);
    }
    None
}

#[cfg(not(unix))]
fn open_confined_windows(root: &Path, segments: &[&str]) -> Option<File> {
    if segments.is_empty() {
        return None;
    }
    let mut candidate = root.to_path_buf();
    for seg in segments {
        candidate.push(seg);
        let meta = std::fs::symlink_metadata(&candidate).ok()?;
        if meta.file_type().is_symlink() {
            return None;
        }
    }
    let canonical = std::fs::canonicalize(&candidate).ok()?;
    if !canonical.starts_with(root) {
        return None;
    }
    let file = File::open(&canonical).ok()?;
    file.metadata().ok()?.is_file().then_some(file)
}

impl StaticDirectory {
    pub fn open_root(directory: PathBuf, html: bool) -> io::Result<Self> {
        let directory = std::fs::canonicalize(directory)?;
        if !directory.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "Static directory does not exist",
            ));
        }
        #[cfg(unix)]
        {
            let root_fd = open_dir_fd(&directory)?;
            Ok(Self { root_fd, html })
        }
        #[cfg(not(unix))]
        Ok(Self { directory, html })
    }

    fn open(&self, segments: &[&str]) -> Option<StaticAsset> {
        #[cfg(unix)]
        let file = open_confined_unix(&self.root_fd, segments)?;
        #[cfg(not(unix))]
        let file = open_confined_windows(&self.directory, segments)?;
        let mut path = PathBuf::new();
        for seg in segments {
            path.push(seg);
        }
        Some(StaticAsset {
            path,
            file: Arc::new(file),
        })
    }

    pub fn lookup(&self, method: &str, raw_path: &[u8]) -> (u16, Option<StaticAsset>) {
        if !matches!(method, "GET" | "HEAD") {
            return (405, None);
        }
        let Ok(raw_str) = std::str::from_utf8(raw_path) else {
            return (404, None);
        };
        let decoded = decode_path(raw_str);
        // Reject invalid percent-encoded UTF-8 sequences that decode_raw replaced with U+FFFD
        // when the raw input itself did not contain U+FFFD.
        if decoded.contains('\u{FFFD}') && !raw_str.contains('\u{FFFD}') {
            return (404, None);
        }
        let mut segments: Vec<&str> = Vec::new();
        for part in decoded.split('/').filter(|part| !part.is_empty()) {
            if matches!(part, "." | "..")
                || part.contains(['\\', ':', '\0'])
                || (cfg!(windows) && part.ends_with([' ', '.']))
            {
                return (404, None);
            }
            segments.push(part);
        }
        if !decoded.ends_with('/') {
            if let Some(asset) = self.open(&segments) {
                return (200, Some(asset));
            }
        }
        if self.html {
            segments.push("index.html");
            if let Some(index) = self.open(&segments) {
                return if raw_path.ends_with(b"/") {
                    (200, Some(index))
                } else {
                    (307, None)
                };
            }
            return (404, self.open(&["404.html"]));
        }
        (404, None)
    }
}

pub async fn serve_native(
    request: Request,
    prefix: Arc<str>,
    directory: Arc<StaticDirectory>,
) -> Response {
    let (parts, _body) = request.into_parts();
    let method = parts.method.as_str().to_owned();
    let full_path = parts.uri.path().to_owned();
    let rel = full_path
        .strip_prefix(prefix.as_ref())
        .unwrap_or(&full_path)
        .as_bytes()
        .to_vec();
    let lookup = tokio::task::spawn_blocking(move || directory.lookup(&method, &rel)).await;
    let Ok((status, asset)) = lookup else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    if let Some(asset) = asset {
        let mut file = FileReply {
            path: asset.path,
            opened: Some(asset.file),
            status,
            media_type: None,
            filename: None,
            disposition: "inline".to_owned(),
            headers: vec![("X-Content-Type-Options".to_owned(), "nosniff".to_owned())],
            head: false,
            range: None,
            if_none_match: None,
            if_modified_since: None,
            if_range: None,
        };
        file.request_headers(&parts.method, &parts.headers);
        return Box::pin(file.response()).await;
    }
    if status == 307 {
        let location = match parts.uri.query() {
            Some(query) if !query.is_empty() => format!("{full_path}/?{query}"),
            _ => format!("{full_path}/"),
        };
        return Response::builder()
            .status(StatusCode::TEMPORARY_REDIRECT)
            .header(h::LOCATION, location)
            .header(
                h::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            )
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    if status == 405 {
        return Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .header(h::ALLOW, HeaderValue::from_static("GET, HEAD"))
            .header(
                h::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )
            .body(Body::from("{\"detail\":\"Method Not Allowed\"}"))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header(
            h::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )
        .body(Body::from("{\"detail\":\"Not Found\"}"))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[pymethods]
impl StaticDirectory {
    #[new]
    fn new(directory: PathBuf, html: bool) -> PyResult<Self> {
        Ok(Self::open_root(directory, html)?)
    }

    fn locate(&self, py: Python<'_>, method: &str, path: &[u8]) -> (u16, Option<StaticAsset>) {
        py.detach(|| self.lookup(method, path))
    }
}
