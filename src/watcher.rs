//! Pure-Rust directory tree scanner and file watcher replacing `watchfiles`.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant, UNIX_EPOCH};

use pyo3::prelude::*;

const DEFAULT_IGNORES: &[&str] = &[
    "__pycache__",
    ".git",
    ".hg",
    ".svn",
    ".venv",
    "venv",
    "node_modules",
    "target",
    "build",
    "dist",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
];

fn walk_dir(
    root: &Path,
    exts: Option<&HashSet<String>>,
    ignores: &HashSet<String>,
    out: &mut HashMap<String, (u128, u64)>,
) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        let path = entry.path();
        if file_type.is_dir() {
            if ignores.contains(name_str.as_ref()) {
                continue;
            }
            walk_dir(&path, exts, ignores, out);
        } else if file_type.is_file() {
            if let Some(allowed) = exts {
                let matched = path
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|e| {
                        let lower = e.to_ascii_lowercase();
                        allowed.contains(&lower) || allowed.contains(&format!(".{lower}"))
                    })
                    .unwrap_or(false);
                if !matched {
                    continue;
                }
            }
            if let Ok(meta) = entry.metadata() {
                let mtime_ns = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                out.insert(path.to_string_lossy().into_owned(), (mtime_ns, meta.len()));
            }
        }
    }
}

fn build_snapshot(
    dirs: &[PathBuf],
    exts: Option<&HashSet<String>>,
    ignores: &HashSet<String>,
) -> HashMap<String, (u128, u64)> {
    let mut map = HashMap::new();
    for dir in dirs {
        if dir.is_file() {
            if let Ok(meta) = fs::metadata(dir) {
                let mtime_ns = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                map.insert(dir.to_string_lossy().into_owned(), (mtime_ns, meta.len()));
            }
        } else if dir.is_dir() {
            walk_dir(dir, exts, ignores, &mut map);
        }
    }
    map
}

fn diff_snapshots(
    prev: &HashMap<String, (u128, u64)>,
    curr: &HashMap<String, (u128, u64)>,
) -> Vec<String> {
    let mut changed = Vec::new();
    for (k, v) in curr {
        if prev.get(k) != Some(v) {
            changed.push(k.clone());
        }
    }
    for k in prev.keys() {
        if !curr.contains_key(k) {
            changed.push(k.clone());
        }
    }
    changed.sort();
    changed
}

fn prepare_filters(
    extensions: Option<Vec<String>>,
    ignore_dirs: Option<Vec<String>>,
) -> (Option<HashSet<String>>, HashSet<String>) {
    let exts = extensions.map(|list| {
        list.into_iter()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect::<HashSet<_>>()
    });
    let mut ignores: HashSet<String> = DEFAULT_IGNORES.iter().map(|s| (*s).to_owned()).collect();
    if let Some(extra) = ignore_dirs {
        for item in extra {
            ignores.insert(item);
        }
    }
    (exts, ignores)
}

/// Fast GIL-free directory snapshot returning sorted `(path, mtime_ns, size_bytes)`.
#[pyfunction]
#[pyo3(signature = (dirs, extensions=None, ignore_dirs=None))]
pub fn scan_tree(
    py: Python<'_>,
    dirs: Vec<String>,
    extensions: Option<Vec<String>>,
    ignore_dirs: Option<Vec<String>>,
) -> Vec<(String, u128, u64)> {
    let paths: Vec<PathBuf> = dirs.into_iter().map(PathBuf::from).collect();
    let (exts, ignores) = prepare_filters(extensions, ignore_dirs);
    py.detach(|| {
        let snap = build_snapshot(&paths, exts.as_ref(), &ignores);
        let mut out: Vec<(String, u128, u64)> = snap
            .into_iter()
            .map(|(p, (mt, sz))| (p, mt, sz))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    })
}

/// Watch directories in Rust off the GIL until any matching file changes or `timeout_ms` expires.
#[pyfunction]
#[pyo3(signature = (dirs, extensions=None, ignore_dirs=None, interval_ms=150, timeout_ms=None))]
pub fn watch_changes(
    py: Python<'_>,
    dirs: Vec<String>,
    extensions: Option<Vec<String>>,
    ignore_dirs: Option<Vec<String>>,
    interval_ms: u64,
    timeout_ms: Option<u64>,
) -> PyResult<Vec<String>> {
    let paths: Vec<PathBuf> = dirs.into_iter().map(PathBuf::from).collect();
    let (exts, ignores) = prepare_filters(extensions, ignore_dirs);
    let step = Duration::from_millis(interval_ms.clamp(20, 5000));
    let deadline = timeout_ms.map(|ms| Instant::now() + Duration::from_millis(ms));

    let baseline = py.detach(|| build_snapshot(&paths, exts.as_ref(), &ignores));

    loop {
        py.check_signals()?;
        if let Some(end) = deadline {
            if Instant::now() >= end {
                return Ok(Vec::new());
            }
        }
        let changed = py.detach(|| {
            thread::sleep(step);
            let current = build_snapshot(&paths, exts.as_ref(), &ignores);
            diff_snapshots(&baseline, &current)
        });
        if !changed.is_empty() {
            return Ok(changed);
        }
    }
}
