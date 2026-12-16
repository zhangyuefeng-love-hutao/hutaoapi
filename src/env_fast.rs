//! Pure-Rust `.env` parser replacing `python-dotenv`.

use std::collections::HashMap;
use pyo3::prelude::*;

fn expand_vars(input: &str, seen: &HashMap<String, String>) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() && bytes[i + 1] == b'$' {
            out.push('$');
            i += 2;
            continue;
        }
        if bytes[i] == b'$' && i + 1 < bytes.len() {
            if bytes[i + 1] == b'{' {
                if let Some(end) = input[i + 2..].find('}') {
                    let expr = &input[i + 2..i + 2 + end];
                    let (var_name, default_val) = match expr.split_once(":-") {
                        Some((k, d)) => (k.trim(), Some(d)),
                        None => (expr.trim(), None),
                    };
                    if let Some(val) = seen
                        .get(var_name)
                        .cloned()
                        .or_else(|| std::env::var(var_name).ok())
                    {
                        out.push_str(&val);
                    } else if let Some(def) = default_val {
                        out.push_str(def);
                    }
                    i = i + 2 + end + 1;
                    continue;
                }
            } else if bytes[i + 1].is_ascii_alphabetic() || bytes[i + 1] == b'_' {
                let start = i + 1;
                let mut end = start;
                while end < bytes.len()
                    && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_')
                {
                    end += 1;
                }
                let var_name = &input[start..end];
                if let Some(val) = seen
                    .get(var_name)
                    .cloned()
                    .or_else(|| std::env::var(var_name).ok())
                {
                    out.push_str(&val);
                }
                i = end;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn parse_double_quoted(raw: &str, seen: &HashMap<String, String>) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('$') => {
                    out.push('\\');
                    out.push('$');
                }
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else if c == '"' {
            break;
        } else {
            out.push(c);
        }
    }
    expand_vars(&out, seen)
}

fn strip_unquoted_comment(val: &str) -> &str {
    let bytes = val.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'#' && (i == 0 || bytes[i - 1].is_ascii_whitespace()) {
            return val[..i].trim_end();
        }
    }
    val.trim_end()
}

/// Parse `.env` text into ordered `(KEY, VALUE)` pairs.
#[pyfunction]
pub fn parse_dotenv(text: &str) -> Vec<(String, String)> {
    let clean = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut seen: HashMap<String, String> = HashMap::new();
    let mut pairs: Vec<(String, String)> = Vec::new();

    for raw_line in clean.lines() {
        let mut line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("export ") {
            line = rest.trim_start();
        } else if let Some(rest) = line.strip_prefix("export\t") {
            line = rest.trim_start();
        }
        let Some((raw_key, raw_val)) = line.split_once('=') else {
            continue;
        };
        let key = raw_key.trim();
        if key.is_empty() {
            continue;
        }
        let val_trimmed = raw_val.trim_start();
        let value = if let Some(rest) = val_trimmed.strip_prefix('"') {
            parse_double_quoted(rest, &seen)
        } else if let Some(rest) = val_trimmed.strip_prefix('\'') {
            match rest.find('\'') {
                Some(end) => rest[..end].to_owned(),
                None => rest.to_owned(),
            }
        } else {
            let unquoted = strip_unquoted_comment(val_trimmed);
            expand_vars(unquoted, &seen)
        };
        seen.insert(key.to_owned(), value.clone());
        pairs.push((key.to_owned(), value));
    }

    pairs
}
