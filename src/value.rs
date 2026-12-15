use nu_protocol::{PipelineData, Record, ShellError, Span, Value};
use serde_json::{Map, Value as JsonValue};
use std::fmt::Write as _;
use std::io::Read as _;

const MAX_JSON_DEPTH: usize = 128;
const TRUNCATION_HINT: &str = "Output exceeded 32 KiB. Filter with where/select/first.";

/// Convert a borrowed `serde_json::Value` into a `nu_protocol::Value`.
///
/// Uses `Record::with_capacity` + `Record::push` (O(N), single allocation)
/// because `serde_json::Map` already guarantees unique keys.
pub fn json_to_nu(value: &JsonValue, span: Span) -> Value {
    match value {
        JsonValue::Null => Value::nothing(span),
        JsonValue::Bool(b) => Value::bool(*b, span),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::int(i, span)
            } else {
                Value::float(n.as_f64().unwrap_or(0.0), span)
            }
        }
        JsonValue::String(s) => Value::string(s.clone(), span),
        JsonValue::Array(items) => {
            let mut vals = Vec::with_capacity(items.len());
            for v in items {
                vals.push(json_to_nu(v, span));
            }
            Value::list(vals, span)
        }
        JsonValue::Object(map) => {
            let mut record = Record::with_capacity(map.len());
            for (k, v) in map {
                record.push(k.clone(), json_to_nu(v, span));
            }
            Value::record(record, span)
        }
    }
}

/// Convert an owned `serde_json::Value` into a `nu_protocol::Value` with zero
/// string cloning, moving keys and string values directly into Nu structures.
pub fn json_to_nu_owned(value: JsonValue, span: Span) -> Value {
    match value {
        JsonValue::Null => Value::nothing(span),
        JsonValue::Bool(b) => Value::bool(b, span),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::int(i, span)
            } else {
                Value::float(n.as_f64().unwrap_or(0.0), span)
            }
        }
        JsonValue::String(s) => Value::string(s, span),
        JsonValue::Array(items) => {
            let mut vals = Vec::with_capacity(items.len());
            for v in items {
                vals.push(json_to_nu_owned(v, span));
            }
            Value::list(vals, span)
        }
        JsonValue::Object(map) => {
            let mut record = Record::with_capacity(map.len());
            for (k, v) in map {
                record.push(k, json_to_nu_owned(v, span));
            }
            Value::record(record, span)
        }
    }
}

pub fn nu_to_json(value: &Value) -> Result<JsonValue, String> {
    nu_to_json_depth(value, 0)
}

fn nu_to_json_depth(value: &Value, depth: usize) -> Result<JsonValue, String> {
    if depth > MAX_JSON_DEPTH {
        return Err(format!("nesting depth exceeded {MAX_JSON_DEPTH} levels"));
    }
    Ok(match value {
        Value::Nothing { .. } => JsonValue::Null,
        Value::Bool { val, .. } => JsonValue::Bool(*val),
        Value::Int { val, .. } => JsonValue::Number((*val).into()),
        Value::Float { val, .. } => serde_json::Number::from_f64(*val)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        Value::String { val, .. } => JsonValue::String(val.clone()),
        Value::List { vals, .. } => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                out.push(nu_to_json_depth(v, depth + 1)?);
            }
            JsonValue::Array(out)
        }
        Value::Record { val, .. } => {
            let mut map = Map::new();
            for (k, v) in val.iter() {
                map.insert(k.clone(), nu_to_json_depth(v, depth + 1)?);
            }
            JsonValue::Object(map)
        }
        Value::Date { val, .. } => JsonValue::String(val.to_rfc3339()),
        other => return Err(format!("cannot serialize {} to JSON", other.get_type())),
    })
}

/// Extract the first embedded `ShellError` inside a Nushell `Value` (e.g. from `par-each`).
pub fn find_value_error(value: &Value) -> Option<&ShellError> {
    find_value_error_depth(value, 0)
}

fn find_value_error_depth(value: &Value, depth: usize) -> Option<&ShellError> {
    if depth > MAX_JSON_DEPTH {
        return None;
    }
    match value {
        Value::Error { error, .. } => Some(error.as_ref()),
        Value::List { vals, .. } => vals
            .iter()
            .find_map(|v| find_value_error_depth(v, depth + 1)),
        Value::Record { val, .. } => val
            .values()
            .find_map(|v| find_value_error_depth(v, depth + 1)),
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub struct BoundedJson {
    pub json: String,
    pub truncated: bool,
}

#[derive(Debug)]
pub enum PipelineJsonError {
    Shell(ShellError),
    Serialize(String),
}

enum WriteErr {
    Overflow { extra_bytes: usize },
    Shell(ShellError),
    Serialize(String),
}

/// Stream-serialize a `nu_protocol::Value` directly to compact JSON into a
/// bounded `String` buffer, aborting immediately once output exceeds `max_bytes`
/// without ever traversing or materializing the remainder of the value.
pub fn write_nu_json_bounded(value: &Value, max_bytes: usize) -> Result<BoundedJson, String> {
    let mut buf = String::with_capacity(max_bytes.min(256));
    match write_value_bounded(&mut buf, value, max_bytes, 0) {
        Ok(()) => Ok(BoundedJson {
            json: buf,
            truncated: false,
        }),
        Err(WriteErr::Overflow { extra_bytes }) => {
            let total_bytes = buf.len().saturating_add(extra_bytes).max(max_bytes + 1);
            let (json, _env) = build_truncation_envelope(&buf, total_bytes, max_bytes);
            Ok(BoundedJson {
                json,
                truncated: true,
            })
        }
        Err(WriteErr::Shell(err)) => Err(err.to_string()),
        Err(WriteErr::Serialize(msg)) => Err(msg),
    }
}

/// Stream-serialize `PipelineData` directly into compact JSON with a hard
/// `max_bytes` cap. Lazy `ListStream`s and `ByteStream`s stop pulling as soon
/// as `max_bytes` is exceeded, avoiding ever materializing multi-MB outputs.
///
/// Returns `(compact_json, parsed_or_envelope_json_value, truncated)`.
pub fn write_pipeline_json_bounded(
    data: PipelineData,
    _span: Span,
    max_bytes: usize,
) -> Result<(String, JsonValue, bool), PipelineJsonError> {
    let mut buf = String::with_capacity(max_bytes.min(256));

    let write_res: Result<(), WriteErr> = match data {
        PipelineData::Empty => {
            if max_bytes < 4 {
                Err(WriteErr::Overflow { extra_bytes: 4 })
            } else {
                buf.push_str("null");
                Ok(())
            }
        }
        PipelineData::Value(val, _) => write_value_bounded(&mut buf, &val, max_bytes, 0),
        PipelineData::ListStream(stream, _) => write_list_stream_bounded(&mut buf, stream, max_bytes),
        PipelineData::ByteStream(stream, _) => write_byte_stream_bounded(&mut buf, stream, max_bytes),
    };

    match write_res {
        Ok(()) => {
            let value: JsonValue = serde_json::from_str(&buf).unwrap_or(JsonValue::Null);
            Ok((buf, value, false))
        }
        Err(WriteErr::Overflow { extra_bytes }) => {
            let total_bytes = buf.len().saturating_add(extra_bytes).max(max_bytes + 1);
            let (json, value) = build_truncation_envelope(&buf, total_bytes, max_bytes);
            Ok((json, value, true))
        }
        Err(WriteErr::Shell(err)) => Err(PipelineJsonError::Shell(err)),
        Err(WriteErr::Serialize(msg)) => Err(PipelineJsonError::Serialize(msg)),
    }
}

fn write_list_stream_bounded(
    buf: &mut String,
    stream: nu_protocol::ListStream,
    max_bytes: usize,
) -> Result<(), WriteErr> {
    push_byte_bounded(buf, b'[', max_bytes)?;
    let mut first = true;
    for item in stream {
        if !first {
            push_byte_bounded(buf, b',', max_bytes)?;
        }
        first = false;
        write_value_bounded(buf, &item, max_bytes, 1)?;
    }
    push_byte_bounded(buf, b']', max_bytes)?;
    Ok(())
}

fn write_byte_stream_bounded(
    buf: &mut String,
    stream: nu_protocol::ByteStream,
    max_bytes: usize,
) -> Result<(), WriteErr> {
    if let Some(reader) = stream.reader() {
        let cap = max_bytes.saturating_add(1);
        let mut raw = Vec::with_capacity(cap.min(4096));
        reader
            .take(cap as u64)
            .read_to_end(&mut raw)
            .map_err(|e| WriteErr::Serialize(format!("reading byte stream: {e}")))?;
        let overflowed = raw.len() > max_bytes;
        let text = String::from_utf8_lossy(&raw[..raw.len().min(max_bytes)]);
        write_json_str_bounded(buf, &text, max_bytes)?;
        if overflowed {
            return Err(WriteErr::Overflow { extra_bytes: 1 });
        }
        Ok(())
    } else {
        push_str_exact_bounded(buf, "null", max_bytes)
    }
}

fn write_value_bounded(
    buf: &mut String,
    value: &Value,
    max_bytes: usize,
    depth: usize,
) -> Result<(), WriteErr> {
    if depth > MAX_JSON_DEPTH {
        return Err(WriteErr::Serialize(format!(
            "nesting depth exceeded {MAX_JSON_DEPTH} levels"
        )));
    }
    match value {
        Value::Nothing { .. } => push_str_exact_bounded(buf, "null", max_bytes),
        Value::Bool { val, .. } => {
            push_str_exact_bounded(buf, if *val { "true" } else { "false" }, max_bytes)
        }
        Value::Int { val, .. } => write_i64_bounded(buf, *val, max_bytes),
        Value::Float { val, .. } => {
            if let Some(num) = serde_json::Number::from_f64(*val) {
                let s = num.to_string();
                push_str_exact_bounded(buf, &s, max_bytes)
            } else {
                // Match `nu_to_json`: NaN / +/-Infinity serialize as JSON `null`.
                push_str_exact_bounded(buf, "null", max_bytes)
            }
        }
        Value::String { val, .. } => write_json_str_bounded(buf, val, max_bytes),
        Value::Date { val, .. } => {
            let formatted = val.to_rfc3339();
            write_json_str_bounded(buf, &formatted, max_bytes)
        }
        Value::List { vals, .. } => {
            push_byte_bounded(buf, b'[', max_bytes)?;
            for (idx, item) in vals.iter().enumerate() {
                if idx > 0 {
                    push_byte_bounded(buf, b',', max_bytes)?;
                }
                write_value_bounded(buf, item, max_bytes, depth + 1)?;
            }
            push_byte_bounded(buf, b']', max_bytes)
        }
        Value::Record { val, .. } => {
            push_byte_bounded(buf, b'{', max_bytes)?;
            for (idx, (k, v)) in val.iter().enumerate() {
                if idx > 0 {
                    push_byte_bounded(buf, b',', max_bytes)?;
                }
                write_json_str_bounded(buf, k, max_bytes)?;
                push_byte_bounded(buf, b':', max_bytes)?;
                write_value_bounded(buf, v, max_bytes, depth + 1)?;
            }
            push_byte_bounded(buf, b'}', max_bytes)
        }
        Value::Error { error, .. } => Err(WriteErr::Shell(error.as_ref().clone())),
        other => Err(WriteErr::Serialize(format!(
            "cannot serialize {} to JSON",
            other.get_type()
        ))),
    }
}

#[inline]
fn push_byte_bounded(buf: &mut String, byte: u8, max_bytes: usize) -> Result<(), WriteErr> {
    if buf.len() >= max_bytes {
        return Err(WriteErr::Overflow { extra_bytes: 1 });
    }
    buf.push(byte as char);
    Ok(())
}

#[inline]
fn push_str_exact_bounded(buf: &mut String, s: &str, max_bytes: usize) -> Result<(), WriteErr> {
    if buf.len() + s.len() > max_bytes {
        let remaining = max_bytes.saturating_sub(buf.len());
        let mut cut = remaining;
        while cut > 0 && !s.is_char_boundary(cut) {
            cut -= 1;
        }
        buf.push_str(&s[..cut]);
        return Err(WriteErr::Overflow {
            extra_bytes: s.len().saturating_sub(cut).max(1),
        });
    }
    buf.push_str(s);
    Ok(())
}

#[inline]
fn write_i64_bounded(buf: &mut String, val: i64, max_bytes: usize) -> Result<(), WriteErr> {
    // Fast stack formatting for i64 without heap allocation.
    let mut tmp = [0u8; 20];
    let mut n = val.unsigned_abs();
    let mut pos = tmp.len();
    if n == 0 {
        pos -= 1;
        tmp[pos] = b'0';
    } else {
        while n > 0 {
            pos -= 1;
            tmp[pos] = b'0' + (n % 10) as u8;
            n /= 10;
        }
        if val < 0 {
            pos -= 1;
            tmp[pos] = b'-';
        }
    }
    // SAFETY: `tmp[pos..]` contains only ASCII digits and optional '-'.
    let s = unsafe { std::str::from_utf8_unchecked(&tmp[pos..]) };
    push_str_exact_bounded(buf, s, max_bytes)
}

fn write_json_str_bounded(buf: &mut String, s: &str, max_bytes: usize) -> Result<(), WriteErr> {
    if buf.len() >= max_bytes {
        return Err(WriteErr::Overflow {
            extra_bytes: s.len().saturating_add(2),
        });
    }
    buf.push('"');

    let bytes = s.as_bytes();
    let mut i = 0;
    let mut chunk_start = 0;

    while i < bytes.len() {
        let b = bytes[i];
        if b < 0x20 || b == b'"' || b == b'\\' {
            if i > chunk_start {
                push_str_chunk_bounded(buf, &s[chunk_start..i], max_bytes, bytes.len() - i)?;
            }
            let esc_len = match b {
                b'"' | b'\\' | 0x08 | 0x0c | b'\n' | b'\r' | b'\t' => 2,
                _ => 6,
            };
            if buf.len() + esc_len > max_bytes {
                return Err(WriteErr::Overflow {
                    extra_bytes: (bytes.len() - i).saturating_add(esc_len),
                });
            }
            match b {
                b'"' => buf.push_str("\\\""),
                b'\\' => buf.push_str("\\\\"),
                0x08 => buf.push_str("\\b"),
                0x0c => buf.push_str("\\f"),
                b'\n' => buf.push_str("\\n"),
                b'\r' => buf.push_str("\\r"),
                b'\t' => buf.push_str("\\t"),
                _ => {
                    let _ = write!(buf, "\\u{:04x}", b);
                }
            }
            i += 1;
            chunk_start = i;
        } else {
            // Early-exit check for huge unescaped strings so we never scan 50 MB.
            if i - chunk_start >= 4096 && buf.len() + (i - chunk_start) > max_bytes {
                let mut end = i;
                while end > chunk_start && !s.is_char_boundary(end) {
                    end -= 1;
                }
                let _ = push_str_chunk_bounded(
                    buf,
                    &s[chunk_start..end],
                    max_bytes,
                    bytes.len() - end,
                );
                return Err(WriteErr::Overflow {
                    extra_bytes: (bytes.len() - end).max(1),
                });
            }
            i += 1;
        }
    }

    if chunk_start < bytes.len() {
        push_str_chunk_bounded(buf, &s[chunk_start..], max_bytes, 1)?;
    }

    if buf.len() >= max_bytes {
        return Err(WriteErr::Overflow { extra_bytes: 1 });
    }
    buf.push('"');
    Ok(())
}

#[inline]
fn push_str_chunk_bounded(
    buf: &mut String,
    chunk: &str,
    max_bytes: usize,
    tail_bytes: usize,
) -> Result<(), WriteErr> {
    let remaining = max_bytes.saturating_sub(buf.len());
    if chunk.len() <= remaining {
        buf.push_str(chunk);
        return Ok(());
    }
    let mut cut = remaining;
    while cut > 0 && !chunk.is_char_boundary(cut) {
        cut -= 1;
    }
    buf.push_str(&chunk[..cut]);
    Err(WriteErr::Overflow {
        extra_bytes: chunk
            .len()
            .saturating_sub(cut)
            .saturating_add(tail_bytes)
            .max(1),
    })
}

/// Write an arbitrary UTF-8 string as a JSON-escaped string body (without outer quotes).
fn write_json_escaped_body(buf: &mut String, s: &str) {
    let bytes = s.as_bytes();
    let mut i = 0;
    let mut chunk_start = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b < 0x20 || b == b'"' || b == b'\\' {
            if i > chunk_start {
                buf.push_str(&s[chunk_start..i]);
            }
            match b {
                b'"' => buf.push_str("\\\""),
                b'\\' => buf.push_str("\\\\"),
                0x08 => buf.push_str("\\b"),
                0x0c => buf.push_str("\\f"),
                b'\n' => buf.push_str("\\n"),
                b'\r' => buf.push_str("\\r"),
                b'\t' => buf.push_str("\\t"),
                _ => {
                    let _ = write!(buf, "\\u{:04x}", b);
                }
            }
            i += 1;
            chunk_start = i;
        } else {
            i += 1;
        }
    }
    if chunk_start < bytes.len() {
        buf.push_str(&s[chunk_start..]);
    }
}

/// Wrap an oversized JSON prefix into a valid compact JSON truncation envelope
/// whose total serialized size fits strictly within `max_bytes`, slicing on a
/// valid UTF-8 char boundary and accounting for JSON escape expansion.
pub fn build_truncation_envelope(
    prefix: &str,
    total_bytes: usize,
    max_bytes: usize,
) -> (String, JsonValue) {
    let total_bytes = total_bytes.max(max_bytes + 1);

    // Exact overhead with worst-case `shown_bytes` digit count (= max_bytes).
    let mut skeleton = String::with_capacity(160);
    let _ = write!(
        skeleton,
        "{{\"truncated\":true,\"total_bytes\":{total_bytes},\"shown_bytes\":{max_bytes},\"hint\":\"{TRUNCATION_HINT}\",\"preview\":\"\"}}"
    );
    let escaped_budget = max_bytes.saturating_sub(skeleton.len());

    // Advance on whole UTF-8 chars so we never split mid-codepoint and never exceed
    // `max_bytes` once quotes/backslashes/control chars are escaped inside `preview`.
    let mut cut_byte = 0usize;
    let mut escaped_len = 0usize;
    for (idx, ch) in prefix.char_indices() {
        let ch_escaped = match ch {
            '"' | '\\' | '\x08' | '\x0c' | '\n' | '\r' | '\t' => 2,
            c if (c as u32) < 0x20 => 6,
            c => c.len_utf8(),
        };
        if escaped_len + ch_escaped > escaped_budget {
            break;
        }
        escaped_len += ch_escaped;
        cut_byte = idx + ch.len_utf8();
    }

    let preview = &prefix[..cut_byte];
    let shown_bytes = preview.len();

    let mut json = String::with_capacity(skeleton.len() + escaped_len);
    let _ = write!(
        json,
        "{{\"truncated\":true,\"total_bytes\":{total_bytes},\"shown_bytes\":{shown_bytes},\"hint\":\"{TRUNCATION_HINT}\",\"preview\":\""
    );
    write_json_escaped_body(&mut json, preview);
    json.push_str("\"}");

    let mut env = Map::new();
    env.insert("truncated".into(), JsonValue::Bool(true));
    env.insert("total_bytes".into(), JsonValue::from(total_bytes));
    env.insert("shown_bytes".into(), JsonValue::from(shown_bytes));
    env.insert("hint".into(), JsonValue::String(TRUNCATION_HINT.into()));
    env.insert("preview".into(), JsonValue::String(preview.to_string()));

    (json, JsonValue::Object(env))
}
