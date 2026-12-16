use nu_protocol::{ListStream, PipelineData, Record, ShellError, Signals, Span, Value};
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value as JsonValue};
use std::fmt::{self, Write as _};
use std::io::Read as _;

const MAX_JSON_DEPTH: usize = 128;
const TRUNCATION_HINT: &str = "Output exceeded 32 KiB. Filter with where/select/first.";

/// Zero-DOM `serde::de::DeserializeSeed` that deserializes JSON directly into
/// `nu_protocol::Value` without constructing an intermediate `serde_json::Value`.
#[derive(Clone, Copy)]
pub struct NuValueSeed(pub Span);

impl<'de> DeserializeSeed<'de> for NuValueSeed {
    type Value = Value;

    #[inline]
    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(NuValueVisitor(self.0))
    }
}

struct NuValueVisitor(Span);

impl<'de> Visitor<'de> for NuValueVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("any valid JSON value")
    }

    #[inline]
    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
        Ok(Value::bool(v, self.0))
    }

    #[inline]
    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
        Ok(Value::int(v, self.0))
    }

    #[inline]
    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        if let Ok(i) = i64::try_from(v) {
            Ok(Value::int(i, self.0))
        } else {
            Ok(Value::float(v as f64, self.0))
        }
    }

    #[inline]
    fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
        Ok(Value::float(v, self.0))
    }

    #[inline]
    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Value::string(v.to_owned(), self.0))
    }

    #[inline]
    fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
        Ok(Value::string(v, self.0))
    }

    #[inline]
    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(Value::nothing(self.0))
    }

    #[inline]
    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Value::nothing(self.0))
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut vals = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(elem) = seq.next_element_seed(NuValueSeed(self.0))? {
            vals.push(elem);
        }
        Ok(Value::list(vals, self.0))
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut record = Record::with_capacity(map.size_hint().unwrap_or(8));
        while let Some(key) = map.next_key::<String>()? {
            let val = map.next_value_seed(NuValueSeed(self.0))?;
            record.push(key, val);
        }
        Ok(Value::record(record, self.0))
    }
}

std::thread_local! {
    static STREAM_SPAN: std::cell::Cell<Span> = const { std::cell::Cell::new(Span::unknown()) };
}

struct StreamNuValue(Value);

impl<'de> serde::Deserialize<'de> for StreamNuValue {
    #[inline]
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let span = STREAM_SPAN.with(std::cell::Cell::get);
        NuValueSeed(span).deserialize(deserializer).map(StreamNuValue)
    }
}

/// Deserialize a single JSON value from `slice` directly into `nu_protocol::Value`
/// via `NuValueSeed`, returning `(value, bytes_consumed)`.
#[inline]
fn deserialize_one_nu_value(slice: &[u8], span: Span) -> Result<(Value, usize), serde_json::Error> {
    STREAM_SPAN.with(|cell| cell.set(span));
    let mut stream = serde_json::Deserializer::from_slice(slice).into_iter::<StreamNuValue>();
    match stream.next() {
        Some(Ok(StreamNuValue(val))) => Ok((val, stream.byte_offset())),
        Some(Err(err)) => Err(err),
        None => Err(serde::de::Error::custom("unexpected end of JSON input")),
    }
}

#[inline]
fn skip_ascii_ws(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    pos
}

fn fallback_string_pipeline(bytes: Vec<u8>, span: Span) -> Result<PipelineData, String> {
    let text = match String::from_utf8(bytes) {
        Ok(s) => s,
        Err(err) => String::from_utf8_lossy(err.as_bytes()).into_owned(),
    };
    Ok(PipelineData::value(Value::string(text, span), None))
}

struct JsonArrayNuIter {
    bytes: Vec<u8>,
    cursor: usize,
    span: Span,
    signals: Signals,
    first: Option<Value>,
    done: bool,
}

impl Iterator for JsonArrayNuIter {
    type Item = Value;

    fn next(&mut self) -> Option<Self::Item> {
        if self.signals.interrupted() {
            self.done = true;
            return None;
        }
        if let Some(val) = self.first.take() {
            return Some(val);
        }
        if self.done {
            return None;
        }

        let pos = skip_ascii_ws(&self.bytes, self.cursor);
        if pos >= self.bytes.len() || self.bytes[pos] == b']' {
            self.done = true;
            return None;
        }

        let (val, consumed) = match deserialize_one_nu_value(&self.bytes[pos..], self.span) {
            Ok(pair) => pair,
            Err(_) => {
                self.done = true;
                return None;
            }
        };

        let next_pos = skip_ascii_ws(&self.bytes, pos + consumed);
        if next_pos >= self.bytes.len() {
            self.done = true;
        } else if self.bytes[next_pos] == b',' {
            self.cursor = next_pos + 1;
        } else {
            self.done = true;
        }

        Some(val)
    }
}

/// Convert raw response bytes directly into a Nushell `PipelineData` without
/// ever allocating an intermediate `serde_json::Value` DOM.
///
/// - Empty/whitespace-only inputs yield `Value::nothing(span)`.
/// - Top-level JSON arrays (`[...]`) stream lazily via `PipelineData::list_stream`,
///   deserializing one element at a time directly via `NuValueSeed` so pipelines
///   like `| where ... | first 5` stop early without parsing the remaining payload.
/// - Non-array JSON objects/primitives deserialize directly via `NuValueSeed`.
/// - Invalid JSON gracefully falls back to `Value::string`.
pub fn json_bytes_to_pipeline(
    bytes: Vec<u8>,
    span: Span,
    signals: Signals,
) -> Result<PipelineData, String> {
    let bom_offset = if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        3
    } else {
        0
    };
    let start = skip_ascii_ws(&bytes, bom_offset);
    if start >= bytes.len() {
        return Ok(PipelineData::value(Value::nothing(span), None));
    }

    if bytes[start] == b'[' {
        let cursor = skip_ascii_ws(&bytes, start + 1);
        if cursor >= bytes.len() {
            return fallback_string_pipeline(bytes, span);
        }
        if bytes[cursor] == b']' {
            if skip_ascii_ws(&bytes, cursor + 1) == bytes.len() {
                return Ok(PipelineData::list_stream(
                    ListStream::new(std::iter::empty(), span, signals),
                    None,
                ));
            }
            return fallback_string_pipeline(bytes, span);
        }

        let Ok((first_val, consumed)) = deserialize_one_nu_value(&bytes[cursor..], span) else {
            return fallback_string_pipeline(bytes, span);
        };
        let next_cursor = skip_ascii_ws(&bytes, cursor + consumed);
        if next_cursor >= bytes.len() {
            return fallback_string_pipeline(bytes, span);
        }
        let (done, after_sep) = match bytes[next_cursor] {
            b',' => (false, next_cursor + 1),
            b']' => {
                if skip_ascii_ws(&bytes, next_cursor + 1) != bytes.len() {
                    return fallback_string_pipeline(bytes, span);
                }
                (true, bytes.len())
            }
            _ => return fallback_string_pipeline(bytes, span),
        };

        let iter = JsonArrayNuIter {
            bytes,
            cursor: after_sep,
            span,
            signals: signals.clone(),
            first: Some(first_val),
            done,
        };
        return Ok(PipelineData::list_stream(
            ListStream::new(iter, span, signals),
            None,
        ));
    }

    let mut de = serde_json::Deserializer::from_slice(&bytes[start..]);
    match NuValueSeed(span).deserialize(&mut de) {
        Ok(val) if de.end().is_ok() => Ok(PipelineData::value(val, None)),
        _ => fallback_string_pipeline(bytes, span),
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    #[test]
    fn nu_value_seed_direct_deserialization_all_types() {
        let raw = r#"{
            "int": -42,
            "uint": 100,
            "big_u64": 18446744073709551615,
            "float": 3.5,
            "bool_t": true,
            "bool_f": false,
            "null_v": null,
            "str": "hello \"world\"\nline2",
            "arr": [1, "two", {"nested": true}],
            "empty_obj": {},
            "empty_arr": []
        }"#;
        let span = Span::unknown();
        let mut de = serde_json::Deserializer::from_str(raw);
        let val = NuValueSeed(span).deserialize(&mut de).unwrap();
        de.end().unwrap();

        let rec = val.as_record().unwrap();
        assert_eq!(rec.get("int").unwrap().as_int().unwrap(), -42);
        assert_eq!(rec.get("uint").unwrap().as_int().unwrap(), 100);
        assert!(matches!(rec.get("big_u64").unwrap(), Value::Float { .. }));
        assert_eq!(rec.get("float").unwrap().as_float().unwrap(), 3.5);
        assert!(rec.get("bool_t").unwrap().as_bool().unwrap());
        assert!(!rec.get("bool_f").unwrap().as_bool().unwrap());
        assert!(rec.get("null_v").unwrap().is_nothing());
        assert_eq!(
            rec.get("str").unwrap().as_str().unwrap(),
            "hello \"world\"\nline2"
        );
        let arr = rec.get("arr").unwrap().as_list().unwrap();
        assert_eq!(arr.len(), 3);
        assert_eq!(arr[0].as_int().unwrap(), 1);
        assert_eq!(arr[1].as_str().unwrap(), "two");
        assert!(arr[2]
            .as_record()
            .unwrap()
            .get("nested")
            .unwrap()
            .as_bool()
            .unwrap());
        assert!(rec.get("empty_obj").unwrap().as_record().unwrap().is_empty());
        assert!(rec.get("empty_arr").unwrap().as_list().unwrap().is_empty());
    }

    #[test]
    fn json_bytes_to_pipeline_lazy_array_early_exit() {
        // Construct a JSON array with valid prefix items followed by intentionally invalid JSON.
        // True lazy streaming stops after taking 5 items and NEVER parses the tail!
        let mut payload = String::from("[");
        for i in 0..10 {
            if i > 0 {
                payload.push(',');
            }
            let _ = write!(payload, r#"{{"id":{i},"ok":true}}"#);
        }
        payload.push_str(", THIS_IS_NOT_VALID_JSON_AND_MUST_NEVER_BE_PARSED ]");

        let pipeline =
            json_bytes_to_pipeline(payload.into_bytes(), Span::unknown(), Signals::empty())
                .unwrap();

        let PipelineData::ListStream(stream, _) = pipeline else {
            panic!("expected lazy ListStream for JSON array");
        };
        let first_five: Vec<Value> = stream.into_iter().take(5).collect();
        assert_eq!(first_five.len(), 5);
        for (idx, item) in first_five.iter().enumerate() {
            let rec = item.as_record().unwrap();
            assert_eq!(rec.get("id").unwrap().as_int().unwrap(), idx as i64);
            assert!(rec.get("ok").unwrap().as_bool().unwrap());
        }
    }

    #[test]
    fn json_bytes_to_pipeline_edge_cases_and_signals() {
        let span = Span::unknown();

        // Empty / whitespace -> Nothing
        let p_empty =
            json_bytes_to_pipeline(b"   \n\t ".to_vec(), span, Signals::empty()).unwrap();
        let PipelineData::Value(v_empty, _) = p_empty else {
            panic!("expected Value::Nothing");
        };
        assert!(v_empty.is_nothing());

        // Empty array `[]` -> empty ListStream
        let p_empty_arr =
            json_bytes_to_pipeline(b"  [  ]  ".to_vec(), span, Signals::empty()).unwrap();
        let PipelineData::ListStream(s_empty, _) = p_empty_arr else {
            panic!("expected ListStream for []");
        };
        assert_eq!(s_empty.into_iter().count(), 0);

        // Single-element array `[42]`
        let p_single = json_bytes_to_pipeline(b"[42]".to_vec(), span, Signals::empty()).unwrap();
        let PipelineData::ListStream(s_single, _) = p_single else {
            panic!("expected ListStream for [42]");
        };
        let vals: Vec<Value> = s_single.into_iter().collect();
        assert_eq!(vals.len(), 1);
        assert_eq!(vals[0].as_int().unwrap(), 42);

        // Mixed primitive array verifies exact byte_offset across all JSON scalar/container types
        let mixed = br#" [ 1 , -2 , 3.25 , true , false , null , "a\"b" , [9, 8] , {"k":"v"} ] "#;
        let p_mixed = json_bytes_to_pipeline(mixed.to_vec(), span, Signals::empty()).unwrap();
        let PipelineData::ListStream(s_mixed, _) = p_mixed else {
            panic!("expected ListStream");
        };
        let mvals: Vec<Value> = s_mixed.into_iter().collect();
        assert_eq!(mvals.len(), 9);
        assert_eq!(mvals[0].as_int().unwrap(), 1);
        assert_eq!(mvals[1].as_int().unwrap(), -2);
        assert_eq!(mvals[2].as_float().unwrap(), 3.25);
        assert!(mvals[3].as_bool().unwrap());
        assert!(!mvals[4].as_bool().unwrap());
        assert!(mvals[5].is_nothing());
        assert_eq!(mvals[6].as_str().unwrap(), "a\"b");
        assert_eq!(mvals[7].as_list().unwrap().len(), 2);
        assert_eq!(
            mvals[8].as_record().unwrap().get("k").unwrap().as_str().unwrap(),
            "v"
        );

        // Non-JSON text starting with `[` or `{` or digits falls back gracefully to String
        for raw in [
            "[INFO] server started",
            "[true story]",
            "[] trailing",
            "{broken",
            "123 abc",
            "plain text",
        ] {
            let p = json_bytes_to_pipeline(raw.as_bytes().to_vec(), span, Signals::empty())
                .unwrap();
            let PipelineData::Value(v, _) = p else {
                panic!("expected Value::String fallback for `{raw}`");
            };
            assert_eq!(v.as_str().unwrap(), raw);
        }

        // Interrupted signal stops lazy array iteration immediately
        let flag = Arc::new(AtomicBool::new(false));
        let signals = Signals::new(Arc::clone(&flag));
        let p_sig =
            json_bytes_to_pipeline(b"[1, 2, 3, 4, 5]".to_vec(), span, signals).unwrap();
        let PipelineData::ListStream(s_sig, _) = p_sig else {
            panic!("expected ListStream");
        };
        let mut iter = s_sig.into_iter();
        assert_eq!(iter.next().unwrap().as_int().unwrap(), 1);
        assert_eq!(iter.next().unwrap().as_int().unwrap(), 2);
        flag.store(true, Ordering::Relaxed);
        assert!(iter.next().is_none());
    }
}
