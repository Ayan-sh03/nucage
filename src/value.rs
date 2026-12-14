use nu_protocol::{Record, ShellError, Span, Value};
use serde_json::{Map, Value as JsonValue};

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
            Value::list(items.iter().map(|v| json_to_nu(v, span)).collect(), span)
        }
        JsonValue::Object(map) => {
            let record: Record = map
                .iter()
                .map(|(k, v)| (k.clone(), json_to_nu(v, span)))
                .collect();
            Value::record(record, span)
        }
    }
}

pub fn nu_to_json(value: &Value) -> Result<JsonValue, String> {
    Ok(match value {
        Value::Nothing { .. } => JsonValue::Null,
        Value::Bool { val, .. } => JsonValue::Bool(*val),
        Value::Int { val, .. } => JsonValue::Number((*val).into()),
        Value::Float { val, .. } => serde_json::Number::from_f64(*val)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        Value::String { val, .. } => JsonValue::String(val.clone()),
        Value::List { vals, .. } => {
            JsonValue::Array(vals.iter().map(nu_to_json).collect::<Result<_, _>>()?)
        }
        Value::Record { val, .. } => {
            let mut map = Map::new();
            for (k, v) in val.iter() {
                map.insert(k.clone(), nu_to_json(v)?);
            }
            JsonValue::Object(map)
        }
        Value::Date { val, .. } => JsonValue::String(val.to_rfc3339()),
        other => return Err(format!("cannot serialize {} to JSON", other.get_type())),
    })
}

/// Extract the first embedded `ShellError` inside a Nushell `Value` (e.g. from `par-each`).
pub fn find_value_error(value: &Value) -> Option<&ShellError> {
    match value {
        Value::Error { error, .. } => Some(error.as_ref()),
        Value::List { vals, .. } => vals.iter().find_map(find_value_error),
        Value::Record { val, .. } => val.values().find_map(find_value_error),
        _ => None,
    }
}
