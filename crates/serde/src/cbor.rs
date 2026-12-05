//! CBOR, shown as JSON.

use base64::Engine;
use ciborium::Value as Cbor;
use serde_json::Value;

/// Byte strings come out as base64, tags are dropped, and map keys that are not text are written as JSON.
fn json(v: Cbor) -> Value {
    match v {
        Cbor::Integer(i) => {
            let n = i128::from(i);
            i64::try_from(n).map(Value::from).or_else(|_| u64::try_from(n).map(Value::from)).unwrap_or_else(|_| n.to_string().into())
        }
        Cbor::Bytes(b) => base64::engine::general_purpose::STANDARD.encode(b).into(),
        Cbor::Float(f) => serde_json::Number::from_f64(f).map_or(Value::Null, Value::Number),
        Cbor::Text(s) => s.into(),
        Cbor::Bool(b) => b.into(),
        Cbor::Tag(_, inner) => json(*inner),
        Cbor::Array(items) => items.into_iter().map(json).collect(),
        Cbor::Map(entries) => Value::Object(
            entries
                .into_iter()
                .map(|(k, v)| {
                    let key = match json(k) {
                        Value::String(s) => s,
                        other => other.to_string(),
                    };
                    (key, json(v))
                })
                .collect(),
        ),
        _ => Value::Null,
    }
}

pub fn decode(b: &[u8]) -> Option<Value> {
    ciborium::from_reader::<Cbor, _>(b).ok().map(json)
}

pub fn encode(v: &Value) -> Option<Vec<u8>> {
    let mut out = vec![];
    ciborium::into_writer(v, &mut out).ok()?;
    Some(out)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn round_trips_json_and_shows_bytes_as_base64() {
        let v = json!({ "id": 7, "tags": ["a", "b"], "ok": true, "price": 1.5, "none": null });
        assert_eq!(decode(&encode(&v).unwrap()).unwrap(), v);
        // {1: h'00ff'}
        assert_eq!(decode(&[0xa1, 0x01, 0x42, 0x00, 0xff]).unwrap(), json!({ "1": "AP8=" }));
        assert_eq!(decode(b"\xff"), None);
    }
}
