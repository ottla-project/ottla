use rmpv::Value as V;
use serde_json::{Value as Json, json};

/// Exactly one value; trailing bytes mean this is not MessagePack.
pub fn decode(mut b: &[u8]) -> Option<Json> {
    let v = rmpv::decode::read_value(&mut b).ok()?;
    b.is_empty().then(|| json(v))
}

fn text(s: rmpv::Utf8String) -> String {
    String::from_utf8_lossy(s.as_bytes()).into_owned()
}

/// What JSON lacks: binary becomes base64, a non-string map key its JSON text, an extension `{ext, data}`.
fn json(v: V) -> Json {
    match v {
        V::Nil => Json::Null,
        V::Boolean(b) => b.into(),
        V::Integer(i) => i.as_i64().map(Json::from).or_else(|| i.as_u64().map(Json::from)).unwrap_or(Json::Null),
        V::F32(f) => f64::from(f).into(),
        V::F64(f) => f.into(),
        V::String(s) => text(s).into(),
        V::Binary(b) => super::base64(&b).into(),
        V::Array(a) => a.into_iter().map(json).collect(),
        V::Map(m) => Json::Object(
            m.into_iter()
                .map(|(k, v)| {
                    let k = match k {
                        V::String(s) => text(s),
                        k => json(k).to_string(),
                    };
                    (k, json(v))
                })
                .collect(),
        ),
        V::Ext(ty, b) => json!({ "ext": ty, "data": super::base64(&b) }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_a_value_as_json() {
        // {"a": [1, -2, 1.5, nil, true], 7: bin(00 ff)}
        let b = b"\x82\xa1a\x95\x01\xfe\xcb\x3f\xf8\x00\x00\x00\x00\x00\x00\xc0\xc3\x07\xc4\x02\x00\xff";
        assert_eq!(decode(b).unwrap().to_string(), r#"{"a":[1,-2,1.5,null,true],"7":"AP8="}"#);
    }

    #[test]
    fn rejects_trailing_and_missing_bytes() {
        assert_eq!(decode(b"\x01\x02"), None);
        assert_eq!(decode(b"\x92\x01"), None);
        assert_eq!(decode(b""), None);
    }
}
