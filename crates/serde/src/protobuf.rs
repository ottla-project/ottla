use serde_json::{Map, Value as Json};

/// Nested messages deeper than this are shown as bytes.
const MAX_DEPTH: usize = 32;

fn varint(b: &mut &[u8]) -> Option<u64> {
    let mut v = 0u64;
    for i in 0..10 {
        let (x, rest) = b.split_first()?;
        *b = rest;
        v |= u64::from(x & 0x7f) << (7 * i);
        if x & 0x80 == 0 {
            return Some(v);
        }
    }
    None
}

fn take<'a>(b: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (x, rest) = b.split_at_checked(n)?;
    *b = rest;
    Some(x)
}

/// The wire format does not say which of these a length-delimited field is, so guess:
/// plain text, else a message, else any UTF-8, else hex.
fn delimited(b: &[u8], depth: usize) -> Json {
    let text = std::str::from_utf8(b).ok();
    if let Some(s) = text.filter(|s| !s.chars().any(char::is_control)) {
        return s.into();
    }
    if let Some(m) = (depth < MAX_DEPTH).then(|| message(b, depth + 1)).flatten() {
        return m;
    }
    text.map_or_else(|| super::hex(b).into(), Into::into)
}

fn message(mut b: &[u8], depth: usize) -> Option<Json> {
    let mut out = Map::new();
    while !b.is_empty() {
        let tag = varint(&mut b)?;
        let field = tag >> 3;
        let v: Json = match tag & 7 {
            0 => varint(&mut b)?.into(),
            1 => u64::from_le_bytes(take(&mut b, 8)?.try_into().ok()?).into(),
            2 => {
                let n = usize::try_from(varint(&mut b)?).ok()?;
                delimited(take(&mut b, n)?, depth)
            }
            5 => u32::from_le_bytes(take(&mut b, 4)?.try_into().ok()?).into(),
            _ => return None,
        };
        if field == 0 {
            return None;
        }
        // A field seen again is repeated.
        match out.get_mut(&field.to_string()) {
            Some(Json::Array(a)) => a.push(v),
            Some(old) => *old = Json::Array(vec![old.take(), v]),
            None => drop(out.insert(field.to_string(), v)),
        }
    }
    Some(out.into())
}

/// Like `protoc --decode_raw`: a JSON object keyed by field number. Varints and fixed-width
/// fields are shown unsigned, since their real type (sint, float, ...) is unknown.
pub fn decode_raw(b: &[u8]) -> Option<Json> {
    message(b, 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_scalars_text_nested_and_repeated() {
        // 1: 150, 2: "hi", 3: {1: 150}, 4: 1 (fixed32), 5: 2 (fixed64), 6: 1, 6: 2, 7: bytes ff
        let b = b"\x08\x96\x01\x12\x02hi\x1a\x03\x08\x96\x01\x25\x01\x00\x00\x00\x29\x02\x00\x00\x00\x00\x00\x00\x00\x30\x01\x30\x02\x3a\x01\xff";
        assert_eq!(decode_raw(b).unwrap().to_string(), r#"{"1":150,"2":"hi","3":{"1":150},"4":1,"5":2,"6":[1,2],"7":"ff"}"#);
    }

    #[test]
    fn rejects_what_is_not_protobuf() {
        assert_eq!(decode_raw(b"\x08"), None);
        assert_eq!(decode_raw(b"\x12\x05hi"), None);
        assert_eq!(decode_raw(b"\x0b"), None);
        assert_eq!(decode_raw(b"\x00\x01"), None);
    }
}
