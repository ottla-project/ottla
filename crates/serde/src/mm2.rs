//! MirrorMaker 2 records, laid out with Kafka protocol types (big-endian, strings prefixed by an i16 length).

use serde_json::{Value as Json, json};

use crate::Part;

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (x, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(x)
    }

    fn i16(&mut self) -> Option<i16> {
        Some(i16::from_be_bytes(self.take(2)?.try_into().ok()?))
    }

    fn i32(&mut self) -> Option<i32> {
        Some(i32::from_be_bytes(self.take(4)?.try_into().ok()?))
    }

    fn i64(&mut self) -> Option<i64> {
        Some(i64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }

    fn string(&mut self) -> Option<&'a str> {
        let n = usize::try_from(self.i16()?).ok()?;
        std::str::from_utf8(self.take(n)?).ok()
    }

    /// Leftover bytes mean the record is something else.
    fn end(self, v: Json) -> Option<Json> {
        self.0.is_empty().then_some(v)
    }
}

pub fn heartbeat(part: Part, b: &[u8]) -> Option<Json> {
    let mut r = Reader(b);
    let v = match part {
        Part::Key => json!({ "sourceClusterAlias": r.string()?, "targetClusterAlias": r.string()? }),
        Part::Value => json!({ "version": r.i16()?, "timestamp": r.i64()? }),
    };
    r.end(v)
}

pub fn checkpoint(part: Part, b: &[u8]) -> Option<Json> {
    let mut r = Reader(b);
    let v = match part {
        Part::Key => json!({ "group": r.string()?, "topic": r.string()?, "partition": r.i32()? }),
        Part::Value => json!({ "version": r.i16()?, "upstreamOffset": r.i64()?, "offset": r.i64()?, "metadata": r.string()? }),
    };
    r.end(v)
}

pub fn offset_sync(part: Part, b: &[u8]) -> Option<Json> {
    let mut r = Reader(b);
    let v = match part {
        Part::Key => json!({ "topic": r.string()?, "partition": r.i32()? }),
        Part::Value => json!({ "upstreamOffset": r.i64()?, "offset": r.i64()? }),
    };
    r.end(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> Vec<u8> {
        [&(v.len() as i16).to_be_bytes()[..], v.as_bytes()].concat()
    }

    #[test]
    fn decodes_keys_and_values() {
        let key = [s("a"), s("b")].concat();
        assert_eq!(heartbeat(Part::Key, &key).unwrap().to_string(), r#"{"sourceClusterAlias":"a","targetClusterAlias":"b"}"#);
        let value = [&0i16.to_be_bytes()[..], &5i64.to_be_bytes()].concat();
        assert_eq!(heartbeat(Part::Value, &value).unwrap().to_string(), r#"{"version":0,"timestamp":5}"#);

        let key = [s("g"), s("t"), 3i32.to_be_bytes().to_vec()].concat();
        assert_eq!(checkpoint(Part::Key, &key).unwrap().to_string(), r#"{"group":"g","topic":"t","partition":3}"#);
        let value = [&0i16.to_be_bytes()[..], &7i64.to_be_bytes(), &9i64.to_be_bytes(), &s("m")].concat();
        assert_eq!(checkpoint(Part::Value, &value).unwrap().to_string(), r#"{"version":0,"upstreamOffset":7,"offset":9,"metadata":"m"}"#);

        let key = [s("t"), 1i32.to_be_bytes().to_vec()].concat();
        assert_eq!(offset_sync(Part::Key, &key).unwrap().to_string(), r#"{"topic":"t","partition":1}"#);
        let value = [7i64.to_be_bytes(), 9i64.to_be_bytes()].concat();
        assert_eq!(offset_sync(Part::Value, &value).unwrap().to_string(), r#"{"upstreamOffset":7,"offset":9}"#);
    }

    #[test]
    fn rejects_short_and_trailing_bytes() {
        assert_eq!(offset_sync(Part::Value, &[0; 15]), None);
        assert_eq!(offset_sync(Part::Value, &[0; 17]), None);
        assert_eq!(heartbeat(Part::Key, &s("a")), None);
    }
}
