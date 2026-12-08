use apache_avro::Reader;
use serde_json::Value as Json;

/// A container says itself how many rows it holds and what they are, and rows of nothing take no bytes:
/// past these it is not decoded.
const MAX_ROWS: usize = 10_000;
const MAX_WEIGHT: usize = 64 << 20;
/// What one datum may allocate while it is read.
const MAX_DATUM: usize = 32 << 20;

/// The library's own bound on what one datum may allocate. Process-wide, and the first to set it wins, so
/// a server calls this as it starts; its default is half a gibibyte.
pub fn limit() {
    apache_avro::util::max_allocation_bytes(MAX_DATUM);
}

/// Roughly the memory a value holds.
fn weight(v: &Json) -> usize {
    24 + match v {
        Json::String(s) => s.len(),
        Json::Array(a) => a.iter().map(weight).sum(),
        Json::Object(m) => m.iter().map(|(k, v)| k.len() + weight(v)).sum(),
        _ => 0,
    }
}

/// An Avro object container: the schema travels in the bytes. One record is shown as is, several as an array.
pub fn decode_container(b: &[u8]) -> Option<Json> {
    limit();
    let (mut rows, mut total) = (vec![], 0);
    for v in Reader::new(b).ok()? {
        let row = Json::try_from(v.ok()?).ok()?;
        total += weight(&row);
        if rows.len() == MAX_ROWS || total > MAX_WEIGHT {
            return None;
        }
        rows.push(row);
    }
    Some(if rows.len() == 1 { rows.remove(0) } else { rows.into() })
}

#[cfg(test)]
mod tests {
    use apache_avro::types::Record;
    use apache_avro::{Schema, Writer};

    use super::*;

    fn container(names: &[&str]) -> Vec<u8> {
        let schema = Schema::parse_str(r#"{"type":"record","name":"U","fields":[{"name":"name","type":"string"},{"name":"n","type":"long"}]}"#).unwrap();
        let mut w = Writer::new(&schema, Vec::new()).unwrap();
        for (i, name) in names.iter().enumerate() {
            let mut r = Record::new(&schema).unwrap();
            r.put("name", *name);
            r.put("n", i as i64);
            w.append_value(r).unwrap();
        }
        w.into_inner().unwrap()
    }

    #[test]
    fn reads_records_with_the_embedded_schema() {
        assert_eq!(decode_container(&container(&["a"])).unwrap().to_string(), r#"{"name":"a","n":0}"#);
        assert_eq!(decode_container(&container(&["a", "b"])).unwrap().to_string(), r#"[{"name":"a","n":0},{"name":"b","n":1}]"#);
    }

    #[test]
    fn a_container_of_too_many_rows_is_not_decoded() {
        let rows = |n: usize| {
            let schema = Schema::parse_str(r#""null""#).unwrap();
            let mut w = Writer::new(&schema, Vec::new()).unwrap();
            for _ in 0..n {
                w.append_value(apache_avro::types::Value::Null).unwrap();
            }
            w.into_inner().unwrap()
        };
        assert!(decode_container(&rows(MAX_ROWS)).is_some());
        assert_eq!(decode_container(&rows(MAX_ROWS + 1)), None);
    }

    #[test]
    fn rejects_other_bytes() {
        assert_eq!(decode_container(b"{\"name\":\"a\"}"), None);
        let b = container(&["a"]);
        assert_eq!(decode_container(&b[..b.len() - 3]), None);
    }
}
