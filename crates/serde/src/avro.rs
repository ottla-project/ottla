use apache_avro::Reader;
use serde_json::Value as Json;

/// An Avro object container: the schema travels in the bytes. One record is shown as is, several as an array.
pub fn decode_container(b: &[u8]) -> Option<Json> {
    let mut rows = Reader::new(b).ok()?.map(|v| Json::try_from(v.ok()?).ok()).collect::<Option<Vec<_>>>()?;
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
    fn rejects_other_bytes() {
        assert_eq!(decode_container(b"{\"name\":\"a\"}"), None);
        let b = container(&["a"]);
        assert_eq!(decode_container(&b[..b.len() - 3]), None);
    }
}
