//! Schema Registry wire format: a zero byte, the schema id, then the payload in that schema's encoding.

use std::collections::HashMap;

use apache_avro::Schema;
use apache_avro::reader::datum::GenericDatumReader;
use prost_reflect::{DescriptorPool, DynamicMessage, Kind, MessageDescriptor};
use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};
use serde_json::Value as Json;

use crate::reader::Reader;

/// Frames a payload with its schema id.
pub fn frame(id: u32, payload: &[u8]) -> Vec<u8> {
    [&[0u8][..], &id.to_be_bytes(), payload].concat()
}

/// Splits framed bytes into the schema id and the payload.
pub fn split(b: &[u8]) -> Option<(u32, &[u8])> {
    match b {
        [0, a, b, c, d, rest @ ..] => Some((u32::from_be_bytes([*a, *b, *c, *d]), rest)),
        _ => None,
    }
}

/// A schema another one imports, under the name it is imported by.
pub struct Reference {
    pub name: String,
    pub schema: String,
}

/// A schema ready to decode payloads.
pub enum Parsed {
    /// The schema, preceded by the ones it refers to.
    Avro(Vec<Schema>),
    /// The payload is the JSON itself; the schema validates what is produced. Reads do not need the
    /// validator, so a schema it cannot compile still decodes; the reason is kept for writes.
    Json(Result<Box<jsonschema::Validator>, String>),
    /// The messages of the schema's own file, in declaration order.
    Protobuf(Vec<MessageDescriptor>),
}

/// One field of a Protobuf message, for describing a schema rather than decoding with it.
#[derive(Debug, PartialEq)]
pub struct ProtoField {
    pub name: String,
    /// string, integer, number, boolean, binary, enum, struct, list or map.
    pub kind: &'static str,
    /// The scalar type, or the full name of the message or enum (of the elements, for a list).
    pub type_name: String,
    /// Whether unset can be told apart from the default value.
    pub optional: bool,
    /// The fields of a message, or of a list's messages.
    pub fields: Vec<ProtoField>,
}

fn type_name(kind: &Kind) -> String {
    match kind {
        Kind::Message(m) => m.full_name().to_string(),
        Kind::Enum(e) => e.full_name().to_string(),
        scalar => format!("{scalar:?}").to_lowercase(),
    }
}

fn proto_fields(message: &MessageDescriptor, depth: usize) -> Vec<ProtoField> {
    let field = |f: prost_reflect::FieldDescriptor| {
        let kind = f.kind();
        let (shape, type_name, nested) = match &kind {
            // A map's message is its synthetic entry.
            Kind::Message(entry) if f.is_map() => ("map", format!("map<{}, {}>", type_name(&entry.map_entry_key_field().kind()), type_name(&entry.map_entry_value_field().kind())), None),
            Kind::Message(m) => ("struct", type_name(&kind), Some(m)),
            Kind::Enum(_) => ("enum", type_name(&kind), None),
            Kind::Double | Kind::Float => ("number", type_name(&kind), None),
            Kind::Bool => ("boolean", type_name(&kind), None),
            Kind::String => ("string", type_name(&kind), None),
            Kind::Bytes => ("binary", type_name(&kind), None),
            _ => ("integer", type_name(&kind), None),
        };
        ProtoField {
            name: f.name().to_string(),
            kind: if f.is_list() { "list" } else { shape },
            type_name,
            optional: f.supports_presence(),
            // Recursive messages end at the depth.
            fields: nested.filter(|_| depth > 1).map(|m| proto_fields(m, depth - 1)).unwrap_or_default(),
        }
    };
    message.fields().map(field).collect()
}

struct Sources(HashMap<String, String>);

impl FileResolver for Sources {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        let source = self.0.get(name).ok_or_else(|| protox::Error::file_not_found(name))?;
        File::from_source(name, source)
    }
}

/// The schema's own file name; references are imported by theirs.
const MAIN: &str = "__schema__.proto";

impl Parsed {
    /// `kind` is the registry's schemaType: AVRO (also when absent), JSON, PROTOBUF.
    pub fn new(kind: &str, schema: &str, references: Vec<Reference>) -> Result<Self, String> {
        match kind {
            "" | "AVRO" => {
                let texts = references.iter().map(|r| r.schema.as_str()).chain([schema]);
                Schema::parse_list(texts).map(Self::Avro).map_err(|e| e.to_string())
            }
            "JSON" => {
                let root: Json = serde_json::from_str(schema).map_err(|e| format!("not JSON: {e}"))?;
                Ok(Self::Json(json_validator(&root, references)))
            }
            "PROTOBUF" => {
                let mut sources: HashMap<String, String> = references.into_iter().map(|r| (r.name, r.schema)).collect();
                sources.insert(MAIN.into(), schema.into());
                let mut resolver = ChainFileResolver::new();
                resolver.add(Sources(sources));
                resolver.add(GoogleFileResolver::new());
                let mut compiler = protox::Compiler::with_file_resolver(resolver);
                compiler.include_imports(true).open_file(MAIN).map_err(|e| e.to_string())?;
                let pool: DescriptorPool = compiler.descriptor_pool();
                let file = pool.get_file_by_name(MAIN).ok_or("schema file missing after compile")?;
                Ok(Self::Protobuf(file.messages().collect()))
            }
            other => Err(format!("unsupported schema type {other}")),
        }
    }

    /// Why the schema cannot be used to write, when it can only be read with.
    pub fn problem(&self) -> Option<&str> {
        match self {
            Self::Json(Err(e)) => Some(e),
            _ => None,
        }
    }

    /// The fields of a Protobuf schema's first message, nested messages followed `depth` levels.
    pub fn proto_fields(&self, depth: usize) -> Option<Vec<ProtoField>> {
        match self {
            Self::Protobuf(messages) => Some(proto_fields(messages.first()?, depth)),
            _ => None,
        }
    }

    /// The payload as JSON text; `None` when it does not fit the schema.
    pub fn decode(&self, payload: &[u8]) -> Option<String> {
        match self {
            Self::Avro(schemas) => {
                let mut rest = payload;
                let reader = GenericDatumReader::builder(schemas.last()?).writer_schemata(schemas.iter().collect()).ok()?.build().ok()?;
                let value = reader.read_value(&mut rest).ok()?;
                rest.is_empty().then_some(())?;
                Some(Json::try_from(value).ok()?.to_string())
            }
            Self::Json(_) => serde_json::from_slice::<Json>(payload).ok().map(|v| v.to_string()),
            Self::Protobuf(messages) => {
                let mut r = Reader(payload);
                // Path to the message type: a zigzag count, then that many indexes; a lone 0 is the first message.
                let count = zigzag(r.uvarint()?);
                let mut path = (0..count).map(|_| usize::try_from(zigzag(r.uvarint()?)).ok()).collect::<Option<Vec<_>>>()?;
                if path.is_empty() {
                    path.push(0);
                }
                let mut desc = messages.get(path[0])?.clone();
                for i in &path[1..] {
                    let child = desc.child_messages().nth(*i)?;
                    desc = child;
                }
                let message = DynamicMessage::decode(desc, r.0).ok()?;
                serde_json::to_string(&message).ok()
            }
        }
    }

    /// The payload for JSON text. Avro takes plain JSON (a union value is written bare, not tagged);
    /// Protobuf writes the schema's first message.
    pub fn encode(&self, json: &str) -> Result<Vec<u8>, String> {
        let value: Json = serde_json::from_str(json).map_err(|e| format!("not JSON: {e}"))?;
        match self {
            Self::Avro(schemas) => {
                let schema = schemas.last().ok_or("no schema")?;
                let resolved = apache_avro::types::Value::try_from(value).map_err(|e| e.to_string())?.resolve_schemata(schema, schemas.iter().collect()).map_err(|e| e.to_string())?;
                #[allow(deprecated)]
                apache_avro::to_avro_datum_schemata(schema, schemas.iter().collect(), resolved).map_err(|e| e.to_string())
            }
            Self::Json(validator) => {
                let validator = validator.as_ref().map_err(|e| format!("the schema cannot validate: {e}"))?;
                let errors: Vec<String> =
                    validator.iter_errors(&value).take(5).map(|e| format!("{}: {e}", Some(e.instance_path().to_string()).filter(|p| !p.is_empty()).unwrap_or("/".into()))).collect();
                match errors.is_empty() {
                    true => Ok(value.to_string().into_bytes()),
                    false => Err(errors.join("; ")),
                }
            }
            Self::Protobuf(messages) => {
                use prost_reflect::prost::Message;
                let desc = messages.first().ok_or("the schema declares no message")?.clone();
                let message = DynamicMessage::deserialize(desc, value).map_err(|e| e.to_string())?;
                Ok([&[0u8][..], &message.encode_to_vec()].concat())
            }
        }
    }
}

/// Where a reference the root names by a relative `$ref` resolves when the root has no `$id`.
const JSON_BASE: &str = "json-schema:///";

/// References are registered under their names, which `$ref` uses; nothing is fetched.
fn json_validator(root: &Json, references: Vec<Reference>) -> Result<Box<jsonschema::Validator>, String> {
    let mut registry = jsonschema::Registry::new();
    for r in references {
        let schema: Json = serde_json::from_str(&r.schema).map_err(|e| format!("reference {}: not JSON: {e}", r.name))?;
        let uri = if r.name.contains(':') { r.name } else { format!("{JSON_BASE}{}", r.name.trim_start_matches('/')) };
        registry = registry.add(uri, schema).map_err(|e| e.to_string())?;
    }
    let registry = registry.prepare().map_err(|e| e.to_string())?;
    jsonschema::options().with_registry(&registry).build(root).map(Box::new).map_err(|e| e.to_string())
}

fn zigzag(n: u64) -> i64 {
    ((n >> 1) as i64) ^ -((n & 1) as i64)
}

#[cfg(test)]
mod tests {
    use apache_avro::types::Record;

    use super::*;

    #[test]
    fn protobuf_fields_follow_messages_and_end_on_recursion() {
        let common = "syntax = \"proto3\"; package common; message Money { string currency = 1; int64 units = 2; }";
        let schema = "syntax = \"proto3\"; import \"common.proto\"; enum State { NEW = 0; } message Order { string id = 1; common.Money total = 2; repeated Order parts = 3; map<string, int32> tags = 4; State state = 5; optional double rate = 6; }";
        let p = Parsed::new("PROTOBUF", schema, vec![Reference { name: "common.proto".into(), schema: common.into() }]).unwrap();
        let f = p.proto_fields(2).unwrap();
        let row = |f: &ProtoField| (f.name.clone(), f.kind, f.type_name.clone(), f.optional, f.fields.len());
        assert_eq!(
            f.iter().map(row).collect::<Vec<_>>(),
            [
                ("id".into(), "string", "string".into(), false, 0),
                ("total".into(), "struct", "common.Money".into(), true, 2),
                ("parts".into(), "list", "Order".into(), false, 6),
                ("tags".into(), "map", "map<string, int32>".into(), false, 0),
                ("state".into(), "enum", "State".into(), false, 0),
                ("rate".into(), "number", "double".into(), true, 0),
            ]
        );
        // The second level is the last one followed.
        assert!(f[2].fields.iter().all(|f| f.fields.is_empty()));
        assert_eq!(Parsed::new("JSON", "{}", vec![]).unwrap().proto_fields(2), None);
    }

    #[test]
    fn splits_the_frame() {
        assert_eq!(split(&[0, 0, 0, 1, 2, 9, 9]), Some((258, &[9u8, 9][..])));
        assert_eq!(split(&[1, 0, 0, 0, 1]), None);
        assert_eq!(split(&[0, 0, 0]), None);
    }

    #[test]
    fn avro_with_a_reference() {
        let address = r#"{"type":"record","name":"Address","fields":[{"name":"city","type":"string"}]}"#;
        let user = r#"{"type":"record","name":"User","fields":[{"name":"name","type":"string"},{"name":"home","type":"Address"}]}"#;
        let p = Parsed::new("AVRO", user, vec![Reference { name: "Address".into(), schema: address.into() }]).unwrap();
        let Parsed::Avro(schemas) = &p else { panic!() };
        let mut home = Record::new(&schemas[0]).unwrap();
        home.put("city", "Seoul");
        let value = apache_avro::types::Value::Record(vec![("name".into(), "amy".into()), ("home".into(), home.into())]);
        #[allow(deprecated)]
        let bytes = apache_avro::to_avro_datum_schemata(&schemas[1], schemas.iter().collect(), value).unwrap();
        assert_eq!(p.decode(&bytes).unwrap(), r#"{"name":"amy","home":{"city":"Seoul"}}"#);
        assert_eq!(p.decode(&bytes[..bytes.len() - 1]), None);
    }

    #[test]
    fn json_passes_through_when_valid() {
        let p = Parsed::new("JSON", "{}", vec![]).unwrap();
        assert_eq!(p.decode(br#"{ "a": 1 }"#).unwrap(), r#"{"a":1}"#);
        assert_eq!(p.decode(b"nope"), None);
    }

    #[test]
    fn json_schema_validates_what_is_written() {
        let address = r#"{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}"#;
        let user = r#"{"type":"object","properties":{"name":{"type":"string"},"home":{"$ref":"address.json"}},"required":["name"]}"#;
        let p = Parsed::new("JSON", user, vec![Reference { name: "address.json".into(), schema: address.into() }]).unwrap();
        assert_eq!(p.problem(), None);
        assert!(p.encode(r#"{"name":"amy","home":{"city":"Seoul"}}"#).is_ok());
        let missing = p.encode(r#"{"home":{"city":"Seoul"}}"#).unwrap_err();
        assert!(missing.contains("name"), "{missing}");
        let nested = p.encode(r#"{"name":"amy","home":{}}"#).unwrap_err();
        assert!(nested.starts_with("/home"), "{nested}");
        // Nothing is fetched: the schema still reads, but does not write.
        let remote = Parsed::new("JSON", r#"{"$ref":"https://example.com/x.json"}"#, vec![]).unwrap();
        assert!(remote.problem().is_some());
        assert_eq!(remote.decode(b"{}").as_deref(), Some("{}"));
        assert!(remote.encode("{}").is_err());
        assert!(Parsed::new("JSON", "nope", vec![]).is_err());
    }

    #[test]
    fn protobuf_picks_the_message_by_index_and_resolves_imports() {
        let common = "syntax = \"proto3\"; package c; message Money { int64 units = 1; }";
        let schema = "syntax = \"proto3\"; import \"common.proto\"; import \"google/protobuf/timestamp.proto\";
            message Skip { string x = 1; }
            message Order { string id = 1; c.Money total = 2; google.protobuf.Timestamp at = 3; message Line { int32 qty = 1; } }";
        let p = Parsed::new("PROTOBUF", schema, vec![Reference { name: "common.proto".into(), schema: common.into() }]).unwrap();
        // Order { id: "A", total: { units: 5 } }
        let body = [0x0a, 1, b'A', 0x12, 2, 0x08, 5];
        // Index path [1]: count 1 (zigzag 2), index 1 (zigzag 2).
        assert_eq!(p.decode(&[&[2u8, 2][..], &body].concat()).unwrap(), r#"{"id":"A","total":{"units":"5"}}"#);
        // A lone zero selects the first message; path [1, 0] the nested Line.
        assert_eq!(p.decode(&[0, 0x0a, 1, b'z']).unwrap(), r#"{"x":"z"}"#);
        assert_eq!(p.decode(&[4, 2, 0, 0x08, 3]).unwrap(), r#"{"qty":3}"#);
        assert_eq!(p.decode(&[2, 8, 0]), None);
    }

    #[test]
    fn encodes_what_it_decodes() {
        let avro = Parsed::new("AVRO", r#"{"type":"record","name":"U","fields":[{"name":"name","type":"string"},{"name":"age","type":["null","int"],"default":null}]}"#, vec![]).unwrap();
        for json in [r#"{"name":"amy","age":3}"#, r#"{"name":"amy","age":null}"#] {
            assert_eq!(avro.decode(&avro.encode(json).unwrap()).unwrap(), json);
        }
        assert!(avro.encode(r#"{"name":1}"#).is_err());
        assert!(avro.encode("nope").is_err());

        let proto = Parsed::new("PROTOBUF", "syntax = \"proto3\"; message Order { string id = 1; int32 qty = 2; }", vec![]).unwrap();
        let bytes = proto.encode(r#"{"id":"A","qty":2}"#).unwrap();
        assert_eq!(bytes, [0, 0x0a, 1, b'A', 0x10, 2]);
        assert_eq!(proto.decode(&bytes).unwrap(), r#"{"id":"A","qty":2}"#);
        assert!(proto.encode(r#"{"nope":1}"#).is_err());

        assert_eq!(Parsed::new("JSON", "{}", vec![]).unwrap().encode(r#"{ "a": 1 }"#).unwrap(), br#"{"a":1}"#);
        assert_eq!(split(&frame(258, &[9])), Some((258, &[9u8][..])));
    }

    #[test]
    fn bad_schemas_are_reported() {
        assert!(Parsed::new("AVRO", "{", vec![]).is_err());
        assert!(Parsed::new("PROTOBUF", "message {", vec![]).is_err());
        assert!(Parsed::new("XML", "", vec![]).is_err());
    }
}
