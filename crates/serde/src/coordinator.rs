//! Coordinator records (`__consumer_offsets`, `__transaction_state`, `__share_group_state`), read with
//! Kafka's own message definitions.
//!
//! The `.json` files hold `{group,transaction,share}-coordinator/src/main/resources/common/message/*.json`
//! of apache/kafka 4.1, with comments and the keys unused here (`about`, `default`, ...) removed;
//! `consumer_protocol.json` holds the classic consumer protocol's subscription and assignment.
//! A key starts with an i16 record type, a value with an i16 version; the key's type says what the value is.

use std::sync::LazyLock;

use base64::Engine;
use serde::Deserialize;
use serde_json::{Map, Value as Json};

use crate::Part;
use crate::reader::Reader;

macro_rules! schemas {
    ($($name:ident: $file:literal),*) => {$(
        static $name: LazyLock<Vec<Schema>> = LazyLock::new(|| serde_json::from_str(include_str!($file)).expect("vendored schemas parse"));
    )*};
}

schemas!(CONSUMER_OFFSETS: "consumer_offsets.json", TRANSACTION_STATE: "transaction_state.json", SHARE_GROUP_STATE: "share_group_state.json", CONSUMER_PROTOCOL: "consumer_protocol.json");

/// Which topic's records.
#[derive(Clone, Copy)]
pub enum Log {
    ConsumerOffsets,
    TransactionState,
    ShareGroupState,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Schema {
    #[serde(default)]
    api_key: i16,
    /// `coordinator-key` or `coordinator-value`.
    #[serde(rename = "type")]
    kind: String,
    name: String,
    valid_versions: String,
    flexible_versions: String,
    fields: Vec<Field>,
    #[serde(default)]
    common_structs: Vec<Struct>,
}

#[derive(Deserialize)]
struct Struct {
    name: String,
    fields: Vec<Field>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Field {
    name: String,
    #[serde(rename = "type")]
    ty: String,
    /// Absent on fields that only exist tagged.
    #[serde(default)]
    versions: String,
    nullable_versions: Option<String>,
    tagged_versions: Option<String>,
    tag: Option<u64>,
    /// The struct this field's type names, when defined in place.
    #[serde(default)]
    fields: Vec<Field>,
}

/// `"3"`, `"0-4"`, `"2+"` or `"none"`.
fn within(range: &str, v: i16) -> bool {
    let n = |s: &str| s.parse::<i16>().ok();
    match (range.strip_suffix('+'), range.split_once('-')) {
        (Some(from), _) => n(from).is_some_and(|from| v >= from),
        (_, Some((a, b))) => n(a).zip(n(b)).is_some_and(|(a, b)| (a..=b).contains(&v)),
        _ => n(range) == Some(v),
    }
}

/// How a nullable struct says it is null.
#[derive(Clone, Copy)]
enum Marker {
    None,
    Byte,
    Varint,
}

struct Decoder<'a> {
    schema: &'a Schema,
    version: i16,
    /// Compact lengths, and tagged fields after each struct.
    flexible: bool,
}

impl Decoder<'_> {
    /// `None` inside is null. `width` is the length's size in bytes when not flexible.
    fn len(&self, r: &mut Reader, width: usize) -> Option<Option<usize>> {
        Some(match (self.flexible, width) {
            (true, _) => usize::try_from(r.uvarint()?).ok()?.checked_sub(1),
            (false, 2) => usize::try_from(r.i16()?).ok(),
            (false, _) => usize::try_from(r.i32()?).ok(),
        })
    }

    fn structure(&self, fields: &[Field], r: &mut Reader) -> Option<Json> {
        let v = self.version;
        let tagged = |f: &Field| f.tagged_versions.as_deref().is_some_and(|t| within(t, v));
        let nullable = |f: &Field| f.nullable_versions.as_deref().is_some_and(|n| within(n, v));
        let mut out = Map::new();
        for f in fields.iter().filter(|f| within(&f.versions, v) && !tagged(f)) {
            let marker = if nullable(f) { Marker::Byte } else { Marker::None };
            out.insert(f.name.clone(), self.value(f, &f.ty, marker, r)?);
        }
        if self.flexible {
            for _ in 0..r.uvarint()? {
                let (tag, size) = (r.uvarint()?, usize::try_from(r.uvarint()?).ok()?);
                let mut body = Reader(r.take(size)?);
                // An unknown tag is from a newer Kafka; skip it.
                if let Some(f) = fields.iter().find(|f| f.tag == Some(tag) && tagged(f)) {
                    let marker = if nullable(f) { Marker::Varint } else { Marker::None };
                    let value = self.value(f, &f.ty, marker, &mut body)?;
                    out.insert(f.name.clone(), body.end(value)?);
                }
            }
        }
        Some(out.into())
    }

    fn value(&self, f: &Field, ty: &str, marker: Marker, r: &mut Reader) -> Option<Json> {
        if let Some(item) = ty.strip_prefix("[]") {
            let Some(n) = self.len(r, 4)? else { return Some(Json::Null) };
            return (0..n).map(|_| self.value(f, item, Marker::None, r)).collect::<Option<Vec<_>>>().map(Json::from);
        }
        Some(match ty {
            "bool" => (r.i8()? != 0).into(),
            "int8" => r.i8()?.into(),
            "int16" => r.i16()?.into(),
            "uint16" => r.u16()?.into(),
            "int32" => r.i32()?.into(),
            "int64" => r.i64()?.into(),
            "uuid" => crate::uuid(r.take(16)?)?.into(),
            "string" => match self.len(r, 2)? {
                Some(n) => std::str::from_utf8(r.take(n)?).ok()?.into(),
                None => Json::Null,
            },
            "bytes" => match self.len(r, 4)? {
                Some(n) => crate::base64(r.take(n)?).into(),
                None => Json::Null,
            },
            name => {
                let null = match marker {
                    Marker::None => false,
                    Marker::Byte => r.i8()? < 0,
                    Marker::Varint => r.uvarint()? == 0,
                };
                if null {
                    return Some(Json::Null);
                }
                self.structure(self.fields_of(f, name)?, r)?
            }
        })
    }

    fn fields_of<'a>(&'a self, f: &'a Field, name: &str) -> Option<&'a [Field]> {
        if !f.fields.is_empty() {
            return Some(&f.fields);
        }
        self.schema.common_structs.iter().find(|s| s.name == name).map(|s| &s.fields[..])
    }
}

/// The classic consumer protocol's `subscription` or `assignment` bytes: an i16 version, then the fields.
/// A newer version than known is read as the newest known, as Kafka does; what follows is ignored.
fn consumer_protocol(name: &str, b: &[u8]) -> Option<Json> {
    let schema = CONSUMER_PROTOCOL.iter().find(|s| s.name == name)?;
    let mut r = Reader(b);
    let version = r.i16()?;
    let newest = schema.valid_versions.rsplit('-').next()?.parse().ok()?;
    let d = Decoder { schema, version: version.clamp(0, newest), flexible: false };
    let Json::Object(mut fields) = d.structure(&schema.fields, &mut r)? else { return None };
    fields.insert("version".into(), version.into());
    Some(fields.into())
}

/// Shows what a classic consumer group's members subscribed to and were assigned, in place of the raw bytes.
fn expand_members(group: &mut Json) {
    if group["protocolType"] != "consumer" {
        return;
    }
    for m in group["members"].as_array_mut().into_iter().flatten() {
        for (field, schema) in [("subscription", "ConsumerProtocolSubscription"), ("assignment", "ConsumerProtocolAssignment")] {
            let bytes = m[field].as_str().and_then(|s| base64::engine::general_purpose::STANDARD.decode(s).ok());
            if let Some(v) = bytes.and_then(|b| consumer_protocol(schema, &b)) {
                m[field] = v;
            }
        }
    }
}

/// A key comes out as `{"<record type>": {fields}}`, a value as its fields.
pub fn decode(log: Log, part: Part, b: &[u8]) -> Option<Json> {
    let schemas = match log {
        Log::ConsumerOffsets => &CONSUMER_OFFSETS,
        Log::TransactionState => &TRANSACTION_STATE,
        Log::ShareGroupState => &SHARE_GROUP_STATE,
    };
    let (key, value) = match part {
        Part::Key => (b, None),
        Part::Value { key } => (key?, Some(b)),
    };
    let mut k = Reader(key);
    let ty = k.i16()?;
    let find = |kind: &str| schemas.iter().find(|s| s.api_key == ty && s.kind == kind);
    let Some(value) = value else {
        let schema = find("coordinator-key")?;
        let fields = Decoder { schema, version: 0, flexible: false }.structure(&schema.fields, &mut k)?;
        return k.end(Map::from_iter([(schema.name.trim_end_matches("Key").to_string(), fields)]).into());
    };
    let schema = find("coordinator-value")?;
    let mut r = Reader(value);
    let version = r.i16()?;
    if !within(&schema.valid_versions, version) {
        return None;
    }
    let mut fields = Decoder { schema, version, flexible: within(&schema.flexible_versions, version) }.structure(&schema.fields, &mut r)?;
    if schema.name == "GroupMetadataValue" {
        expand_members(&mut fields);
    }
    r.end(fields)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PRIMITIVES: [&str; 9] = ["bool", "int8", "int16", "uint16", "int32", "int64", "uuid", "string", "bytes"];

    fn s(v: &str) -> Vec<u8> {
        [&(v.len() as i16).to_be_bytes()[..], v.as_bytes()].concat()
    }

    /// Compact string.
    fn c(v: &str) -> Vec<u8> {
        [&[v.len() as u8 + 1][..], v.as_bytes()].concat()
    }

    fn key_of(b: &[u8]) -> Option<Json> {
        decode(Log::ConsumerOffsets, Part::Key, b)
    }

    fn value(key: &[u8], b: &[u8]) -> Option<String> {
        decode(Log::ConsumerOffsets, Part::Value { key: Some(key) }, b).map(|v| v.to_string())
    }

    #[test]
    fn every_struct_type_resolves() {
        fn check(d: &Decoder, fields: &[Field]) {
            for f in fields {
                let ty = f.ty.trim_start_matches("[]");
                if !PRIMITIVES.contains(&ty) {
                    check(d, d.fields_of(f, ty).unwrap_or_else(|| panic!("{}.{}: {ty}", d.schema.name, f.name)));
                }
            }
        }
        assert_eq!((CONSUMER_OFFSETS.len(), TRANSACTION_STATE.len(), SHARE_GROUP_STATE.len(), CONSUMER_PROTOCOL.len()), (44, 2, 4, 2));
        for schema in [&CONSUMER_OFFSETS, &TRANSACTION_STATE, &SHARE_GROUP_STATE, &CONSUMER_PROTOCOL].into_iter().flat_map(|s| s.iter()) {
            check(&Decoder { schema, version: 0, flexible: false }, &schema.fields);
        }
    }

    #[test]
    fn version_ranges() {
        assert!(within("0+", 3) && within("0-4", 4) && within("1", 1));
        assert!(!within("3+", 2) && !within("0-4", 5) && !within("1", 0) && !within("none", 0));
    }

    #[test]
    fn offset_commit_by_version() {
        let key = [&1i16.to_be_bytes()[..], &s("g"), &s("t"), &2i32.to_be_bytes()].concat();
        assert_eq!(key_of(&key).unwrap().to_string(), r#"{"OffsetCommit":{"group":"g","topic":"t","partition":2}}"#);

        let v1 = [&1i16.to_be_bytes()[..], &7i64.to_be_bytes(), &s("m"), &8i64.to_be_bytes(), &9i64.to_be_bytes()].concat();
        assert_eq!(value(&key, &v1).unwrap(), r#"{"offset":7,"metadata":"m","commitTimestamp":8,"expireTimestamp":9}"#);
        let v3 = [&3i16.to_be_bytes()[..], &7i64.to_be_bytes(), &5i32.to_be_bytes(), &s(""), &8i64.to_be_bytes()].concat();
        assert_eq!(value(&key, &v3).unwrap(), r#"{"offset":7,"leaderEpoch":5,"metadata":"","commitTimestamp":8}"#);
        // Flexible: compact string, then tagged fields (tag 0 = topicId, and an unknown tag 9).
        let id: Vec<u8> = (0..16).collect();
        let v4 = [&4i16.to_be_bytes()[..], &7i64.to_be_bytes(), &5i32.to_be_bytes(), &c("m"), &8i64.to_be_bytes(), &[2, 0, 16], &id, &[9, 1, 0xff]].concat();
        assert_eq!(value(&key, &v4).unwrap(), r#"{"offset":7,"leaderEpoch":5,"metadata":"m","commitTimestamp":8,"topicId":"00010203-0405-0607-0809-0a0b0c0d0e0f"}"#);
    }

    #[test]
    fn nullable_fields_arrays_and_a_tagged_struct() {
        // ConsumerGroupMemberMetadata
        let key = [&5i16.to_be_bytes()[..], &s("g"), &s("m")].concat();
        assert_eq!(key_of(&key).unwrap().to_string(), r#"{"ConsumerGroupMemberMetadata":{"GroupId":"g","MemberId":"m"}}"#);
        let head = [&0i16.to_be_bytes()[..], &[0], &[0], &c("id"), &c("h"), &[3], &c("a"), &c("b"), &[0], &9i32.to_be_bytes(), &[0]].concat();
        let fields = r#""InstanceId":null,"RackId":null,"ClientId":"id","ClientHost":"h","SubscribedTopicNames":["a","b"],"SubscribedTopicRegex":null,"RebalanceTimeoutMs":9,"ServerAssignor":null"#;
        assert_eq!(value(&key, &[&head[..], &[0]].concat()).unwrap(), format!("{{{fields}}}"));
        // Tag 0: present marker, session timeout, one protocol (name, 2 bytes, no tags), no tags.
        let classic = [&[1][..], &3i32.to_be_bytes(), &[2], &c("p"), &[3, 0, 0xff, 0], &[0]].concat();
        let tagged = [&head[..], &[1, 0, classic.len() as u8], &classic].concat();
        assert_eq!(value(&key, &tagged).unwrap(), format!(r#"{{{fields},"ClassicMemberMetadata":{{"SessionTimeoutMs":3,"SupportedProtocols":[{{"Name":"p","Metadata":"AP8="}}]}}}}"#));
    }

    #[test]
    fn classic_members_show_subscription_and_assignment() {
        let b = |v: &[u8]| [&(v.len() as i32).to_be_bytes()[..], v].concat();
        let tp = [&1i32.to_be_bytes()[..], &s("t"), &2i32.to_be_bytes(), &0i32.to_be_bytes(), &3i32.to_be_bytes()].concat();
        // Version 1: topics, null user data, owned partitions.
        let subscription = [&1i16.to_be_bytes()[..], &1i32.to_be_bytes(), &s("t"), &(-1i32).to_be_bytes(), &tp].concat();
        // A version from the future, with bytes this one does not know.
        let assignment = [&9i16.to_be_bytes()[..], &tp, &(-1i32).to_be_bytes(), &[7, 7]].concat();
        let group = |protocol_type: &str| {
            let member = [s("m"), s("c"), s("h"), 5i32.to_be_bytes().to_vec(), 6i32.to_be_bytes().to_vec(), b(&subscription), b(&assignment)].concat();
            let head = [&1i16.to_be_bytes()[..], &s(protocol_type), &4i32.to_be_bytes(), &s("range"), &s("m"), &1i32.to_be_bytes()].concat();
            let v = value(&[&2i16.to_be_bytes()[..], &s("g")].concat(), &[head, member].concat()).unwrap();
            serde_json::from_str::<Json>(&v).unwrap()["members"][0].clone()
        };
        let m = group("consumer");
        assert_eq!(m["subscription"].to_string(), r#"{"Topics":["t"],"UserData":null,"OwnedPartitions":[{"Topic":"t","Partitions":[0,3]}],"version":1}"#);
        assert_eq!(m["assignment"].to_string(), r#"{"AssignedPartitions":[{"Topic":"t","Partitions":[0,3]}],"UserData":null,"version":9}"#);
        // Another protocol's bytes stay as they are.
        assert!(group("connect")["subscription"].is_string());
    }

    #[test]
    fn transaction_and_share_state() {
        let key = [&0i16.to_be_bytes()[..], &s("tx")].concat();
        let d = |part, b: &[u8]| decode(Log::TransactionState, part, b).map(|v| v.to_string());
        assert_eq!(d(Part::Key, &key).unwrap(), r#"{"TransactionLog":{"TransactionalId":"tx"}}"#);
        // Version 1 is flexible: compact array and string, tagged ClientTransactionVersion (tag 2).
        let v1 = [
            &1i16.to_be_bytes()[..],
            &7i64.to_be_bytes(),
            &1i16.to_be_bytes(),
            &60000i32.to_be_bytes(),
            &[1],
            &[2],
            &c("t"),
            &[2],
            &0i32.to_be_bytes(),
            &[0],
            &8i64.to_be_bytes(),
            &9i64.to_be_bytes(),
            &[1, 2, 2, 0, 2],
        ]
        .concat();
        assert_eq!(
            d(Part::Value { key: Some(&key) }, &v1).unwrap(),
            r#"{"ProducerId":7,"ProducerEpoch":1,"TransactionTimeoutMs":60000,"TransactionStatus":1,"TransactionPartitions":[{"Topic":"t","PartitionIds":[0]}],"TransactionLastUpdateTimestampMs":8,"TransactionStartTimestampMs":9,"ClientTransactionVersion":2}"#
        );
        // Version 0, no partitions (null array).
        let v0 = [&0i16.to_be_bytes()[..], &7i64.to_be_bytes(), &1i16.to_be_bytes(), &60000i32.to_be_bytes(), &[0], &(-1i32).to_be_bytes(), &8i64.to_be_bytes(), &9i64.to_be_bytes()].concat();
        assert!(d(Part::Value { key: Some(&key) }, &v0).unwrap().contains(r#""TransactionPartitions":null"#));

        let id: Vec<u8> = (0..16).collect();
        let key = [&1i16.to_be_bytes()[..], &s("g"), &id, &2i32.to_be_bytes()].concat();
        let d = |part, b: &[u8]| decode(Log::ShareGroupState, part, b).map(|v| v.to_string());
        assert_eq!(d(Part::Key, &key).unwrap(), r#"{"ShareUpdate":{"GroupId":"g","TopicId":"00010203-0405-0607-0809-0a0b0c0d0e0f","Partition":2}}"#);
        let batch = [&5i64.to_be_bytes()[..], &6i64.to_be_bytes(), &[2], &1i16.to_be_bytes(), &[0]].concat();
        let v = [&0i16.to_be_bytes()[..], &3i32.to_be_bytes(), &4i32.to_be_bytes(), &(-1i64).to_be_bytes(), &[2], &batch, &[0]].concat();
        assert_eq!(
            d(Part::Value { key: Some(&key) }, &v).unwrap(),
            r#"{"SnapshotEpoch":3,"LeaderEpoch":4,"StartOffset":-1,"StateBatches":[{"FirstOffset":5,"LastOffset":6,"DeliveryState":2,"DeliveryCount":1}]}"#
        );
    }

    #[test]
    fn rejects_what_does_not_fit() {
        let key = [&1i16.to_be_bytes()[..], &s("g"), &s("t"), &2i32.to_be_bytes()].concat();
        assert_eq!(key_of(&[&key[..], &[0]].concat()), None);
        assert_eq!(key_of(&99i16.to_be_bytes()), None);
        assert_eq!(decode(Log::ConsumerOffsets, Part::Value { key: None }, &[0; 8]), None);
        assert_eq!(value(&key, &[0, 9, 0]), None);
        assert_eq!(value(&key, &[0, 3, 0]), None);
    }
}
