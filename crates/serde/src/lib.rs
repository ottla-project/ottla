//! Built-in serdes: how a record's key or value bytes are shown as text.

mod avro;
mod coordinator;
mod mm2;
mod msgpack;
mod protobuf;
pub mod protofile;
mod reader;
pub mod registry;
pub mod wasm;

use std::fmt::Write;

use base64::Engine;
use coordinator::Log;
use serde::Deserialize;

/// Which side of the record the bytes are; some formats lay the two out differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part<'a> {
    Key,
    /// With the record's key, which says what some values are.
    Value {
        key: Option<&'a [u8]>,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Serde {
    /// UTF-8, invalid bytes replaced.
    #[default]
    String,
    Base64,
    Hex,
    /// Integers are big-endian, as Kafka's own serializers write them.
    Int32,
    Int64,
    UInt32,
    UInt64,
    Uuid,
    /// Group coordinator records of `__consumer_offsets`.
    #[serde(rename = "consumer-offsets")]
    ConsumerOffsets,
    /// Transaction coordinator records of `__transaction_state`.
    #[serde(rename = "transaction-state")]
    TransactionState,
    /// Share coordinator records of `__share_group_state`.
    #[serde(rename = "share-group-state")]
    ShareGroupState,
    /// An Avro object container file, which carries its own schema.
    #[serde(rename = "avro-embedded")]
    AvroEmbedded,
    /// One MessagePack value, shown as JSON.
    Msgpack,
    /// Protobuf without a schema: field numbers for names, types guessed from the wire format.
    #[serde(rename = "protobuf-raw")]
    ProtobufRaw,
    /// MirrorMaker 2 internal topics.
    #[serde(rename = "mm2-heartbeat")]
    Mm2Heartbeat,
    #[serde(rename = "mm2-checkpoint")]
    Mm2Checkpoint,
    #[serde(rename = "mm2-offset-sync")]
    Mm2OffsetSync,
    /// Framed with a schema id; decoding needs the registry, which the caller holds (see [`registry`]).
    #[serde(rename = "schema-registry")]
    SchemaRegistry,
    /// Protobuf by `.proto` files the server is configured with; decoded by the server, like the registry.
    #[serde(rename = "protobuf-file")]
    ProtobufFile,
    /// A WebAssembly plugin the server is configured with (see [`wasm`]).
    Wasm,
}

fn base64(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}

/// 16 bytes, most significant first.
fn uuid(b: &[u8]) -> Option<String> {
    let h = hex(&<[u8; 16]>::try_from(b).ok()?);
    Some(format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..]))
}

fn hex(b: &[u8]) -> String {
    b.iter().fold(String::with_capacity(b.len() * 2), |mut s, x| {
        let _ = write!(s, "{x:02x}");
        s
    })
}

impl Serde {
    /// `None` when the bytes do not fit the format. Structured formats come out as JSON.
    pub fn decode(self, part: Part<'_>, b: &[u8]) -> Option<String> {
        Some(match self {
            Self::String => String::from_utf8_lossy(b).into_owned(),
            Self::Base64 => base64(b),
            Self::Hex => hex(b),
            Self::Int32 => i32::from_be_bytes(b.try_into().ok()?).to_string(),
            Self::Int64 => i64::from_be_bytes(b.try_into().ok()?).to_string(),
            Self::UInt32 => u32::from_be_bytes(b.try_into().ok()?).to_string(),
            Self::UInt64 => u64::from_be_bytes(b.try_into().ok()?).to_string(),
            Self::Uuid => uuid(b)?,
            Self::ConsumerOffsets => coordinator::decode(Log::ConsumerOffsets, part, b)?.to_string(),
            Self::TransactionState => coordinator::decode(Log::TransactionState, part, b)?.to_string(),
            Self::ShareGroupState => coordinator::decode(Log::ShareGroupState, part, b)?.to_string(),
            Self::AvroEmbedded => avro::decode_container(b)?.to_string(),
            Self::Msgpack => msgpack::decode(b)?.to_string(),
            Self::ProtobufRaw => protobuf::decode_raw(b)?.to_string(),
            Self::Mm2Heartbeat => mm2::heartbeat(part, b)?.to_string(),
            Self::Mm2Checkpoint => mm2::checkpoint(part, b)?.to_string(),
            Self::Mm2OffsetSync => mm2::offset_sync(part, b)?.to_string(),
            Self::SchemaRegistry | Self::ProtobufFile | Self::Wasm => return None,
        })
    }
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    let s = s.trim();
    (s.len().is_multiple_of(2) && s.is_ascii()).then_some(())?;
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok()).collect()
}

impl Serde {
    /// The bytes a producer writes for `text`; only the formats that are plain values can be written.
    pub fn encode(self, text: &str) -> Result<Vec<u8>, String> {
        let bad = || format!("not a valid {self:?} value: {text:?}");
        let t = text.trim();
        match self {
            Self::String => Ok(text.as_bytes().to_vec()),
            Self::Base64 => base64::engine::general_purpose::STANDARD.decode(t).map_err(|_| bad()),
            Self::Hex => unhex(t).ok_or_else(bad),
            Self::Int32 => t.parse::<i32>().map(|n| n.to_be_bytes().to_vec()).map_err(|_| bad()),
            Self::Int64 => t.parse::<i64>().map(|n| n.to_be_bytes().to_vec()).map_err(|_| bad()),
            Self::UInt32 => t.parse::<u32>().map(|n| n.to_be_bytes().to_vec()).map_err(|_| bad()),
            Self::UInt64 => t.parse::<u64>().map(|n| n.to_be_bytes().to_vec()).map_err(|_| bad()),
            Self::Uuid => unhex(&t.replace('-', "")).filter(|b| b.len() == 16).ok_or_else(bad),
            _ => Err(format!("{self:?} is read-only; produce with string, base64, hex, an integer serde, uuid, schema-registry or protobuf-file")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Part;
    use super::Serde::*;

    const VALUE: Part = Part::Value { key: None };

    #[test]
    fn decodes_each_format() {
        assert_eq!(String.decode(VALUE, b"a\xffb").unwrap(), "a\u{fffd}b");
        assert_eq!(Base64.decode(VALUE, b"\x00\xff").unwrap(), "AP8=");
        assert_eq!(Hex.decode(VALUE, b"\x00\xff").unwrap(), "00ff");
        assert_eq!(Int32.decode(VALUE, &(-2i32).to_be_bytes()).unwrap(), "-2");
        assert_eq!(UInt32.decode(VALUE, &(-2i32).to_be_bytes()).unwrap(), "4294967294");
        assert_eq!(Int64.decode(VALUE, &(-2i64).to_be_bytes()).unwrap(), "-2");
        assert_eq!(UInt64.decode(VALUE, &u64::MAX.to_be_bytes()).unwrap(), "18446744073709551615");
        let id: Vec<u8> = (0..16).collect();
        assert_eq!(Uuid.decode(VALUE, &id).unwrap(), "00010203-0405-0607-0809-0a0b0c0d0e0f");
    }

    #[test]
    fn encode_is_the_inverse_of_decode() {
        for (s, text) in
            [(String, "héllo"), (Base64, "AP8="), (Hex, "00ff"), (Int32, "-2"), (UInt32, "4294967294"), (Int64, "-2"), (UInt64, "18446744073709551615"), (Uuid, "00010203-0405-0607-0809-0a0b0c0d0e0f")]
        {
            assert_eq!(s.decode(VALUE, &s.encode(text).unwrap()).unwrap(), text, "{s:?}");
        }
        assert!(Int32.encode("x").is_err() && Hex.encode("abc").is_err() && Uuid.encode("00").is_err() && Msgpack.encode("1").is_err());
    }

    #[test]
    fn fixed_width_formats_reject_other_lengths() {
        for s in [Int32, Int64, UInt32, UInt64, Uuid] {
            assert_eq!(s.decode(VALUE, b"abc"), None, "{s:?}");
        }
    }
}
