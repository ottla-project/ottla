//! Built-in serdes: how a record's key or value bytes are shown as text.

mod avro;
mod mm2;
mod msgpack;
mod protobuf;

use std::fmt::Write;

use base64::Engine;
use serde::Deserialize;

/// Which side of the record the bytes are; some formats lay the two out differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    Key,
    Value,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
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
    /// 16 bytes, most significant first.
    Uuid,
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
}

fn base64(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}

fn hex(b: &[u8]) -> String {
    b.iter().fold(String::with_capacity(b.len() * 2), |mut s, x| {
        let _ = write!(s, "{x:02x}");
        s
    })
}

impl Serde {
    /// `None` when the bytes do not fit the format. Structured formats come out as JSON.
    pub fn decode(self, part: Part, b: &[u8]) -> Option<String> {
        Some(match self {
            Self::String => String::from_utf8_lossy(b).into_owned(),
            Self::Base64 => base64(b),
            Self::Hex => hex(b),
            Self::Int32 => i32::from_be_bytes(b.try_into().ok()?).to_string(),
            Self::Int64 => i64::from_be_bytes(b.try_into().ok()?).to_string(),
            Self::UInt32 => u32::from_be_bytes(b.try_into().ok()?).to_string(),
            Self::UInt64 => u64::from_be_bytes(b.try_into().ok()?).to_string(),
            Self::Uuid => {
                let h = hex(&<[u8; 16]>::try_from(b).ok()?);
                format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..])
            }
            Self::AvroEmbedded => avro::decode_container(b)?.to_string(),
            Self::Msgpack => msgpack::decode(b)?.to_string(),
            Self::ProtobufRaw => protobuf::decode_raw(b)?.to_string(),
            Self::Mm2Heartbeat => mm2::heartbeat(part, b)?.to_string(),
            Self::Mm2Checkpoint => mm2::checkpoint(part, b)?.to_string(),
            Self::Mm2OffsetSync => mm2::offset_sync(part, b)?.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Part::*;
    use super::Serde::*;

    #[test]
    fn decodes_each_format() {
        assert_eq!(String.decode(Value, b"a\xffb").unwrap(), "a\u{fffd}b");
        assert_eq!(Base64.decode(Value, b"\x00\xff").unwrap(), "AP8=");
        assert_eq!(Hex.decode(Value, b"\x00\xff").unwrap(), "00ff");
        assert_eq!(Int32.decode(Value, &(-2i32).to_be_bytes()).unwrap(), "-2");
        assert_eq!(UInt32.decode(Value, &(-2i32).to_be_bytes()).unwrap(), "4294967294");
        assert_eq!(Int64.decode(Value, &(-2i64).to_be_bytes()).unwrap(), "-2");
        assert_eq!(UInt64.decode(Value, &u64::MAX.to_be_bytes()).unwrap(), "18446744073709551615");
        let id: Vec<u8> = (0..16).collect();
        assert_eq!(Uuid.decode(Value, &id).unwrap(), "00010203-0405-0607-0809-0a0b0c0d0e0f");
    }

    #[test]
    fn fixed_width_formats_reject_other_lengths() {
        for s in [Int32, Int64, UInt32, UInt64, Uuid] {
            assert_eq!(s.decode(Value, b"abc"), None, "{s:?}");
        }
    }
}
