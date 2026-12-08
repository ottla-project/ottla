//! Built-in serdes: how a record's key or value bytes are shown as text.

mod avro;
pub use avro::limit as limit_avro;
mod cbor;
mod coordinator;
mod mm2;
mod msgpack;
mod protobuf;
pub mod protofile;
mod reader;
pub mod registry;
pub mod wasm;
mod xml;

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
    /// One CBOR value, shown as JSON.
    Cbor,
    /// Jackson's binary JSON.
    Smile,
    /// An XML document, shown as JSON.
    Xml,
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
            Self::Cbor => cbor::decode(b)?.to_string(),
            Self::Smile => serde_smile::from_slice::<serde_json::Value>(b).ok()?.to_string(),
            Self::Xml => xml::decode(b)?.to_string(),
            Self::ProtobufRaw => protobuf::decode_raw(b)?.to_string(),
            Self::Mm2Heartbeat => mm2::heartbeat(part, b)?.to_string(),
            Self::Mm2Checkpoint => mm2::checkpoint(part, b)?.to_string(),
            Self::Mm2OffsetSync => mm2::offset_sync(part, b)?.to_string(),
            Self::SchemaRegistry | Self::ProtobufFile | Self::Wasm => return None,
        })
    }
}

/// How the string and hex serdes read and write, when not their defaults.
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// The character encoding of strings; UTF-8 when absent.
    encoding: Option<&'static encoding_rs::Encoding>,
    hex_upper: bool,
    /// Put between the bytes of hex output, and ignored in hex input.
    hex_sep: String,
}

impl Options {
    /// `encoding` is a WHATWG label: `utf-16le`, `iso-8859-1`, `euc-kr`, `shift_jis`, ...
    pub fn new(encoding: Option<&str>, hex_upper: bool, hex_sep: Option<&str>) -> Result<Self, String> {
        let encoding = encoding.filter(|l| !l.is_empty()).map(|l| encoding_rs::Encoding::for_label(l.as_bytes()).ok_or_else(|| format!("unknown encoding: {l:?}"))).transpose()?;
        let hex_sep = hex_sep.unwrap_or_default();
        if hex_sep.len() > 4 || hex_sep.chars().any(|c| c.is_ascii_hexdigit()) {
            return Err("the hex separator is at most 4 characters, none of them a hex digit".into());
        }
        Ok(Self { encoding: encoding.filter(|e| *e != encoding_rs::UTF_8), hex_upper, hex_sep: hex_sep.into() })
    }

    /// Whether plain UTF-8 text needs a decoder at all.
    pub fn changes_strings(&self) -> bool {
        self.encoding.is_some()
    }
}

impl Serde {
    /// [`Serde::decode`] with the string and hex options applied.
    pub fn decode_with(self, part: Part<'_>, b: &[u8], o: &Options) -> Option<String> {
        match (self, o.encoding) {
            (Self::String, Some(e)) => Some(e.decode_without_bom_handling(b).0.into_owned()),
            (Self::Hex, _) if o.hex_upper || !o.hex_sep.is_empty() => {
                let bytes: Vec<String> = b.iter().map(|x| if o.hex_upper { format!("{x:02X}") } else { format!("{x:02x}") }).collect();
                Some(bytes.join(&o.hex_sep))
            }
            _ => self.decode(part, b),
        }
    }

    /// [`Serde::encode`] with the string and hex options applied.
    pub fn encode_with(self, text: &str, o: &Options) -> Result<Vec<u8>, String> {
        match (self, o.encoding) {
            // The encoding standard only decodes UTF-16, so it is written here.
            (Self::String, Some(e)) if e == encoding_rs::UTF_16LE => Ok(text.encode_utf16().flat_map(u16::to_le_bytes).collect()),
            (Self::String, Some(e)) if e == encoding_rs::UTF_16BE => Ok(text.encode_utf16().flat_map(u16::to_be_bytes).collect()),
            (Self::String, Some(e)) => match e.encode(text) {
                (bytes, _, false) => Ok(bytes.into_owned()),
                _ => Err(format!("the text has characters {} cannot write", e.name())),
            },
            (Self::Hex, _) if !o.hex_sep.is_empty() => self.encode(&text.replace(&o.hex_sep, "")),
            _ => self.encode(text),
        }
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
            Self::Cbor => serde_json::from_str(t).ok().and_then(|v| cbor::encode(&v)).ok_or_else(bad),
            Self::Smile => serde_json::from_str::<serde_json::Value>(t).ok().and_then(|v| serde_smile::to_vec(&v).ok()).ok_or_else(bad),
            // Written as it is typed; reading it back shows it as JSON.
            Self::Xml => xml::decode(t.as_bytes()).map(|_| t.as_bytes().to_vec()).ok_or_else(bad),
            _ => Err(format!("{self:?} is read-only; produce with string, base64, hex, an integer serde, uuid, cbor, smile, xml, schema-registry or protobuf-file")),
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
    fn string_encodings_and_hex_layout() {
        let o = |enc, upper, sep| super::Options::new(enc, upper, sep).unwrap();
        let kr = o(Some("euc-kr"), false, None);
        assert_eq!(String.decode_with(VALUE, &[0xc7, 0xd1], &kr).unwrap(), "한");
        assert_eq!(String.encode_with("한", &kr).unwrap(), [0xc7, 0xd1]);
        let utf16 = o(Some("utf-16le"), false, None);
        assert_eq!(String.decode_with(VALUE, &String.encode_with("hé", &utf16).unwrap(), &utf16).unwrap(), "hé");
        assert!(String.encode_with("한", &o(Some("iso-8859-1"), false, None)).is_err());
        let hex = o(None, true, Some(":"));
        assert_eq!(Hex.decode_with(VALUE, b"\x00\xff", &hex).unwrap(), "00:FF");
        assert_eq!(Hex.encode_with("00:FF", &hex).unwrap(), b"\x00\xff");
        assert!(super::Options::new(Some("nope"), false, None).is_err() && super::Options::new(None, false, Some("a")).is_err());
    }

    #[test]
    fn smile_reads_what_it_writes() {
        let text = r#"{"id":7,"tags":["a","b"]}"#;
        assert_eq!(Smile.decode(VALUE, &Smile.encode(text).unwrap()).unwrap(), text);
        assert!(Smile.decode(VALUE, b"plain").is_none());
    }

    #[test]
    fn fixed_width_formats_reject_other_lengths() {
        for s in [Int32, Int64, UInt32, UInt64, Uuid] {
            assert_eq!(s.decode(VALUE, b"abc"), None, "{s:?}");
        }
    }
}
