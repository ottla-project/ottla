//! Protobuf with schemas from `.proto` files on disk.

use std::path::Path;

pub use prost_reflect::MessageDescriptor;
use prost_reflect::{DescriptorPool, DynamicMessage};

/// Compiles the files; imports resolve against `include`, or the files' own directories when it is empty.
pub fn compile(files: &[String], include: &[String]) -> Result<DescriptorPool, String> {
    let own: Vec<String> = files.iter().filter_map(|f| Some(Path::new(f).parent()?.to_string_lossy().into_owned())).collect();
    let include = if include.is_empty() { &own } else { include };
    let mut compiler = protox::Compiler::new(include).map_err(|e| e.to_string())?;
    compiler.include_imports(true).open_files(files).map_err(|e| e.to_string())?;
    Ok(compiler.descriptor_pool())
}

/// A pool from a serialized `FileDescriptorSet`, as a registry hands one out.
pub fn pool(set: &[u8]) -> Result<DescriptorPool, String> {
    DescriptorPool::decode(set).map_err(|e| e.to_string())
}

/// A message by its full name, e.g. `shop.Order`.
pub fn message(pool: &DescriptorPool, name: &str) -> Result<MessageDescriptor, String> {
    pool.get_message_by_name(name).ok_or_else(|| {
        let known: Vec<String> = pool.all_messages().map(|m| m.full_name().to_string()).filter(|n| !n.starts_with("google.protobuf.")).collect();
        format!("no message {name}; defined: {}", known.join(", "))
    })
}

/// The payload as JSON text; `None` when it is not that message.
pub fn decode(desc: &MessageDescriptor, payload: &[u8]) -> Option<String> {
    serde_json::to_string(&DynamicMessage::decode(desc.clone(), payload).ok()?).ok()
}

pub fn encode(desc: &MessageDescriptor, json: &str) -> Result<Vec<u8>, String> {
    use prost_reflect::prost::Message;
    let mut de = serde_json::Deserializer::from_str(json);
    let message = DynamicMessage::deserialize(desc.clone(), &mut de).map_err(|e| e.to_string())?;
    de.end().map_err(|e| e.to_string())?;
    Ok(message.encode_to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compiles_files_with_imports_and_round_trips() {
        let dir = std::env::temp_dir().join(format!("ottla-proto-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("money.proto"), "syntax = \"proto3\"; package shop; message Money { int64 units = 1; }").unwrap();
        std::fs::write(dir.join("order.proto"), "syntax = \"proto3\"; package shop; import \"money.proto\"; message Order { string id = 1; Money total = 2; }").unwrap();
        let pool = compile(&[dir.join("order.proto").to_string_lossy().into_owned()], &[]).unwrap();
        let order = message(&pool, "shop.Order").unwrap();
        let bytes = encode(&order, r#"{"id":"A","total":{"units":"5"}}"#).unwrap();
        assert_eq!(bytes, [0x0a, 1, b'A', 0x12, 2, 0x08, 5]);
        assert_eq!(decode(&order, &bytes).unwrap(), r#"{"id":"A","total":{"units":"5"}}"#);
        assert_eq!(decode(&order, &[0xff]), None);
        assert!(encode(&order, r#"{"nope":1}"#).is_err());
        assert!(message(&pool, "shop.Nope").unwrap_err().contains("shop.Order"));
        assert!(compile(&[dir.join("missing.proto").to_string_lossy().into_owned()], &[]).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
