//! Serde plugins: a WebAssembly module that turns a record's bytes into text.
//!
//! The module exports
//! - `memory`
//! - `alloc(len: i32) -> i32`: room for the input
//! - `decode(ptr: i32, len: i32, is_key: i32) -> i64`: `(out_ptr << 32) | out_len` of UTF-8 text
//!   (JSON to be shown as such), or 0 when the bytes do not fit.
//! - optionally `encode(ptr: i32, len: i32, is_key: i32) -> i64`: the same the other way, text in and the
//!   record's bytes out, or 0 when the text does not fit. Without it the serde only reads.
//!
//! It imports nothing, so it can only compute. Each call gets a fresh instance, a fuel budget and a memory cap.

use wasmi::{Config, Engine, Linker, Module, Store, StoreLimits, StoreLimitsBuilder};

/// Instructions one decode may run; a plugin that loops is cut off here.
const FUEL: u64 = 50_000_000;
const MAX_MEMORY: usize = 64 << 20;
const MAX_OUTPUT: usize = 16 << 20;

pub struct Plugin {
    engine: Engine,
    module: Module,
}

impl Plugin {
    pub fn load(path: &str) -> Result<Self, String> {
        Self::new(&std::fs::read(path).map_err(|e| format!("{path}: {e}"))?).map_err(|e| format!("{path}: {e}"))
    }

    pub fn new(wasm: &[u8]) -> Result<Self, String> {
        let mut config = Config::default();
        config.consume_fuel(true);
        let engine = Engine::new(&config);
        let module = Module::new(&engine, wasm).map_err(|e| e.to_string())?;
        let plugin = Self { engine, module };
        // Fails now rather than on the first record if an export is missing or the module wants imports.
        plugin.run(b"", false)?;
        Ok(plugin)
    }

    /// `None` when the plugin rejects the bytes, or fails.
    pub fn decode(&self, bytes: &[u8], key: bool) -> Option<String> {
        self.run(bytes, key).ok().flatten()
    }

    /// The bytes to write for a text.
    pub fn encode(&self, text: &str, key: bool) -> Result<Vec<u8>, String> {
        match self.call("encode", text.as_bytes(), key) {
            Ok(Some(bytes)) => Ok(bytes),
            Ok(None) => Err("the plugin does not accept this text".into()),
            Err(e) if e.contains("encode") => Err("the plugin only reads: it exports no encode".into()),
            Err(e) => Err(e),
        }
    }

    fn run(&self, bytes: &[u8], key: bool) -> Result<Option<String>, String> {
        self.call("decode", bytes, key)?.map(String::from_utf8).transpose().map_err(|_| "output is not UTF-8".into())
    }

    fn call(&self, export: &str, bytes: &[u8], key: bool) -> Result<Option<Vec<u8>>, String> {
        let e = |e: wasmi::Error| e.to_string();
        let limits = StoreLimitsBuilder::new().memory_size(MAX_MEMORY).memories(1).instances(1).table_elements(100_000).build();
        let mut store: Store<StoreLimits> = Store::new(&self.engine, limits);
        store.limiter(|l| l);
        store.set_fuel(FUEL).map_err(e)?;
        let instance = Linker::new(&self.engine).instantiate_and_start(&mut store, &self.module).map_err(e)?;
        let memory = instance.get_memory(&store, "memory").ok_or("no exported memory")?;
        let alloc = instance.get_typed_func::<i32, i32>(&store, "alloc").map_err(e)?;
        let decode = instance.get_typed_func::<(i32, i32, i32), i64>(&store, export).map_err(|x| format!("{export}: {x}"))?;
        let len = i32::try_from(bytes.len()).map_err(|_| "input too large")?;
        let ptr = alloc.call(&mut store, len).map_err(e)?;
        memory.write(&mut store, ptr as u32 as usize, bytes).map_err(|e| e.to_string())?;
        let out = decode.call(&mut store, (ptr, len, key as i32)).map_err(e)? as u64;
        if out == 0 {
            return Ok(None);
        }
        let (ptr, len) = ((out >> 32) as usize, (out & 0xffff_ffff) as usize);
        if len > MAX_OUTPUT {
            return Err("output too large".into());
        }
        let mut text = vec![0; len];
        memory.read(&store, ptr, &mut text).map_err(|e| e.to_string())?;
        Ok(Some(text))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Upper-cases ASCII letters in place; rejects keys; loops forever on a leading `!`.
    const UPPER: &str = r#"(module
        (memory (export "memory") 1)
        (func (export "alloc") (param i32) (result i32) (i32.const 1024))
        (func (export "decode") (param $p i32) (param $n i32) (param $key i32) (result i64)
            (local $i i32) (local $c i32)
            (if (local.get $key) (then (return (i64.const 0))))
            (if (i32.and (i32.gt_s (local.get $n) (i32.const 0)) (i32.eq (i32.load8_u (local.get $p)) (i32.const 33)))
                (then (loop $forever (br $forever))))
            (block $done (loop $next
                (br_if $done (i32.ge_u (local.get $i) (local.get $n)))
                (local.set $c (i32.load8_u (i32.add (local.get $p) (local.get $i))))
                (if (i32.and (i32.ge_u (local.get $c) (i32.const 97)) (i32.le_u (local.get $c) (i32.const 122)))
                    (then (i32.store8 (i32.add (local.get $p) (local.get $i)) (i32.sub (local.get $c) (i32.const 32)))))
                (local.set $i (i32.add (local.get $i) (i32.const 1)))
                (br $next)))
            (i64.or (i64.shl (i64.extend_i32_u (local.get $p)) (i64.const 32)) (i64.extend_i32_u (local.get $n)))))"#;

    #[test]
    fn decodes_rejects_and_is_cut_off() {
        let p = Plugin::new(&wat::parse_str(UPPER).unwrap()).unwrap();
        assert_eq!(p.decode(b"order 7", false).as_deref(), Some("ORDER 7"));
        assert_eq!(p.decode(b"order 7", true), None);
        assert!(p.run(b"!", false).unwrap_err().contains("fuel"));
        // Nothing carries over from one record to the next.
        assert_eq!(p.decode(b"ab", false).as_deref(), Some("AB"));
    }

    #[test]
    fn encodes_when_the_plugin_exports_it() {
        // encode hands the text back unchanged, except that it rejects keys.
        let echo = r#"(module (memory (export "memory") 1)
            (func (export "alloc") (param i32) (result i32) (i32.const 1024))
            (func (export "decode") (param i32 i32 i32) (result i64) (i64.const 0))
            (func (export "encode") (param $p i32) (param $n i32) (param $key i32) (result i64)
                (if (local.get $key) (then (return (i64.const 0))))
                (i64.or (i64.shl (i64.extend_i32_u (local.get $p)) (i64.const 32)) (i64.extend_i32_u (local.get $n)))))"#;
        let p = Plugin::new(&wat::parse_str(echo).unwrap()).unwrap();
        assert_eq!(p.encode("abc", false).unwrap(), b"abc");
        assert!(p.encode("abc", true).unwrap_err().contains("does not accept"));
        let reader = Plugin::new(&wat::parse_str(UPPER).unwrap()).unwrap();
        assert!(reader.encode("abc", false).unwrap_err().contains("only reads"));
    }

    #[test]
    fn a_module_without_the_exports_or_with_imports_does_not_load() {
        let load = |wat: &str| Plugin::new(&wat::parse_str(wat).unwrap()).err();
        assert!(load(r#"(module (memory (export "memory") 1))"#).is_some());
        assert!(load(r#"(module (import "env" "now" (func (result i64))) (memory (export "memory") 1))"#).is_some());
        assert!(Plugin::new(b"not wasm").is_err());
    }

    #[test]
    fn output_outside_memory_or_not_text_is_an_error() {
        let fixed = |ret: &str, data: &str| {
            format!(
                r#"(module (memory (export "memory") 1) (data (i32.const 0) "{data}")
            (func (export "alloc") (param i32) (result i32) (i32.const 8))
            (func (export "decode") (param i32 i32 i32) (result i64) (i64.const {ret})))"#
            )
        };
        let p = Plugin::new(&wat::parse_str(fixed("0", "")).unwrap()).unwrap();
        assert_eq!(p.decode(b"x", false), None);
        // 2 bytes at 0: invalid UTF-8; then a length past the end of memory.
        assert!(Plugin::new(&wat::parse_str(fixed("2", "\\ff\\fe")).unwrap()).is_err());
        assert!(Plugin::new(&wat::parse_str(fixed("0x10001", "")).unwrap()).is_err());
    }
}
