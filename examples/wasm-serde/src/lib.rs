//! An ottla serde plugin: values of `[id: u32][celsius: f64][sensor name: UTF-8]`, big-endian, as JSON.
//!
//! cargo build --release --target wasm32-unknown-unknown

/// Room for the input; never freed, since each record gets a fresh instance.
#[unsafe(no_mangle)]
pub extern "C" fn alloc(len: usize) -> *mut u8 {
    Vec::with_capacity(len).leak().as_mut_ptr()
}

/// `(ptr << 32) | len` of the text, or 0 when the bytes are not ours.
///
/// # Safety
/// `ptr` came from `alloc(len)` and the host filled it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn decode(ptr: *const u8, len: usize, is_key: i32) -> u64 {
    let bytes = unsafe { std::slice::from_raw_parts(ptr, len) };
    let Some(text) = reading(bytes, is_key != 0) else { return 0 };
    let text = text.into_bytes().leak();
    (text.as_ptr() as u64) << 32 | text.len() as u64
}

fn reading(b: &[u8], key: bool) -> Option<String> {
    if key || b.len() < 12 {
        return None;
    }
    let id = u32::from_be_bytes(b[..4].try_into().ok()?);
    let celsius = f64::from_be_bytes(b[4..12].try_into().ok()?);
    let sensor = std::str::from_utf8(&b[12..]).ok()?;
    Some(format!(r#"{{"id":{id},"celsius":{celsius},"sensor":"{}"}}"#, sensor.replace('\\', "\\\\").replace('"', "\\\"")))
}
