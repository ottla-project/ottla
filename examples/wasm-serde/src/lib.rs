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

/// The other way: the JSON `decode` prints, back to bytes. Optional; without it the serde only reads.
///
/// # Safety
/// As `decode`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn encode(ptr: *const u8, len: usize, is_key: i32) -> u64 {
    let text = unsafe { std::slice::from_raw_parts(ptr, len) };
    let Some(bytes) = std::str::from_utf8(text).ok().filter(|_| is_key == 0).and_then(writing) else { return 0 };
    let bytes = bytes.leak();
    (bytes.as_ptr() as u64) << 32 | bytes.len() as u64
}

/// Reads `{"id":..,"celsius":..,"sensor":".."}` in that shape; a real plugin would bring a JSON parser.
fn writing(text: &str) -> Option<Vec<u8>> {
    let after = |name: &str| text.split_once(&format!("\"{name}\"")).and_then(|(_, rest)| rest.trim_start().strip_prefix(':')).map(str::trim_start);
    let number = |name: &str| after(name).map(|s| s.split([',', '}']).next().unwrap_or("").trim());
    let sensor = after("sensor")?.strip_prefix('"')?.split('"').next()?;
    let mut out = number("id")?.parse::<u32>().ok()?.to_be_bytes().to_vec();
    out.extend(number("celsius")?.parse::<f64>().ok()?.to_be_bytes());
    out.extend(sensor.as_bytes());
    Some(out)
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
