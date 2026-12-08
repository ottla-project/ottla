//! Message filters written in CEL.
//!
//! Variables: `key` and `value` (parsed JSON when they are JSON, else text, null when absent),
//! `keyText` and `valueText` (always text), `headers` (name to text), `partition`, `offset`,
//! `timestamp` (epoch milliseconds).
//!
//! Where a mask covers the topic, the filter sees the masked key and value, so matching cannot probe what is hidden.
//!
//! `+` is the one operation whose result is bigger than what went into it, and a chain of them doubles
//! a value each time. So a filter that adds gets fewer comprehension steps, and does not match a record
//! on which its additions could build more than [`MAX_ADDED`] bytes at once.

use std::collections::HashMap;
use std::sync::Arc;

use cel::{Context, Env, Program, RuntimeOptions, Value};
use ottla_kafka::model::{Decoder, Decoders, RecordFilter, RecordView};
use serde_json::Value as Json;

use crate::masking::{Mask, Masks};

/// Comprehension steps one record may cost, so a filter cannot stall a read.
const MAX_ITERATIONS: u64 = 10_000;
/// The same, for a filter that adds: each step may keep what it built.
const ADDING_ITERATIONS: u64 = 1000;
/// The largest value a filter's additions may build, in bytes: the biggest input doubled once per `+`.
const MAX_ADDED: u64 = 256 << 10;
const MAX_SOURCE: usize = 4096;

/// The `+` signs of a filter, outside its string literals.
fn additions(source: &str) -> u32 {
    // Raw and triple-quoted strings and comments end where this would not look: every sign counts then.
    if ["r\"", "r'", "R\"", "R'", "\"\"\"", "'''", "//"].iter().any(|w| source.contains(w)) {
        return source.matches('+').count() as u32;
    }
    let (mut n, mut quote, mut chars) = (0, None, source.chars());
    while let Some(c) = chars.next() {
        match (quote, c) {
            (Some(_), '\\') => drop(chars.next()),
            (Some(q), c) if c == q => quote = None,
            (None, '"' | '\'') => quote = Some(c),
            (None, '+') => n += 1,
            _ => {}
        }
    }
    n
}

pub struct Filter {
    env: Arc<Env>,
    program: Program,
    /// How many `+` the source has, and how long it is: a literal is an input too.
    additions: u32,
    source: usize,
    masks: Masks,
    /// The read's serdes, so the filter sees what the viewer shows.
    decode: Decoders,
}

fn shown(b: Option<&[u8]>, mask: &Option<Mask>) -> Option<String> {
    let s = String::from_utf8_lossy(b?);
    Some(mask.as_ref().map_or_else(|| s.to_string(), |m| m.apply(&s)))
}

/// Through the serde when there is one (it masks too); bytes it cannot read fall back to text.
fn decoded(b: Option<&[u8]>, key: Option<&[u8]>, decoder: &Option<Decoder>, mask: &Option<Mask>) -> Option<String> {
    decoder.as_ref().and_then(|d| d(b?, key)).or_else(|| shown(b, mask))
}

fn text(s: Option<&str>) -> Json {
    s.map_or(Json::Null, Json::from)
}

fn parsed(s: Option<&str>) -> Json {
    s.and_then(|s| serde_json::from_str(s).ok()).unwrap_or_else(|| text(s))
}

impl Filter {
    pub fn compile(source: &str, masks: Masks) -> Result<Self, String> {
        if source.len() > MAX_SOURCE {
            return Err(format!("filter: longer than {MAX_SOURCE} bytes"));
        }
        let additions = additions(source);
        let mut env = Env::stdlib();
        env.set_options(RuntimeOptions::default().with_max_iterations(if additions > 0 { ADDING_ITERATIONS } else { MAX_ITERATIONS }));
        let program = env.compile(source).map_err(|e| format!("filter: {e}"))?;
        Ok(Self { env: Arc::new(env), program, additions, source: source.len(), masks, decode: Decoders::default() })
    }

    pub fn with_decoders(mut self, decode: Decoders) -> Self {
        self.decode = decode;
        self
    }

    /// A record matches only when the expression is `true`; an evaluation error
    /// (say, a field this record lacks) is a non-match, not a failed read.
    pub fn matches(&self, r: &RecordView) -> bool {
        let mut ctx = Context::with_env(self.env.clone());
        let headers: HashMap<&str, Json> = r.headers.iter().map(|(k, v)| (*k, text(shown(*v, &None).as_deref()))).collect();
        let (key, value) = (decoded(r.key, None, &self.decode.key, &self.masks.key), decoded(r.value, r.key, &self.decode.value, &self.masks.value));
        let (key, value) = (key.as_deref(), value.as_deref());
        let biggest = [key.map_or(0, str::len), value.map_or(0, str::len), self.source].into_iter().chain(r.headers.iter().map(|(_, v)| v.map_or(0, <[u8]>::len))).max().unwrap_or(0);
        if self.additions > 0 && (biggest as u64).saturating_mul(1 << self.additions.min(32)) > MAX_ADDED {
            return false;
        }
        let bound = ctx
            .add_variable("key", parsed(key))
            .and_then(|()| ctx.add_variable("value", parsed(value)))
            .and_then(|()| ctx.add_variable("keyText", text(key)))
            .and_then(|()| ctx.add_variable("valueText", text(value)))
            .is_ok()
            && ctx.add_variable("headers", headers).is_ok();
        ctx.add_variable_from_value("partition", r.partition as i64);
        ctx.add_variable_from_value("offset", r.offset);
        ctx.add_variable_from_value("timestamp", r.timestamp);
        bound && matches!(self.program.execute(&ctx), Ok(Value::Bool(true)))
    }

    pub fn into_record_filter(self) -> RecordFilter {
        Arc::new(move |r| self.matches(r))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn matches(source: &str, key: Option<&str>, value: Option<&str>) -> bool {
        let headers = vec![("trace", Some(&b"abc"[..]))];
        let r = RecordView { partition: 2, offset: 40, timestamp: 1000, key: key.map(str::as_bytes), value: value.map(str::as_bytes), headers };
        Filter::compile(source, Masks::default()).unwrap().matches(&r)
    }

    #[test]
    fn sees_the_value_as_its_serde_shows_it() {
        let hex: Decoder = Arc::new(|b: &[u8], _: Option<&[u8]>| (b.len() == 2).then(|| format!(r#"{{"n":{}}}"#, u16::from_be_bytes([b[0], b[1]]))));
        let f = Filter::compile("value.n == 258", Masks::default()).unwrap().with_decoders(Decoders { key: None, value: Some(hex) });
        let r = |value: &'static [u8]| RecordView { partition: 0, offset: 0, timestamp: 0, key: None, value: Some(value), headers: vec![] };
        assert!(f.matches(&r(&[1, 2])));
        assert!(!f.matches(&r(&[1, 3])));
        assert!(!f.matches(&r(b"abc")), "bytes the serde cannot read are text");
    }

    #[test]
    fn sees_only_the_masked_value() {
        #[derive(serde::Deserialize)]
        struct C {
            masking: Vec<crate::masking::Rule>,
        }
        let c: C = toml::from_str("[[masking]]\ntype = \"mask\"\nfields = [\"card\"]\ntopic_values = \"*\"").unwrap();
        let masks = Masks::for_topic(&c.masking, "t");
        let value = br#"{"card":"A1","n":3}"#;
        let r = RecordView { partition: 0, offset: 0, timestamp: 0, key: None, value: Some(value), headers: vec![] };
        let matches = |source| Filter::compile(source, masks.clone()).unwrap().matches(&r);
        assert!(matches("value.card == 'Xn' && value.n == 3"));
        assert!(!matches("value.card == 'A1' || valueText.contains('A1')"));
    }

    #[test]
    fn json_fields_text_and_metadata() {
        let v = Some(r#"{"orderId":"A-7","amount":700,"tags":["x","y"]}"#);
        assert!(matches("value.amount > 500 && key.startsWith('A-')", Some("A-7"), v));
        assert!(!matches("value.amount > 900", Some("A-7"), v));
        assert!(matches("value.tags.exists(t, t == 'y')", None, v));
        assert!(matches("valueText.contains('A-7') && key == null", None, v));
        assert!(matches("partition == 2 && offset >= 40 && timestamp < 2000", None, None));
        assert!(matches("headers.trace == 'abc' && value == null", None, None));
    }

    #[test]
    fn non_json_is_text() {
        assert!(matches("value == 'pay-1' && value.endsWith('1')", None, Some("pay-1")));
        // A numeric key parses as a number; keyText keeps the text.
        assert!(matches("key == 42 && keyText == '42'", Some("42"), None));
    }

    #[test]
    fn errors_and_non_booleans_do_not_match() {
        assert!(!matches("value.missing == 1", None, Some("{}")));
        assert!(!matches("value.amount", None, Some(r#"{"amount":1}"#)));
    }

    #[test]
    fn runaway_comprehension_is_cut_off() {
        let list = serde_json::to_string(&vec![1; 200]).unwrap();
        assert!(matches("value.all(x, x == 1)", None, Some(&list)));
        // 200 x 200 steps is over the budget, so it stops instead of matching.
        assert!(!matches("value.all(x, value.all(y, y == 1))", None, Some(&list)));
    }

    #[test]
    fn additions_cannot_build_a_huge_value() {
        assert_eq!(additions(r#"value.a + 1 > 2 && key.matches('[0-9]+') && "a\"+" != 'b'"#), 1);
        assert!(matches("value.a + value.b == 3", None, Some(r#"{"a":1,"b":2}"#)));
        for hidden in [r#"r"\" == "" || x + x"#, r#"""" " """ != "" && x + x"#, "// \"\n x + x"] {
            assert_eq!(additions(hidden), 1, "{hidden}");
        }
        // Sixteen doublings of sixteen bytes would be a megabyte; twenty-eight, four gigabytes.
        for k in [16, 28] {
            let source = format!("['aaaaaaaaaaaaaaaa']{}.all(s, s.size() > 0)", ".map(x, x + x)".repeat(k));
            assert!(!matches(&source, None, Some("x")), "{k}");
        }
        assert!(matches("['a'].map(x, x + x).all(s, s == 'aa')", None, Some("x")));
        assert!(!matches("value.a + 1 == 2", None, Some(&format!(r#"{{"a":1,"pad":"{}"}}"#, "x".repeat(MAX_ADDED as usize)))), "too big a record to add over");
        assert!(Filter::compile(&"x".repeat(MAX_SOURCE + 1), Masks::default()).is_err());
    }

    #[test]
    fn syntax_errors_are_reported() {
        let Err(e) = Filter::compile("value.amount >", Masks::default()) else { panic!("compiled") };
        assert!(e.starts_with("filter: "), "{e}");
    }
}
