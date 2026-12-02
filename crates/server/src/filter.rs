//! Message filters written in CEL.
//!
//! Variables: `key` and `value` (parsed JSON when they are JSON, else text, null when absent),
//! `keyText` and `valueText` (always text), `headers` (name to text), `partition`, `offset`,
//! `timestamp` (epoch milliseconds).

use std::collections::HashMap;
use std::sync::Arc;

use cel::{Context, Env, Program, RuntimeOptions, Value};
use ottla_kafka::model::{RecordFilter, RecordView};
use serde_json::Value as Json;

/// Comprehension steps one record may cost, so a filter cannot stall a read.
const MAX_ITERATIONS: u64 = 10_000;

pub struct Filter {
    env: Arc<Env>,
    program: Program,
}

fn text(b: Option<&[u8]>) -> Json {
    b.map_or(Json::Null, |b| Json::String(String::from_utf8_lossy(b).into_owned()))
}

fn parsed(b: Option<&[u8]>) -> Json {
    b.and_then(|b| serde_json::from_slice(b).ok()).unwrap_or_else(|| text(b))
}

impl Filter {
    pub fn compile(source: &str) -> Result<Self, String> {
        let mut env = Env::stdlib();
        env.set_options(RuntimeOptions::default().with_max_iterations(MAX_ITERATIONS));
        let program = env.compile(source).map_err(|e| format!("filter: {e}"))?;
        Ok(Self { env: Arc::new(env), program })
    }

    /// A record matches only when the expression is `true`; an evaluation error
    /// (say, a field this record lacks) is a non-match, not a failed read.
    pub fn matches(&self, r: &RecordView) -> bool {
        let mut ctx = Context::with_env(self.env.clone());
        let headers: HashMap<&str, Json> = r.headers.iter().map(|(k, v)| (*k, text(*v))).collect();
        let bound = ctx
            .add_variable("key", parsed(r.key))
            .and_then(|()| ctx.add_variable("value", parsed(r.value)))
            .and_then(|()| ctx.add_variable("keyText", text(r.key)))
            .and_then(|()| ctx.add_variable("valueText", text(r.value)))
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
        Filter::compile(source).unwrap().matches(&r)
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
    fn syntax_errors_are_reported() {
        let Err(e) = Filter::compile("value.amount >") else { panic!("compiled") };
        assert!(e.starts_with("filter: "), "{e}");
    }
}
