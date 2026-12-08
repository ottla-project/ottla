//! Data masking: hides parts of record keys and values, per topic, before anyone sees them.
//!
//! A rule works on the text a serde produced. In JSON it finds its fields by name at any depth;
//! text that is not a JSON object or array is treated whole, since there is nothing to select in.
//! Headers are not masked.

use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value as Json;

use crate::rbac::glob;

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Action {
    /// Drops the field.
    Remove,
    /// Puts a fixed text in place of the field's value.
    Replace {
        #[serde(default = "default_replacement")]
        replacement: String,
    },
    /// Keeps the shape: upper case becomes X, lower case x, digits n, anything else -.
    Mask,
}

fn default_replacement() -> String {
    "***DATA_MASKED***".into()
}

#[derive(Debug, Clone, Deserialize)]
pub struct Rule {
    #[serde(flatten)]
    action: Action,
    /// Field names; every field when empty.
    #[serde(default)]
    fields: Vec<String>,
    /// Globs of the topics whose keys, and whose values, the rule covers.
    topic_keys: Option<String>,
    topic_values: Option<String>,
}

fn masked(s: &str) -> String {
    let class = |c: char| match c {
        c if c.is_uppercase() => 'X',
        c if c.is_lowercase() => 'x',
        c if c.is_numeric() => 'n',
        _ => '-',
    };
    s.chars().map(class).collect()
}

impl Rule {
    /// `inside`: within a selected field, so everything here is covered.
    fn walk(&self, v: &mut Json, inside: bool) {
        let selected = |k: &str| inside || self.fields.iter().any(|f| f == k);
        match v {
            Json::Object(m) => {
                if matches!(self.action, Action::Remove) {
                    m.retain(|k, _| !selected(k));
                }
                for (k, v) in m.iter_mut() {
                    match &self.action {
                        Action::Replace { replacement } if selected(k) => *v = replacement.as_str().into(),
                        _ => self.walk(v, selected(k)),
                    }
                }
            }
            Json::Array(a) => a.iter_mut().for_each(|v| self.walk(v, inside)),
            Json::Null => {}
            leaf if inside => {
                *leaf = match (&self.action, &leaf) {
                    (Action::Remove, _) => Json::Null,
                    (Action::Replace { replacement }, _) => replacement.as_str().into(),
                    (Action::Mask, Json::String(s)) => masked(s).into(),
                    (Action::Mask, other) => masked(&other.to_string()).into(),
                }
            }
            _ => {}
        }
    }

    fn whole(&self, text: &str) -> String {
        match &self.action {
            Action::Remove => String::new(),
            Action::Replace { replacement } => replacement.clone(),
            Action::Mask => masked(text),
        }
    }
}

/// The rules covering one side (keys or values) of one topic, in config order.
#[derive(Clone)]
pub struct Mask(Arc<[Rule]>);

/// What covers a topic's records.
#[derive(Clone, Default)]
pub struct Masks {
    pub key: Option<Mask>,
    pub value: Option<Mask>,
}

impl Masks {
    pub fn for_topic(rules: &[Rule], topic: &str) -> Self {
        let side = |pattern: fn(&Rule) -> &Option<String>| {
            let hit: Arc<[Rule]> = rules.iter().filter(|r| pattern(r).as_deref().is_some_and(|p| glob(p, topic))).cloned().collect();
            (!hit.is_empty()).then_some(Mask(hit))
        };
        Self { key: side(|r| &r.topic_keys), value: side(|r| &r.topic_values) }
    }
}

impl Mask {
    /// For text whose field names are not the record's own, so no rule could find its fields in it.
    pub fn whole(&self, text: &str) -> String {
        self.0.iter().fold(text.to_string(), |t, r| r.whole(&t))
    }

    pub fn apply(&self, text: &str) -> String {
        match serde_json::from_str::<Json>(text) {
            Ok(mut v @ (Json::Object(_) | Json::Array(_))) => {
                self.0.iter().for_each(|r| r.walk(&mut v, r.fields.is_empty()));
                v.to_string()
            }
            _ => self.0.iter().fold(text.to_string(), |t, r| r.whole(&t)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rules(toml: &str) -> Vec<Rule> {
        #[derive(Deserialize)]
        struct C {
            masking: Vec<Rule>,
        }
        toml::from_str::<C>(toml).unwrap().masking
    }

    fn value_mask(toml: &str) -> Mask {
        Masks::for_topic(&rules(toml), "orders").value.unwrap()
    }

    const DOC: &str = r#"{"id":7,"card":"Ab-12","user":{"card":{"n":1},"name":"Kim"},"list":[{"card":null,"x":true}]}"#;

    #[test]
    fn each_action_on_named_fields_at_any_depth() {
        let m = |ty: &str| value_mask(&format!("[[masking]]\ntype = \"{ty}\"\nfields = [\"card\"]\ntopic_values = \"*\""));
        assert_eq!(m("remove").apply(DOC), r#"{"id":7,"user":{"name":"Kim"},"list":[{"x":true}]}"#);
        assert_eq!(m("replace").apply(DOC), r#"{"id":7,"card":"***DATA_MASKED***","user":{"card":"***DATA_MASKED***","name":"Kim"},"list":[{"card":"***DATA_MASKED***","x":true}]}"#);
        assert_eq!(m("mask").apply(DOC), r#"{"id":7,"card":"Xx-nn","user":{"card":{"n":"n"},"name":"Kim"},"list":[{"card":null,"x":true}]}"#);
    }

    #[test]
    fn no_fields_means_every_field() {
        let m = |ty: &str| value_mask(&format!("[[masking]]\ntype = \"{ty}\"\ntopic_values = \"*\""));
        assert_eq!(m("remove").apply(DOC), "{}");
        assert_eq!(m("mask").apply(r#"{"a":"Kim","b":[1.5,{"c":true}]}"#), r#"{"a":"Xxx","b":["n-n",{"c":"xxxx"}]}"#);
        assert_eq!(m("replace").apply(r#"[1,{"a":2}]"#), r#"["***DATA_MASKED***",{"a":"***DATA_MASKED***"}]"#);
    }

    #[test]
    fn text_without_structure_is_treated_whole() {
        let m = |ty: &str| value_mask(&format!("[[masking]]\ntype = \"{ty}\"\nfields = [\"card\"]\nreplacement = \"?\"\ntopic_values = \"*\""));
        assert_eq!(m("remove").apply("Ab-12"), "");
        assert_eq!(m("replace").apply("Ab-12"), "?");
        assert_eq!(m("mask").apply("Ab-12"), "Xx-nn");
        assert_eq!(m("mask").apply("42"), "nn");
    }

    #[test]
    fn rules_are_picked_by_topic_and_side_and_applied_in_order() {
        let rules = rules(
            r#"
            [[masking]]
            type = "mask"
            fields = ["a"]
            topic_values = "ord*"
            [[masking]]
            type = "remove"
            fields = ["b"]
            topic_values = "orders"
            topic_keys = "orders"
            [[masking]]
            type = "remove"
            topic_values = "payments"
            "#,
        );
        let m = Masks::for_topic(&rules, "orders");
        assert_eq!(m.value.unwrap().apply(r#"{"a":"x1","b":1,"c":2}"#), r#"{"a":"xn","c":2}"#);
        assert_eq!(m.key.unwrap().apply(r#"{"a":"x1","b":1}"#), r#"{"a":"x1"}"#);
        let m = Masks::for_topic(&rules, "other");
        assert!(m.key.is_none() && m.value.is_none());
    }
}
