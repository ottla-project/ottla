//! XML, shown as JSON: attributes as `@name`, text beside other content as `#text`,
//! repeated elements as an array.

use quick_xml::Reader;
use quick_xml::XmlVersion;
use quick_xml::events::{BytesStart, Event};
use serde_json::{Map, Value};

struct Open {
    name: String,
    fields: Map<String, Value>,
    text: String,
}

fn open(e: &BytesStart) -> Option<Open> {
    let mut fields = Map::new();
    for a in e.attributes() {
        let a = a.ok()?;
        fields.insert(format!("@{}", a.key.as_ref()), a.normalized_value(XmlVersion::Implicit1_0).ok()?.into_owned().into());
    }
    Some(Open { name: e.name().as_ref().to_string(), fields, text: String::new() })
}

/// Puts a finished element into its parent, or makes it the document.
fn close(done: Open, stack: &mut [Open], root: &mut Option<Value>) {
    let text = done.text.trim();
    let mut fields = done.fields;
    let value = match (fields.is_empty(), text.is_empty()) {
        (true, true) => Value::Null,
        (true, false) => text.into(),
        (false, empty) => {
            if !empty {
                fields.insert("#text".into(), text.into());
            }
            Value::Object(fields)
        }
    };
    match stack.last_mut() {
        None => *root = Some(Value::Object(Map::from_iter([(done.name, value)]))),
        Some(parent) => match parent.fields.get_mut(&done.name) {
            Some(Value::Array(same)) => same.push(value),
            Some(first) => *first = Value::Array(vec![first.take(), value]),
            None => drop(parent.fields.insert(done.name, value)),
        },
    }
}

/// Elements nested deeper than this are not XML anyone means; the JSON they become is walked recursively.
const MAX_DEPTH: usize = 100;

/// `None` when the bytes are not one well-formed element.
pub fn decode(b: &[u8]) -> Option<Value> {
    let mut reader = Reader::from_str(std::str::from_utf8(b).ok()?);
    let (mut stack, mut root): (Vec<Open>, Option<Value>) = (vec![], None);
    loop {
        match reader.read_event().ok()? {
            Event::Start(_) if stack.len() == MAX_DEPTH => return None,
            Event::Start(e) => stack.push(open(&e)?),
            Event::Empty(e) => close(open(&e)?, &mut stack, &mut root),
            Event::End(_) => close(stack.pop()?, &mut stack, &mut root),
            Event::Text(t) => stack.last_mut()?.text.push_str(&t.xml10_content()),
            Event::CData(t) => stack.last_mut()?.text.push_str(&t.into_inner()),
            Event::GeneralRef(r) => {
                let c = match (r.resolve_char_ref().ok()?, &*r.into_inner()) {
                    (Some(c), _) => c,
                    (None, "amp") => '&',
                    (None, "lt") => '<',
                    (None, "gt") => '>',
                    (None, "quot") => '"',
                    (None, "apos") => '\'',
                    _ => return None,
                };
                stack.last_mut()?.text.push(c);
            }
            Event::Eof => break,
            _ => {}
        }
    }
    root.filter(|_| stack.is_empty())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn elements_attributes_text_and_repeats() {
        let xml = br#"<?xml version="1.0"?><order id="7"><item sku="a">2</item><item>3 &amp; up</item><note/><to>amy</to></order>"#;
        assert_eq!(decode(xml).unwrap(), json!({ "order": { "@id": "7", "item": [{ "@sku": "a", "#text": "2" }, "3 & up"], "note": null, "to": "amy" } }));
        assert_eq!(decode(b"plain text"), None);
        assert_eq!(decode(b"<a><b></a>"), None);
        let nested = |n: usize| format!("{}{}", "<a>".repeat(n), "</a>".repeat(n));
        assert!(decode(nested(MAX_DEPTH).as_bytes()).is_some() && decode(nested(MAX_DEPTH + 1).as_bytes()).is_none());
    }
}
