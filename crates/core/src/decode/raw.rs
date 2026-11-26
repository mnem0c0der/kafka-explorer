//! Schemaless Protobuf decoding (like `protoc --decode_raw`).

use std::collections::BTreeMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Number, Value};

use super::Decoded;

/// Nesting deeper than this is shown as plain bytes.
const MAX_DEPTH: usize = 32;

const REASON_BAD_WIRE: &str = "Некорректные данные Protobuf";

/// Decodes raw Protobuf wire format into a JSON object keyed by field
/// number. Never panics on malformed input.
pub fn decode_raw(bytes: &[u8]) -> Decoded {
    match parse_message(bytes, 0) {
        Some(map) => Decoded::Json(Value::Object(map)),
        None => Decoded::Failed {
            reason: REASON_BAD_WIRE.to_owned(),
            raw: bytes.to_vec(),
        },
    }
}

/// Parses a whole buffer as a message; `None` on any wire-format error.
fn parse_message(mut buf: &[u8], depth: usize) -> Option<Map<String, Value>> {
    let mut fields: BTreeMap<u32, Vec<Value>> = BTreeMap::new();
    while !buf.is_empty() {
        let tag = read_varint(&mut buf)?;
        let number = u32::try_from(tag >> 3).ok().filter(|n| *n != 0)?;
        let value = match tag & 7 {
            0 => Value::Number(Number::from(read_varint(&mut buf)?)),
            1 => Value::Number(Number::from(u64::from_le_bytes(
                take(&mut buf, 8)?.try_into().ok()?,
            ))),
            2 => {
                let len = usize::try_from(read_varint(&mut buf)?).ok()?;
                bytes_value(take(&mut buf, len)?, depth)
            }
            5 => Value::Number(Number::from(u32::from_le_bytes(
                take(&mut buf, 4)?.try_into().ok()?,
            ))),
            _ => return None, // groups (3, 4) and unknown wire types
        };
        fields.entry(number).or_default().push(value);
    }
    // BTreeMap iterates in ascending field-number order; the map keeps
    // insertion order (serde_json `preserve_order`).
    let mut map = Map::new();
    for (number, mut values) in fields {
        let value = if values.len() == 1 {
            values.remove(0)
        } else {
            Value::Array(values)
        };
        map.insert(number.to_string(), value);
    }
    Some(map)
}

/// A length-delimited payload: nested message, then text, then base64.
fn bytes_value(bytes: &[u8], depth: usize) -> Value {
    if depth < MAX_DEPTH && !bytes.is_empty() {
        if let Some(map) = parse_message(bytes, depth + 1) {
            return Value::Object(map);
        }
    }
    match std::str::from_utf8(bytes) {
        Ok(s)
            if !s
                .chars()
                .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t')) =>
        {
            Value::String(s.to_owned())
        }
        _ => Value::String(format!("base64:{}", STANDARD.encode(bytes))),
    }
}

/// Splits `n` bytes off the front; `None` if fewer remain.
fn take<'a>(buf: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    if n > buf.len() {
        return None;
    }
    let (head, tail) = buf.split_at(n);
    *buf = tail;
    Some(head)
}

/// Reads a base-128 varint of at most 10 bytes that fits in 64 bits.
fn read_varint(buf: &mut &[u8]) -> Option<u64> {
    let mut result = 0u64;
    for i in 0..10 {
        let byte = *buf.get(i)?;
        if i == 9 && byte > 1 {
            return None;
        }
        result |= u64::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            *buf = &buf[i + 1..];
            return Some(result);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn varint_field() {
        assert_eq!(
            decode_raw(&[0x08, 0x96, 0x01]),
            Decoded::Json(json!({"1": 150}))
        );
    }
    #[test]
    fn string_field() {
        assert_eq!(
            decode_raw(&[0x12, 0x07, b't', b'e', b's', b't', b'i', b'n', b'g']),
            Decoded::Json(json!({"2": "testing"}))
        );
    }
    #[test]
    fn nested_message() {
        assert_eq!(
            decode_raw(&[0x1a, 0x03, 0x08, 0x96, 0x01]),
            Decoded::Json(json!({"3": {"1": 150}}))
        );
    }
    #[test]
    fn repeated_field_becomes_array() {
        assert_eq!(
            decode_raw(&[0x08, 0x01, 0x08, 0x02]),
            Decoded::Json(json!({"1": [1, 2]}))
        );
    }
    #[test]
    fn fixed_fields() {
        assert_eq!(
            decode_raw(&[0x0d, 0x01, 0, 0, 0]),
            Decoded::Json(json!({"1": 1}))
        );
        assert_eq!(
            decode_raw(&[0x09, 0x02, 0, 0, 0, 0, 0, 0, 0]),
            Decoded::Json(json!({"1": 2}))
        );
    }
    #[test]
    fn non_text_bytes_as_base64() {
        assert_eq!(
            decode_raw(&[0x0a, 0x02, 0xff, 0xfe]),
            Decoded::Json(json!({"1": "base64://4="}))
        );
    }
    #[test]
    fn empty_input_is_empty_object() {
        assert_eq!(decode_raw(&[]), Decoded::Json(json!({})));
    }
    #[test]
    fn garbage_is_failed_with_raw() {
        assert!(matches!(decode_raw(&[0x08]), Decoded::Failed { raw, .. } if raw == vec![0x08]));
        assert!(matches!(decode_raw(&[0x0f]), Decoded::Failed { .. }));
    }

    #[test]
    fn keys_ordered_by_field_number() {
        // field 10 first on the wire, then field 2
        let d = decode_raw(&[0x50, 0x01, 0x10, 0x02]);
        let Decoded::Json(v) = d else {
            panic!("not json")
        };
        assert_eq!(serde_json::to_string(&v).unwrap(), r#"{"2":2,"10":1}"#);
    }
    #[test]
    fn big_varint_stays_unsigned() {
        let mut b = vec![0x08];
        b.extend([0xff; 9]);
        b.push(0x01);
        assert_eq!(decode_raw(&b), Decoded::Json(json!({"1": u64::MAX})));
    }
    #[test]
    fn overlong_varint_fails() {
        let mut b = vec![0x08];
        b.extend([0x80; 10]);
        b.push(0x00);
        assert!(matches!(decode_raw(&b), Decoded::Failed { .. }));
    }
    #[test]
    fn field_zero_fails() {
        assert!(matches!(decode_raw(&[0x00, 0x01]), Decoded::Failed { .. }));
    }
    #[test]
    fn length_beyond_input_fails() {
        assert!(matches!(
            decode_raw(&[0x0a, 0xff, 0xff, 0xff, 0x7f, 0x01]),
            Decoded::Failed { .. }
        ));
    }
    #[test]
    fn groups_fail() {
        assert!(matches!(decode_raw(&[0x0b]), Decoded::Failed { .. }));
        assert!(matches!(decode_raw(&[0x0c]), Decoded::Failed { .. }));
    }
    #[test]
    fn truncated_fixed_fails() {
        assert!(matches!(
            decode_raw(&[0x0d, 0x01, 0]),
            Decoded::Failed { .. }
        ));
    }
    #[test]
    fn deep_nesting_is_bounded() {
        // 200 levels of nesting: must not overflow the stack, must succeed
        let mut inner = vec![0x08, 0x01];
        for _ in 0..200 {
            let mut outer = vec![0x0a];
            let mut len = inner.len();
            while len >= 0x80 {
                outer.push((len as u8 & 0x7f) | 0x80);
                len >>= 7;
            }
            outer.push(len as u8);
            outer.extend(&inner);
            inner = outer;
        }
        assert!(matches!(decode_raw(&inner), Decoded::Json(_)));
    }
    #[test]
    fn empty_length_field_is_empty_string() {
        assert_eq!(decode_raw(&[0x0a, 0x00]), Decoded::Json(json!({"1": ""})));
    }
}
