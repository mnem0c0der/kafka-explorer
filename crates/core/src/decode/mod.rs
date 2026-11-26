//! Value decoding: the `Decoded` type, the "auto" decoder and the text filter.

mod raw;
mod schema;

pub use raw::decode_raw;
pub use schema::{Decoder, SchemaSet};

/// Fixed overhead charged per value by [`Decoded::approx_bytes`].
const ENUM_OVERHEAD: usize = std::mem::size_of::<Decoded>();

#[derive(Debug, Clone, PartialEq)]
pub enum Decoded {
    Null,
    Json(serde_json::Value),
    Text(String),
    Binary(Vec<u8>),
    Failed { reason: String, raw: Vec<u8> },
}

impl Decoded {
    /// Text the filter searches in: `Null` is "null", JSON is compact,
    /// text is itself, binary and failed values are not searchable.
    pub fn search_text(&self) -> String {
        match self {
            Decoded::Null => "null".to_owned(),
            Decoded::Json(v) => v.to_string(),
            Decoded::Text(s) => s.clone(),
            Decoded::Binary(_) | Decoded::Failed { .. } => String::new(),
        }
    }

    /// Estimated memory footprint: payload length (compact serialization
    /// for JSON) plus the size of the enum itself.
    pub fn approx_bytes(&self) -> usize {
        let payload = match self {
            Decoded::Null => 0,
            Decoded::Json(v) => v.to_string().len(),
            Decoded::Text(s) => s.len(),
            Decoded::Binary(b) => b.len(),
            Decoded::Failed { reason, raw } => reason.len() + raw.len(),
        };
        ENUM_OVERHEAD + payload
    }
}

/// Detects the kind of a raw value: JSON (top-level object or array only),
/// UTF-8 text, or binary.
pub fn decode_auto(bytes: Option<&[u8]>) -> Decoded {
    let Some(bytes) = bytes else {
        return Decoded::Null;
    };
    let Ok(text) = std::str::from_utf8(bytes) else {
        return Decoded::Binary(bytes.to_vec());
    };
    match serde_json::from_str::<serde_json::Value>(text) {
        Ok(v @ (serde_json::Value::Object(_) | serde_json::Value::Array(_))) => Decoded::Json(v),
        _ => Decoded::Text(text.to_owned()),
    }
}

/// Case-insensitive substring match over the key and the decoded value.
/// An empty filter matches everything.
pub fn matches_filter(filter: &str, key: Option<&[u8]>, value: &Decoded) -> bool {
    if filter.is_empty() {
        return true;
    }
    let needle = filter.to_lowercase();
    if let Some(key) = key
        && String::from_utf8_lossy(key)
            .to_lowercase()
            .contains(&needle)
    {
        return true;
    }
    value.search_text().to_lowercase().contains(&needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_detects_kinds() {
        assert_eq!(decode_auto(None), Decoded::Null);
        assert_eq!(
            decode_auto(Some(br#"{"id":17}"#)),
            Decoded::Json(serde_json::json!({"id":17}))
        );
        assert_eq!(
            decode_auto(Some(b"[1,2]")),
            Decoded::Json(serde_json::json!([1, 2]))
        );
        assert_eq!(decode_auto(Some(b"hello")), Decoded::Text("hello".into()));
        assert_eq!(decode_auto(Some(b"42")), Decoded::Text("42".into())); // bare scalar is text
        assert_eq!(decode_auto(Some(b"")), Decoded::Text(String::new()));
        assert_eq!(
            decode_auto(Some(&[0xff, 0x00, 0x01])),
            Decoded::Binary(vec![0xff, 0x00, 0x01])
        );
    }

    #[test]
    fn filter_is_case_insensitive_over_key_and_value() {
        let v = Decoded::Json(serde_json::json!({"status":"STATUS_PAID"}));
        assert!(matches_filter("status_paid", None, &v));
        assert!(matches_filter("USER", Some(b"user-17"), &Decoded::Null));
        assert!(matches_filter(
            "привет",
            None,
            &Decoded::Text("ПРИВЕТ, мир".into())
        ));
        assert!(!matches_filter("zzz", Some(b"user-17"), &v));
        assert!(!matches_filter("ff", None, &Decoded::Binary(vec![0xff])));
        assert!(matches_filter("", None, &Decoded::Null));
    }

    #[test]
    fn approx_bytes_tracks_payload_size() {
        let base = Decoded::Null.approx_bytes();
        assert!(base > 0);
        assert_eq!(Decoded::Text("abcd".into()).approx_bytes(), base + 4);
        assert_eq!(Decoded::Binary(vec![0; 10]).approx_bytes(), base + 10);
        assert_eq!(
            Decoded::Failed {
                reason: "ab".into(),
                raw: vec![0; 3]
            }
            .approx_bytes(),
            base + 5
        );
        assert_eq!(
            Decoded::Json(serde_json::json!({"a":1})).approx_bytes(),
            base + 7
        ); // {"a":1}
    }
}
