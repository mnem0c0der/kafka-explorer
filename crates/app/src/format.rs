//! Pure text formatting for the message table and the detail view.

use chrono::{Local, NaiveDateTime, TimeZone};
use kafka_explorer_core::Decoded;

use crate::strings;
use std::fmt::Write as _;
use std::io;

const HEX: &[u8; 16] = b"0123456789abcdef";
/// Latest timestamp rendered (end of year 9999, UTC); anything beyond is shown as "—".
const MAX_TIMESTAMP_MS: i64 = 253_402_300_799_999;

fn push_hex(out: &mut String, byte: u8) {
    out.push(HEX[usize::from(byte >> 4)] as char);
    out.push(HEX[usize::from(byte & 0x0f)] as char);
}

/// Bytes of one hex-dump line and its newline: 8-digit offset, two spaces,
/// bytes padded to 47 columns, two spaces, `|ascii|` (77), then `\n`.
pub const HEX_LINE_BYTES: usize = 78;

/// 16 bytes per line: 8-digit hex offset, two spaces, bytes padded to 47 columns, two spaces, `|ascii|`.
pub fn hex_dump(bytes: &[u8]) -> String {
    hex_lines(bytes, 0, usize::MAX)
}

/// Lines `first..first + count` of `hex_dump(bytes)`, joined by `\n`, with
/// their offsets counted from the start of `bytes`. Only those lines are formatted.
pub fn hex_lines(bytes: &[u8], first: usize, count: usize) -> String {
    let start = first.saturating_mul(16).min(bytes.len());
    let end = first
        .saturating_add(count)
        .saturating_mul(16)
        .min(bytes.len());
    let shown = &bytes[start..end];
    let mut out = String::with_capacity(shown.len().div_ceil(16) * HEX_LINE_BYTES);
    for (i, chunk) in shown.chunks(16).enumerate() {
        if i > 0 {
            out.push('\n');
        }
        let _ = write!(out, "{:08x}  ", start + i * 16);
        let line_start = out.len();
        for (j, &b) in chunk.iter().enumerate() {
            if j > 0 {
                out.push(' ');
            }
            push_hex(&mut out, b);
        }
        while out.len() - line_start < 47 {
            out.push(' ');
        }
        out.push_str("  |");
        out.extend(chunk.iter().map(|&b| {
            if (0x20..0x7f).contains(&b) {
                b as char
            } else {
                '.'
            }
        }));
        out.push('|');
    }
    out
}

/// Writes `bytes` as lowercase hex digits, a chunk at a time, so a writer
/// that stops early stops the formatting too.
pub fn write_hex<W: io::Write>(w: &mut W, bytes: &[u8]) -> io::Result<()> {
    let mut buf = [0u8; 512];
    for chunk in bytes.chunks(buf.len() / 2) {
        for (i, &b) in chunk.iter().enumerate() {
            buf[2 * i] = HEX[usize::from(b >> 4)];
            buf[2 * i + 1] = HEX[usize::from(b & 0x0f)];
        }
        w.write_all(&buf[..chunk.len() * 2])?;
    }
    Ok(())
}

/// Writes `value` exactly as `serde_json::to_writer_pretty` does, but without
/// recursion: a value nested thousands of levels deep cannot overflow the stack.
/// Scalars go through serde_json itself (they do not nest).
pub fn write_json_pretty<W: io::Write>(value: &serde_json::Value, w: &mut W) -> io::Result<()> {
    use serde_json::Value;
    enum Open<'a> {
        Array(std::slice::Iter<'a, Value>),
        Object(serde_json::map::Iter<'a>),
    }
    fn indent<W: io::Write>(w: &mut W, depth: usize) -> io::Result<()> {
        for _ in 0..depth {
            w.write_all(b"  ")?;
        }
        Ok(())
    }
    // Writes a value or opens it; `Some` is a container whose items follow.
    fn start<'a, W: io::Write>(v: &'a Value, w: &mut W) -> io::Result<Option<Open<'a>>> {
        match v {
            Value::Array(a) if !a.is_empty() => {
                w.write_all(b"[")?;
                Ok(Some(Open::Array(a.iter())))
            }
            Value::Object(m) if !m.is_empty() => {
                w.write_all(b"{")?;
                Ok(Some(Open::Object(m.iter())))
            }
            Value::Array(_) => w.write_all(b"[]").map(|()| None),
            Value::Object(_) => w.write_all(b"{}").map(|()| None),
            scalar => serde_json::to_writer(&mut *w, scalar)
                .map(|()| None)
                .map_err(io::Error::other),
        }
    }
    // Each open container with whether an item of it was written already.
    let mut stack: Vec<(Open<'_>, bool)> = Vec::new();
    if let Some(open) = start(value, w)? {
        stack.push((open, false));
    }
    loop {
        let depth = stack.len();
        let Some((open, any)) = stack.last_mut() else {
            break;
        };
        let next = match open {
            Open::Array(items) => items.next().map(|v| (None, v)),
            Open::Object(entries) => entries.next().map(|(k, v)| (Some(k), v)),
        };
        let Some((key, item)) = next else {
            let closing: &[u8] = match open {
                Open::Array(_) => b"]",
                Open::Object(_) => b"}",
            };
            stack.pop();
            w.write_all(b"\n")?;
            indent(w, depth - 1)?;
            w.write_all(closing)?;
            continue;
        };
        w.write_all(if *any { b",\n" } else { b"\n" })?;
        *any = true;
        indent(w, depth)?;
        if let Some(key) = key {
            serde_json::to_writer(&mut *w, key).map_err(io::Error::other)?;
            w.write_all(b": ")?;
        }
        if let Some(open) = start(item, w)? {
            stack.push((open, false));
        }
    }
    Ok(())
}

/// Collapses whitespace/control runs into one space, trims, and cuts to `max_chars`
/// characters followed by '…'. `more` says the input was already cut by the caller.
fn collapse_truncate(chars: impl Iterator<Item = char>, max_chars: usize, more: bool) -> String {
    let mut out = String::new();
    let mut count = 0usize;
    let mut pending_space = false;
    let mut truncated = more;
    for c in chars {
        if c.is_whitespace() || c.is_control() {
            pending_space = count > 0;
            continue;
        }
        let needed = if pending_space { 2 } else { 1 };
        if count + needed > max_chars {
            truncated = true;
            break;
        }
        if pending_space {
            out.push(' ');
            count += 1;
            pending_space = false;
        }
        out.push(c);
        count += 1;
    }
    if truncated {
        out.push('…');
    }
    out
}

/// Writer that keeps at most `limit` bytes and fails once more is written.
struct Bounded {
    buf: Vec<u8>,
    limit: usize,
    overflow: bool,
}

impl io::Write for Bounded {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let room = self.limit - self.buf.len();
        let take = room.min(data.len());
        self.buf.extend_from_slice(&data[..take]);
        if take < data.len() {
            self.overflow = true;
            return Err(io::Error::other("preview limit reached"));
        }
        Ok(take)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// One-line preview of a value, at most `max_chars` characters plus a trailing '…' when cut.
pub fn preview(value: &Decoded, max_chars: usize) -> String {
    match value {
        Decoded::Null => strings::NULL_VALUE.to_string(),
        Decoded::Text(s) => collapse_truncate(s.chars(), max_chars, false),
        Decoded::Json(v) => {
            // Compact JSON has no raw whitespace outside strings, and a char is at most 4 bytes,
            // so this many bytes always cover max_chars + 1 characters when the document is longer.
            let mut w = Bounded {
                buf: Vec::new(),
                limit: max_chars.saturating_mul(4).saturating_add(4),
                overflow: false,
            };
            let _ = serde_json::to_writer(&mut w, v);
            let valid = match std::str::from_utf8(&w.buf) {
                Ok(s) => s,
                Err(e) => std::str::from_utf8(&w.buf[..e.valid_up_to()]).unwrap_or(""),
            };
            collapse_truncate(valid.chars(), max_chars, w.overflow)
        }
        Decoded::Binary(bytes) => {
            // Each byte renders as 3 characters ("xx "), so this many bytes cover max_chars + 1.
            let take = (max_chars / 3).saturating_add(2).min(bytes.len());
            let mut s = String::with_capacity(take * 3);
            for (i, &b) in bytes[..take].iter().enumerate() {
                if i > 0 {
                    s.push(' ');
                }
                push_hex(&mut s, b);
            }
            collapse_truncate(s.chars(), max_chars, take < bytes.len())
        }
        Decoded::Failed { reason, .. } => collapse_truncate(
            format!("{} {reason}", strings::DECODE_FAILED_MARK).chars(),
            max_chars,
            false,
        ),
    }
}

/// Key as text — `null`, the UTF-8 string, or `0x` + hex for non-UTF-8 bytes —
/// of at most `max_chars` characters, and whether it was cut.
/// Only a prefix of the bytes is looked at, so the cost does not grow with
/// the key: a key whose prefix is valid UTF-8 is shown as text (even if a
/// later byte is not), any other key as `0x` + hex of its first bytes.
pub fn key_text_capped(key: Option<&[u8]>, max_chars: usize) -> (String, bool) {
    let Some(bytes) = key else {
        return (strings::NULL_VALUE.to_string(), false);
    };
    // max_chars + 1 characters fit in this many bytes when the key is text.
    let take = max_chars
        .saturating_add(1)
        .saturating_mul(4)
        .min(bytes.len());
    let prefix = &bytes[..take];
    let text = match std::str::from_utf8(prefix) {
        Ok(s) => Some(s),
        // Only the last character was split by the prefix cut.
        Err(e) if e.error_len().is_none() && take < bytes.len() => {
            std::str::from_utf8(&prefix[..e.valid_up_to()]).ok()
        }
        Err(_) => None,
    };
    match text {
        Some(s) => {
            let mut chars = s.char_indices();
            match chars.nth(max_chars) {
                Some((end, _)) => (s[..end].to_string(), true),
                None => (s.to_string(), take < bytes.len()),
            }
        }
        None => {
            let shown = (max_chars.saturating_sub(2) / 2).min(bytes.len());
            let mut out = String::with_capacity(2 + shown * 2);
            out.push_str("0x");
            for &b in &bytes[..shown] {
                push_hex(&mut out, b);
            }
            (out, shown < bytes.len())
        }
    }
}

/// One-line key for the message table: at most `max_chars` characters plus '…'.
pub fn key_preview(key: Option<&[u8]>, max_chars: usize) -> String {
    let (mut text, cut) = key_text_capped(key, max_chars);
    if cut {
        text.push('…');
    }
    text
}

/// Full value text for the detail view.
pub fn detail_text(value: &Decoded) -> String {
    match value {
        Decoded::Null => strings::NULL_VALUE.to_string(),
        Decoded::Json(v) => {
            let mut out = Vec::new();
            let _ = write_json_pretty(v, &mut out);
            String::from_utf8(out).unwrap_or_default()
        }
        Decoded::Text(s) => s.clone(),
        Decoded::Binary(b) => hex_dump(b),
        Decoded::Failed { reason, raw } => format!("{reason}\n\n{}", hex_dump(raw)),
    }
}

/// Local time `YYYY-MM-DD HH:MM:SS.mmm`; `None`, negative or out-of-range values give "—".
pub fn timestamp(ms: Option<i64>) -> String {
    ms.filter(|ms| (0..=MAX_TIMESTAMP_MS).contains(ms))
        .and_then(|ms| Local.timestamp_millis_opt(ms).single())
        .map(|t| t.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
        .unwrap_or_else(|| strings::NO_VALUE.to_string())
}

/// Parses local `YYYY-MM-DD HH:MM[:SS]` into epoch milliseconds. For a local time that is
/// ambiguous (DST change) the earliest interpretation is used; a nonexistent one gives `None`.
pub fn parse_timestamp(text: &str) -> Option<i64> {
    let text = text.trim();
    let naive = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S")
        .or_else(|_| NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M"))
        .ok()?;
    Local
        .from_local_datetime(&naive)
        .earliest()
        .map(|t| t.timestamp_millis())
}

/// A whole number with a thin space (U+2009) between groups of three digits.
pub fn thousands(n: i64) -> String {
    let mut out = String::new();
    if n < 0 {
        out.push('-');
    }
    out.push_str(&thousands_unsigned(n.unsigned_abs()));
    out
}

/// As `thousands`, for a count that may exceed `i64::MAX` (a sum over partitions).
pub fn thousands_unsigned(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 * 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push('\u{2009}');
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_explorer_core::Decoded;

    #[test]
    fn hex_dump_lines() {
        assert_eq!(
            hex_dump(b"Hello"),
            format!("00000000  {:<47}  |Hello|", "48 65 6c 6c 6f")
        );
        let d = hex_dump(&[0u8; 17]);
        let lines: Vec<&str> = d.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[1].starts_with("00000010  00 "));
        assert!(lines[0].ends_with("|................|"));
        assert_eq!(hex_dump(&[]), "");
    }
    #[test]
    fn preview_is_single_line_and_truncated() {
        assert_eq!(preview(&Decoded::Null, 10), "null");
        assert_eq!(preview(&Decoded::Text("a\nb".into()), 10), "a b");
        assert_eq!(preview(&Decoded::Text("abcdefghijkl".into()), 5), "abcde…");
        assert_eq!(
            preview(&Decoded::Json(serde_json::json!({"id": 1})), 50),
            r#"{"id":1}"#
        );
        assert_eq!(preview(&Decoded::Binary(vec![1, 2]), 50), "01 02");
        assert!(
            preview(
                &Decoded::Failed {
                    reason: "bad".into(),
                    raw: vec![]
                },
                50
            )
            .starts_with("⚠ bad")
        );
    }
    #[test]
    fn preview_never_splits_characters_and_collapses_whitespace() {
        assert_eq!(preview(&Decoded::Text("café-world".into()), 6), "café-w…");
        assert_eq!(
            preview(&Decoded::Text("a \t\r\n\n b\u{0}c".into()), 20),
            "a b c"
        );
        assert_eq!(preview(&Decoded::Text("abc".into()), 3), "abc");
        assert_eq!(preview(&Decoded::Text("".into()), 3), "");
    }
    #[test]
    fn preview_json_is_bounded() {
        let big: Vec<i64> = (0..2_000_000).collect();
        let v = Decoded::Json(serde_json::json!({ "k": big }));
        let t = std::time::Instant::now();
        let p = preview(&v, 20);
        // Generous for an unoptimised build in a loaded parallel run; the whole
        // value would be 2 000 000 elements of work.
        assert!(t.elapsed().as_millis() < 5_000, "took {:?}", t.elapsed());
        assert_eq!(p.chars().count(), 21);
        assert!(p.starts_with(r#"{"k":[0,1,2,3,4,5,6"#), "{p}");
        assert!(p.ends_with('…'));
    }
    #[test]
    fn preview_binary_is_bounded_and_truncated() {
        let p = preview(&Decoded::Binary(vec![0xab; 5_000_000]), 8);
        assert_eq!(p, "ab ab ab…");
    }
    #[test]
    fn key_text_variants() {
        let full = |k| key_text_capped(k, 100);
        assert_eq!(full(None), ("null".to_string(), false));
        assert_eq!(full(Some(b"user-1")), ("user-1".to_string(), false));
        assert_eq!(full(Some(&[0xff, 0x01])), ("0xff01".to_string(), false));
    }
    #[test]
    fn detail_pretty_json() {
        assert_eq!(
            detail_text(&Decoded::Json(serde_json::json!({"a": 1}))),
            "{\n  \"a\": 1\n}"
        );
    }
    #[test]
    fn json_writer_matches_serde_pretty() {
        let v: serde_json::Value = serde_json::from_str(
            r#"{"z": [], "a": {}, "s": "é\"\n\u0001", "n": [1, -2.5, 1e300, true, null,
               {"x": [[], [{}], {"y": [1]}]}], "e": {"k": {"k": "v"}}}"#,
        )
        .unwrap();
        for v in [
            v,
            serde_json::json!(1),
            serde_json::json!([]),
            serde_json::json!("x"),
        ] {
            let mut out = Vec::new();
            write_json_pretty(&v, &mut out).unwrap();
            assert_eq!(
                String::from_utf8(out).unwrap(),
                serde_json::to_string_pretty(&v).unwrap()
            );
        }
    }
    #[test]
    fn hex_lines_keep_their_offsets() {
        let bytes: Vec<u8> = (0..64).collect();
        let full = hex_dump(&bytes);
        let lines: Vec<&str> = full.lines().collect();
        assert_eq!(hex_lines(&bytes, 1, 2), lines[1..3].join("\n"));
        assert!(hex_lines(&bytes, 3, 9).starts_with("00000030  30 31"));
        assert_eq!(hex_lines(&bytes, 4, 1), "");
        assert_eq!(lines[0].len() + 1, HEX_LINE_BYTES);
    }
    #[test]
    fn detail_other_variants() {
        assert_eq!(detail_text(&Decoded::Null), "null");
        assert_eq!(detail_text(&Decoded::Text("x\ny".into())), "x\ny");
        assert_eq!(detail_text(&Decoded::Binary(vec![1])), hex_dump(&[1]));
        let d = detail_text(&Decoded::Failed {
            reason: "bad".into(),
            raw: vec![65],
        });
        assert_eq!(d, format!("bad\n\n{}", hex_dump(&[65])));
    }
    #[test]
    fn key_preview_is_bounded() {
        assert_eq!(key_preview(None, 10), "null");
        assert_eq!(key_preview(Some(b"user-1"), 10), "user-1");
        assert_eq!(key_preview(Some("clé-1234".as_bytes()), 4), "clé-…");
        assert_eq!(key_preview(Some(&[0xff, 0x01]), 10), "0xff01");
        assert_eq!(key_preview(Some(&[0xff; 10]), 8), "0xffffff…");
        assert_eq!(
            key_text_capped(Some(&[0xff; 3]), 8),
            ("0xffffff".to_string(), false)
        );
        let big = vec![0xab_u8; 5_000_000];
        let t = std::time::Instant::now();
        let p = key_preview(Some(&big), 64);
        assert!(t.elapsed().as_millis() < 500, "took {:?}", t.elapsed());
        assert_eq!(p.chars().count(), 65);
        assert!(p.starts_with("0xabab") && p.ends_with('…'));
        let text = "a".repeat(5_000_000);
        let t = std::time::Instant::now();
        let (p, cut) = key_text_capped(Some(text.as_bytes()), 64 * 1024);
        assert!(t.elapsed().as_millis() < 500, "took {:?}", t.elapsed());
        assert!(cut && p.len() == 64 * 1024);
    }

    #[test]
    fn json_keeps_source_key_order() {
        let v: serde_json::Value = serde_json::from_str(r#"{"z":1,"a":2}"#).unwrap();
        assert_eq!(preview(&Decoded::Json(v), 50), r#"{"z":1,"a":2}"#);
    }
    #[test]
    fn timestamp_roundtrip() {
        let ms = parse_timestamp("2026-11-26 10:00:00").unwrap();
        assert_eq!(timestamp(Some(ms)), "2026-11-26 10:00:00.000");
        assert_eq!(parse_timestamp("2026-11-26 10:00"), Some(ms));
        assert_eq!(parse_timestamp("yesterday"), None);
        assert_eq!(timestamp(None), "—");
    }
    #[test]
    fn timestamp_out_of_range_and_negative() {
        assert_eq!(timestamp(Some(-1)), "—");
        assert_eq!(timestamp(Some(i64::MAX)), "—");
        assert_eq!(timestamp(Some(i64::MIN)), "—");
        assert_eq!(parse_timestamp(""), None);
        assert_eq!(parse_timestamp("2026-13-40 10:00"), None);
    }
    #[test]
    fn thousands_groups_digits_with_thin_spaces() {
        assert_eq!(thousands(0), "0");
        assert_eq!(thousands(999), "999");
        assert_eq!(thousands(1000), "1\u{2009}000");
        assert_eq!(thousands(1234567), "1\u{2009}234\u{2009}567");
        assert_eq!(thousands(-12345), "-12\u{2009}345");
        assert_eq!(
            thousands(i64::MIN),
            "-9\u{2009}223\u{2009}372\u{2009}036\u{2009}854\u{2009}775\u{2009}808"
        );
        assert_eq!(thousands_unsigned(0), "0");
        assert_eq!(
            thousands_unsigned(u64::MAX),
            "18\u{2009}446\u{2009}744\u{2009}073\u{2009}709\u{2009}551\u{2009}615"
        );
    }
}
