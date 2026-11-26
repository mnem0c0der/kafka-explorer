//! Pages of the detail text: the whole text of a tab is shown a page at a
//! time, so a value of any size is readable to its end and the editor never
//! lays out more than one page. Turning to page `n` formats the text only up
//! to the end of that page; earlier pages are skipped, never kept.

use std::io::{self, Write};

use kafka_explorer_core::Decoded;

use crate::{format, strings};

/// The smallest page: room for any one character.
const MIN_PAGE_BYTES: usize = 4;
/// Longest header name shown, in characters; longer names are cut.
const HEADER_NAME_CHARS: usize = 256;

/// One page of a tab's text.
#[derive(Debug, Clone, PartialEq)]
pub struct Page {
    pub text: String,
    /// Another page follows this one.
    pub has_more: bool,
}

/// What a page is cut from: the value, the key or the headers of a record.
pub enum PageSource<'a> {
    Value(&'a Decoded),
    Key(Option<&'a [u8]>),
    Headers(&'a [(String, Vec<u8>)]),
}

/// Page `index` (from zero) of the tab's text; costs no more than formatting
/// the text up to the end of that page.
///
/// A page holds at most `page_bytes` bytes and never splits a character.
/// Text pages end after a line break when one falls in the second half of the
/// page, and follow each other without a gap. A hex dump is paged in whole
/// lines, worked out from the byte offset; the line break between two pages
/// is not part of either.
pub fn page(source: &PageSource<'_>, index: usize, page_bytes: usize) -> Page {
    let size = page_bytes.max(MIN_PAGE_BYTES);
    match source {
        PageSource::Value(Decoded::Binary(bytes)) => dump_page("", bytes, index, size),
        PageSource::Value(Decoded::Failed { reason, raw }) => {
            dump_page(&format!("{reason}\n\n"), raw, index, size)
        }
        PageSource::Value(value) => {
            let mut w = PageWriter::new(index, size);
            // An error only says the page is complete.
            let _ = match value {
                Decoded::Json(v) => format::write_json_pretty(v, &mut w),
                Decoded::Text(s) => w.write_all(s.as_bytes()),
                _ => w.write_all(format::detail_text(value).as_bytes()),
            };
            w.finish()
        }
        PageSource::Key(key) => {
            let mut w = PageWriter::new(index, size);
            let _ = write_key(&mut w, *key);
            w.finish()
        }
        PageSource::Headers(headers) => {
            let mut w = PageWriter::new(index, size);
            let _ = write_headers(&mut w, headers);
            w.finish()
        }
    }
}

/// The whole headers text, as `page` cuts it into pages (for «Копировать целиком»).
pub fn headers_text(headers: &[(String, Vec<u8>)]) -> String {
    let mut out = Vec::new();
    let _ = write_headers(&mut out, headers);
    String::from_utf8(out).unwrap_or_default()
}

/// The column titles above the headers text, aligned with it.
pub fn headers_title(headers: &[(String, Vec<u8>)]) -> String {
    let width = header_name_width(headers);
    format!(
        "{:<width$}  {}",
        strings::HEADER_NAME,
        strings::HEADER_VALUE
    )
}

/// Width of the name column of the headers table, in characters.
fn header_name_width(headers: &[(String, Vec<u8>)]) -> usize {
    headers
        .iter()
        .map(|(k, _)| k.chars().count().min(HEADER_NAME_CHARS))
        .chain(std::iter::once(strings::HEADER_NAME.chars().count()))
        .max()
        .unwrap_or(0)
}

/// Headers as two aligned columns, name then value (as the key is shown),
/// one header a line.
fn write_headers<W: Write>(w: &mut W, headers: &[(String, Vec<u8>)]) -> io::Result<()> {
    let width = header_name_width(headers);
    for (i, (name, value)) in headers.iter().enumerate() {
        if i > 0 {
            w.write_all(b"\n")?;
        }
        let shown: String = name.chars().take(HEADER_NAME_CHARS).collect();
        write!(w, "{shown:<width$}  ")?;
        write_key(w, Some(value))?;
    }
    Ok(())
}

/// A key (or header value) as `format::key_text_capped` shows it whole:
/// `null`, the UTF-8 text, or `0x` and the hex of every byte.
fn write_key<W: Write>(w: &mut W, key: Option<&[u8]>) -> io::Result<()> {
    match key {
        None => w.write_all(strings::NULL_VALUE.as_bytes()),
        Some(bytes) => match std::str::from_utf8(bytes) {
            Ok(text) => w.write_all(text.as_bytes()),
            Err(_) => {
                w.write_all(b"0x")?;
                format::write_hex(w, bytes)
            }
        },
    }
}

/// Where a page of `buf` (longer than `size`) ends: after the last line break
/// in its second half, else at the last character boundary within `size`.
fn cut_point(buf: &[u8], size: usize) -> usize {
    let window = &buf[..size];
    if let Some(p) = window.iter().rposition(|&b| b == b'\n')
        && p + 1 >= size / 2
    {
        return p + 1;
    }
    let continuation = |b: u8| b & 0xC0 == 0x80;
    let mut cut = size;
    while cut > 0 && continuation(buf[cut]) {
        cut -= 1;
    }
    if cut == 0 {
        // Unreachable for valid UTF-8 with `size >= MIN_PAGE_BYTES`; never cut nothing.
        cut = 1;
        while cut < buf.len() && continuation(buf[cut]) {
            cut += 1;
        }
    }
    cut
}

/// Takes a text as it is written, keeps only the page being filled, and
/// refuses more once page `target` is complete, which stops the writing.
struct PageWriter {
    target: usize,
    size: usize,
    /// The number of the page in `buf`.
    page: usize,
    /// The page being filled; at most `size + 1` bytes, so a full page is
    /// known to have a successor.
    buf: Vec<u8>,
    found: Option<Vec<u8>>,
}

impl PageWriter {
    fn new(target: usize, size: usize) -> PageWriter {
        PageWriter {
            target,
            size,
            page: 0,
            buf: Vec::with_capacity(size + 1),
            found: None,
        }
    }

    fn finish(self) -> Page {
        let text = |bytes: Vec<u8>| {
            String::from_utf8(bytes)
                .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into())
        };
        match self.found {
            Some(page) => Page {
                text: text(page),
                has_more: true,
            },
            None if self.page == self.target => Page {
                text: text(self.buf),
                has_more: false,
            },
            None => Page {
                text: String::new(),
                has_more: false,
            },
        }
    }
}

impl Write for PageWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.found.is_some() {
            return Err(io::Error::other("page complete"));
        }
        let take = (self.size + 1 - self.buf.len()).min(data.len());
        self.buf.extend_from_slice(&data[..take]);
        if self.buf.len() > self.size {
            let cut = cut_point(&self.buf, self.size);
            if self.page == self.target {
                self.found = Some(self.buf[..cut].to_vec());
            } else {
                self.buf.drain(..cut);
                self.page += 1;
            }
        }
        Ok(take)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Page `index` of `head` followed by the hex dump of `bytes`: `head` is paged
/// as text, its last page takes as many dump lines as fit, then come pages of
/// whole dump lines, found from the byte offset.
fn dump_page(head: &str, bytes: &[u8], index: usize, size: usize) -> Page {
    let total = bytes.len().div_ceil(16);
    // `n` lines and the breaks between them take `n * 78 - 1` bytes.
    let per_page = ((size + 1) / format::HEX_LINE_BYTES).max(1);
    let mut start = 0;
    let mut k = 0;
    while head.len() - start > size {
        let cut = cut_point(&head.as_bytes()[start..], size);
        if k == index {
            return Page {
                text: head[start..start + cut].to_string(),
                has_more: true,
            };
        }
        start += cut;
        k += 1;
    }
    let rest = &head[start..];
    let first = if rest.is_empty() {
        per_page
    } else {
        (size - rest.len() + 1) / format::HEX_LINE_BYTES
    };
    if index == k {
        return Page {
            text: format!("{rest}{}", format::hex_lines(bytes, 0, first)),
            has_more: first < total,
        };
    }
    let line = (index - k - 1)
        .saturating_mul(per_page)
        .saturating_add(first);
    if line >= total {
        return Page {
            text: String::new(),
            has_more: false,
        };
    }
    Page {
        text: format::hex_lines(bytes, line, per_page),
        has_more: line + per_page < total,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_explorer_core::Decoded;

    #[test]
    fn text_pages_cover_the_whole_value_without_gaps() {
        let text: String = (0..20_000).map(|i| format!("строка {i}\n")).collect();
        let d = Decoded::Text(text.clone());
        let mut out = String::new();
        let mut i = 0;
        loop {
            let p = page(&PageSource::Value(&d), i, 64 * 1024);
            out.push_str(&p.text);
            if !p.has_more {
                break;
            }
            i += 1;
        }
        assert_eq!(out, text);
        assert!(i >= 2);
    }

    #[test]
    fn json_pages_concatenate_to_the_pretty_text() {
        let v = serde_json::json!(
            (0..30_000)
                .map(|i| serde_json::json!({ "i": i }))
                .collect::<Vec<_>>()
        );
        let d = Decoded::Json(v.clone());
        let mut out = String::new();
        let mut i = 0;
        loop {
            let p = page(&PageSource::Value(&d), i, 64 * 1024);
            assert!(p.text.len() <= 64 * 1024);
            out.push_str(&p.text);
            if !p.has_more {
                break;
            }
            i += 1;
        }
        assert_eq!(out, serde_json::to_string_pretty(&v).unwrap());
    }

    #[test]
    fn binary_pages_are_whole_hex_dump_lines() {
        let d = Decoded::Binary(vec![0xAB; 100_000]);
        let p0 = page(&PageSource::Value(&d), 0, 64 * 1024);
        assert!(p0.has_more && p0.text.ends_with('|') && p0.text.starts_with("00000000  "));
        let p1 = page(&PageSource::Value(&d), 1, 64 * 1024);
        assert!(!p1.text.starts_with("00000000"));
    }

    #[test]
    fn small_value_is_a_single_page_and_out_of_range_is_empty() {
        let d = Decoded::Text("hi".into());
        let p = page(&PageSource::Value(&d), 0, 64 * 1024);
        assert_eq!((p.text.as_str(), p.has_more), ("hi", false));
        let q = page(&PageSource::Value(&d), 9, 64 * 1024);
        assert_eq!((q.text.as_str(), q.has_more), ("", false));
    }

    #[test]
    fn key_and_headers_are_paged_too() {
        let key = vec![b'k'; 200_000];
        let p = page(&PageSource::Key(Some(&key)), 0, 64 * 1024);
        assert!(p.has_more && p.text.len() <= 64 * 1024);
        let headers = vec![("h".to_string(), vec![b'v'; 200_000])];
        assert!(page(&PageSource::Headers(&headers), 0, 64 * 1024).has_more);
    }

    #[test]
    fn page_never_splits_a_character() {
        let d = Decoded::Text("я".repeat(100_000));
        for i in 0..4 {
            let p = page(&PageSource::Value(&d), i, 64 * 1024);
            assert!(p.text.chars().all(|c| c == 'я'));
        }
    }

    /// All pages of `source`, in order.
    fn pages(source: &PageSource<'_>, size: usize) -> Vec<Page> {
        let mut out = Vec::new();
        loop {
            let p = page(source, out.len(), size);
            let more = p.has_more;
            out.push(p);
            if !more {
                return out;
            }
        }
    }

    // Was `format::capped_detail_is_bounded_and_flags_truncation` (v1 cut the
    // text at the cap): every value kind gives at most one page, and says
    // when more follows.
    #[test]
    fn pages_are_bounded_and_say_when_more_follows() {
        let small = Decoded::Json(serde_json::json!({"a": 1}));
        assert_eq!(
            page(&PageSource::Value(&small), 0, 1024),
            Page {
                text: crate::format::detail_text(&small),
                has_more: false
            }
        );
        let big: Vec<i64> = (0..2_000_000).collect();
        // Built before the clock starts: only the paging is timed.
        let value = Decoded::Json(serde_json::json!({ "k": big }));
        let started = std::time::Instant::now();
        let p = page(&PageSource::Value(&value), 0, 1000);
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        assert!(
            p.has_more && p.text.len() <= 1000 && p.text.starts_with("{\n  \"k\": ["),
            "{}",
            p.text
        );
        let p = page(
            &PageSource::Value(&Decoded::Binary(vec![0xab; 5_000_000])),
            0,
            1000,
        );
        assert!(p.has_more && p.text.len() <= 1000 && p.text.starts_with("00000000  ab ab"));
        let p = page(&PageSource::Value(&Decoded::Binary(vec![1, 2])), 0, 1000);
        assert_eq!(
            (p.text, p.has_more),
            (crate::format::hex_dump(&[1, 2]), false)
        );
        let p = page(&PageSource::Value(&Decoded::Text("привет".into())), 0, 5);
        assert_eq!((p.text.as_str(), p.has_more), ("пр", true));
        let failed = Decoded::Failed {
            reason: "bad".into(),
            raw: vec![0; 100_000],
        };
        let p = page(&PageSource::Value(&failed), 0, 500);
        assert!(p.has_more && p.text.starts_with("bad\n\n00000000") && p.text.len() <= 500);
    }

    #[test]
    fn a_far_page_is_found_without_keeping_the_earlier_ones() {
        let big: Vec<i64> = (0..2_000_000).collect();
        let v = Decoded::Json(serde_json::json!({ "k": big }));
        let full = crate::format::detail_text(&v);
        let p = page(&PageSource::Value(&v), 100, 64 * 1024);
        assert!(p.has_more && !p.text.is_empty() && p.text.len() <= 64 * 1024);
        assert!(full.contains(&p.text));
    }

    #[test]
    fn deep_json_is_paged_without_recursion() {
        let mut v = serde_json::json!(1);
        let n = 5_000;
        for _ in 0..n {
            v = serde_json::Value::Array(vec![v]);
        }
        let mut expected: Vec<String> = (0..n).map(|i| format!("{}[", "  ".repeat(i))).collect();
        expected.push(format!("{}1", "  ".repeat(n)));
        expected.extend((0..n).rev().map(|i| format!("{}]", "  ".repeat(i))));
        let expected = expected.join("\n");
        let d = Decoded::Json(v);
        // The text is about 50 MB of indentation: the first pages, then the whole.
        let size = 64 * 1024;
        let first = page(&PageSource::Value(&d), 0, size);
        let second = page(&PageSource::Value(&d), 1, size);
        assert!(first.has_more && second.has_more);
        assert_eq!(
            format!("{}{}", first.text, second.text),
            expected[..first.text.len() + second.text.len()]
        );
        assert_eq!(crate::format::detail_text(&d), expected);
    }

    #[test]
    fn dump_pages_are_whole_lines_that_continue_each_other() {
        let raw: Vec<u8> = (0..10_000u32).map(|i| i as u8).collect();
        let full = crate::format::hex_dump(&raw);
        let all = pages(&PageSource::Value(&Decoded::Binary(raw.clone())), 1000);
        assert!(all.len() > 2 && all.iter().all(|p| p.text.len() <= 1000));
        let joined: Vec<&str> = all.iter().map(|p| p.text.as_str()).collect();
        assert_eq!(joined.join("\n"), full);
        let failed = Decoded::Failed {
            reason: "причина".into(),
            raw,
        };
        let all = pages(&PageSource::Value(&failed), 1000);
        let joined: Vec<&str> = all.iter().map(|p| p.text.as_str()).collect();
        assert_eq!(joined.join("\n"), crate::format::detail_text(&failed));
        let empty = Decoded::Binary(vec![]);
        assert_eq!(pages(&PageSource::Value(&empty), 1000).len(), 1);
    }

    #[test]
    fn key_and_header_pages_are_their_whole_text() {
        let headers = vec![
            ("a".to_string(), b"1".to_vec()),
            ("длинное-имя".to_string(), vec![0xff; 3_000]),
            ("c".to_string(), "x".repeat(5_000).into_bytes()),
        ];
        let text: String = pages(&PageSource::Headers(&headers), 1000)
            .into_iter()
            .map(|p| p.text)
            .collect();
        assert_eq!(text, headers_text(&headers));
        assert!(
            text.starts_with("a            1\nдлинное-имя  0xffff"),
            "{}",
            &text[..40]
        );
        let key = vec![0xfe_u8; 3_000];
        let text: String = pages(&PageSource::Key(Some(&key)), 1000)
            .into_iter()
            .map(|p| p.text)
            .collect();
        assert_eq!(
            text,
            crate::format::key_text_capped(Some(&key), usize::MAX).0
        );
        assert_eq!(page(&PageSource::Key(None), 0, 1000).text, "null");
    }

    /// Pages `source` to its end: every page but the last is non-empty, and
    /// the pages joined give the whole text.
    fn assert_pages_cover(source: &PageSource<'_>, size: usize) -> String {
        let all = pages(source, size);
        for (i, p) in all.iter().enumerate() {
            assert!(p.text.len() <= size, "page {i}: {} bytes", p.text.len());
            if i + 1 < all.len() {
                assert!(!p.text.is_empty(), "page {i} of {} is empty", all.len());
            }
        }
        assert!(all.len() > 2, "{} pages", all.len());
        all.into_iter().map(|p| p.text).collect()
    }

    #[test]
    fn a_text_ending_exactly_on_a_page_boundary_has_no_empty_page_after_it() {
        let size = 1000;
        for len in [size, 2 * size] {
            let text = "x".repeat(len);
            let all = pages(&PageSource::Value(&Decoded::Text(text.clone())), size);
            assert_eq!(all.len(), len / size, "{len} bytes");
            assert!(all.iter().all(|p| p.text.len() == size), "{len} bytes");
            assert!(!all.last().unwrap().has_more);
            assert_eq!(all.concat_text(), text);
        }
        // Cyrillic: two bytes a character, the page still full to its last byte.
        let text = "я".repeat(size / 2);
        let p = page(&PageSource::Value(&Decoded::Text(text.clone())), 0, size);
        assert_eq!((p.text, p.has_more), (text, false));
    }

    #[test]
    fn json_ending_exactly_on_a_page_boundary_has_no_empty_page_after_it() {
        let size = 1000;
        for pages_n in [1, 2] {
            // A JSON string prints as its text in quotes: exactly `pages_n` pages.
            let v = serde_json::json!("x".repeat(pages_n * size - 2));
            let pretty = serde_json::to_string_pretty(&v).unwrap();
            assert_eq!(pretty.len(), pages_n * size);
            let all = pages(&PageSource::Value(&Decoded::Json(v)), size);
            assert_eq!(all.len(), pages_n);
            assert!(!all.last().unwrap().has_more);
            assert_eq!(all.concat_text(), pretty);
        }
    }

    trait ConcatText {
        fn concat_text(&self) -> String;
    }

    impl ConcatText for Vec<Page> {
        fn concat_text(&self) -> String {
            self.iter().map(|p| p.text.as_str()).collect()
        }
    }

    #[test]
    fn json_of_many_small_objects_with_cyrillic_is_paged_to_its_end() {
        let rows: Vec<_> = (0..15_000)
            .map(|n| serde_json::json!({"n": n, "text": format!("строка {n}")}))
            .collect();
        let v = serde_json::json!({"id": 1, "rows": rows});
        let d = Decoded::Json(v.clone());
        let text = assert_pages_cover(&PageSource::Value(&d), 64 * 1024);
        assert_eq!(text, serde_json::to_string_pretty(&v).unwrap());
    }

    #[test]
    fn mixed_text_key_and_header_are_paged_to_their_end() {
        let text: String = (0..30_000)
            .map(|i| {
                if i % 3 == 0 {
                    format!("line {i}\n")
                } else {
                    format!("строка {i} ёж\n")
                }
            })
            .collect();
        let d = Decoded::Text(text.clone());
        assert_eq!(assert_pages_cover(&PageSource::Value(&d), 64 * 1024), text);
        let key = text.clone().into_bytes();
        assert_eq!(
            assert_pages_cover(&PageSource::Key(Some(&key)), 64 * 1024),
            text
        );
        let headers = vec![("имя".to_string(), key)];
        assert_eq!(
            assert_pages_cover(&PageSource::Headers(&headers), 64 * 1024),
            headers_text(&headers)
        );
    }
}
