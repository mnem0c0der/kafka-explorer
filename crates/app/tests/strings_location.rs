//! Guard: the app's source stays English (no Cyrillic anywhere, comments and
//! tests included), and the user-visible literals "—", "null" and "⚠…" live
//! only in `src/strings.rs`.

use std::fs;
use std::path::Path;

/// String literals of non-test code: `(line, content)`. Comments, raw strings,
/// char literals and lifetimes are skipped correctly; scanning stops at the first
/// `#[cfg(test)]` line.
fn literals(src: &str) -> Vec<(usize, String)> {
    let cut = src
        .lines()
        .position(|l| l.trim_start().starts_with("#[cfg(test)]"));
    let src: String = match cut {
        Some(n) => src.lines().take(n).collect::<Vec<_>>().join("\n"),
        None => src.to_string(),
    };
    let c: Vec<char> = src.chars().collect();
    let (mut i, mut line) = (0, 1);
    let mut out = Vec::new();
    while i < c.len() {
        match c[i] {
            '\n' => {
                line += 1;
                i += 1;
            }
            '/' if c.get(i + 1) == Some(&'/') => {
                while i < c.len() && c[i] != '\n' {
                    i += 1;
                }
            }
            '/' if c.get(i + 1) == Some(&'*') => {
                let mut depth = 0;
                while i < c.len() {
                    if c[i] == '/' && c.get(i + 1) == Some(&'*') {
                        depth += 1;
                        i += 2;
                    } else if c[i] == '*' && c.get(i + 1) == Some(&'/') {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        if c[i] == '\n' {
                            line += 1;
                        }
                        i += 1;
                    }
                }
            }
            'r' | 'b'
                if raw_start(&c, i).is_some()
                    && (i == 0 || !(c[i - 1].is_alphanumeric() || c[i - 1] == '_')) =>
            {
                let (hashes, body) = raw_start(&c, i).unwrap();
                let start_line = line;
                i = body;
                let mut text = String::new();
                while i < c.len() {
                    if c[i] == '"' && (0..hashes).all(|k| c.get(i + 1 + k) == Some(&'#')) {
                        i += 1 + hashes;
                        break;
                    }
                    if c[i] == '\n' {
                        line += 1;
                    }
                    text.push(c[i]);
                    i += 1;
                }
                out.push((start_line, text));
            }
            '"' => {
                let start_line = line;
                i += 1;
                let mut text = String::new();
                while i < c.len() && c[i] != '"' {
                    if c[i] == '\\' {
                        i += 1;
                    }
                    if c[i] == '\n' {
                        line += 1;
                    }
                    text.push(c[i]);
                    i += 1;
                }
                i += 1;
                out.push((start_line, text));
            }
            '\'' => {
                // Char literal ('x', '\n', '\u{..}') or a lifetime ('a).
                if c.get(i + 1) == Some(&'\\') {
                    i += 2;
                    while i < c.len() && c[i] != '\'' {
                        i += 1;
                    }
                    i += 1;
                } else if c.get(i + 2) == Some(&'\'') {
                    i += 3;
                } else {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    out
}

/// `r"`, `r#"`, `br"` ...: returns (number of hashes, index after the opening quote).
fn raw_start(c: &[char], i: usize) -> Option<(usize, usize)> {
    let mut j = i;
    if c[j] == 'b' {
        j += 1;
    }
    if c.get(j) != Some(&'r') {
        return None;
    }
    j += 1;
    let mut hashes = 0;
    while c.get(j) == Some(&'#') {
        hashes += 1;
        j += 1;
    }
    (c.get(j) == Some(&'"')).then_some((hashes, j + 1))
}

fn is_cyrillic(ch: char) -> bool {
    ('\u{0400}'..='\u{04FF}').contains(&ch)
}

/// A user-visible literal: the "no value" dash, the `null` word
/// and a decode-failure mark. Decorative glyphs (arrows, separators, `×`) are not words.
fn is_visible(text: &str, file: &str) -> bool {
    // The JSON highlighter matches the grammar keyword `null`; it is not display text.
    let null_is_ui = file != "json_highlight.rs";
    text == "—" || (null_is_ui && text == "null") || text.starts_with('⚠')
}

fn scan(dir: &str, allowed: &[&str]) -> Vec<String> {
    let mut files = Vec::new();
    collect(Path::new(dir), &mut files);
    files.sort();
    let mut offenders = Vec::new();
    for file in files {
        let name = file.file_name().unwrap().to_string_lossy().to_string();
        if allowed.contains(&name.as_str()) {
            continue;
        }
        let src = fs::read_to_string(&file).unwrap();
        for (line, text) in literals(&src) {
            if is_visible(&text, &name) {
                offenders.push(format!("{}:{line}: {text}", file.display()));
            }
        }
    }
    offenders
}

fn collect(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            collect(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// Cyrillic characters built from escapes, so this file stays Cyrillic-free.
fn cyr(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            'a' => '\u{0430}',
            'b' => '\u{0431}',
            'c' => '\u{0441}',
            'k' => '\u{043A}',
            _ => c,
        })
        .collect()
}

#[test]
fn scanner_ignores_comments_raw_strings_and_lifetimes() {
    let (word, other) = (cyr("abc"), cyr("kab"));
    let src = format!(
        "// {word}\n/// doc {word}\nfn f<'a>(c: char) {{ let _ = '{other}'; let _ = r#\"raw \"{word}\"\"#; }}\n#[cfg(test)]\nmod t {{ const X: &str = \"{word}\"; }}\n"
    );
    let found: Vec<_> = literals(&src);
    // The raw string is a literal; nothing else is.
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].1.contains("raw"));
    assert!(literals(&format!("// \"{word}\"\nlet a = 1; /* \"{word}\" */")).is_empty());
    assert_eq!(literals(&format!("let a = \"a\\\"{other}\";")).len(), 1);
    assert!(is_visible("—", "a.rs") && is_visible("null", "a.rs") && is_visible("⚠ x", "a.rs"));
    assert!(!is_visible("▾", "a.rs") && !is_visible("null", "json_highlight.rs"));
    assert!(contains_cyrillic(&word) && !contains_cyrillic("café"));
}

fn contains_cyrillic(text: &str) -> bool {
    text.chars().any(is_cyrillic)
}

#[test]
fn sources_contain_no_cyrillic() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut files = Vec::new();
    for dir in ["src", "tests"] {
        collect(&Path::new(root).join(dir), &mut files);
    }
    files.sort();
    let mut offenders = Vec::new();
    for file in files {
        let src = fs::read_to_string(&file).unwrap();
        for (n, line) in src.lines().enumerate() {
            if contains_cyrillic(line) {
                offenders.push(format!("{}:{}: {}", file.display(), n + 1, line.trim()));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "Cyrillic in the sources (the codebase is English):\n{}",
        offenders.join("\n")
    );
}

#[test]
fn visible_literals_live_only_in_strings_rs() {
    let offenders = scan(concat!(env!("CARGO_MANIFEST_DIR"), "/src"), &["strings.rs"]);
    assert!(
        offenders.is_empty(),
        "literals outside strings.rs:\n{}",
        offenders.join("\n")
    );
}

#[test]
fn json_highlighter_does_not_depend_on_the_display_constant() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/src/view/json_highlight.rs");
    let src = fs::read_to_string(path).unwrap();
    assert!(
        !src.contains("NULL_VALUE"),
        "json_highlight.rs must not use strings::NULL_VALUE"
    );
    assert!(
        !src.contains("strings::"),
        "json_highlight.rs must not use display strings"
    );
}
