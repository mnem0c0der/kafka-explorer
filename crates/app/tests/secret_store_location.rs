//! Guard: the password store is called only from `src/state/secrets.rs`,
//! whose operations run on the store's own worker thread. A store call anywhere else
//! (in `update` above all) could freeze the window behind a keychain dialog.

use std::fs;
use std::path::{Path, PathBuf};

/// Non-test code of a file: everything before the first `#[cfg(test)]`
/// line, with `//` comments removed.
fn code(src: &str) -> String {
    src.lines()
        .take_while(|l| !l.trim_start().starts_with("#[cfg(test)]"))
        .map(|l| match l.find("//") {
            Some(i) => &l[..i],
            None => l,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// What counts as reaching the store: a method of the app's `secrets`
/// field, a `SecretStore` method by path, or `run_secret_op`, which the
/// worker thread calls.
fn store_calls(code: &str) -> Vec<(usize, String)> {
    const PATTERNS: [&str; 3] = ["secrets.", "SecretStore::", "run_secret_op("];
    code.lines()
        .enumerate()
        .filter(|(_, l)| PATTERNS.iter().any(|p| l.contains(p)))
        .map(|(i, l)| (i + 1, l.trim().to_string()))
        .collect()
}

fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            collect(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn detector_sees_calls_and_skips_comments_and_tests() {
    assert_eq!(store_calls(&code("let x = self.secrets.get(&n);")).len(), 1);
    assert_eq!(store_calls(&code("SecretStore::set(&*s, a, b)")).len(), 1);
    assert_eq!(store_calls(&code("run_secret_op(&*s, &op)")).len(), 1);
    assert!(
        store_calls(&code(
            "// self.secrets.get(n)\npub secrets: Arc<dyn SecretStore>,"
        ))
        .is_empty()
    );
    assert!(
        store_calls(&code(
            "fn f() {}\n#[cfg(test)]\nmod t { fn g() { a.secrets.set(1); } }"
        ))
        .is_empty()
    );
}

#[test]
fn password_store_is_reached_only_from_state_secrets() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let allowed = root.join("state").join("secrets.rs");
    let mut files = Vec::new();
    collect(&root, &mut files);
    files.sort();
    let mut offenders = Vec::new();
    for file in files.into_iter().filter(|f| *f != allowed) {
        let src = fs::read_to_string(&file).unwrap();
        for (line, text) in store_calls(&code(&src)) {
            offenders.push(format!("{}:{line}: {text}", file.display()));
        }
    }
    assert!(
        offenders.is_empty(),
        "password store reached outside state/secrets.rs:\n{}",
        offenders.join("\n")
    );
}
