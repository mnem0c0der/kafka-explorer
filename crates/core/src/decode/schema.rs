//! Protobuf schemas loaded from `.proto` files at runtime, and the decoder
//! that turns message bytes into a JSON tree with field names.

use std::path::{Path, PathBuf};

use miette::Diagnostic;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, SerializeOptions};

use super::{Decoded, decode_auto, decode_raw};
use crate::{DecoderChoice, Error, Result};

/// All message types known from the user's `.proto` files. Cloning is cheap:
/// the pool is reference-counted inside `prost-reflect`.
#[derive(Debug, Clone)]
pub struct SchemaSet {
    pool: DescriptorPool,
}

impl SchemaSet {
    pub fn empty() -> SchemaSet {
        SchemaSet {
            pool: DescriptorPool::new(),
        }
    }

    /// Compiles every `*.proto` under `dirs` (recursively). The directories
    /// are the import roots, so `import "shop/money.proto"` resolves from them.
    pub fn load(dirs: &[PathBuf]) -> Result<SchemaSet> {
        let mut names = Vec::new();
        for dir in dirs {
            if !dir.is_dir() {
                return Err(schema_error(
                    None,
                    None,
                    format!("Папка не найдена: {}", dir.display()),
                ));
            }
            collect_protos(dir, dir, &mut names)?;
        }
        if names.is_empty() {
            return Ok(SchemaSet::empty());
        }
        names.sort();
        names.dedup();

        let mut compiler = protox::Compiler::new(dirs).map_err(|e| compile_error(&e, dirs))?;
        compiler.include_imports(true);
        compiler
            .open_files(&names)
            .map_err(|e| compile_error(&e, dirs))?;
        Ok(SchemaSet {
            pool: compiler.descriptor_pool(),
        })
    }

    /// Like `load`, but a folder or file that fails does not take the rest
    /// with it: what compiles is kept and every failure is returned. A file
    /// fails with its imports (an import nobody added, a syntax error, a type
    /// defined twice).
    pub fn load_lenient(dirs: &[PathBuf]) -> (SchemaSet, Vec<Error>) {
        let mut failures = Vec::new();
        let mut roots = Vec::new();
        let mut names = Vec::new();
        for dir in dirs {
            if !dir.is_dir() {
                failures.push(schema_error(
                    None,
                    None,
                    format!("Папка не найдена: {}", dir.display()),
                ));
                continue;
            }
            let mut found = Vec::new();
            match collect_protos(dir, dir, &mut found) {
                Ok(()) => {
                    roots.push(dir.clone());
                    names.extend(found);
                }
                Err(e) => failures.push(e),
            }
        }
        if names.is_empty() {
            return (SchemaSet::empty(), failures);
        }
        names.sort();
        names.dedup();

        let mut compiler = match protox::Compiler::new(&roots) {
            Ok(c) => c,
            Err(e) => {
                failures.push(compile_error(&e, &roots));
                return (SchemaSet::empty(), failures);
            }
        };
        compiler.include_imports(true);
        // One file at a time on one compiler: a file that fails adds nothing
        // to the pool (protox adds a file only after its imports, and the
        // pool rolls back a failed addition), the files before and after it stay.
        for name in &names {
            if let Err(e) = compiler.open_file(name) {
                failures.push(compile_error(&e, &roots));
            }
        }
        let set = SchemaSet {
            pool: compiler.descriptor_pool(),
        };
        (set, failures)
    }

    /// Full names of user message types, sorted; `google.protobuf.*` and
    /// synthetic map-entry types are left out.
    pub fn message_types(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .pool
            .all_messages()
            .filter(|m| !m.is_map_entry() && !m.full_name().starts_with("google.protobuf."))
            .map(|m| m.full_name().to_owned())
            .collect();
        names.sort();
        names
    }

    pub fn decoder_for(&self, choice: &DecoderChoice) -> Result<Decoder> {
        match choice {
            DecoderChoice::Auto => Ok(Decoder::Auto),
            DecoderChoice::ProtobufRaw => Ok(Decoder::ProtobufRaw),
            DecoderChoice::Protobuf { message_type } => self
                .pool
                .get_message_by_name(message_type)
                .map(Decoder::Protobuf)
                .ok_or_else(|| Error::NotFound {
                    what: format!("тип сообщения {message_type}"),
                }),
        }
    }
}

#[derive(Debug, Clone)]
pub enum Decoder {
    Auto,
    Protobuf(MessageDescriptor),
    ProtobufRaw,
}

impl Decoder {
    pub fn decode(&self, bytes: Option<&[u8]>) -> Decoded {
        let Some(data) = bytes else {
            return Decoded::Null;
        };
        match self {
            Decoder::Auto => decode_auto(bytes),
            Decoder::ProtobufRaw => decode_raw(data),
            Decoder::Protobuf(desc) => decode_message(desc, data),
        }
    }
}

fn decode_message(desc: &MessageDescriptor, data: &[u8]) -> Decoded {
    let failed = |cause: &dyn std::fmt::Display| Decoded::Failed {
        reason: format!("Не удалось декодировать как {}: {cause}", desc.full_name()),
        raw: data.to_vec(),
    };
    let message = match DynamicMessage::decode(desc.clone(), data) {
        Ok(m) => m,
        Err(e) => return failed(&e),
    };
    let options = SerializeOptions::new()
        .use_proto_field_name(true)
        .stringify_64_bit_integers(false)
        .skip_default_fields(false);
    match message.serialize_with_options(serde_json::value::Serializer, &options) {
        Ok(value) => Decoded::Json(value),
        Err(e) => failed(&e),
    }
}

fn schema_error(file: Option<PathBuf>, line: Option<u32>, detail: String) -> Error {
    Error::Schema { file, line, detail }
}

/// Collects `*.proto` paths under `dir` as names relative to `root`
/// (with `/` separators), which is how protox names files.
fn collect_protos(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<()> {
    let io_err = |e: std::io::Error| {
        schema_error(
            Some(dir.to_owned()),
            None,
            format!("Не удалось прочитать папку: {e}"),
        )
    };
    for entry in std::fs::read_dir(dir).map_err(io_err)? {
        let path = entry.map_err(io_err)?.path();
        if path.is_dir() {
            collect_protos(root, &path, out)?;
        } else if path.extension().is_some_and(|e| e == "proto") {
            let rel = path.strip_prefix(root).unwrap_or(&path);
            let name: Vec<_> = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect();
            out.push(name.join("/"));
        }
    }
    Ok(())
}

/// Maps a protox error to `Error::Schema`: the file is resolved against the
/// include directories, the line comes from the first label's span.
fn compile_error(err: &protox::Error, dirs: &[PathBuf]) -> Error {
    let file = err.file().map(|name| {
        dirs.iter()
            .map(|d| d.join(name))
            .find(|p| p.exists())
            .unwrap_or_else(|| PathBuf::from(name))
    });
    let line = err
        .labels()
        .and_then(|mut labels| labels.next())
        .and_then(|label| {
            let contents = err.source_code()?.read_span(label.inner(), 0, 0).ok()?;
            u32::try_from(contents.line() + 1).ok()
        });
    schema_error(file, line, err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Decoded, DecoderChoice, Error};
    use prost_reflect::prost::Message;
    use std::path::Path;

    fn fixtures() -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
    }

    const ORDER: &str = r#"{"id":17,"customer":"user-17","status":"STATUS_PAID",
  "total":{"currency":"RUB","units":250},"created_at":"2026-11-26T10:00:00Z","blob":"AQI="}"#;

    fn order_bytes() -> Vec<u8> {
        let s = SchemaSet::load(&[fixtures().join("proto")]).unwrap();
        let desc = s.pool.get_message_by_name("shop.v1.Order").unwrap();
        let mut de = serde_json::Deserializer::from_str(ORDER);
        prost_reflect::DynamicMessage::deserialize(desc, &mut de)
            .unwrap()
            .encode_to_vec()
    }

    #[test]
    fn lists_message_types() {
        let s = SchemaSet::load(&[fixtures().join("proto")]).unwrap();
        assert_eq!(s.message_types(), vec!["shop.v1.Money", "shop.v1.Order"]);
    }
    #[test]
    fn decodes_with_proto_field_names() {
        let s = SchemaSet::load(&[fixtures().join("proto")]).unwrap();
        let d = s
            .decoder_for(&DecoderChoice::Protobuf {
                message_type: "shop.v1.Order".into(),
            })
            .unwrap();
        let expected: serde_json::Value = serde_json::from_str(ORDER).unwrap();
        assert_eq!(d.decode(Some(&order_bytes())), Decoded::Json(expected));
    }
    #[test]
    fn default_fields_are_shown() {
        let s = SchemaSet::load(&[fixtures().join("proto")]).unwrap();
        let d = s
            .decoder_for(&DecoderChoice::Protobuf {
                message_type: "shop.v1.Money".into(),
            })
            .unwrap();
        assert_eq!(
            d.decode(Some(&[])),
            Decoded::Json(serde_json::json!({"currency":"","units":0}))
        );
    }
    #[test]
    fn wrong_bytes_fail_per_message() {
        let s = SchemaSet::load(&[fixtures().join("proto")]).unwrap();
        let d = s
            .decoder_for(&DecoderChoice::Protobuf {
                message_type: "shop.v1.Order".into(),
            })
            .unwrap();
        assert!(
            matches!(d.decode(Some(b"not protobuf")), Decoded::Failed { raw, .. } if raw == b"not protobuf")
        );
        // The reason carries the decoder's cause after the type name.
        match d.decode(Some(b"not protobuf")) {
            Decoded::Failed { reason, .. } => {
                let prefix = "Не удалось декодировать как shop.v1.Order: ";
                assert!(
                    reason.starts_with(prefix) && reason.len() > prefix.len(),
                    "{reason}"
                );
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(d.decode(None), Decoded::Null);
    }
    #[test]
    fn unknown_type_is_not_found() {
        let s = SchemaSet::load(&[fixtures().join("proto")]).unwrap();
        assert!(matches!(
            s.decoder_for(&DecoderChoice::Protobuf {
                message_type: "nope.X".into()
            }),
            Err(Error::NotFound { .. })
        ));
    }
    #[test]
    fn broken_schema_reports_file_and_line() {
        match SchemaSet::load(&[fixtures().join("bad")]) {
            Err(Error::Schema {
                file: Some(f),
                line: Some(2),
                ..
            }) => assert!(f.ends_with("broken.proto")),
            other => panic!("{other:?}"),
        }
    }
    #[test]
    fn empty_and_missing_dirs() {
        assert!(SchemaSet::load(&[]).unwrap().message_types().is_empty());
        assert!(matches!(
            SchemaSet::load(&["/nonexistent/proto".into()]),
            Err(Error::Schema { .. })
        ));
    }
    #[test]
    fn lenient_load_keeps_what_compiles() {
        let t = tempfile::tempdir().unwrap();
        std::fs::write(
            t.path().join("good.proto"),
            "syntax = \"proto3\";\npackage ok;\nmessage Good { int32 a = 1; }\n",
        )
        .unwrap();
        std::fs::write(
            t.path().join("needs_api.proto"),
            "syntax = \"proto3\";\nimport \"google/api/annotations.proto\";\nmessage Api {}\n",
        )
        .unwrap();
        let (set, failures) = SchemaSet::load_lenient(&[t.path().into()]);
        assert_eq!(set.message_types(), vec!["ok.Good"]);
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(matches!(&failures[0], Error::Schema { .. }));

        // A syntax error, and the fixture tree next to it.
        let (set, failures) =
            SchemaSet::load_lenient(&[fixtures().join("proto"), fixtures().join("bad")]);
        assert_eq!(set.message_types(), vec!["shop.v1.Money", "shop.v1.Order"]);
        assert!(
            matches!(&failures[..], [Error::Schema { file: Some(f), line: Some(2), .. }] if f.ends_with("broken.proto")),
            "{failures:?}"
        );

        // A missing folder is a failure, the others still load.
        let (set, failures) =
            SchemaSet::load_lenient(&["/nonexistent/proto".into(), fixtures().join("proto")]);
        assert_eq!(set.message_types().len(), 2);
        assert_eq!(failures.len(), 1);

        let (set, failures) = SchemaSet::load_lenient(&[]);
        assert!(set.message_types().is_empty() && failures.is_empty());
    }

    // Extra: user-input edge cases.
    #[test]
    fn non_utf8_missing_import_and_duplicates_are_schema_errors() {
        let t = tempfile::tempdir().unwrap();
        std::fs::write(t.path().join("a.proto"), [0xff, 0xfe, 0x00]).unwrap();
        assert!(matches!(
            SchemaSet::load(&[t.path().into()]),
            Err(Error::Schema { .. })
        ));

        let t = tempfile::tempdir().unwrap();
        std::fs::write(
            t.path().join("a.proto"),
            "syntax = \"proto3\";\nimport \"nope.proto\";\n",
        )
        .unwrap();
        assert!(matches!(
            SchemaSet::load(&[t.path().into()]),
            Err(Error::Schema { .. })
        ));

        let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let src = "syntax = \"proto3\";\nmessage Dup { int32 a = 1; }\n";
        std::fs::write(d1.path().join("a.proto"), src).unwrap();
        std::fs::write(d2.path().join("b.proto"), src).unwrap();
        assert!(matches!(
            SchemaSet::load(&[d1.path().into(), d2.path().into()]),
            Err(Error::Schema { .. })
        ));
    }
}
