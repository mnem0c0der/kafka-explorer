use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::text;

/// librdkafka keys that a profile may not override through `extra`.
/// Passwords are among them: `extra` is written to the settings file in plain text.
pub const FORBIDDEN_EXTRA: [&str; 7] = [
    "group.id",
    "enable.auto.commit",
    "enable.auto.offset.store",
    "bootstrap.servers",
    "sasl.password",
    "ssl.key.password",
    "ssl.keystore.password",
];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Security {
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

impl Security {
    fn protocol(&self) -> &'static str {
        match self {
            Security::Plaintext => "plaintext",
            Security::Ssl => "ssl",
            Security::SaslPlaintext => "sasl_plaintext",
            Security::SaslSsl => "sasl_ssl",
        }
    }

    fn uses_sasl(&self) -> bool {
        matches!(self, Security::SaslPlaintext | Security::SaslSsl)
    }

    fn uses_ssl(&self) -> bool {
        matches!(self, Security::Ssl | Security::SaslSsl)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SaslMechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

impl SaslMechanism {
    fn as_config(&self) -> &'static str {
        match self {
            SaslMechanism::Plain => "PLAIN",
            SaslMechanism::ScramSha256 => "SCRAM-SHA-256",
            SaslMechanism::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

/// Choice of the value decoder for a topic. In TOML: `orders = "Auto"` or
/// `orders = { Protobuf = { message_type = "shop.v1.Order" } }`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub enum DecoderChoice {
    #[default]
    Auto,
    Protobuf {
        message_type: String,
    },
    ProtobufRaw,
}

/// A connection profile. The password is deliberately not stored here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Profile {
    pub name: String,
    pub bootstrap_servers: String,
    pub security: Security,
    #[serde(default)]
    pub sasl_mechanism: Option<SaslMechanism>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub ca_file: Option<PathBuf>,
    #[serde(default)]
    pub extra: BTreeMap<String, String>,
    #[serde(default)]
    pub topic_decoders: BTreeMap<String, DecoderChoice>,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Settings {
    #[serde(default)]
    pub proto_dirs: Vec<PathBuf>,
    #[serde(default)]
    pub profiles: Vec<Profile>,
    /// Width of the app's left column as the user last dragged it; `None` until then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sidebar_width: Option<f32>,
    /// Widths of the message table's columns as the user last dragged them,
    /// left to right without "Value"; `None` until then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_widths: Option<Vec<f32>>,
    /// `false` turns off the check for a new version at start; `None` (the
    /// default) and `true` leave it on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_for_updates: Option<bool>,
    /// The newest version whose notice the user has closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dismissed_update: Option<String>,
}

fn config_err(detail: impl Into<String>) -> Error {
    Error::Config {
        detail: detail.into(),
    }
}

impl Settings {
    /// `<config dir>/kafka-explorer/settings.toml`.
    pub fn default_path() -> Result<PathBuf> {
        let dirs =
            directories::BaseDirs::new().ok_or_else(|| config_err(text::SETTINGS_DIR_UNKNOWN))?;
        Ok(dirs
            .config_dir()
            .join("kafka-explorer")
            .join("settings.toml"))
    }

    /// No file means default settings. A corrupted file is left unchanged.
    pub fn load(path: &Path) -> Result<Settings> {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Settings::default()),
            Err(e) => {
                return Err(config_err(text::settings_read_failed(path, e)));
            }
        };
        toml::from_str(&text).map_err(|e| config_err(text::settings_corrupt(path, e)))
    }

    /// Writes to a temporary file next to the target, then renames.
    pub fn save(&self, path: &Path) -> Result<()> {
        let text = toml::to_string_pretty(self)
            .map_err(|e| config_err(text::settings_serialize_failed(e)))?;
        let io_err = |e: std::io::Error| config_err(text::settings_write_failed(path, e));
        let dir = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        std::fs::create_dir_all(dir).map_err(io_err)?;
        let mut tmp_name = path
            .file_name()
            .ok_or_else(|| config_err(text::SETTINGS_PATH_INVALID))?
            .to_os_string();
        tmp_name.push(".tmp");
        let tmp = dir.join(tmp_name);
        std::fs::write(&tmp, text).map_err(io_err)?;
        std::fs::rename(&tmp, path).map_err(|e| {
            let _ = std::fs::remove_file(&tmp);
            io_err(e)
        })
    }
}

impl Profile {
    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            return Err(config_err(text::PROFILE_NAME_EMPTY));
        }
        if self.bootstrap_servers.trim().is_empty() {
            return Err(config_err(text::PROFILE_BROKERS_EMPTY));
        }
        for key in FORBIDDEN_EXTRA {
            if self.extra.contains_key(key) {
                return Err(config_err(text::extra_key_forbidden(key)));
            }
        }
        if self.security.uses_sasl() {
            if self.sasl_mechanism.is_none() {
                return Err(config_err(text::PROFILE_SASL_MECHANISM_MISSING));
            }
            if self.username.as_deref().is_none_or(|u| u.is_empty()) {
                return Err(config_err(text::PROFILE_USERNAME_MISSING));
            }
        }
        Ok(())
    }

    /// Client configuration. The password is taken from the secret store by the calling code.
    pub fn client_config(&self, password: Option<&str>) -> Result<rdkafka::ClientConfig> {
        self.validate()?;
        let mut c = rdkafka::ClientConfig::new();
        c.set("bootstrap.servers", self.bootstrap_servers.trim());
        c.set("client.id", "kafka-explorer");
        c.set("socket.timeout.ms", "10000");
        c.set("security.protocol", self.security.protocol());
        if self.security.uses_sasl() {
            // validate() guarantees a mechanism and a username.
            if let Some(m) = &self.sasl_mechanism {
                c.set("sasl.mechanism", m.as_config());
            }
            if let Some(u) = &self.username {
                c.set("sasl.username", u);
            }
            let password = password.ok_or_else(|| config_err(text::PROFILE_PASSWORD_MISSING))?;
            c.set("sasl.password", password);
        }
        if self.security.uses_ssl()
            && let Some(ca) = &self.ca_file
        {
            c.set("ssl.ca.location", ca.to_string_lossy());
        }
        for (k, v) in &self.extra {
            c.set(k, v);
        }
        c.set("enable.auto.commit", "false");
        c.set("enable.auto.offset.store", "false");
        Ok(c)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Profile {
        Profile {
            name: "local".into(),
            bootstrap_servers: "localhost:9092".into(),
            security: Security::Plaintext,
            sasl_mechanism: None,
            username: None,
            ca_file: None,
            extra: BTreeMap::new(),
            topic_decoders: BTreeMap::new(),
        }
    }

    #[test]
    fn settings_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("s.toml");
        let mut prof = sample();
        prof.topic_decoders.insert(
            "orders".into(),
            DecoderChoice::Protobuf {
                message_type: "shop.v1.Order".into(),
            },
        );
        prof.topic_decoders
            .insert("raw".into(), DecoderChoice::ProtobufRaw);
        prof.topic_decoders
            .insert("auto".into(), DecoderChoice::Auto);
        let s = Settings {
            proto_dirs: vec!["/tmp/proto".into()],
            profiles: vec![prof],
            sidebar_width: Some(312.0),
            column_widths: Some(vec![48.0, 84.0, 200.0, 150.0, 72.0]),
            check_for_updates: Some(false),
            dismissed_update: Some("1.2.0".into()),
        };
        s.save(&p).unwrap();
        assert_eq!(Settings::load(&p).unwrap(), s);
    }

    #[test]
    fn save_creates_parent_dirs_and_leaves_no_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("nested").join("s.toml");
        Settings::default().save(&p).unwrap();
        let names: Vec<_> = std::fs::read_dir(p.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from("s.toml")]);
    }

    #[test]
    fn missing_file_is_default() {
        assert_eq!(
            Settings::load(Path::new("/nonexistent/s.toml")).unwrap(),
            Settings::default()
        );
    }

    #[test]
    fn corrupted_file_is_error_and_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("s.toml");
        std::fs::write(&p, "profiles = [[[").unwrap();
        assert!(matches!(Settings::load(&p), Err(Error::Config { .. })));
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "profiles = [[[");
    }

    #[test]
    fn plaintext_config() {
        let c = sample().client_config(None).unwrap();
        assert_eq!(c.get("bootstrap.servers"), Some("localhost:9092"));
        assert_eq!(c.get("security.protocol"), Some("plaintext"));
        assert_eq!(c.get("enable.auto.commit"), Some("false"));
        assert_eq!(c.get("enable.auto.offset.store"), Some("false"));
    }

    #[test]
    fn sasl_ssl_config() {
        let mut p = sample();
        p.security = Security::SaslSsl;
        p.sasl_mechanism = Some(SaslMechanism::ScramSha512);
        p.username = Some("u".into());
        p.ca_file = Some("/etc/ca.pem".into());
        let c = p.client_config(Some("pw")).unwrap();
        assert_eq!(c.get("security.protocol"), Some("sasl_ssl"));
        assert_eq!(c.get("sasl.mechanism"), Some("SCRAM-SHA-512"));
        assert_eq!(c.get("sasl.username"), Some("u"));
        assert_eq!(c.get("sasl.password"), Some("pw"));
        assert_eq!(c.get("ssl.ca.location"), Some("/etc/ca.pem"));
    }

    #[test]
    fn sasl_without_password_is_config_error() {
        let mut p = sample();
        p.security = Security::SaslPlaintext;
        p.sasl_mechanism = Some(SaslMechanism::Plain);
        p.username = Some("u".into());
        assert!(matches!(p.client_config(None), Err(Error::Config { .. })));
    }

    #[test]
    fn extra_is_applied_but_forbidden_keys_rejected() {
        let mut p = sample();
        p.extra.insert("socket.timeout.ms".into(), "5000".into());
        assert_eq!(
            p.client_config(None).unwrap().get("socket.timeout.ms"),
            Some("5000")
        );
        for k in ["sasl.password", "ssl.key.password", "ssl.keystore.password"] {
            assert!(FORBIDDEN_EXTRA.contains(&k), "{k}");
        }
        for k in FORBIDDEN_EXTRA {
            let mut p = sample();
            p.extra.insert(k.into(), "x".into());
            assert!(matches!(p.validate(), Err(Error::Config { .. })), "{k}");
        }
    }

    #[test]
    fn validate_rejects_empty_name_and_servers() {
        let mut p = sample();
        p.name = " ".into();
        assert!(p.validate().is_err());
        let mut p = sample();
        p.bootstrap_servers = "".into();
        assert!(p.validate().is_err());
    }
}
