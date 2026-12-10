//! The published list of versions and the check for a newer one. It only
//! reads that list: nothing is downloaded or installed, the app links to the
//! release page instead.

use std::fmt;
use std::time::Duration;

use serde::Deserialize;
use ureq::tls::{RootCerts, TlsConfig, TlsProvider};

use crate::text;

/// What went wrong, in words.
pub type Result<T> = std::result::Result<T, String>;

/// The list of versions, built from CHANGELOG.md at each release.
pub const VERSIONS_URL: &str = "https://mnem0c0der.github.io/kafka-explorer/versions.json";
const RELEASE_PAGE: &str = "https://github.com/mnem0c0der/kafka-explorer/releases/tag/v";
const TIMEOUT: Duration = Duration::from_secs(10);
/// Far above the real list (a few KB): a limit on what a wrong answer may take.
const MAX_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version {
    major: u32,
    minor: u32,
    patch: u32,
}

impl Version {
    /// `major.minor.patch`; anything else (a pre-release, say) is `None`.
    pub fn parse(text: &str) -> Option<Version> {
        let mut parts = text.split('.').map(|p| {
            p.bytes()
                .all(|b| b.is_ascii_digit())
                .then(|| p.parse().ok())
                .flatten()
        });
        let version = Version {
            major: parts.next()??,
            minor: parts.next()??,
            patch: parts.next()??,
        };
        parts.next().is_none().then_some(version)
    }

    /// The version's page. Built here rather than taken from the list, so the
    /// list cannot send the user anywhere else.
    pub fn release_page(&self) -> String {
        format!("{RELEASE_PAGE}{self}")
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

/// A published version and what changed in it.
#[derive(Debug, Clone, PartialEq)]
pub struct Release {
    pub version: Version,
    /// `YYYY-MM-DD`, as published; only shown.
    pub date: String,
    pub sections: Vec<Section>,
}

/// "Added", "Fixed" and so on, with their items.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Section {
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub items: Vec<String>,
}

#[derive(Deserialize)]
struct List {
    versions: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    version: String,
    #[serde(default)]
    date: String,
    #[serde(default)]
    sections: Vec<Section>,
}

/// The versions in the list newer than `current`, the newest first. Entries
/// whose version is not `x.y.z` are skipped.
pub fn newer_than(current: Version, json: &str) -> Result<Vec<Release>> {
    let list: List = serde_json::from_str(json).map_err(text::versions_unreadable)?;
    let mut newer: Vec<Release> = list
        .versions
        .into_iter()
        .filter_map(|e| {
            Some(Release {
                version: Version::parse(&e.version)?,
                date: e.date,
                sections: e.sections,
            })
        })
        .filter(|r| r.version > current)
        .collect();
    newer.sort_by_key(|r| std::cmp::Reverse(r.version));
    newer.dedup_by_key(|r| r.version);
    Ok(newer)
}

/// Downloads the list at `url` and picks the versions newer than `current`.
/// Runs on a thread of its own, which does not hold up closing the app.
pub async fn check(url: String, current: Version) -> Result<Vec<Release>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = tx.send(download(&url).and_then(|json| newer_than(current, &json)));
    });
    rx.await.unwrap_or_else(|e| Err(e.to_string()))
}

fn download(url: &str) -> Result<String> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(TIMEOUT))
        .user_agent("kafka-explorer")
        // Plain HTTP only when the address asks for it (a local test server).
        .https_only(url.starts_with("https:"))
        .tls_config(
            TlsConfig::builder()
                .provider(TlsProvider::NativeTls)
                .root_certs(RootCerts::PlatformVerifier)
                .build(),
        )
        .build()
        .into();
    let mut response = agent.get(url).call().map_err(reason)?;
    response
        .body_mut()
        .with_config()
        .limit(MAX_BYTES)
        .read_to_string()
        .map_err(reason)
}

fn reason(error: ureq::Error) -> String {
    match error {
        // Without ureq's own "io: " in front.
        ureq::Error::Io(e) => e.to_string(),
        e => e.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    fn v(text: &str) -> Version {
        Version::parse(text).unwrap()
    }

    const LIST: &str = r#"{"versions":[
        {"version":"1.2.0","date":"2026-12-20","sections":[{"title":"Added","items":["A","B"]}]},
        {"version":"1.10.0","date":"2026-12-30"},
        {"version":"2.0.0-beta","date":"2027-01-01"},
        {"version":"1.1.2","date":"2026-12-10","extra":true}
    ],"generated":"x"}"#;

    /// Answers one request with `response` and returns its address.
    fn serve(response: String) -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/versions.json", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let _ = s.read(&mut [0; 4096]);
            let _ = s.write_all(response.as_bytes());
        });
        url
    }

    fn ok(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    #[test]
    fn versions_compare_by_number() {
        assert!(v("1.10.0") > v("1.9.9"));
        assert!(v("2.0.0") > v("1.99.99"));
        assert_eq!(v("1.2.3").to_string(), "1.2.3");
        for bad in [
            "",
            "1",
            "1.2",
            "1.2.3.4",
            "v1.2.3",
            "1.2.3-rc1",
            "1.+2.3",
            "1..3",
        ] {
            assert_eq!(Version::parse(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn only_newer_versions_the_newest_first() {
        let newer = newer_than(v("1.1.2"), LIST).unwrap();
        let versions: Vec<String> = newer.iter().map(|r| r.version.to_string()).collect();
        assert_eq!(versions, ["1.10.0", "1.2.0"]);
        assert_eq!(newer[1].date, "2026-12-20");
        assert_eq!(newer[1].sections[0].title, "Added");
        assert_eq!(newer[1].sections[0].items, ["A", "B"]);
        assert!(newer_than(v("1.10.0"), LIST).unwrap().is_empty());
        assert!(newer_than(v("3.0.0"), LIST).unwrap().is_empty());
    }

    #[test]
    fn a_wrong_list_is_an_error() {
        for bad in ["", "<html></html>", "[]", r#"{"versions":1}"#] {
            assert!(newer_than(v("1.0.0"), bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_release_page_is_on_github() {
        assert_eq!(
            v("1.2.0").release_page(),
            "https://github.com/mnem0c0der/kafka-explorer/releases/tag/v1.2.0"
        );
    }

    #[tokio::test]
    async fn checks_a_published_list() {
        let newer = check(serve(ok(LIST)), v("1.1.2")).await.unwrap();
        assert_eq!(newer.len(), 2);
    }

    #[tokio::test]
    async fn a_failed_request_is_an_error() {
        let missing = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        assert!(check(serve(missing.into()), v("1.0.0")).await.is_err());
        let huge = ok(&" ".repeat(MAX_BYTES as usize + 1));
        assert!(check(serve(huge), v("1.0.0")).await.is_err());
        // Nothing listens on the port of a closed socket.
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", free.local_addr().unwrap());
        drop(free);
        assert!(check(url, v("1.0.0")).await.is_err());
    }

    /// Needs the network: `cargo test -p kafka-explorer-core https -- --ignored`.
    #[test]
    #[ignore = "needs the network"]
    fn https_works_with_the_system_certificates() {
        assert!(download("https://github.com/robots.txt").is_ok());
        assert!(download("https://self-signed.badssl.com/").is_err());
    }
}
