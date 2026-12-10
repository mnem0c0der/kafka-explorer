//! Every user-facing text of the core, in one place (the `text_location`
//! test keeps them here); a phrase with placeholders is a function that does
//! the formatting.

use std::fmt::Display;
use std::path::Path;

// Error categories: shown as "<category>: <detail>".
pub(crate) const ERR_CONNECT: &str = "Could not connect to the broker";
pub(crate) const ERR_AUTH: &str = "Authentication failed";
pub(crate) const ERR_TIMEOUT: &str = "Timed out";
pub(crate) const ERR_NOT_FOUND: &str = "Not found";
pub(crate) const ERR_SCHEMA: &str = "Schema error";
pub(crate) const ERR_CONFIG: &str = "Settings error";
pub(crate) const ERR_OTHER: &str = "Error";

/// "<category>: <detail>".
pub(crate) fn categorized(category: &str, detail: &str) -> String {
    format!("{category}: {detail}")
}

// Names of the operations that share a deadline.
pub(crate) const OP_METADATA: &str = "metadata";
pub(crate) const OP_COMMITTED_OFFSETS: &str = "committed offsets";
pub(crate) const OP_GROUP_LAG: &str = "group lag";
pub(crate) const OP_PARTITION_BOUNDS: &str = "partition bounds";
pub(crate) const OP_OFFSETS_FOR_TIME: &str = "offsets for time";
pub(crate) const OP_END_OFFSETS: &str = "end offsets";

pub(crate) const METADATA_CLIENT_TAKEN: &str =
    "the metadata client has already been handed over for disposal";

pub(crate) fn deadline_expired(what: &str, secs: u64) -> String {
    format!("{what}: no answer within {secs} s")
}

pub(crate) fn topic_named(topic: &str) -> String {
    format!("topic {topic}")
}

pub(crate) fn partition_of_topic(partition: impl Display, topic: &str) -> String {
    format!("partition {partition} of topic {topic}")
}

pub(crate) fn group_named(group: &str) -> String {
    format!("group {group}")
}

/// "<context>: <detail>": an error tied to a group, a partition and so on.
pub(crate) fn in_context(context: &str, detail: &str) -> String {
    format!("{context}: {detail}")
}

pub(crate) fn group_partition(group: &str, partition: impl Display, topic: &str) -> String {
    format!("group {group}, partition {partition} of topic {topic}")
}

pub(crate) fn group_name_invalid(group: &str) -> String {
    format!("invalid group name {group:?}: it contains a NUL character")
}

pub(crate) const ADMIN_REQUEST_NOT_CREATED: &str = "librdkafka could not create an admin request";

pub(crate) fn admin_timeout_rejected(detail: &str) -> String {
    format!("librdkafka rejected the admin request timeout: {detail}")
}

pub(crate) fn no_messages_for(secs: u64) -> String {
    format!("no messages for {secs} s")
}

pub(crate) fn last_error_suffix(err: impl Display) -> String {
    format!("; last error: {err}")
}

// Settings file.
pub(crate) const SETTINGS_DIR_UNKNOWN: &str = "could not determine the settings folder";
pub(crate) const SETTINGS_PATH_INVALID: &str = "invalid settings file path";
pub(crate) const PROFILE_NAME_EMPTY: &str = "the profile has no name";
pub(crate) const PROFILE_BROKERS_EMPTY: &str = "no bootstrap servers given";
pub(crate) const PROFILE_SASL_MECHANISM_MISSING: &str = "no SASL mechanism selected";
pub(crate) const PROFILE_USERNAME_MISSING: &str = "no username given";
pub(crate) const PROFILE_PASSWORD_MISSING: &str = "no password given";

pub(crate) fn settings_read_failed(path: &Path, err: impl Display) -> String {
    format!("could not read {}: {err}", path.display())
}

pub(crate) fn settings_corrupt(path: &Path, err: impl Display) -> String {
    format!("{} is damaged: {err}", path.display())
}

pub(crate) fn settings_serialize_failed(err: impl Display) -> String {
    format!("could not serialize the settings: {err}")
}

pub(crate) fn settings_write_failed(path: &Path, err: impl Display) -> String {
    format!("could not write {}: {err}", path.display())
}

pub(crate) fn extra_key_forbidden(key: &str) -> String {
    format!("{key} cannot be set in the extra properties")
}

// Secret store.
pub(crate) const KEYRING_BAD_ENCODING: &str = "the keychain value is not UTF-8";
pub(crate) const KEYRING_AMBIGUOUS: &str = "several matching entries found";
pub(crate) const KEYRING_PROBE_MISMATCH: &str =
    "the keychain did not return the value written to it";

pub(crate) fn keyring_failed(detail: &str) -> String {
    format!("keychain: {detail}")
}

// Decoding and schemas.
pub(crate) const BAD_PROTOBUF_WIRE: &str = "Invalid Protobuf data";

pub(crate) fn dir_not_found(dir: &Path) -> String {
    format!("Folder not found: {}", dir.display())
}

pub(crate) fn dir_read_failed(err: impl Display) -> String {
    format!("Could not read the folder: {err}")
}

pub(crate) fn message_type_named(message_type: &str) -> String {
    format!("message type {message_type}")
}

pub(crate) fn decode_as_failed(type_name: &str, cause: &dyn Display) -> String {
    format!("Could not decode as {type_name}: {cause}")
}

pub(crate) fn versions_unreadable(detail: impl Display) -> String {
    format!("the list of versions cannot be read: {detail}")
}
