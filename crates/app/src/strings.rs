//! Every user-visible text of the app, in one place.

pub const APP_TITLE: &str = "Kafka Explorer";
pub const NOTHING_SELECTED: &str = "Select a topic or a group on the left";
pub const NO_PROFILES: &str = "No profiles";

pub const TOPICS: &str = "Topics";
pub const GROUPS: &str = "Groups";
pub const CONNECT: &str = "Connect";
pub const DISCONNECT: &str = "Disconnect";
pub const CANCEL: &str = "Cancel";
pub const REFRESH: &str = "Refresh";
pub const RETRY: &str = "Retry";
pub const CONNECTING: &str = "Connecting…";
pub const LOADING: &str = "Loading…";
pub const EMPTY_LIST: &str = "Empty";
/// A load that was cancelled; the refresh button next to it starts it again.
pub const NOT_LOADED: &str = "Not loaded";

pub const PASSWORD: &str = "Password";
pub const SEARCH_TOPICS: &str = "Search by name";
pub const SHOW_INTERNAL: &str = "Internal topics";

/// Suffix after a topic's partition count, e.g. "3 part.".
pub const PARTITIONS_SHORT: &str = "part.";
/// Suffix after a group's member count, e.g. "2 members".
pub const MEMBERS_SHORT: &str = "members";

pub const NEW_PROFILE_BUTTON: &str = "+ Profile";
pub const EDIT_PROFILE_BUTTON: &str = "Edit";
pub const NEW_PROFILE_TITLE: &str = "New profile";
pub const EDIT_PROFILE_TITLE: &str = "Profile";
pub const FIELD_NAME: &str = "Name";
pub const FIELD_SERVERS: &str = "Bootstrap servers";
pub const FIELD_SERVERS_HINT: &str = "host:port, comma-separated";
pub const FIELD_SECURITY: &str = "Security";
pub const FIELD_MECHANISM: &str = "SASL mechanism";
pub const FIELD_USERNAME: &str = "Username";
/// Placeholder of the password field while editing a profile.
pub const PASSWORD_KEEP: &str = "unchanged";
pub const FIELD_CA_FILE: &str = "CA certificate file";
pub const FIELD_CA_FILE_HINT: &str = "path to a .pem; empty: system certificates";
pub const FIELD_EXTRA: &str = "Extra librdkafka properties";
pub const FIELD_EXTRA_HINT: &str = "key=value, one per line";
pub const PASSWORD_NOT_STORED: &str =
    "The keychain is unavailable: the password is kept only until the app is closed.";
pub const TEST_CONNECTION: &str = "Test connection";
pub const TESTING: &str = "Testing…";
pub const TEST_OK: &str = "Connection successful";
pub const SAVE: &str = "Save";
pub const DELETE_PROFILE: &str = "Delete profile";
pub const DELETE_CONFIRM: &str = "Delete for good?";

pub const SECURITY_PLAINTEXT: &str = "Plaintext";
pub const SECURITY_SSL: &str = "SSL";
pub const SECURITY_SASL_PLAINTEXT: &str = "SASL plaintext";
pub const SECURITY_SASL_SSL: &str = "SASL over SSL";

pub const NAME_TAKEN: &str = "A profile with this name already exists:";
pub const EXTRA_LINE: &str = "Extra properties, line";
pub const EXTRA_EXPECTED: &str = "expected key=value";
pub const EXTRA_PASSWORD: &str = "passwords do not belong in the extra properties (they would be written to the file in plain text); use the Password field";
pub const SETTINGS_READ_ONLY: &str =
    "Changes not saved: the settings file could not be read, so it is not overwritten.";
pub const PASSWORD_SAVE_FAILED: &str = "The password was not saved to the keychain:";
pub const PASSWORD_DELETE_FAILED: &str = "The password was not removed from the keychain:";

pub const SCHEMAS: &str = "Protobuf schemas";
pub const NO_PROTO_DIRS: &str = "No folders selected";
pub const ADD_PROTO_DIR: &str = "Add folder";
pub const PICK_PROTO_DIR: &str = "Folder with .proto schemas";
pub const RELOAD_SCHEMAS: &str = "Reload schemas";
pub const REMOVE: &str = "×";
/// Followed by the number of message types, e.g. "message types: 2".
pub const TYPES_FOUND: &str = "message types:";
/// After the first schema failure: "and N more" files failed.
pub const AND_MORE: &str = "and";
pub const SCHEMAS_LOADING: &str = "Schemas: loading…";
pub const SCHEMAS_LOADING_WAIT: &str =
    "Schemas are still loading: start reading once they are loaded.";

pub const START_BEGINNING: &str = "From beginning";
pub const START_LAST_N: &str = "Last N";
pub const START_OFFSET: &str = "From offset";
pub const START_TIMESTAMP: &str = "From time";
pub const LAST_N_HINT: &str = "count";
pub const OFFSET_HINT: &str = "offset";
/// Placeholder of the time field: the format `format::parse_timestamp` reads, local time.
pub const TIMESTAMP_HINT: &str = "YYYY-MM-DD HH:MM[:SS]";
pub const PARTITION: &str = "Partition";
pub const PARTITION_ALL: &str = "All";
pub const FILTER_HINT: &str = "Filter: text in key or value";
pub const FOLLOW: &str = "Follow";
pub const DECODER: &str = "Decoder";
pub const DECODER_AUTO: &str = "Auto";
pub const DECODER_RAW: &str = "Protobuf (no schema)";
pub const DECODER_SEARCH: &str = "Search type";
pub const READ: &str = "Read";
pub const MORE: &str = "More";
pub const STOP: &str = "Stop";

pub const LAST_N_INVALID: &str = "Last N: a whole number above zero is needed";
pub const OFFSET_NEEDS_PARTITION: &str = "Select a partition to read from an offset";
pub const OFFSET_INVALID: &str = "Offset: a whole number, zero or above, is needed";
pub const TIMESTAMP_INVALID: &str =
    "Time: expected YYYY-MM-DD HH:MM or YYYY-MM-DD HH:MM:SS (local time)";
pub const NOT_CONNECTED: &str = "The profile is not connected";

pub const STATUS_IDLE: &str = "Idle";
pub const STATUS_RUNNING: &str = "Reading…";
pub const STATUS_PAGE_END: &str = "Page read";
pub const STATUS_FOLLOWING: &str = "Following new messages";
pub const STATUS_FINISHED: &str = "Read to the end";
pub const STATUS_FAILED: &str = "Read failed";
/// Followed by counts, e.g. "scanned 9 / matched 1".
pub const SCANNED: &str = "scanned";
pub const MATCHED: &str = "matched";
pub const ROWS_IN_WINDOW: &str = "rows in window:";
pub const EVICTED: &str = "evicted";
/// The heading of the partitions block: the partition count and the
/// messages between their first and last offsets.
/// The partitions line of a topic whose bounds are not loaded yet.
pub const PARTITIONS_SUMMARY_PENDING: &str = "Partitions: …  ·  messages: …";

pub fn partitions_summary(count: usize, messages: u64) -> String {
    format!(
        "Partitions: {}  ·  messages: {}",
        crate::format::thousands_unsigned(u64::try_from(count).unwrap_or(u64::MAX)),
        crate::format::thousands_unsigned(messages)
    )
}
/// Columns of the partitions table.
pub const COL_FIRST_OFFSET: &str = "First";
pub const COL_LAST_OFFSET: &str = "Last";
pub const COL_MESSAGES: &str = "Messages";

pub const COL_PARTITION: &str = "Part.";
pub const COL_OFFSET: &str = "Offset";
pub const COL_TIME: &str = "Time";
pub const COL_KEY: &str = "Key";
pub const COL_VALUE: &str = "Value";
pub const COL_SIZE: &str = "Size";
pub const NO_MESSAGES: &str = "No messages";
pub const PRESS_READ: &str = "Press Read";
/// Size units of the table's size column.
pub const BYTES: &str = "B";
pub const KIB: &str = "KiB";
pub const MIB: &str = "MiB";

pub const TAB_VALUE: &str = "Value";
pub const TAB_KEY: &str = "Key";
pub const TAB_HEADERS: &str = "Headers";
pub const COPY_ALL: &str = "Copy all";
pub const HEADER_NAME: &str = "Name";
pub const HEADER_VALUE: &str = "Value";
pub const NO_HEADERS: &str = "No headers";
pub const NO_RECORD_SELECTED: &str = "Select a message in the table";
/// The two views of a JSON-shaped value (a decoded Protobuf message or JSON).
pub const MODE_TREE: &str = "Tree";
pub const MODE_TEXT: &str = "Text";
pub const EXPAND_ALL: &str = "Expand all";
pub const COLLAPSE_ALL: &str = "Collapse all";
/// The pager under a detail text longer than one page.
pub const PAGE_PREV: &str = "‹ Previous";
pub const PAGE_NEXT: &str = "Next ›";

/// The page number under a paged detail text, counted from 1.
pub fn page_number(n: usize) -> String {
    format!("Page {n}")
}

/// The button in place of the children of a tree node not shown yet.
pub fn tree_more(hidden: usize) -> String {
    format!(
        "Show more · {} hidden",
        crate::format::thousands(i64::try_from(hidden).unwrap_or(i64::MAX))
    )
}

pub const GROUP_STATE: &str = "State:";
pub const GROUP_MEMBERS: &str = "members:";
pub const TOTAL_LAG: &str = "Total lag";
pub const GROUP_NO_OFFSETS: &str = "The group has no committed offsets";
pub const COL_TOPIC: &str = "Topic";
pub const COL_COMMITTED: &str = "Committed";
pub const COL_END: &str = "End";
pub const COL_LAG: &str = "Lag";

/// A JSON/Protobuf null value and a missing key.
pub const NULL_VALUE: &str = "null";
/// Shown where a value is absent or out of range (timestamp, group state).
pub const NO_VALUE: &str = "—";
/// Prefix of a preview of a value that failed to decode.
pub const DECODE_FAILED_MARK: &str = "⚠";
