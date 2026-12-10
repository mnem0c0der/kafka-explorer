# Changelog

All notable changes to Kafka Explorer are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [1.2.0] - 2026-12-10

### Added

- A check for a new version on start: a strip at the top announces it, lists
  what is new and opens the download page in the browser. The app downloads and
  installs nothing itself. "Check for updates" at the bottom of the left column
  checks at any time; `check_for_updates = false` in the settings file turns
  off the check on start.

## [1.1.2] - 2026-12-10

### Added

- A prebuilt package for Macs with an Intel processor.

## [1.1.1] - 2026-12-01

### Fixed

- Follow mode: with the last row selected, the selection now moves to each new
  message as it arrives, so the detail pane always shows the newest value, like
  `tail -f`. An earlier row stays selected while new messages come in.

## [1.1.0] - 2026-11-30

### Added

- Throughput statistics, RabbitMQ-style:
  - a cluster overview with totals, messages in and processed per second, the
    topics by incoming rate and the consumer groups by lag, each judged
    "Keeping up", "Catching up" or "Falling behind";
  - a "Charts" tab for topics (messages in per second, total or per partition,
    with the last hour rebuilt from message timestamps) and for consumer groups
    (processed vs incoming, lag over time);
  - 5-minute and 1-hour windows and a hover readout.
- Statistics are polled only while their screen is open, with batched requests,
  and remain strictly read-only.

## [1.0.0] - 2026-11-27

The first public release.

### Connections

- Connection profiles with PLAINTEXT, SSL, SASL_PLAINTEXT and SASL_SSL;
  SASL PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512; a custom CA file; extra
  librdkafka properties.
- Passwords are kept in the OS keychain and never written to the settings file.
- Several clusters can be connected at the same time.
- "Test connection" checks a profile before you save it.

### Topics and messages

- Topic list with search and an internal-topics toggle; consumer group list.
- Partition table: first and last offset and message count for each partition.
- Read from the beginning, the last N messages per partition, a given offset
  or a point in time; one partition or all of them; paged reading.
- Follow mode: new messages appear as they arrive, like `tail -f`.
- Case-insensitive filter on key and value text.
- Message table with resizable columns; widths are remembered.
- Message details: value, key and headers. JSON and decoded Protobuf as a
  collapsible field tree or as syntax-highlighted text; long values are paged,
  never cut. "Copy all" puts the whole text on the clipboard.

### Protobuf

- Decoding with your own `.proto` files: add one or more folders, pick the
  message type per topic, and the choice is remembered.
- "Protobuf (no schema)" decodes any message by field numbers.

### Consumer groups

- State, member count, per-partition and total lag.

### Safety and footprint

- Strictly read-only: no consumer group is joined, no offsets are committed,
  nothing is produced or changed on the cluster.
- At most 5,000 messages or 64 MiB are held in memory, so memory stays flat
  however much you read.
- Every long operation can be cancelled.

### Platforms

- Prebuilt binaries for macOS (Apple Silicon), Linux (x86_64) and Windows
  (x86_64). Light and dark appearance follow the system.

[1.2.0]: https://github.com/mnem0c0der/kafka-explorer/releases/tag/v1.2.0
[1.1.2]: https://github.com/mnem0c0der/kafka-explorer/releases/tag/v1.1.2
[1.1.1]: https://github.com/mnem0c0der/kafka-explorer/releases/tag/v1.1.1
[1.1.0]: https://github.com/mnem0c0der/kafka-explorer/releases/tag/v1.1.0
[1.0.0]: https://github.com/mnem0c0der/kafka-explorer/releases/tag/v1.0.0
