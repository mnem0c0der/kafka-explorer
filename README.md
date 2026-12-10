<p align="center">
  <img src="assets/icon.png" width="128" height="128" alt="Kafka Explorer icon">
</p>

<h1 align="center">Kafka Explorer</h1>

<p align="center">
  A fast, lightweight, <strong>read-only</strong> desktop viewer for Apache Kafka.<br>
  Browse topics, read and filter messages, decode Protobuf with your own <code>.proto</code> files,
  and watch consumer lag — without ever changing anything on the cluster.
</p>

<p align="center">
  <a href="https://github.com/mnem0c0der/kafka-explorer/releases/latest"><strong>Download</strong></a> ·
  <a href="#features">Features</a> ·
  <a href="#getting-started">Getting started</a> ·
  <a href="#building-from-source">Build from source</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/protobuf-dark.png">
    <img src="docs/screenshots/protobuf-light.png" alt="Reading a Protobuf topic: the message table and the decoded field tree">
  </picture>
</p>

## Why Kafka Explorer

- **Safe on production clusters.** It only reads. No consumer group is
  joined, no offsets are committed, nothing is produced, created or deleted.
  Partitions are assigned directly, so reading leaves no trace in the cluster.
- **Light.** A native app written in Rust with [Iced](https://iced.rs) and
  [librdkafka](https://github.com/confluentinc/librdkafka): no JVM, no
  Electron, no browser. At most 5,000 messages (64 MiB) are kept in memory, so
  memory stays flat however much you read.
- **See how the cluster copes.** RabbitMQ-style statistics: messages in and
  processed per second, lag over time, and which consumer groups are falling
  behind. Polling starts only when you open them.
- **Protobuf without a schema registry.** Point it at the folders with your
  `.proto` files and pick the message type for a topic.
- **Cross-platform.** macOS, Linux and Windows; light and dark appearance
  follow the system.

## Features

**Clusters and profiles**

- PLAINTEXT, SSL, SASL_PLAINTEXT and SASL_SSL; SASL PLAIN, SCRAM-SHA-256 and
  SCRAM-SHA-512; a custom CA certificate; any extra librdkafka property.
- Passwords live in the OS keychain (macOS Keychain, Windows Credential
  Manager, Secret Service on Linux), never in the settings file.
- Several clusters connected at once; "Test connection" before saving.

**Topics and messages**

- Topic list with search and an internal-topics toggle.
- Partition table: first offset, last offset and message count per partition.
- Start reading from the beginning, the last N messages of each partition, an
  offset, or a point in time; one partition or all of them.
- Paged reading ("Read", "More", "Stop") and a **Follow** mode that keeps
  showing new messages as they arrive, like `tail -f`.
- A case-insensitive filter on key and value text.
- A message table with resizable columns.
- Message details: value, key and headers. JSON and decoded Protobuf are shown
  as a collapsible field tree or as syntax-highlighted text. Long values are
  paged, never truncated, and "Copy all" copies the full text.

**Protobuf**

- Add one or more folders of `.proto` files (imports are resolved inside them),
  then pick a message type per topic. The choice is remembered.
- A broken file does not block the others; its error points at the file and line.
- "Protobuf (no schema)" decodes any message by field numbers.

**Consumer groups**

- State, member count, committed offset, end offset and lag per partition,
  and total lag.

**Throughput statistics**

- **Cluster overview** (the *Overview* button of a connected profile): totals,
  a chart of messages in and processed per second across the cluster, the
  topics by incoming rate and the consumer groups by lag, each marked
  *Keeping up*, *Catching up* or *Falling behind*.
- **Topic charts** (*Charts* tab of a topic): messages in per second, in total
  or per partition. The last hour is rebuilt from message timestamps, so the
  chart is full as soon as it opens.
- **Group charts** (*Charts* tab of a group): processed vs incoming messages
  per second and the lag over time.
- 5-minute and 1-hour windows; hover a chart to read exact values.
- Nothing is polled on connect. Statistics are sampled (every 5 s, every 10 s
  for the overview) only while their screen is open, with batched requests: one
  ListOffsets request per broker and one OffsetFetch per group. Kafka keeps no
  rate history of its own, so group charts start filling when you open them.

Every long operation (connecting, loading lists, partition bounds, lag,
schemas) can be cancelled.

## Screenshots

| | |
|---|---|
| ![Filtering JSON messages, dark theme](docs/screenshots/json-filter-dark.png) | ![Consumer group lag](docs/screenshots/consumer-lag-light.png) |
| Filter a topic and inspect JSON as a tree | Lag of a consumer group, per partition |
| ![Highlighted JSON text](docs/screenshots/json-text-dark.png) | ![Partitions and headers](docs/screenshots/partitions-headers-dark.png) |
| The same value as highlighted text | Partition table and message headers |
| ![Cluster overview](docs/screenshots/overview-dark.png) | ![Consumer group charts](docs/screenshots/group-charts-light.png) |
| Cluster overview: throughput, busiest topics, groups by lag | A consumer group catching up with its backlog |
| ![Topic throughput per partition](docs/screenshots/topic-partitions-dark.png) | ![Topic throughput over the last hour](docs/screenshots/topic-hour-light.png) |
| Messages in per partition | The last hour, rebuilt from message timestamps |
| ![Connection profile](docs/screenshots/profile-light.png) | ![Filtering JSON messages, light theme](docs/screenshots/json-filter-light.png) |
| A connection profile with SSL | Light appearance |

## Getting started

### Install

Download the archive for your system from the
[latest release](https://github.com/mnem0c0der/kafka-explorer/releases/latest).

| System | File | |
|---|---|---|
| macOS (Apple Silicon) | `KafkaExplorer-<version>-macos-arm64.zip` | Unzip and move **Kafka Explorer.app** to Applications. |
| macOS (Intel) | `KafkaExplorer-<version>-macos-x86_64.zip` | The same. |
| Linux (x86_64) | `KafkaExplorer-<version>-linux-x86_64.tar.gz` | Unpack and run `./kafka-explorer`. A `.desktop` file and an icon are included. |
| Windows (x86_64) | `KafkaExplorer-<version>-windows-x86_64.zip` | Unzip and run `kafka-explorer.exe`. |

`SHA256SUMS.txt` in the release lists the checksums.

The binaries are not signed by a paid developer certificate, so the system
asks once before the first launch:

- **macOS:** open the app, then go to *System Settings → Privacy & Security* and
  click **Open Anyway**. Or remove the download flag in a terminal:
  `xattr -dr com.apple.quarantine "/Applications/Kafka Explorer.app"`.
- **Windows:** in the SmartScreen dialog, click **More info → Run anyway**.

On Linux the app needs a graphics driver with Vulkan or OpenGL, and an X11 or
Wayland session. Without a GPU, start it with `ICED_BACKEND=tiny-skia` for
software rendering. To keep passwords between launches, a Secret Service
provider (GNOME Keyring or KWallet) must be running.

### Connect

1. Click **+ Profile**, enter a name and the bootstrap servers
   (`host:port`, comma-separated), choose the security mode and, for SASL, the
   mechanism, username and password.
2. **Test connection**, then **Save**.
3. Click **Connect** next to the profile: its topics and consumer groups
   appear in the left column.

### Read messages

Select a topic, choose where to start (e.g. **Last N**, 100) and click
**Read**. Click a row to see its value, key and headers below the table. Tick
**Follow** to keep receiving new messages. Type in the filter field to see
only messages whose key or value contains the text.

A page is 500 messages; **More** reads the next page. With a filter, a page is
500 matches, and the status line shows how many messages were scanned.

### Decode Protobuf

1. Under **Protobuf schemas** in the left column, click **Add folder** and pick
   the folder with your `.proto` files. **Reload schemas** picks up changes.
2. Open a topic and choose the message type (e.g. `shop.v1.Order`) in the
   **Decoder** box. The choice is saved for that topic in the profile.

**Auto** recognises JSON, text and binary data on its own.

### Watch throughput

Click **Overview** under a connected profile to see the whole cluster, or open
the **Charts** tab of a topic or a consumer group. Switch between the last
**5 min** and **1 hour**, and hover a chart for exact values. For a topic,
**By partition** draws one line per partition (the busiest seven, the rest
summed).

### Layout

Drag the divider between the left column and the rest of the window, the split
between the message table and the details, or the separators in the table
header. Double-click the sidebar divider or a column separator to restore its
default width. Column and sidebar widths are remembered.

### Updates

On start the app asks GitHub Pages for the list of published versions. If there
is a newer one, a strip at the top says so: **What's new** lists the changes,
**Open download page** opens the release in your browser, and **×** hides the
strip until the next version. Nothing is downloaded or installed by the app
itself, and nothing about you or your clusters is sent. Without internet
access the check fails silently.

**Check for updates** at the bottom of the left column checks at any time. To
turn off the check on start, set `check_for_updates = false` in the settings
file.

## Settings

Settings are stored in a TOML file:

| System | Location |
|---|---|
| macOS | `~/Library/Application Support/kafka-explorer/settings.toml` |
| Linux | `$XDG_CONFIG_HOME/kafka-explorer/settings.toml` (usually `~/.config/…`) |
| Windows | `%APPDATA%\kafka-explorer\settings.toml` |

Set `KAFKA_EXPLORER_SETTINGS` to use another file. Passwords are not in this
file: they are stored in the OS keychain under the service `kafka-explorer`,
one entry per profile. If no keychain is available, a password is kept in
memory until the app is closed. A settings file that cannot be read is never
overwritten.

```toml
proto_dirs = ["/path/to/protos"]
check_for_updates = true             # false: do not look for a new version on start

[[profiles]]
name = "local"
bootstrap_servers = "localhost:9092"
security = "Plaintext"               # Plaintext | Ssl | SaslPlaintext | SaslSsl

[profiles.topic_decoders."orders.v1".Protobuf]
message_type = "shop.v1.Order"

[[profiles]]
name = "staging"
bootstrap_servers = "kafka-1.staging:9093,kafka-2.staging:9093"
security = "SaslSsl"
sasl_mechanism = "ScramSha512"       # Plain | ScramSha256 | ScramSha512
username = "explorer"
ca_file = "/etc/ssl/certs/staging-ca.pem"

[profiles.extra]
"client.id" = "kafka-explorer"
```

Properties that would break the read-only guarantee or leak a password
(`group.id`, `enable.auto.commit`, `sasl.password`, `ssl.key.password`, …)
cannot be set in `extra`.

## Building from source

Requirements: Rust 1.88 or newer, CMake, a C/C++ compiler, Perl and Make.
librdkafka and OpenSSL are built from source and linked statically.

- **macOS:** Xcode Command Line Tools (`xcode-select --install`) and
  `brew install cmake`.
- **Linux (Debian/Ubuntu):**
  `sudo apt install build-essential cmake pkg-config libdbus-1-dev libgtk-3-dev libxkbcommon-dev`.
- **Windows:** Visual Studio Build Tools, CMake, Strawberry Perl and NASM.

```bash
git clone https://github.com/mnem0c0der/kafka-explorer.git
cd kafka-explorer
cargo run --release -p kafka-explorer
```

The first build compiles librdkafka and OpenSSL and takes a few minutes.
To build the macOS app bundle: `packaging/macos/bundle.sh target/release/kafka-explorer 1.0.0 KafkaExplorer.zip`.

If linking fails on macOS with an SDK error, point the build at the installed SDK:
`export SDKROOT="$(xcrun --sdk macosx --show-sdk-path)"`.

## Development

The workspace has two crates:

- `crates/core` (`kafka-explorer-core`): profiles and settings, cluster
  metadata, the reader, decoders and the keychain. No UI code.
- `crates/app` (`kafka-explorer`): the Iced application. All user-visible text
  is in `crates/app/src/strings.rs` and `crates/core/src/text.rs`.

```bash
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Integration tests run against the local broker from `docker-compose.yml`
(PLAINTEXT on `localhost:9092`, SASL/PLAIN on `localhost:9093`):

```bash
docker compose up -d --wait
cargo test -p kafka-explorer-core --features integration
```

`KAFKA_BOOTSTRAP` and `KAFKA_SASL_BOOTSTRAP` override the brokers. Each run
creates topics and groups with unique names; `docker compose down` removes
them together with the container.

Sample data to try the app by hand (JSON and Protobuf topics, a large topic,
a consumer group; schemas in `crates/core/tests/fixtures/proto`):

```bash
cargo run -p kafka-explorer-core --example seed -- localhost:9092
```

Debug builds read `KAFKA_EXPLORER_DEV`, a `;`-separated script of UI steps
(`connect:local;wait:3000;select-topic:local/demo-json;read`, see
`crates/app/src/dev.rs`), and `KAFKA_EXPLORER_DEV_THEME=light|dark`. They are
used for screenshots and memory measurements and are absent from release builds.

Debug builds do not look for updates on start unless
`KAFKA_EXPLORER_VERSIONS_URL` names a list. The published one is built from
`CHANGELOG.md` by `packaging/pages/build.py` after each release; to try the
notice, serve an edited copy:

```bash
packaging/pages/build.py site
python3 -m http.server 8000 --directory site
KAFKA_EXPLORER_VERSIONS_URL=http://localhost:8000/versions.json cargo run -p kafka-explorer
```

## Known limitations

- Producing messages and creating, deleting or reconfiguring topics are out of
  scope by design.
- Protobuf schemas come from `.proto` files only: no Schema Registry, no Avro.
  Only the message value is decoded, not the key.
- No Kerberos (GSSAPI), OAuth or client certificates (mTLS).
- Messages are ordered by offset within a partition; there is no global time
  order across partitions, and the table cannot be sorted by column.
- Groups using the new Kafka 4 consumer protocol may show an empty state and
  member count; lag is still computed from committed offsets.

## License

[MIT](LICENSE) © 2026 Mnem0c0der
