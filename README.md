# Kafka Workbench

<img src="assets/workbench.svg" width="104" alt="Kafka Workbench app icon">
Cross-platform desktop Kafka workbench for hands-on learning and development. Produce and consume messages, inspect partitions and offsets, experiment with consumer groups, and connect securely to Kafka clusters.

Use separate windows as producers and consumers connected to a real cluster. Each window has its own client ID, configuration, session and message history. Kafka Workbench does not simulate Kafka: partition IDs and offsets shown for acknowledged sends and consumed records come from the broker.

## Download and install

Use the [Releases page](https://github.com/salimsaidhemed/kafka-workbench/releases) for tagged versions, or the [Actions page](https://github.com/salimsaidhemed/kafka-workbench/actions) to download pre-merge test builds. Build artifacts contain the following platform-specific packages plus a SHA-256 checksum file:

| Platform | Portable | Installer |
| --- | --- | --- |
| Windows x64 | Standalone portable EXE (run directly); folder ZIP alternative (fully extract) | Setup EXE (per-user installation, Start menu and uninstaller) |
| macOS Apple Silicon | ZIP (extract and open KafkaWorkbench.app) | PKG (installs to Applications) |
| macOS Intel | ZIP (extract and open KafkaWorkbench.app) | PKG (installs to Applications) |
| Linux x86-64 | TAR.GZ (extract; run KafkaWorkbench/KafkaWorkbench) | DEB (install with sudo apt install ./kafka-workbench_VERSION_amd64.deb) |

Version 1.2 migrates the desktop interface to PySide6, with a resizable session panel, event table and message inspector, a local record filter, native dialogs, and separate GUI-independent worker orchestration. Kafka topic and partition semantics are unchanged. Version 1.3 adds explicit topic creation; existing messaging workflows remain unchanged.

The packaged app bundles Python, Qt 6 / PySide6 and the native Kafka client; no separate Python install is needed. A graphical desktop and reachable Kafka broker are still required. The initial Linux build targets Ubuntu 22.04 or compatible systems (glibc 2.35 or newer); the DEB is for Debian/Ubuntu-compatible distributions. macOS builds target current macOS on their respective native runner architecture. Older OS versions, Windows/Linux ARM64 and RPM packaging are not included in this initial matrix. Windows executables/installers and macOS packages are not developer-signed/notarized, so OS trust warnings may occur. Do not disable security controls globally: verify the source and SHA-256 checksums before running. Signing can be configured later using the maintainer's own signing credentials.

### CI/CD and pull requests

1. Create a feature/fix branch from `main`, then open a PR.
2. GitHub Actions executes Kafka unit tests, Qt GUI regression tests on all target platforms, and native PyInstaller packaged smoke tests. Every matrix leg generates portable and installer artifacts, retained for 14 days.
3. Review the Actions run, download the correct platform artifact, extract the outer artifact ZIP, and try the internal package against a disposable lab cluster. The maintainers merge after testing.
4. Push a tag such as `v1.3.0` from the reviewed commit on `main`, matching `version.py`. The tag workflow verifies the version, reruns the matrix, verifies checksums, and creates a GitHub Release with all platform packages. Do not create the release manually before this job completes. A push to `main` builds artifacts but does not publish a release.

To build locally from source, install Python 3.12, then:

```bash
python -m pip install -r requirements-build.txt
python packaging/build.py
```

The `dist/` directory contains the frozen app. The packaging scripts in `packaging/` generate native installers on their corresponding OS. Windows uses Inno Setup, macOS uses the built-in pkgbuild, and Linux uses dpkg-deb. CI pins direct packaging dependencies, but transitive dependency resolution and runner images may vary; byte-identical reproducibility is not claimed.

### Windows portable troubleshooting

- Prefer `Kafka-Workbench-VERSION-windows-x64-portable.exe`. This is a separate, standalone one-file build. Run without elevation from a normal user folder; startup may take a little longer while the bundle extracts into the OS-managed user temp directory. If downloaded from Actions, extract the outer GitHub artifact ZIP first.
- Alternatively fully extract `...-portable.zip` and run `KafkaWorkbench.exe` inside the extracted folder. Keep the entire `_internal` directory and all other files beside it. Launching from within Explorer's ZIP preview or copying just this EXE can fail.
- If an application-level startup error occurs, Workbench attempts to write a bounded local `%LOCALAPPDATA%\KafkaWorkbench\logs\startup.log` (macOS: `~/Library/Logs/KafkaWorkbench/startup.log`; Linux: `$XDG_STATE_HOME/kafka-workbench/logs/startup.log`, default `~/.local/state`). It contains version, exception type and frame locations, not passwords or Kafka messages. Bootloader/OS failures may occur before the app can write it. Share the exact error and sanitized diagnostic details.
- If OS security software blocks the file, verify the release and checksum first and review the warning with your administrator. Do not turn off security controls. The setup EXE remains an alternative.
- CI validates the one-file EXE and the folder ZIP in separate clean paths before publishing Windows artifacts.

See [engineering architecture and quality standards](docs/architecture.md) for future contributions. PySide6 Essentials limits the runtime to the Qt modules needed by this application; frozen downloads are larger than the Tk version. No extra Python installation is needed for packaged builds.

## Updating from an earlier version

Close all running instances. Extract the complete source release over the previous application folder, then relaunch as usual. For packaged versions install or extract the new package into its own folder; do not mix binaries from different releases. The existing virtual environment can be reused after installing the new requirements; source launchers do this automatically when Qt is absent. Do not mix the files of the earlier Tk build and the new Qt build.

The Qt session form scrolls instead of collapsing the producer message editor. Scroll the Session panel to access the full-sized inline editor, or use the pinned **Edit message…** button to open a larger editor. Use **Use message** to apply the draft before sending it.

## Quick start

Requirements: Python 3.10+, a graphical desktop, and network access to a Kafka cluster. The first launch installs `confluent-kafka` and `PySide6-Essentials` into a private virtual environment; it needs internet access to PyPI (or your approved Python package mirror). No Kafka server is installed by the app.

**Windows:** extract the ZIP, then double-click `run.bat`. Install Python 3.10+ if needed.

**macOS:** install Python 3.10+ (e.g. the python.org installer), open Terminal in the extracted folder, and run:

```bash
bash run.sh
```

**Linux/Ubuntu/WSL:** if Python/venv is not installed:

```bash
sudo apt install python3 python3-venv libxcb-cursor0 libxkbcommon-x11-0 libgl1 libegl1
bash run.sh
```

WSL requires WSLg or another functioning graphical display. If the broker is in WSL or Docker, you can instead run the Windows app if your Kafka listener is reachable from Windows. An exposed bootstrap address alone is not enough: all advertised broker addresses must also be reachable from the app's OS.

If you prefer manual setup:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python launcher.py
```

On Windows use `.venv\Scripts\python.exe` in place of `.venv/bin/python`.

## Connect to a cluster

1. Enter **Bootstrap server(s)**, for example `localhost:9092` or `broker1:9093,broker2:9093`. These are Kafka addresses, not HTTP URLs.
2. Select the connection's security protocol (PLAINTEXT is the default for a local lab). For TLS, select SSL or SASL_SSL; supply CA/certificate/key files and credentials if required.
3. Click **Load topics** to discover visible existing topics and their partitions.
4. Choose **Producer** or **Consumer**, the topic, and a partition. You can also type a topic or partition directly.
5. Click **New instance** to open another independent application process. It starts with defaults and a unique client/group ID (connection secrets are not copied). You can repeat this as many times as your machine supports.

The app never creates topics implicitly. The explicit Create topic operation requires appropriate Create and Describe permissions; producer and consumer operations require Describe, Read, Write and group permissions as appropriate. Topic deletion and changes to existing topics are not supported. Idempotent publishing may additionally require cluster permissions depending on your broker's version and ACLs. Use an authorized lab topic and synthetic data; do not experiment with production consumer group IDs.

### Create a topic (v1.3+)

1. Select the authorized cluster and security settings. Click **Create topic…** next to Load topics, or open **Topics → Create topic…**.
2. Enter a new topic name (for example `partitions.demo`), partition count (default 3) and replication factor (default 1). A single-broker lab requires replication factor 1; replication factors above the number of brokers reported by metadata are rejected. The learning UI accepts 1–10,000 partitions; broker-specific limits may be lower.
3. Click **Review creation**, verify the bootstrap address, protocol and topic configuration, and explicitly confirm. For a non-loopback plaintext listener, approve only if it is an authorized isolated lab.
4. Workbench creates exactly one topic using the Kafka AdminClient. A confirmed response triggers a separate metadata refresh. If the requested partitions are visible, the new topic is selected with automatic producer routing or all-partitions consumer mode. You can then explicitly select a specific partition.
5. If the creation is confirmed but metadata is not yet visible, click **Load topics** to recheck. If creation times out with an uncertain result, also load topics and verify the actual broker state before deciding whether to retry. Existing topics are not changed, and an ambiguous request is never resubmitted by Workbench.

The AdminClient requires appropriate Create authorization (topic or cluster as supported by the broker) and Describe authorization to discover the result. Creating a topic does not publish any messages, mutate a consumer group, or persist credentials. The connection and session settings are temporarily locked while the background request runs. Closing during creation can leave the outcome unknown; the broker may still complete an in-flight request.

### Producer

| Field | What it does |
|---|---|
| Partition: Automatic | Let the Kafka client choose a partition based on the key/default partitioner. |
| Partition: number | Send explicitly to that partition, overriding normal key routing. |
| Message key | Optional UTF-8 key, e.g. `api` or `payments`. Blank means a null key. |
| Message value | Type or paste UTF-8 text or JSON into the inline editor, or click **Edit message…**, then **Use message**. Use **Example** for a synthetic SRE event. |
| Validate JSON | Check that the message value is syntactically valid JSON before sending. Uncheck for plain-text messages such as `hello Kafka`. |

Click **Send message**. A record appears as *Acknowledged* only if the broker's delivery callback confirms it. The row contains the actual topic, partition and offset. A send timeout may leave the delivery result unknown; inspect the topic before sending again.

### Consumer

| Field | What it does |
|---|---|
| Partition: All (group subscription) | Join the specified group. Kafka distributes the topic's partitions among its group members. |
| Partition: number | Directly assign that one partition. This is independent of group balancing. |
| Group ID | Used only with All partitions. Enter identical IDs in multiple windows to observe partition assignment and rebalancing. |
| Earliest | Read from the oldest retained offset for direct readers; for a group, used only if no valid committed offset exists. |
| Latest | Start at the end of the log for direct readers; for a group, used only if no valid committed offset exists. |
| Specific offset | Direct assignment only. Start at the exact offset within the retained range. |
| Commit received group offsets | Off by default. When deliberately enabled, each received group record is handed to the app's display queue, then the next offset is committed synchronously. The status bar reports successful commits. |

Click **Start consumer** and watch the assignment status. **Stop** closes the consumer cleanly. Direct readers never commit offsets; group readers only do so with explicit opt-in. Committing group offsets changes where that group resumes in future sessions, not the contents of the topic.

## Practice lab 1 — Partitions

Use your existing `infra.events` topic (three partitions), or create a dedicated `partitions.demo` topic using **Create topic…** (three partitions, replication factor 1 on a single-broker lab). If using an earlier release or the CLI, and your Docker container is called `kafka-lab`:

```bash
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic partitions.demo --partitions 3 --replication-factor 1
```

Use the command appropriate to your installation if you have a different container/image. The topic is created only by one of these explicit actions, never by merely selecting an unknown topic or sending a message.

1. Open a producer window. Load topics. Select `partitions.demo`.
2. Open three consumer windows and select Consumer, same topic, but individual partitions 0, 1 and 2. Start each at Earliest. Leave committing disabled.
3. Send this example from the producer to **partition 2**:

```json
{"event_id":"demo-001","service":"payments","status":"DOWN","latency_ms":2500}
```

   Only the reader assigned to partition 2 should receive this new event. The producer's acknowledgment and the consumer's event should show the same partition and offset.
4. Send different messages explicitly to partitions 0 and 1. Observe those readers.
5. Switch the producer to Automatic and send three messages with the same non-empty key `payments`. They should map to the same partition while the topic's partition count and partitioner stay unchanged. Then try several other keys. Different keys can map to the same partition; exact hash algorithms can differ across client implementations.
6. Stop the partition 2 reader, choose Specific offset, enter the offset recorded for `demo-001`, and restart it. Observe replay.

```text
 Producer                 Topic: partitions.demo           Consumers
                           offset grows within each lane

              +----------> P0 [0][1][2] ---------------> Direct P0
              |
  message ----+----------> P1 [0][1] ------------------> Direct P1
              |
              +----------> P2 [0][1][2][3] ------------> Direct P2

  Explicit P2 ignores the default partitioner.
  Offsets are scoped to a partition, not the entire topic.
```

## Practice lab 2 — Consumer groups and scaling

1. Stop the direct readers. Open a consumer, select All partitions, your lab topic, and group ID `lab-observability-workers`. Set Earliest and leave commits off.
2. Start that consumer and wait for assignment. With no other member, it should own all three partitions.
3. Open and start a second consumer with the **same topic and group ID**. Watch both assignment statuses change.
4. Add a third and fourth member. Under steady-state classic consumer group assignment, three partitions allow at most three active group members; the fourth may be idle.
5. After assignments stabilize, send new messages across all partitions. Within a group, one active consumer is assigned each partition at a time; the two sessions with different groups would each receive their own copy instead. A rebalance may cause replay when offsets are not committed.
6. Stop a consumer. Watch the remaining members take over partitions.

```text
                Topic: partitions.demo
                    P0   P1   P2
                     |    |    |
 Group A, two members|    |    +----> Consumer A2
                     +----+---------> Consumer A1

 Group B, one member P0 + P1 + P2 --> Consumer B1

 Which specific member receives which partition can vary.
```

## Practice lab 3 — SRE and observability

Pretend each producer represents a microservice in OpenShift. Use keys `api`, `payments`, and `database` and JSON fields like `service`, `status`, `timestamp`, `latency_ms`, and `event_id`.

- Use one consumer group called `lab-alerting` and another called `lab-analytics`. Observe each reading the same stream independently.
- Scale the analytics group to two members and observe redistribution.
- Send one service several updates with the same key. Observe ordering within the partition. Kafka does not guarantee one global order across partitions.
- Stop the analytics group but keep producing. Restart and observe retained messages. To test persisted progress, use a fresh disposable group with explicit commits enabled, stop, and restart using the same group ID.
- For future automation, use the same event schema in a small producer script; a Splunk ingestion pipeline could be implemented as another separate consumer group.

## Troubleshooting

| Symptom | Check |
|---|---|
| No brokers / timeout | Is Kafka running? Is the bootstrap address reachable? Are the broker's advertised listeners reachable? |
| Empty topic list | Verify the topic exists and the client has Describe permissions. Internal topics are hidden. |
| Invalid partition | Load topics and check valid partition IDs, which start at zero. |
| No received events | Confirm same topic and correct partition, wait for group assignment, then send a new record. Existing group commits may override Earliest. |
| SASL/SSL error | Verify the correct listener port, mechanism, credentials, CA and advertised hostname. The app does not disable certificate/hostname verification. |
| Qt platform plugin cannot initialize | Verify the Linux XCB/graphics dependencies, desktop session and architecture; use the supported Ubuntu/Debian package or a correctly configured graphical environment. |
| WSL display unavailable | Use WSLg or launch from Windows directly and expose reachable Kafka listeners. |

## Scope and limitations

- Native Python/PySide6 source remains available, plus native packages built by GitHub Actions. Platform builds are unsigned; check the Actions run and checksum before installation.
- Real Kafka traffic only; no simulated broker and no hosting requirement. Credentials and displayed records are kept in process memory, not persisted by the app. Copy payload explicitly puts the selected value on your clipboard.
- 500 most recent display records retained; key/value previews are capped at 65,536 bytes each. Non-UTF-8 data is displayed with replacement characters. The app sends only UTF-8 text/JSON, not arbitrary binary or Schema Registry-serialized Avro/Protobuf.
- Supported security modes: PLAINTEXT (local isolated lab only), SSL, and SASL_SSL with PLAIN or SCRAM-SHA-256/512; optional PEM client certificate/private key. OAuth, Kerberos and SASL_PLAINTEXT are not included. No secrets are sent to a web service.
- Unit tests validate transport logic using fake Kafka clients. GUI regression tests run on all native CI targets (Xvfb on Linux); Qt offscreen tests are useful for deterministic local checks. The packaged smoke tests instantiate the actual Qt window and libraries but do not contact a broker. The Linux CI job also runs an opt-in live topic creation, metadata, produce and consume test against a disposable single-broker Kafka container bound to loopback. Real network end-to-end testing must still be performed on your machine, where the broker is accessible.

Run the included offline tests:

```bash
python3 -m unittest discover -s tests -v
```

See the [Confluent Python client documentation](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html) and [Kafka documentation](https://kafka.apache.org/documentation/) for underlying client and broker concepts.

## License

MIT; see [LICENSE](LICENSE). Packaged third-party components retain their own licenses. See [Qt distribution and rebuilding notice](licenses/Qt-notice.md) and the bundled GPL/LGPL texts. Review the exact binary inventory and licensing before a public release.
