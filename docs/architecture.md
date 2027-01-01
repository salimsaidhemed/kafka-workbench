# Engineering architecture and quality standard

Kafka Workbench is a native desktop learning client, not a broker or a hosted proxy.
Version 1.2 uses PySide6 / Qt Widgets. It preserves the Kafka transport and
introduces a lightweight presentation/controller/model separation; a large
framework is unnecessary. The future partition visualizer should consume
the same immutable record model and transport interfaces.

## Component boundaries

```mermaid
flowchart LR
  Entry["launcher.py: startup and diagnostics"] --> UI["app.py: main-window coordination"]
  UI --> Views["workbench_ui: Qt forms, dialogs, record model"]
  UI --> Controller["session_controller.py: operations and lifecycle"]
  Controller --> Worker["Background worker"]
  Worker --> Transport["kafka_client.py: validation and Kafka transport"]
  Worker --> Admin["topic_admin.py: confirmed topic creation"]
  Admin --> Broker
  Transport --> Broker["Authorized Kafka cluster"]
  Worker --> Queue["Bounded typed event queue"]
  Queue --> UI
  UI --> Runtime["runtime.py: independent instance lifecycle"]
```

- **Presentation:** Qt widgets and the QAbstractTableModel belong to the GUI thread. Session and connection views gather input; the main window captures a snapshot and coordinates commands. Native dialogs and signal/slot interactions remain on this thread. The event table uses a QSortFilterProxyModel for filtering the local display without changing Kafka.
- **Controller:** SessionController is independent of Qt; only the main thread starts operations and drains its bounded queue. Workers call injected transport interfaces and return immutable event objects and domain records. Errors are redacted; the GUI displays a nonmodal status and an explicit detail dialog.
- **Transport:** producer/consumer sessions validate configuration, serialize data, perform Kafka I/O, and return domain records/errors. They do not import Qt or manipulate widgets. One worker owns a consumer instance; producer sends are serialized and delivery is acknowledged before reporting success.
- **Topic administration:** TopicSpec and TopicCreationResult are immutable. Explicit, separately confirmed requests run in a background AdminClient operation with bounded preflight, create and refresh deadlines. A successful CreateTopics response and visible metadata are distinct; never invent partitions from the request. Duplicate topics are not modified; uncertain outcomes require read-only verification, not repeat submission.
- **Runtime:** launcher and per-user startup diagnostics are independent of broker connectivity and contain no secrets or payloads. Application lifetime and native package paths are isolated from the user interface.
- **Packaging:** build-time icon generation and native installer assembly are separate from runtime modules. Version is centralized in version.py.
- **Future visualizer:** add a view of real record partition/offset data, with a bounded read-only fetch strategy. Do not invent global ordering or call brokers from view widgets. Keep session, cluster and record view state separate as features grow.

## Concurrency and lifecycle

- Never call Kafka, file/network I/O, slow serialization or synchronous waits on the Qt main thread. Keep callbacks bounded and nonblocking. Schedule batched UI updates via QTimer and a queue. Never update Qt widgets or models from a worker thread.
- Own each Kafka consumer on one worker thread; all its calls, assignment callbacks and commits run there. Serialize sends per producer; validate/encode message payload on the worker. Use cancellation events and short bounded polling, preserve delivery uncertainty, and close consumers cleanly.
- Use bounded event queues (600 events), capped table rows (500)/payload previews and operation timeouts. Avoid unbounded threads, queues, retry loops or implicit retries after ambiguous delivery. Separate independent instances with distinct IDs.
- Workers must never wait for the UI while the UI waits on workers. Close cooperatively with a 15-second UI fallback while consuming; warn when in-flight producer delivery or topic creation is unknown. Topic creation checks cancellation before dispatch and does not undo a submitted operation. Cancellation also releases backpressured consumers.
- For every threading change, test cancellation, error propagation, repeated start/stop and responsiveness under load; use fake transport for deterministic tests.

## Desktop UI / accessibility

References: [Windows app design](https://learn.microsoft.com/windows/apps/design/) and [Apple Human Interface Guidelines: designing for macOS](https://developer.apple.com/design/human-interface-guidelines/designing-for-macos/).

- Prefer platform Qt styles, palette and system fonts, native dialogs, consistent spacing, descriptive accessible names and clear labels. Use Qt standard shortcuts (Command on macOS, Control on Windows/Linux), standard close behavior, familiar native menus and independent resizable windows. Limit brand styling to primary actions.
- Do not use color alone for meaning. Status text identifies acknowledgment/error, mode and assignment. Buttons must have a clear action, logical focus order and sufficient contrast.
- Design for 100%, 150% and 200% Windows scaling, macOS Retina screens, smaller laptops and keyboard-only use. Use native logical units, scrollable panels, draggable splitters and sensible minimum sizes instead of collapsing form controls; avoid hard-coded screen assumptions. A pinned message editor/send row stays accessible at compact sizes.
- No accidental write shortcuts. Explicit confirmations for topic creation, committing group offsets or non-loopback plaintext use. Keep the primary action visible, destructive actions distinct, and message editors easy to reach.
- Test on Windows and macOS in actual desktop sessions, including keyboard, resizing, high DPI and (where practical) screen readers. Qt offscreen and Linux Xvfb tests are layout regressions, not proof of Windows/macOS accessibility or native visual compliance.
- Follow operating-system appearance, accessibility and shortcut guidance incrementally. Qt uses the OS palette/style by default, but Windows dark-mode, screen-reader behavior and full Fluent/AppKit adherence require native manual validation; do not claim formal HIG compliance.

## Security and privacy

Threat model: an accidental connection to a wrong broker, malicious/large payloads, untrusted or corrupted package, unauthorized write/commit, exposed credentials, compromised dependencies and offensive input must not turn a teaching client into a production hazard.

- Default to localhost and a disposable topic/group; do not create topics implicitly, delete topics, change existing topic configuration, or commit offsets automatically. Only the dedicated confirmed Create topic action may call AdminClient.CreateTopics. Clearly distinguish direct non-committing readers from group commits.
- Prefer TLS/SASL_SSL for remote connections; verify certificates and hostnames. Never add a setting that disables verification to troubleshoot. Avoid plaintext outside explicitly authorized isolated labs, including metadata operations. Do not log, persist, export, inherit or pass secrets in process arguments. Redact error messages and validate metadata, topic and partition.
- Apply least privilege: no administrator/root requirement for Windows workbench or onefile portable; no automatic firewall changes or global security bypasses. Application-level startup diagnostics are bounded local files containing only version, platform, exception class and frame names/line numbers (no exception text, configuration, or data).
- Treat broker values as untrusted text; JSON parsing does not execute code. Cap displayed content. Explicit clipboard copy only. Future persistence requires explicit consent and platform keychain/credential-manager use for secrets, secure permissions and migration tests.
- CI uses minimal permissions, pinned Actions and pinned build dependencies. Verify checksums and test exact packaged downloads; never publish from a PR. Document supply-chain vulnerabilities and keep dependency updates reviewed. User-controlled signing/notarization is required before describing packages as signed/trusted by the OS.
- Review bundled Qt module licenses and corresponding sources for public distribution. Include LGPL/GPL texts and replacement/rebuild information alongside the application; preserve the MIT license for Workbench's own code. See licenses/Qt-notice.md.

## Testing and review gates

1. Offline regression tests for validation, routing, assignment, security, and lifecycle.
2. Qt GUI regression on Windows/macOS and Linux Xvfb; manual native Windows/macOS checks for UX changes.
3. Build and smoke-test each architecture using the actual Qt platform plugin and window. Test standalone portable and extracted folder archive in isolated directories; startup must not rely on an installed copy.
4. For broker-specific behavior, verify a disposable real cluster and record evidence. Linux CI runs an opt-in loopback-only topic administration and send/read smoke test with its own disposable Kafka container. Never claim unsupported end-to-end testing.
5. Reviewer checks the changes and artifact(s) from the exact PR head. Maintainer alone merges/tags releases. No direct changes to main.
