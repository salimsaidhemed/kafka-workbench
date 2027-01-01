# Engineering architecture and quality standard

Kafka Workbench is a native desktop learning client, not a broker or a hosted proxy. The UI is built on Python/Tk/Ttk. It should follow the platform's expectations while preserving a common, understandable learning workflow.

## Component boundaries

```mermaid
flowchart LR
  Entry["launcher.py: startup and diagnostics"] --> UI["app.py: presentation and session controls"]
  UI --> Worker["Background worker: command execution"]
  Worker --> Transport["kafka_client.py: validation and Kafka transport"]
  Transport --> Broker["Authorized Kafka cluster"]
  Worker --> Queue["Bounded event queue"]
  Queue --> UI
  UI --> Runtime["runtime.py: independent instance lifecycle"]
```

- **Presentation:** Tk widgets and variables belong to the GUI thread. All UI state transitions and dialogs happen there. Events are immutable records; the UI consumes them through a bounded queue on the Tk event loop.
- **Transport:** producer/consumer sessions validate configuration, serialize data, perform Kafka I/O, and return domain records/errors. They do not import Tk or manipulate widgets. A single consumer thread owns its consumer instance; a producer serializes sends and waits for delivery acknowledgment on its worker.
- **Runtime:** launcher and per-user startup diagnostics are independent of broker connectivity and contain no secrets or payloads. Application lifetime and native package paths are isolated from the user interface.
- **Packaging:** build-time icon generation and native installer assembly are separate from runtime modules. Version is centralized in `version.py`.
- **Future refactor:** split the existing large Workbench class into presentation components, session controller and typed events as changes demand it. Do not mix a wholesale GUI rewrite with an unrelated patch. Favor simple dependency injection and clear interfaces over an unnecessary framework.

## Concurrency and lifecycle

- Never call Kafka, file/network I/O, slow serialization or synchronous waits on the Tk main thread. Keep callbacks bounded and nonblocking. Schedule UI updates via `after` and a queue. Never update Tk from a worker thread.
- Own each Kafka consumer on one worker thread; all its calls, assignment callbacks and commits run there. Serialize sends per producer. Use cancellation events and short bounded polling, preserve delivery uncertainty, and close consumers cleanly.
- Use bounded event queues, capped table rows/payload previews and operation timeouts. Avoid unbounded threads, queues, retry loops or implicit retries after ambiguous delivery. Separate independent instances with distinct IDs.
- Workers must never wait for the UI while the UI waits on workers. Close cooperatively with a documented timeout; warn when in-flight producer delivery is unknown.
- For every threading change, test cancellation, error propagation, repeated start/stop and responsiveness under load; use fake transport for deterministic tests.

## Desktop UI / accessibility

References: [Windows app design](https://learn.microsoft.com/windows/apps/design/) and [Apple Human Interface Guidelines: designing for macOS](https://developer.apple.com/design/human-interface-guidelines/designing-for-macos/).

- Prefer native Ttk controls, native dialogs, consistent spacing and system fonts; preserve keyboard focus and clear labels. Use platform conventions (Command shortcuts on macOS, Control on Windows/Linux), standard close behavior, familiar menus and independent resizable windows. Avoid overriding platform-specific interactions unnecessarily.
- Do not use color alone for meaning. Status text identifies acknowledgment/error, mode and assignment. Buttons must have a clear action, logical focus order and sufficient contrast.
- Design for 100%, 150% and 200% Windows scaling, macOS Retina screens, smaller laptops and keyboard-only use. Use scrollable panels and sensible minimum sizes instead of collapsing form controls; avoid hard-coded layout assumptions.
- No accidental write shortcuts. Explicit confirmations for committing group offsets or non-loopback plaintext use. Keep the primary action visible, destructive actions distinct, and message editors easy to reach.
- Test on Windows and macOS in actual desktop sessions, including keyboard, resizing, high DPI and (where practical) screen readers. Linux Xvfb provides automated layout regression, not proof of Windows/macOS accessibility or native visual compliance.
- Follow operating-system appearance, accessibility and shortcut guidance incrementally. The current Tk theme is a shared light design and not a fully native Fluent/AppKit or dark-mode implementation; do not claim formal HIG compliance without platform testing.

## Security and privacy

Threat model: an accidental connection to a wrong broker, malicious/large payloads, untrusted or corrupted package, unauthorized write/commit, exposed credentials, compromised dependencies and offensive input must not turn a teaching client into a production hazard.

- Default to localhost and a disposable topic/group; do not automatically create/delete topics or commit offsets. Clearly distinguish direct non-committing readers from group commits.
- Prefer TLS/SASL_SSL for remote connections; verify certificates and hostnames. Never add a setting that disables verification to troubleshoot. Avoid plaintext outside explicitly authorized isolated labs. Do not log, persist, export, inherit or pass secrets in process arguments. Redact error messages and validate metadata, topic and partition.
- Apply least privilege: no administrator/root requirement for Windows workbench or onefile portable; no automatic firewall changes or global security bypasses. Application-level startup diagnostics are bounded local files containing only version, platform, exception class and frame names/line numbers (no exception text, configuration, or data).
- Treat broker values as untrusted text; JSON parsing does not execute code. Cap displayed content. Future persistence requires explicit consent and platform keychain/credential-manager use for secrets, secure permissions and migration tests.
- CI uses minimal permissions, pinned Actions and pinned build dependencies. Verify checksums and test exact packaged downloads; never publish from a PR. Document supply-chain vulnerabilities and keep dependency updates reviewed. User-controlled signing/notarization is required before describing packages as signed/trusted by the OS.

## Testing and review gates

1. Offline regression tests for validation, routing, assignment, security, and lifecycle.
2. GUI regression on Xvfb; manual native Windows/macOS checks for UX changes.
3. Build and smoke-test each architecture. Test standalone portable and extracted folder archive in isolated directories; startup must not rely on an installed copy.
4. For broker-specific behavior, verify a disposable real cluster and record evidence. Never claim unsupported end-to-end testing.
5. Reviewer checks the changes and artifact(s) from the exact PR head. Maintainer alone merges/tags releases. No direct changes to main.
