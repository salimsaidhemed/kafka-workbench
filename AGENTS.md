# Kafka Workbench development

- Work from the latest `main` on a dedicated feature or fix branch. Do not push implementation changes directly to `main`.
- Open a PR with a concise summary and test results. The repository owner tests and merges; do not merge on their behalf.
- Keep the producer, consumer, direct assignment and group subscription behavior consistent with real Kafka; do not create or delete topics implicitly.
- Keep cluster credentials and event data local. Do not add credentials, machine-specific paths, or real production payloads to repository files or Actions.
- Run the offline Python unittest suite, then verify the CI matrix. On Linux run GUI tests under Xvfb (offscreen is suitable for local regression); live broker tests use a disposable lab.
- Preserve the source launchers and frozen multi-instance behavior. Keep the release version in `version.py`.
- PRs produce downloadable packages; only version tags publish GitHub Releases. Do not create a release or tag without maintainer approval.

## Architectural requirements for every iteration
- Read [docs/architecture.md](docs/architecture.md) before implementing. Keep UI, lifecycle, Kafka transport, diagnostics and packaging concerns separate; favor small focused changes.
- All slow work runs off the GUI thread. Workers use cancellation, bounded queues/timeouts and deterministic cleanup; only the main thread touches Qt widgets. Add concurrency and responsiveness tests for changed behavior.
- Follow Windows and macOS desktop UI conventions, keyboard shortcuts, resizable/high-DPI layouts, clear labels and accessible focus/contrast. Test on both platforms for UI changes; disclose gaps rather than claiming native compliance.
- Security by design: TLS verification stays on, enforce least privilege, no implicit writes/commits, avoid credential/payload persistence, no secrets in logs or repo, package checksums and pinned trusted dependencies.
- For distribution changes test the actual downloaded portable file/archive and installer; review Qt third-party licensing and replacement/rebuild instructions. Do not merge on green CI alone: request maintainer's manual platform and real lab validation.
