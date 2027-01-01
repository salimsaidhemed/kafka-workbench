# Kafka Workbench development

- Work from the latest `main` on a dedicated feature or fix branch. Do not push implementation changes directly to `main`.
- Open a PR with a concise summary and test results. The repository owner tests and merges; do not merge on their behalf.
- Keep the producer, consumer, direct assignment and group subscription behavior consistent with real Kafka; do not create or delete topics implicitly.
- Keep cluster credentials and event data local. Do not add credentials, machine-specific paths, or real production payloads to repository files or Actions.
- Run the offline Python unittest suite, then verify the CI matrix. On Linux run GUI tests under Xvfb; live broker tests use a disposable lab.
- Preserve the source launchers and frozen multi-instance behavior. Keep the release version in `version.py`.
- PRs produce downloadable packages; only version tags publish GitHub Releases. Do not create a release or tag without maintainer approval.
