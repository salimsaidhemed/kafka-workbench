#!/usr/bin/env bash
# Native .app ZIP + installer .pkg. No Developer ID/notarization configured.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
version="$(python -c 'from version import APP_VERSION; print(APP_VERSION)')"
arch="$(uname -m)"
mkdir -p artifacts
bundle="dist/KafkaWorkbench.app"
# ditto preserves the symlinks in a PyInstaller .app.
ditto -c -k --sequesterRsrc --keepParent "$bundle" "artifacts/Kafka-Workbench-${version}-macos-${arch}-portable.zip"
pkgbuild --component "$bundle" --install-location /Applications \
    --identifier io.github.salimsaidhemed.kafka-workbench --version "$version" \
    "artifacts/Kafka-Workbench-${version}-macos-${arch}-installer.pkg"
