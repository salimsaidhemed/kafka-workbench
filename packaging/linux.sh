#!/usr/bin/env bash
# Package the frozen app (no system Python required) for x86_64 Linux.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
version="$(python -c 'from version import APP_VERSION; print(APP_VERSION)')"
mkdir -p artifacts
tar -C dist -czf "artifacts/Kafka-Workbench-${version}-linux-x64-portable.tar.gz" KafkaWorkbench

stage="$(mktemp -d)"
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/opt/kafka-workbench" "$stage/usr/bin" "$stage/usr/share/applications" \
    "$stage/usr/share/doc/kafka-workbench" "$stage/usr/share/icons/hicolor/256x256/apps" "$stage/DEBIAN"
cp -a dist/KafkaWorkbench/. "$stage/opt/kafka-workbench/"
ln -s /opt/kafka-workbench/KafkaWorkbench "$stage/usr/bin/kafka-workbench"
cp LICENSE "$stage/usr/share/doc/kafka-workbench/copyright"
cp build/branding/kafka-workbench.png "$stage/usr/share/icons/hicolor/256x256/apps/kafka-workbench.png"
cat > "$stage/usr/share/applications/kafka-workbench.desktop" <<'DESKTOP'
[Desktop Entry]
Type=Application
Name=Kafka Workbench
Comment=Kafka producer and consumer lab
Exec=/opt/kafka-workbench/KafkaWorkbench
Terminal=false
Icon=kafka-workbench
Categories=Development;Network;
DESKTOP
chmod 644 "$stage/usr/share/applications/kafka-workbench.desktop"
cat > "$stage/DEBIAN/control" <<CONTROL
Package: kafka-workbench
Version: $version
Section: devel
Priority: optional
Architecture: amd64
Maintainer: Kafka Workbench contributors <noreply@github.com>
Depends: libc6 (>= 2.35), libx11-6, libxext6, libxrender1, libfontconfig1, libxcb1, libx11-xcb1, libxcb-cursor0, libxcb-icccm4, libxcb-image0, libxcb-util1, libxcb-xinput0, libxcb-keysyms1, libxcb-randr0, libxcb-render0, libxcb-render-util0, libxcb-shape0, libxcb-xfixes0, libxcb-xkb1, libxkbcommon0, libxkbcommon-x11-0, libgl1, libegl1, libdbus-1-3, libfreetype6, libglib2.0-0, libxi6, libsm6, libice6, ca-certificates
Description: Desktop Kafka producer and consumer workbench
 A local graphical Kafka utility for learning partition routing and consumer groups.
CONTROL
dpkg-deb --root-owner-group --build "$stage" "artifacts/kafka-workbench_${version}_amd64.deb"
dpkg-deb --info "artifacts/kafka-workbench_${version}_amd64.deb"
