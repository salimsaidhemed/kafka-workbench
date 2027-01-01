"""Validate the expected package types and write SHA-256 asset checksums."""
import hashlib
from pathlib import Path
import sys

target = sys.argv[1]
folder = Path("artifacts")
suffixes = {
    "windows-x64": ("-portable.zip", "-portable.exe", "-setup.exe"),
    "linux-x64": (".tar.gz", ".deb"),
    "macos-arm64": (".zip", ".pkg"),
    "macos-x86_64": (".zip", ".pkg"),
}
files = sorted(p for p in folder.iterdir() if p.is_file())
if len(files) != len(suffixes[target]) or any(sum(p.name.endswith(s) for p in files) != 1 for s in suffixes[target]):
    raise SystemExit(f"Unexpected package outputs for {target}: {files}")
lines = []
for p in files:
    if p.stat().st_size == 0:
        raise SystemExit(f"Empty package: {p}")
    with p.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    lines.append(f"{digest}  {p.name}")
(folder / f"SHA256SUMS-{target}.txt").write_text("\n".join(lines)+"\n", encoding="ascii", newline="\n")
