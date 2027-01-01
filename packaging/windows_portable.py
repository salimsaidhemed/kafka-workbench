"""Create complete Windows portable downloads, including standalone one-file EXE."""
from __future__ import annotations
from pathlib import Path
import shutil
import sys
import zipfile

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from version import APP_VERSION


def archive_folder(source: Path, destination: Path):
    # Unlike Compress-Archive, include all regular files, including hidden ones.
    if not (source/"KafkaWorkbench.exe").is_file() or not (source/"_internal").is_dir():
        raise ValueError(f"Incomplete onedir build: {source}")
    with zipfile.ZipFile(destination,"w",compression=zipfile.ZIP_DEFLATED,compresslevel=6) as z:
        for path in sorted(source.rglob("*")):
            if path.is_file():
                if not path.resolve().is_relative_to(source.resolve()):
                    raise ValueError(f"Portable file links outside bundle: {path.name}")
                z.write(path,Path(source.name)/path.relative_to(source))
    with zipfile.ZipFile(destination) as z:
        if z.testzip() is not None:
            raise ValueError("Portable ZIP CRC check failed")


def main():
    artifacts=ROOT/"artifacts"
    artifacts.mkdir(exist_ok=True)
    prefix=f"Kafka-Workbench-{APP_VERSION}-windows-x64"
    archive_folder(ROOT/"dist"/"KafkaWorkbench",artifacts/f"{prefix}-portable.zip")
    source=ROOT/"dist"/"portable"/"KafkaWorkbenchPortable.exe"
    if not source.is_file():
        raise FileNotFoundError(source)
    shutil.copy2(source,artifacts/f"{prefix}-portable.exe")


if __name__=="__main__":
    main()
