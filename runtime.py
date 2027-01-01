"""Application lifetime helpers independent of Tk and Kafka."""
from __future__ import annotations

import os
from pathlib import Path
import platform
import sys
import traceback
from datetime import datetime, timezone

from version import APP_VERSION


def instance_command():
    """Open independent windows from source, onedir, and onefile packages."""
    if getattr(sys,"frozen",False):
        return [sys.executable], str(Path(sys.executable).resolve().parent), {
            **os.environ,"PYINSTALLER_RESET_ENVIRONMENT":"1"
        }
    script=Path(__file__).resolve().with_name("launcher.py")
    return [sys.executable,str(script)],str(script.parent),os.environ.copy()


def log_directory() -> Path:
    """Local per-user state, never the application or working directory."""
    if sys.platform=="win32":
        return Path(os.environ.get("LOCALAPPDATA") or Path.home()/"AppData"/"Local")/"KafkaWorkbench"/"logs"
    if sys.platform=="darwin":
        return Path.home()/"Library"/"Logs"/"KafkaWorkbench"
    return Path(os.environ.get("XDG_STATE_HOME") or Path.home()/".local"/"state")/"kafka-workbench"/"logs"


def record_startup_failure(exc: BaseException, directory: Path | None=None) -> Path:
    """Write bounded local diagnostics without exception text, payloads, or secrets."""
    folder=directory if directory is not None else log_directory()
    folder.mkdir(parents=True,exist_ok=True)
    path=folder/"startup.log"
    line=f"{datetime.now(timezone.utc).isoformat()} version={APP_VERSION} platform={platform.system()} frozen={bool(getattr(sys,'frozen',False))} error={type(exc).__name__}\n"
    if isinstance(exc, OSError) and exc.errno is not None:
        line+=f"errno={exc.errno}\n"
    for frame in traceback.extract_tb(exc.__traceback__):
        # Filename basename and locations only; no source text or local variables.
        line+=f"  {Path(frame.filename).name}:{frame.lineno} {frame.name}\n"
    # Bound the individual entry as well as rollover. Do not retain earlier logs.
    payload=line.encode("utf-8","replace")[-8192:]
    if path.exists() and path.stat().st_size+len(payload)>32768:
        path.unlink()
    with path.open("ab") as file:
        file.write(payload)
    return path
