#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
if ! command -v python3 >/dev/null; then
  echo "Install Python 3.10+ first (including Tkinter)." >&2; exit 1
fi
if ! python3 -c 'import sys; assert sys.version_info >= (3,10); import tkinter' ; then
  echo "Python 3.10+ and Tkinter are required. On Ubuntu/WSL: sudo apt install python3-tk python3-venv" >&2; exit 1
fi
if [ ! -x .venv/bin/python ]; then
  python3 -m venv .venv
fi
if ! .venv/bin/python -c 'import confluent_kafka' >/dev/null 2>&1; then
  .venv/bin/python -m pip install -r requirements.txt
fi
exec .venv/bin/python launcher.py
