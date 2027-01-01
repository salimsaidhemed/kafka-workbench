"""Build the native, self-contained application on the current OS."""
from __future__ import annotations
from importlib.metadata import distributions
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import sysconfig

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from version import APP_VERSION


def collect_notices() -> Path:
    """Preserve license files available in installed distributions/Python."""
    target = ROOT / "build" / "third-party-notices"
    target.mkdir(parents=True, exist_ok=True)
    index = ["Third-party components used during packaging.",
             "Included license files are copied from installed distributions.",
             f"CPython {platform.python_version()}, Tcl/Tk, librdkafka and dependencies.",
             "Upstream sources: https://python.org/ https://www.tcl.tk/ https://github.com/confluentinc/librdkafka",
             ""]
    for dist in sorted(distributions(), key=lambda d: (d.metadata.get("Name") or "").lower()):
        name = dist.metadata.get("Name", "unknown")
        folder = target / "".join(c for c in name if c.isalnum() or c in "-_.")
        index.append(f"{name} {dist.version}: {dist.metadata.get('License-Expression') or 'see included files/upstream'}")
        for file in dist.files or []:
            if "license" not in file.name.lower() and "notice" not in file.name.lower() and "copying" not in file.name.lower() and "licenses" not in file.parts:
                continue
            src = Path(dist.locate_file(file))
            if src.is_file():
                folder.mkdir(exist_ok=True)
                name_to_use = "_".join(file.parts[-3:])
                shutil.copyfile(src, folder / name_to_use)
    for candidate in (Path(sys.base_prefix) / "LICENSE.txt", Path(sysconfig.get_path("stdlib")) / "LICENSE.txt"):
        if candidate.is_file():
            shutil.copyfile(candidate, target / "Python-LICENSE.txt")
            break
    # Tcl and Tk license.terms files are available in many Python distributions.
    import tkinter
    tcl = tkinter.Tcl()
    tcl_path = Path(tcl.eval("info library"))
    candidates = [tcl_path / "license.terms", *tcl_path.parent.glob("tk*/license.terms")]
    for candidate in candidates:
        if candidate.is_file():
            shutil.copyfile(candidate, target / f"{candidate.parent.name}-license.terms")
    (target / "INDEX.txt").write_text("\n".join(index)+"\n", encoding="utf-8")
    return target


def main():
    notices = collect_notices()
    subprocess.run([sys.executable,"packaging/generate_icon.py"],cwd=ROOT,check=True)
    args = [sys.executable, "-m", "PyInstaller", "--noconfirm", "--windowed",
            "--additional-hooks-dir", "packaging/hooks",
            "--add-data", "LICENSE:licenses", "--add-data", "README.md:docs",
            "--add-data", f"{notices.relative_to(ROOT).as_posix()}:licenses/third-party"]
    if sys.platform == "win32":
        args += ["--icon","build/branding/kafka-workbench.ico"]
    if sys.platform == "darwin":
        args += ["--icon","build/branding/kafka-workbench.icns",
                 "--osx-bundle-identifier","io.github.salimsaidhemed.kafka-workbench",
                 "--target-architecture",platform.machine()]
    subprocess.run(args+["--onedir","--name","KafkaWorkbench","launcher.py"],cwd=ROOT,check=True)
    if sys.platform == "win32":
        # Separate one-file output and work directory. The installer remains onedir.
        (ROOT/"build"/"portable-spec").mkdir(parents=True,exist_ok=True)
        subprocess.run(args+["--onefile","--name","KafkaWorkbenchPortable",
            "--distpath","dist/portable","--workpath","build/portable",
            "--specpath","build/portable-spec","launcher.py"],cwd=ROOT,check=True)
    print(f"Built Kafka Workbench {APP_VERSION} for {sys.platform}/{platform.machine()}")


if __name__ == "__main__":
    main()
