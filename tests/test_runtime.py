from pathlib import Path
from tempfile import TemporaryDirectory
import sys
import unittest
import zipfile

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from runtime import record_startup_failure
import importlib.util
spec=importlib.util.spec_from_file_location("workbench_windows_portable",Path(__file__).resolve().parents[1]/"packaging"/"windows_portable.py")
module=importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
archive_folder=module.archive_folder


class RuntimeTests(unittest.TestCase):
    def test_diagnostics_do_not_log_exception_text(self):
        with TemporaryDirectory() as td:
            folder=Path(td)
            try:
                raise RuntimeError("secret-password-and-payload")
            except RuntimeError as exc:
                log=record_startup_failure(exc,folder)
            self.assertIn("error=RuntimeError",log.read_text())
            self.assertNotIn("secret-password-and-payload",log.read_text())
            self.assertLessEqual(log.stat().st_size,32768)
            log.write_bytes(b"x"*32768)
            record_startup_failure(ValueError("secret"),folder)
            self.assertLessEqual(log.stat().st_size,32768)
            self.assertNotIn("secret",log.read_text())

    def test_portable_folder_keeps_hidden_and_nested_dependencies(self):
        with TemporaryDirectory() as td:
            root=Path(td)
            source=root/"KafkaWorkbench"
            (source/"_internal"/"nested").mkdir(parents=True)
            (source/"KafkaWorkbench.exe").write_bytes(b"fixture")
            (source/"_internal"/"nested"/".load-order").write_bytes(b"fixture")
            destination=root/"portable.zip"
            archive_folder(source,destination)
            with zipfile.ZipFile(destination) as z:
                self.assertIn("KafkaWorkbench/_internal/nested/.load-order",z.namelist())
                self.assertIsNone(z.testzip())
            with self.assertRaises(ValueError):
                archive_folder(root,destination)

