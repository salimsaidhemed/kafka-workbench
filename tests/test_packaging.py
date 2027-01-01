"""Offline regression tests for opening independent source/frozen instances."""
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import runtime
from version import APP_VERSION

class PackagingTests(unittest.TestCase):
    def test_source_instance_command(self):
        with patch.object(sys, "frozen", False, create=True):
            command,cwd,env=runtime.instance_command()
        self.assertEqual(command[0],sys.executable)
        self.assertEqual(Path(command[1]).name,"launcher.py")
        self.assertEqual(Path(cwd),Path(command[1]).parent)
        self.assertEqual(env,os.environ.copy())

    def test_frozen_independent_instance(self):
        executable=str(Path("/opt/workbench/KafkaWorkbench").resolve())
        with patch.object(sys,"frozen",True,create=True), patch.object(sys,"executable",executable):
            command,cwd,env=runtime.instance_command()
        self.assertEqual(command,[executable])
        self.assertEqual(cwd,str(Path(executable).parent))
        self.assertEqual(env["PYINSTALLER_RESET_ENVIRONMENT"],"1")

    def test_version(self):
        self.assertRegex(APP_VERSION,r"^\d+\.\d+\.\d+$")
        self.assertEqual(runtime.APP_VERSION,APP_VERSION)

if __name__=="__main__":
    unittest.main()
