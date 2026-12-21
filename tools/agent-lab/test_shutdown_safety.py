"""Offline regression: OS and external notifications are always mocked."""
import logging
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

from run_lab import prepare_config


class ShutdownSafety(unittest.TestCase):
    def test_test_mode_never_invokes_os_and_copy_reports_failure(self):
        path = Path(__file__).resolve()
        result = subprocess.run(
            [sys.executable, str(path), "--exercise-shutdown"],
            cwd=path.parents[2], capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def exercise_shutdown(self):
        # A fresh interpreter is essential: prepare_config changes env, not
        # cached config modules or package attributes in a shared test runner.
        for restore in (patch.dict(os.environ, {}), patch.object(tempfile, "tempdir", tempfile.tempdir),
                        patch.object(sys, "dont_write_bytecode", sys.dont_write_bytecode)):
            restore.start()
            self.addCleanup(restore.stop)
        with tempfile.TemporaryDirectory() as working:
            prepare_config(Path(working), "LAB-001")
            from config import base_config
            self.assertEqual(base_config.ENV_MODE, "test")
            fake = ModuleType("scheduler_runner.utils.notifications")
            fake.send_notification = lambda **_: self.fail("unexpected notification")
            with patch.dict(sys.modules, {fake.__name__: fake}):
                from scheduler_runner.tasks.cameras import CopyScript as copy
            from scheduler_runner.utils import system

            logger = logging.getLogger("shutdown-regression")
            with patch.object(system.subprocess, "run") as os_run:
                with self.assertLogs(logger, level="INFO") as direct:
                    self.assertFalse(system.SystemUtils.shutdown_computer(logger, force=True))
                self.assertIn("SHUTDOWN_BLOCKED", "\n".join(direct.output))
                args = SimpleNamespace(shutdown=1, no_shutdown_delay=False)
                with patch.object(copy.time, "sleep") as sleep:
                    with self.assertLogs(logger, level="INFO"):
                        copy.shutdown_computer(args, logger)
                    sleep.assert_not_called()
                # Copy CLI entry point: both success and failure can request shutdown.
                for copied in (True, False):
                    src, dst = Path(working)/"D", Path(working)/"O"
                    src.mkdir(exist_ok=True)
                    dst.mkdir(exist_ok=True)
                    (src/"sample").touch()
                    with (patch.object(sys, "argv", ["CopyScript", "--shutdown", "1",
                                                     "--source_dir", str(src), "--dest_dir", str(dst)]),
                          patch.object(copy, "configure_logger", return_value=logger),
                          patch.object(copy, "copy_recent_files", return_value={
                              "CopiedFiles": int(copied), "FileCopyingErrors": int(not copied)}),
                          patch.object(copy, "send_failure_notification") as notice,
                          patch.object(copy.time, "sleep") as sleep,
                          self.assertLogs(logger, level="INFO") as log):
                        if copied:
                            copy.main()
                        else:
                            with self.assertRaises(SystemExit) as exc:
                                copy.main()
                            self.assertEqual(exc.exception.code, 1)
                        self.assertEqual(notice.call_count, int(not copied))
                        self.assertIn("SHUTDOWN_BLOCKED", "\n".join(log.output))
                        sleep.assert_not_called()
                os_run.assert_not_called()

                # Production branch is asserted only against a mock OS.
                os_run.return_value = SimpleNamespace(returncode=0)
                with patch.object(base_config, "ENV_MODE", "production"), patch.object(system.sys, "platform", "win32"):
                    self.assertTrue(system.SystemUtils.shutdown_computer(logger, force=True))
                os_run.assert_called_once_with(["shutdown", "/s", "/t", "60", "/f"],
                                               check=True, capture_output=True, text=True)


if __name__ == "__main__":
    if sys.argv[1:] == ["--exercise-shutdown"]:
        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
        suite = unittest.TestSuite([ShutdownSafety("exercise_shutdown")])
        raise SystemExit(0 if unittest.TextTestRunner().run(suite).wasSuccessful() else 1)
    unittest.main()
