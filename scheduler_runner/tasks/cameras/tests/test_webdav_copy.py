"""Local WebDAV tests with a simulated rclone."""
from contextlib import nullcontext
from types import SimpleNamespace
import os
import subprocess
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from scheduler_runner.tasks.cameras import webdav_copy as wd


ENABLED = """[DEFAULT]
PVZ_ID=Точка-001
ENV_MODE=test
[AGENT]
enabled=true
point=LAB-001
[WEBDAV_COPY]
enabled=true
mode=shadow
destination=mail:shadow/LAB-001
"""


class WebDAVTests(unittest.TestCase):
    def test_target_only_explicit_shadow(self):
        setup = self.enterContext(tempfile.TemporaryDirectory())
        temporary_ini = Path(setup).resolve()/"pvz_config.ini"
        temporary_ini.write_text(ENABLED, encoding="utf-8")
        self.enterContext(patch.dict(os.environ, PVZ_CONFIG_PATH=str(temporary_ini)))
        from scheduler_runner import runner
        args = SimpleNamespace(user="operator", task="WebDAVShadowCopy", detailed_logs=False, current_time=None)
        with patch.object(runner, "parse_arguments", return_value=args), \
                patch.object(runner, "configure_logger"), patch.object(runner, "run_subprocess") as launch:
            ini = temporary_ini
            for disabled in ("[DEFAULT]\nenabled=true\n", ENABLED.replace("enabled=true", "", 1),
                             ENABLED.replace("[WEBDAV_COPY]\nenabled=true", "[WEBDAV_COPY]"),
                             ENABLED.replace("enabled=true", "enabled=false")):
                ini.write_text(disabled, encoding="utf-8")
                self.assertEqual(wd.run()["reason"], "disabled")
                with self.assertRaises(SystemExit) as result:
                    runner.main()
                self.assertEqual(result.exception.code, 0)
                launch.assert_not_called()
            for bad in ("cameras/LAB-001", "shadow/LAB-002", "shadow/../LAB-001"):
                ini.write_text(ENABLED.replace("shadow/LAB-001", bad), encoding="utf-8")
                with self.assertRaises(ValueError):
                    wd.runner_task(args.task)
            ini.write_text(ENABLED, encoding="utf-8")
            with self.assertRaises(SystemExit) as result:
                runner.main()
            self.assertEqual(result.exception.code, 0)
            self.assertEqual(launch.call_args.kwargs["args"], ["webdav", str(ini)])

    def test_sharing_violation_prevents_parallel_copy(self):
        error = OSError("sharing violation")
        error.winerror = 32
        with patch.dict("sys.modules", {"_winapi": unittest.mock.Mock()}) as modules:
            modules["_winapi"].CreateFile.side_effect = error
            with self.assertRaises(BlockingIOError), wd._exclusive(Path("rclone.conf")):
                self.fail("overlapping transfer")

    def test_select_only_stable_closed_media(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for name in ("ready.MP4", "ready.jpg", "new.jpg", "old.jpg", "changing.mp4",
                         "empty.jpg", "busy.mp4", "unfinished.mp4.part", "metadata.json"):
                path = root / name
                path.write_bytes(b"" if name == "empty.jpg" else b"frame")
                if name != "new.jpg":
                    stamp = time.time() - (400000 if name == "old.jpg" else 600)
                    os.utime(path, (stamp, stamp))
            with patch.object(wd.time, "sleep", lambda _: (root/"changing.mp4").write_bytes(b"growing")), \
                    patch.object(wd, "_closed", lambda p: p.name != "busy.mp4"):
                backlog = {}
                self.assertEqual(list(wd.stable_files(root, 3, 120, backlog=backlog)), ["ready.MP4", "ready.jpg"])
                self.assertEqual(backlog, dict(older_than_window_files=1, older_than_window_bytes=5))

    def test_reject_unsafe_destinations(self):
        for bad in ("mail:", "mail:/", ":webdav:folder", "mail:../folder", "D:/camera", "--config:dir"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                wd._destination(bad)
        self.assertEqual(wd._destination("mail:cameras/PVZ_115"), "mail:cameras/PVZ_115")

    def _pass(self, action):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder).resolve()
            source = root / "archive"
            source.mkdir()
            config = root / "rclone.conf"
            config.write_text("[mail]\ntype=webdav\nurl=https://example.invalid/\n")
            media = source / "clip.mp4"
            media.write_bytes(b"frame")
            os.utime(media, (time.time()-600,)*2)
            ini = root / "test.ini"
            ini.write_text(ENABLED + f"source={source}\nrclone={ini}\nconfig={config}\ntimeout_seconds=7\n",
                           encoding="utf-8")

            def invoke(cmd, **kwargs):
                self.assertEqual(kwargs["timeout"], 7)
                self.assertEqual(kwargs["input"], b"clip.mp4\n")
                self.assertEqual(cmd[cmd.index("--bwlimit")+1], "512k")
                self.assertIn("--immutable", cmd)
                self.assertIn("--size-only", cmd)
                response = action(media)
                if isinstance(response, subprocess.CompletedProcess):
                    return response
                return subprocess.CompletedProcess(cmd, 0, stderr=(
                    b'{"stats":{"transfers":0,"checks":1,"errors":0,"bytes":0}}'))

            with patch.object(wd, "os", environ={}) as platform, \
                    patch.object(wd, "_exclusive", return_value=nullcontext()), \
                    patch.object(wd.time, "sleep"), patch.object(wd, "_closed", return_value=True), \
                    patch.object(subprocess, "CREATE_NO_WINDOW", 0, create=True), \
                    patch.object(subprocess, "run", side_effect=invoke) as process:
                platform.name = "nt"
                platform.walk = os.walk
                result = wd.run(ini)
                process.assert_called_once()
                return result

    def test_source_changed(self):
        for action in (lambda p: p.write_bytes(b"growing"), lambda p: os.utime(p, None)):
            with self.subTest(action=action):
                result = self._pass(action)
                self.assertFalse(result["complete"])
                self.assertEqual(result["reason"], "source_changed")

    def test_conflict_and_interruption(self):
        for rc, log, reason in ((6, b"immutable file modified", "destination_conflict"),
                                (130, b"interrupted", "copy_error")):
            result = self._pass(lambda _: subprocess.CompletedProcess([], rc, stderr=log))
            self.assertFalse(result["complete"])
            self.assertEqual(result["reason"], reason)
            self.assertIsNone(result["copied"])

    def test_timeout(self):
        def expire(_):
            raise subprocess.TimeoutExpired("rclone", 7)
        result = self._pass(expire)
        self.assertFalse(result["complete"])
        self.assertEqual(result["reason"], "rclone_timeout")
        self.assertIsNone(result["bytes"])

    def test_size_skip(self):
        result = self._pass(lambda _: None)
        self.assertTrue(result["complete"])
        self.assertEqual(result["reason"], "skipped_by_size")
        self.assertEqual(result["skipped_by_size"], 1)
