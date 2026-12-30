"""Local WebDAV tests with a simulated rclone."""
from contextlib import nullcontext
import os
import subprocess
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from scheduler_runner.tasks.cameras import webdav_copy as wd


class WebDAVTests(unittest.TestCase):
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
                self.assertEqual(list(wd.stable_files(root, 3, 120)), ["ready.MP4", "ready.jpg"])

    def test_reject_unsafe_destinations(self):
        for bad in ("mail:", "mail:/", ":webdav:folder", "mail:../folder", "D:/camera", "--config:dir"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                wd._destination(bad)
        self.assertEqual(wd._destination("mail:cameras/PVZ_115"), "mail:cameras/PVZ_115")

    def _pass(self, action):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder).resolve()
            media = root / "clip.mp4"
            media.write_bytes(b"frame")
            os.utime(media, (time.time()-600,)*2)
            ini = root / "test.ini"
            ini.write_text(f"[WEBDAV_COPY]\nsource={root}\nrclone={ini}\nconfig={ini}\n"
                           "destination=mail:lab\ntimeout_seconds=7\n", encoding="utf-8")

            def invoke(cmd, **kwargs):
                self.assertEqual(kwargs["timeout"], 7)
                self.assertEqual(kwargs["input"], b"clip.mp4\n")
                action(media)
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
