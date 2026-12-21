"""R4: traversal failures are not evidence of an empty archive."""
import logging
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import delivery
from scheduler_runner.tasks.cameras.copy_attempt import run_attempt
from scheduler_runner.tasks.operations.copy_result import validate_reading


class CopyScanCompleteness(unittest.TestCase):
    def test_denied_walk_is_not_no_files_and_does_not_change_legacy_decisions(self):
        with tempfile.TemporaryDirectory() as working:
            source, dest = (Path(working)/name for name in ("source","destination"))
            source.mkdir()
            dest.mkdir()

            def denied(path, *, onerror=None):
                if onerror:
                    onerror(PermissionError("synthetic"))
                return iter(())

            with patch.object(os, "walk", denied):
                attempt, failure, shutdown = run_attempt((source,), dest, max_age_days=3, conflict_mode="skip",
                    logger=logging.Logger("fixture"), shutdown_enabled=True, shutdown_if_no_files=True)
            self.assertEqual((attempt.reason,attempt.encountered,attempt.complete),("copy_error",None,False))
            self.assertIsNone(failure)
            self.assertTrue(shutdown)  # legacy decision only; no OS invocation
            validate_reading(attempt.reason,attempt.reading("ce4eccf7-81b9-4bab-801f-cb903a5eff1a"))

    def test_metadata_race_does_not_hide_known_copy(self):
        with tempfile.TemporaryDirectory() as working:
            source, dest = (Path(working)/name for name in ("source","destination"))
            source.mkdir()
            dest.mkdir()
            good, missing = (source/name for name in ("good","vanishing"))
            good.touch()
            original = Path.stat

            def stat(path, **kwargs):
                if path == missing:
                    raise PermissionError("synthetic")
                return original(path, **kwargs)

            def listing(path, **kwargs):
                return iter([(source, [], [good.name, missing.name])]) if Path(path)==source else iter(())

            with patch.object(os,"walk",listing), patch.object(Path,"stat",stat):
                attempt, _, _ = run_attempt((source,), dest, max_age_days=3, conflict_mode="skip",
                                             logger=logging.Logger("fixture"))
            self.assertEqual((attempt.reason,attempt.copied,attempt.complete),("partial",1,False))
            validate_reading(attempt.reason,attempt.reading("ce4eccf7-81b9-4bab-801f-cb903a5eff1a"))
