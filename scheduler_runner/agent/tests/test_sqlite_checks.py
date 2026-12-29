"""Neutral SQLite checks: aliases, path rejection, link checks, FK integrity."""
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import stat
import tempfile
from types import SimpleNamespace
import unittest

from scheduler_runner.agent.storage import sqlite_checks
from scheduler_runner.tasks.reports.storage import kpi_sqlite_store as kpi


class AliasTests(unittest.TestCase):
    def test_store_error_is_shared_identity(self):
        self.assertIs(kpi.StoreError, sqlite_checks.StoreError)
        self.assertTrue(issubclass(sqlite_checks.StoreError, ValueError))

    def test_legacy_private_names_alias_public(self):
        self.assertIs(kpi._safe_path, sqlite_checks.safe_path)
        self.assertIs(kpi._absolute, sqlite_checks.absolute_path)
        self.assertIs(kpi._check_integrity, sqlite_checks.check_integrity)

    def test_errors_raised_by_public_are_catchable_as_legacy(self):
        with self.assertRaises(kpi.StoreError):
            sqlite_checks.absolute_path("relative.sqlite")


class AbsolutePathTests(unittest.TestCase):
    def test_absolute_path_returns_path(self):
        value = sqlite_checks.absolute_path(Path(tempfile.gettempdir()) / "example.sqlite")
        self.assertIsInstance(value, Path)
        self.assertEqual(value, Path(tempfile.gettempdir()) / "example.sqlite")

    def test_relative_path_rejected(self):
        with self.assertRaisesRegex(sqlite_checks.StoreError, "^storage_path_not_explicit$"):
            sqlite_checks.absolute_path("example.sqlite")

    def test_parent_traversal_rejected(self):
        with self.assertRaisesRegex(sqlite_checks.StoreError, "^storage_path_not_explicit$"):
            sqlite_checks.absolute_path(Path(tempfile.gettempdir()) / ".." / "example.sqlite")


class SafePathTests(unittest.TestCase):
    def test_windows_reparse_point_rejected_even_for_regular_file(self):
        info = SimpleNamespace(st_mode=stat.S_IFREG, st_nlink=1, st_file_attributes=0x400)
        candidate = SimpleNamespace(lstat=lambda: info)
        with self.assertRaisesRegex(sqlite_checks.StoreError, "^unsafe_storage_path$"):
            sqlite_checks.safe_path(candidate, missing_ok=True)

    def test_missing_without_missing_ok_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            missing = Path(temp) / "absent.sqlite"
            with self.assertRaisesRegex(sqlite_checks.StoreError, "^missing_storage_path$"):
                sqlite_checks.safe_path(missing)

    def test_missing_with_missing_ok_returns_false(self):
        with tempfile.TemporaryDirectory() as temp:
            missing = Path(temp) / "absent.sqlite"
            self.assertFalse(sqlite_checks.safe_path(missing, missing_ok=True))

    def test_regular_file_accepted(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "data.sqlite"
            path.write_bytes(b"")
            self.assertTrue(sqlite_checks.safe_path(path))

    def test_directory_accepted_as_directory(self):
        with tempfile.TemporaryDirectory() as temp:
            self.assertTrue(sqlite_checks.safe_path(Path(temp), directory=True))

    def test_directory_rejected_as_file(self):
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaisesRegex(sqlite_checks.StoreError, "^unsafe_storage_path$"):
                sqlite_checks.safe_path(Path(temp))

    def test_file_rejected_as_directory(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "data.sqlite"
            path.write_bytes(b"")
            with self.assertRaisesRegex(sqlite_checks.StoreError, "^unsafe_storage_path$"):
                sqlite_checks.safe_path(path, directory=True)

    @unittest.skipUnless(hasattr(os, "symlink"), "symlinks unavailable")
    def test_symlink_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            target = Path(temp) / "target.sqlite"
            target.write_bytes(b"")
            link = Path(temp) / "link.sqlite"
            try:
                link.symlink_to(target)
            except (OSError, NotImplementedError):
                self.skipTest("symlink creation not permitted")
            with self.assertRaisesRegex(sqlite_checks.StoreError, "^unsafe_storage_path$"):
                sqlite_checks.safe_path(link)

    @unittest.skipUnless(hasattr(os, "link"), "hard links unavailable")
    def test_hard_linked_file_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            target = Path(temp) / "target.sqlite"
            target.write_bytes(b"")
            link = Path(temp) / "link.sqlite"
            try:
                os.link(target, link)
            except (OSError, NotImplementedError):
                self.skipTest("hard link creation not permitted")
            with self.assertRaisesRegex(sqlite_checks.StoreError, "^unsafe_storage_path$"):
                sqlite_checks.safe_path(link)


class IntegrityTests(unittest.TestCase):
    def test_clean_memory_database_passes(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            db.execute("INSERT INTO t VALUES (1)")
            self.assertIsNone(sqlite_checks.check_integrity(db))

    def test_foreign_key_violation_rejected(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("PRAGMA foreign_keys=OFF")
            db.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
            db.execute("CREATE TABLE child (id INTEGER PRIMARY KEY, "
                       "parent_id INTEGER REFERENCES parent(id))")
            db.execute("INSERT INTO child VALUES (1, 99)")
            with self.assertRaisesRegex(sqlite_checks.StoreError, "^sqlite_integrity_failure$"):
                sqlite_checks.check_integrity(db)

    def test_legacy_alias_reports_same_failure(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("PRAGMA foreign_keys=OFF")
            db.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
            db.execute("CREATE TABLE child (id INTEGER PRIMARY KEY, "
                       "parent_id INTEGER REFERENCES parent(id))")
            db.execute("INSERT INTO child VALUES (1, 99)")
            with self.assertRaisesRegex(kpi.StoreError, "^sqlite_integrity_failure$"):
                kpi._check_integrity(db)


if __name__ == "__main__":
    unittest.main()
