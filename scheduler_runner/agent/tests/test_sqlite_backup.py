"""Neutral SQLite backup helper: private file, sidecars, restore, mismatches."""
from contextlib import closing
import os
import sqlite3
import stat
import tempfile
from pathlib import Path
import unittest

from scheduler_runner.agent.storage import sqlite_backup
from scheduler_runner.agent.storage.sqlite_checks import StoreError


class Rejected(ValueError):
    """Stand-in for a caller-owned exception type."""


def _reader(path):
    return lambda: sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, isolation_level=None)


def _version(db):
    return db.execute("PRAGMA user_version").fetchone()[0]


def _seed(path, rows=((1, "a"), (2, "b")), version=1, wal=False):
    with closing(sqlite3.connect(path)) as db:
        if wal:
            db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)")
        db.executemany("INSERT INTO t VALUES (?,?)", rows)
        db.execute(f"PRAGMA user_version={version}")
        db.commit()


class ExistingTargetTests(unittest.TestCase):
    def test_fresh_path_reports_no_target(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.assertFalse(sqlite_backup.existing_target(root / "copy.sqlite"))

    def test_existing_file_blocks_backup_and_is_untouched(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, backup = root / "source.sqlite", root / "copy.sqlite"
            _seed(source)
            backup.write_bytes(b"sentinel")
            with self.assertRaisesRegex(StoreError, "^backup_exists$"):
                with closing(sqlite3.connect(source)) as db:
                    sqlite_backup.backup_and_verify(
                        backup, db, reader=_reader(source), expected_version=1,
                        read_version=_version, tables=("t",), error=StoreError)
            self.assertEqual(backup.read_bytes(), b"sentinel")

    def test_sidecar_alone_blocks_backup(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, backup = root / "source.sqlite", root / "copy.sqlite"
            _seed(source)
            backup.with_name(backup.name + "-wal").write_bytes(b"")
            with self.assertRaisesRegex(Rejected, "^backup_exists$"):
                with closing(sqlite3.connect(source)) as db:
                    sqlite_backup.backup_and_verify(
                        backup, db, reader=_reader(source), expected_version=1,
                        read_version=_version, tables=("t",), error=Rejected)
            self.assertFalse(backup.exists())


class CreateTests(unittest.TestCase):
    def test_create_is_exclusive_and_private(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "copy.sqlite"
            sqlite_backup.create_private_file(path)
            self.assertEqual(path.read_bytes(), b"")
            if os.name == "posix":
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            with self.assertRaises(FileExistsError):
                sqlite_backup.create_private_file(path)


class BackupTests(unittest.TestCase):
    def test_restore_in_memory_matches_writer_snapshot(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, backup = root / "source.sqlite", root / "copy.sqlite"
            _seed(source, wal=True)
            with closing(sqlite3.connect(source, isolation_level=None)) as db:
                db.execute("BEGIN IMMEDIATE")
                try:
                    self.assertIsNone(sqlite_backup.backup_and_verify(
                        backup, db, reader=_reader(source), expected_version=1,
                        read_version=_version, tables=("t",), error=StoreError))
                    self.assertTrue(db.in_transaction)
                finally:
                    db.rollback()
            if os.name == "posix":
                self.assertEqual(stat.S_IMODE(backup.stat().st_mode), 0o600)
            with closing(sqlite3.connect(backup)) as copy:
                self.assertEqual(_version(copy), 1)
                self.assertEqual(copy.execute("SELECT * FROM t ORDER BY rowid").fetchall(),
                                 [(1, "a"), (2, "b")])

    def test_version_mismatch_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, backup = root / "source.sqlite", root / "copy.sqlite"
            _seed(source, version=1)
            with self.assertRaisesRegex(StoreError, "^backup_invalid_version$"):
                with closing(sqlite3.connect(source)) as db:
                    sqlite_backup.backup_and_verify(
                        backup, db, reader=_reader(source), expected_version=2,
                        read_version=_version, tables=("t",), error=StoreError)

    def test_data_mismatch_rejected_by_extra_row(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, other = root / "source.sqlite", root / "other.sqlite"
            backup = root / "copy.sqlite"
            _seed(source, rows=((1, "a"),))
            _seed(other, rows=((1, "a"), (2, "b")))
            with self.assertRaisesRegex(Rejected, "^backup_data_mismatch$"):
                with closing(sqlite3.connect(other)) as db:
                    sqlite_backup.backup_and_verify(
                        backup, db, reader=_reader(source), expected_version=1,
                        read_version=_version, tables=("t",), error=Rejected)

    def test_data_mismatch_rejected_by_value(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, other = root / "source.sqlite", root / "other.sqlite"
            backup = root / "copy.sqlite"
            _seed(source, rows=((1, "a"),))
            _seed(other, rows=((1, "z"),))
            with self.assertRaisesRegex(StoreError, "^backup_data_mismatch$"):
                with closing(sqlite3.connect(other)) as db:
                    sqlite_backup.backup_and_verify(
                        backup, db, reader=_reader(source), expected_version=1,
                        read_version=_version, tables=("t",), error=StoreError)


if __name__ == "__main__":
    unittest.main()
