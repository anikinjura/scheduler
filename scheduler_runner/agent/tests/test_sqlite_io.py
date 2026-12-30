"""Write boundaries of the two independent v1 databases."""
from pathlib import Path
import sqlite3
import tempfile
import unittest

from scheduler_runner.tasks.operations.cloud import CLOUD
from scheduler_runner.tasks.operations.store import OperationsStore
from scheduler_runner.tasks.system.health_store import HealthStore


class SQLiteIOTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name).resolve()
        args = dict(root=root, mode="test", agent="agent", point="point",
                    device="device", pvz="TRAINING", create=True)
        self.stores = (
            HealthStore(root / "health.sqlite", **args),
            OperationsStore(root / "operations.sqlite", stream=CLOUD, **args),
        )

    def test_rollback_and_recheck_binding_under_lock(self):
        for store in self.stores:
            with self.subTest(store=type(store).__name__):
                with self.assertRaisesRegex(RuntimeError, "interrupted"):
                    with store._write() as db:
                        self.assertTrue(db.in_transaction)
                        self.assertEqual(db.execute("PRAGMA synchronous").fetchone()[0], 2)
                        db.execute("DELETE FROM binding")
                        raise RuntimeError("interrupted")
                store.verify()
                with store._connect() as db, db:
                    db.execute("UPDATE binding SET agent='other'")
                with self.assertRaisesRegex(ValueError, "binding"):
                    with store._write():
                        self.fail("write allowed after binding changed")

    def test_busy_then_recover(self):
        for store in self.stores:
            with self.subTest(store=type(store).__name__):
                with store._connect() as lock:
                    lock.execute("BEGIN IMMEDIATE")
                    with self.assertRaisesRegex(sqlite3.OperationalError, "database is locked"):
                        store.defer_delivery(1000)
                    lock.rollback()
                store.defer_delivery(1000)

    def test_read_only_handles(self):
        health, operations = self.stores
        for connection in (health._connect(read=True), operations._connect(write=False)):
            with connection as db:
                self.assertIs(db.row_factory, sqlite3.Row)
                self.assertEqual(db.execute("PRAGMA busy_timeout").fetchone()[0], 1000)
                with self.assertRaisesRegex(sqlite3.OperationalError, "readonly"):
                    db.execute("DELETE FROM binding")
