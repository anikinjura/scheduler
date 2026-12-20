from contextlib import closing
from dataclasses import replace
import json
import multiprocessing
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

from ..kpi_contract import Fact, MAX_WIRE_INTEGER, load_profile
from ..storage.kpi_sqlite_store import KPIStore, StoreError

TESTS = Path(__file__).parent
REPO = TESTS.parents[3]
V1 = REPO / "docs/kpi-agent/contracts/profile-v1.json"
V2 = TESTS / "fixtures/kpi/profile-v2.json"
BASE = Fact("PVZ-1", "2026-12-19", "2026-12-20T08:01:00.000Z", 0, 10, 4)


def observation(minute, issued=0):
    return replace(BASE, observed_at=f"2026-12-20T08:{minute:02}:00.000Z", issued_packages=issued)


def contenders(path, start, outputs):
    store = KPIStore(path, state_root=path.parent, mode="test", agent_code="AG-1",
                     profile=load_profile(V1), busy_timeout_ms=3000)
    if start.wait(8):
        outputs.put(store.record(BASE).status)


class KPIStoreTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.path = self.root / "agent.sqlite"

    def store(self, profile=V1, **overrides):
        kw = dict(state_root=self.root, mode="test", agent_code="AG-1",
                  profile=load_profile(profile) if profile is not None else None)
        return KPIStore(self.path, **(kw | overrides))

    def sql(self, sql, *, write=False):
        with closing(sqlite3.connect(self.path)) as db:
            rows = db.execute(sql).fetchall()
            if write:
                db.commit()
            return rows

    def now(self):
        return time.time_ns() // 1_000_000 + 1000

    def test_atomically_rolls_back_failure_and_overflow(self):
        store = self.store(queue_limit=1)
        self.sql("CREATE TRIGGER blocked BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT,'forced'); END",
                 write=True)
        with self.assertRaises(sqlite3.IntegrityError):
            store.record(BASE)
        for table in ("facts", "latest", "outbox", "profiles"):
            self.assertEqual(self.sql(f"SELECT count(*) FROM {table}"), [(0,)])
        self.sql("DROP TRIGGER blocked", write=True)
        self.assertEqual(store.record(BASE).revision, 1)
        with self.assertRaisesRegex(StoreError, "outbox_full"):
            store.record(observation(2, 1))
        self.assertEqual(self.sql("SELECT revision, observed_at FROM latest"), [(1, BASE.observed_at)])
        self.assertEqual(self.sql("SELECT count(*) FROM outbox"), [(1,)])

    def test_watermark_conflict_order_and_aba(self):
        store = self.store()
        self.assertEqual(store.record(BASE).status, "recorded")
        self.assertEqual(store.record(observation(3)).status, "unchanged")
        self.assertEqual(store.record(observation(2, 1)).status, "stale")
        with self.assertRaisesRegex(StoreError, "observation_conflict"):
            self.store().record(observation(3, 1))
        self.assertEqual(store.record(observation(4, 1)).revision, 2)
        self.assertEqual(store.record(observation(5)).revision, 3)
        self.assertEqual(self.sql("SELECT issued FROM facts ORDER BY revision"), [(0,), (1,), (0,)])
        self.assertEqual(self.sql("SELECT observed_at FROM facts ORDER BY revision")[0][0], BASE.observed_at)
        with self.assertRaisesRegex(ValueError, "invalid_count"):
            store.record(replace(BASE, issued_packages=MAX_WIRE_INTEGER+1))

    def test_profiles_bind_canonically_and_bytes_survive_restart(self):
        first = self.store().record(BASE)
        old = self.sql("SELECT message_id,payload FROM outbox")[0]
        self.assertEqual(first.message_id, old[0])
        alternate = self.root / "equivalent.json"
        alternate.write_text(json.dumps(json.loads(V1.read_text()), sort_keys=True))
        self.assertEqual(self.store(alternate).record(BASE).status, "unchanged")
        second = self.store(V2)
        self.assertEqual(second.record(observation(2)).status, "unchanged")
        self.assertEqual(self.sql("SELECT count(*) FROM outbox"), [(1,)])
        self.assertEqual(second.record(observation(3, 1)).revision, 2)
        reopened = self.store(None)
        batch = reopened.claim(self.now(), 2, 1000)
        self.assertEqual({json.loads(r["payload_json"])["schemaVersion"] for r in batch}, {1, 2})
        self.assertEqual(next(r for r in batch if r["message_id"] == old[0])["payload_json"].encode(), old[1])
        rebound = json.loads(V2.read_text())
        rebound["schemaVersion"] = 1
        alternate.write_text(json.dumps(rebound))
        with self.assertRaisesRegex(StoreError, "profile_version_rebound"):
            self.store(alternate)

    def test_lease_fencing_capped_claim_and_settlement_after_reopen(self):
        store = self.store()
        store.record(BASE)
        t = self.now()
        self.assertEqual(store.claim(t, 2, 20, max_bytes=1), [])
        first, = store.claim(t, 2, 20)
        reopened = self.store(None)
        self.assertEqual(reopened.claim(t+19, 2, 20), [])
        second, = reopened.claim(t+20, 2, 20)
        self.assertNotEqual(first["lease_token"], second["lease_token"])
        self.assertEqual(first["message_id"], second["message_id"])
        self.assertEqual(second["attempts"], 2)
        self.assertFalse(reopened.settle(first["message_id"], first["lease_token"], "acked", t+21, receipt_id="r1"))
        self.assertTrue(reopened.settle(second["message_id"], second["lease_token"], "pending", t+21,
                                        retry_at_ms=t+100, error_code="remote_retry"))
        self.assertEqual(reopened.claim(t+99, 2, 20), [])
        third, = reopened.claim(t+100, 2, 20)
        self.assertTrue(reopened.settle(third["message_id"], third["lease_token"], "acked", t+101, receipt_id="r1"))
        self.assertEqual(reopened.claim(t+999, 2, 20), [])
        self.assertEqual(self.sql("SELECT state,receipt_id FROM outbox"), [("acked", "r1")])

    def test_two_processes_and_bounded_busy(self):
        store = self.store()
        with closing(sqlite3.connect(self.path)) as busy:
            busy.execute("BEGIN IMMEDIATE")
            with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                self.store(busy_timeout_ms=20).record(BASE)
            busy.rollback()
        ctx = multiprocessing.get_context("spawn")
        start, outputs = ctx.Event(), ctx.Queue()
        workers = [ctx.Process(target=contenders, args=(self.path, start, outputs)) for _ in range(2)]
        for p in workers:
            p.start()
        start.set()
        try:
            self.assertCountEqual([outputs.get(timeout=12) for _ in workers], ["recorded", "unchanged"])
        finally:
            for p in workers:
                p.join(5)
                if p.is_alive():
                    p.terminate()
                    p.join()
        self.assertEqual([p.exitcode for p in workers], [0, 0])
        self.assertEqual(self.sql("SELECT count(*) FROM facts"), [(1,)])
        self.assertEqual(self.sql("SELECT count(*) FROM outbox"), [(1,)])

    def test_invalid_settings_foreign_markers_and_alias(self):
        with self.assertRaisesRegex(StoreError, "invalid_storage_binding"):
            self.store(mode=None)
        with self.assertRaisesRegex(StoreError, "missing_existing_queue"):
            self.store(None)
        self.assertFalse(self.path.exists())
        self.path.write_bytes(b"not a database")
        with self.assertRaisesRegex(StoreError, "unknown_sqlite_file"):
            self.store()
        self.assertEqual(self.path.read_bytes(), b"not a database")
        self.path.unlink()
        self.store()
        before = self.path.read_bytes()
        for overrides in ({"mode": "production"}, {"agent_code": "other"}):
            with self.assertRaisesRegex(StoreError, "sqlite_binding_mismatch"):
                self.store(**overrides)
        self.assertEqual(self.path.read_bytes(), before)
        alias = self.root / "alias.sqlite"
        try:
            alias.symlink_to(self.path)
        except OSError:
            self.skipTest("symlinks unavailable")
        with self.assertRaisesRegex(StoreError, "unsafe_storage_path"):
            KPIStore(alias, state_root=self.root, mode="test", agent_code="AG-1", profile=load_profile(V1))
        alias.unlink()
        alias.hardlink_to(self.path)
        with self.assertRaisesRegex(StoreError, "unsafe_storage_path"):
            self.store()

    def test_foreign_sqlite_schema_and_quarantine(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("PRAGMA user_version=1")
            db.execute("CREATE TABLE unrelated (data TEXT)")
        before = self.path.read_bytes()
        with self.assertRaisesRegex(StoreError, "unknown_sqlite_file"):
            self.store()
        self.assertEqual(self.path.read_bytes(), before)
        self.path.unlink()
        store = self.store()
        recorded = store.record(BASE)
        t = self.now()
        claimed, = store.claim(t, 3, 10)
        self.assertTrue(store.settle(recorded.message_id, claimed["lease_token"], "quarantined", t,
                                     error_code="remote_conflict"))
        self.assertEqual(self.store(None).claim(t+10000, 3, 10), [])
        self.assertEqual(self.sql("SELECT state,last_error_code FROM outbox"), [("quarantined", "remote_conflict")])

    def test_import_does_not_load_legacy_storage_or_configuration(self):
        subprocess.run(
            [sys.executable, "-c", "import sys; import scheduler_runner.tasks.reports.storage.kpi_sqlite_store; "
             "assert not any(k.startswith(('config.base_config','scheduler_runner.utils.uploader')) "
             "or k.endswith('.google_sheets_store') for k in sys.modules)"],
            cwd=REPO, check=True,
        )


if __name__ == "__main__":
    unittest.main()
