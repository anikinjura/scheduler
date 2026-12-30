import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from dataclasses import replace
from unittest.mock import patch

from ...cameras.camera_sqlite_store import CameraStore
from ...cameras import camera_contract as cc
from ..storage import kpi_sqlite_store as storage
from . import test_kpi_sqlite_store as fixtures
from .test_kpi_sqlite_store import BASE, V2, observation

# Borrow isolated setup helpers, not its tests.
class MigrationTests(unittest.TestCase):
    setUp = fixtures.KPIStoreTests.setUp
    store = fixtures.KPIStoreTests.store
    sql = fixtures.KPIStoreTests.sql
    now = fixtures.KPIStoreTests.now

    def camera(self, profile=cc.V1, **kwargs):
        options = dict(state_root=self.root, mode="test", agent_code="AG-1",
                       profile=profile, refresh_ms=4000)
        return CameraStore(self.path, **(options | kwargs))

    def migrate(self, name="backup.sqlite"):
        return storage.migrate_camera_schema(self.store(None), self.root/name)

    def cli(self, backup, mode="test", agent="AG-1"):
        return subprocess.run([sys.executable, "-m", "scheduler_runner.tasks.cameras.camera_migrate",
                               "--mode", mode, "--agent-code", agent, "--state-root", str(self.root),
                               "--db", str(self.path), "--backup", str(self.root/backup)],
                              capture_output=True, text=True, timeout=10)

    def fact(self, seconds=0, **changes):
        return replace(cc.CameraFact("AG-1", "PVZ-1", "cam-1", "local_archive", True, "good", "fresh",
                         f"2026-12-20T08:01:{seconds:02}.000Z", f"2026-12-20T08:02:{seconds:02}.000Z"),
                       **changes)

    def test_cli_mixed_states_verified_restore_and_no_auto_upgrade(self):
        kpi = self.store()
        with self.assertRaisesRegex(storage.StoreError, "unsupported_sqlite_schema"):
            self.camera()
        for i in range(1, 7):
            (kpi if i%2 else self.store(V2)).record(replace(observation(i, i), pickup_point_code=f"PVZ-{i}"))
        now = self.now()
        batch = kpi.claim(now, 6, 10)
        for row, outcome in zip(batch, ("acked", "quarantined", "pending")):
            extra = dict(receipt_id="r-1") if outcome=="acked" else (dict(error_code="conflict")
                    if outcome=="quarantined" else dict(retry_at_ms=now+1000, error_code="retry"))
            self.assertTrue(kpi.settle(row["message_id"], row["lease_token"], outcome, now, **extra))
        kpi.claim(now+11, 1, 1000)  # two expired leases and one active remain
        tables = ("binding","profiles","facts","latest","outbox")
        snapshot = {name:self.sql("SELECT * FROM "+name+" ORDER BY rowid") for name in tables}
        self.assertEqual(self.sql("PRAGMA user_version"), [(1,)])
        bad = self.cli("bad.sqlite", agent="wrong")
        self.assertEqual((bad.returncode,bad.stdout.strip()),(2,"sqlite_binding_mismatch"))
        self.assertFalse((self.root/"bad.sqlite").exists())
        rc = self.cli("restore.sqlite")
        self.assertEqual((rc.returncode,rc.stdout.strip()),(0,"migrated"),rc.stderr)
        self.assertEqual(self.sql("PRAGMA user_version"), [(2,)])
        self.assertEqual(self.sql("PRAGMA foreign_key_check"), [])
        self.assertEqual(self.sql("SELECT DISTINCT stream FROM outbox"), [("pvz_daily_kpi",)])
        with closing(sqlite3.connect(self.root/"restore.sqlite")) as restored:
            self.assertEqual(restored.execute("PRAGMA user_version").fetchone()[0], 1)
            for table, rows in snapshot.items():
                with self.subTest(table=table):
                    query = "SELECT " + (storage._KPI_COLUMNS if table=="outbox" else "*") + " FROM "+table+" ORDER BY rowid"
                    self.assertEqual(rows, self.sql(query))
                    self.assertEqual(rows, restored.execute("SELECT * FROM "+table+" ORDER BY rowid").fetchall())
        self.assertEqual(self.cli("not-created.sqlite").stdout.strip(), "already_migrated")
        self.assertFalse((self.root/"not-created.sqlite").exists())

    def test_failure_after_copy_kill_and_busy_keep_v1(self):
        self.store().record(BASE)
        previous = self.sql("SELECT * FROM outbox")
        original = storage._replace_outbox

        def fail(db):
            original(db)
            raise RuntimeError("interrupted")

        with patch.object(storage, "_replace_outbox", fail), self.assertRaisesRegex(RuntimeError, "interrupted"):
            self.migrate("failed.sqlite")
        self.assertEqual(self.sql("SELECT * FROM outbox"), previous)
        self.assertEqual(self.sql("PRAGMA user_version"), [(1,)])
        script = """import os,sys
from scheduler_runner.tasks.reports.storage import kpi_sqlite_store as s
store=s.KPIStore(sys.argv[1],state_root=sys.argv[2],mode='test',agent_code='AG-1')
real=s._replace_outbox
def stop(db):
    real(db)
    os._exit(47)
s._replace_outbox=stop
s.migrate_camera_schema(store,sys.argv[3])
"""
        self.assertEqual(subprocess.run([sys.executable,"-c",script,str(self.path),str(self.root),
                                        str(self.root/"killed.sqlite")],timeout=10).returncode,47)
        self.assertEqual(self.sql("SELECT * FROM outbox"), previous)
        self.assertEqual(self.sql("PRAGMA user_version"), [(1,)])
        with closing(sqlite3.connect(self.path)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                storage.migrate_camera_schema(self.store(None, busy_timeout_ms=15), self.root/"busy.sqlite")
            writer.rollback()
        self.assertFalse((self.root/"busy.sqlite").exists())
        self.assertTrue(self.migrate())

    def test_route_leases_quota_and_kpi_record_unchanged(self):
        kpi = self.store(queue_limit=1)
        kpi.record(BASE)
        self.migrate()
        camera = self.camera(queue_limit=1)
        now = self.now()
        camera.record(self.fact(),now_ms=now)
        with self.assertRaisesRegex(storage.StoreError, "outbox_full"):
            camera.record(self.fact(1,value=False,reason="missing"),now_ms=now)
        self.assertEqual(self.sql("SELECT count(*) FROM camera_facts"),[(1,)])
        camera_item, = camera.claim(now, 3, 10)
        kpi_item, = kpi.claim(now,3,100)
        self.assertFalse(kpi.settle(camera_item["message_id"],camera_item["lease_token"],
                                    "acked",now+1,receipt_id="wrong"))
        self.assertFalse(camera.settle(kpi_item["message_id"],kpi_item["lease_token"],
                                       "acked",now+1,receipt_id="wrong"))
        self.assertEqual(kpi.claim(now+11, 3, 100),[])
        self.assertEqual(self.sql("SELECT lease_token FROM outbox WHERE stream='technical_state'"),
                         [(camera_item["lease_token"],)])
        second, = self.camera(None).claim(now+11,3,100)
        self.assertEqual(second["payload_json"], camera_item["payload_json"])
        self.assertEqual(second["message_id"], camera_item["message_id"])
        self.assertFalse(camera.settle(camera_item["message_id"],camera_item["lease_token"],
                                       "acked",now+12,receipt_id="old"))
        self.assertTrue(camera.settle(second["message_id"],second["lease_token"],
                                      "acked",now+12,receipt_id="new"))
        self.assertEqual(kpi.record(BASE).status,"unchanged")

    def test_camera_atomic_watermark_last_known_and_profile_binding(self):
        self.store()
        self.migrate()
        writer = self.camera()
        now = self.now()
        writer.record(self.fact(), now_ms=now)
        writer.record(self.fact(2), now_ms=now+2000)
        self.assertEqual(writer.record(self.fact(1,value=False,reason="missing"),now_ms=now+2000).status,"stale")
        with self.assertRaisesRegex(storage.StoreError,"observation_conflict"):
            writer.record(self.fact(2,value=False,reason="missing"),now_ms=now+2000)
        self.assertEqual(writer.record(self.fact(4), now_ms=now+4000).revision,2)
        writer.record(self.fact(5,quality="degraded",reason="lag_tolerated",evidence_at=self.fact(4).observed_at),
                      now_ms=now+5000)
        writer.record(self.fact(6,value=None,quality="unknown",reason="source_unavailable"),now_ms=now+6000)
        self.assertEqual(self.sql("""SELECT value,quality,last_known_value,last_known_observed_at,last_known_quality,
                        last_known_reason,last_known_evidence_at,last_known_valid_until FROM camera_latest"""),
                         [(None,"unknown",1,self.fact(5).observed_at,"degraded","lag_tolerated",
                           self.fact(4).observed_at,self.fact(5).valid_until)])
        self.sql("CREATE TRIGGER blocked BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT,'forced'); END",write=True)
        with self.assertRaisesRegex(sqlite3.IntegrityError,"forced"):
            writer.record(self.fact(7),now_ms=now+7000)
        self.assertEqual(self.sql("SELECT count(*) FROM camera_facts"),[(4,)])
        self.assertEqual(self.sql("SELECT revision FROM camera_latest"),[(4,)])
        self.assertEqual(self.sql("SELECT count(*) FROM camera_profiles WHERE version=1"),[(1,)])
        self.sql("DROP TRIGGER blocked",write=True)
        version17 = cc.load_profile(fixtures.REPO/"docs/camera-agent/contracts/profile-v17.json")
        self.camera(version17).record(self.fact(7),now_ms=now+7000)
        wrong_paths=list(version17.paths)
        wrong_paths[0]=("renamedQuality",)
        with self.assertRaisesRegex(ValueError,"profile_version_rebound"):
            self.camera(cc.Profile(17,tuple(wrong_paths)))

    def test_camera_opens_existing_files_without_kpi_writer(self):
        self.assertFalse(issubclass(CameraStore, storage.KPIStore))
        probe = ("import sys; import scheduler_runner.tasks.cameras.camera_sqlite_store; "
                 "assert 'scheduler_runner.tasks.reports.storage.kpi_sqlite_store' not in sys.modules")
        subprocess.run([sys.executable, "-B", "-c", probe], cwd=fixtures.REPO,
                       check=True, timeout=10)
        missing = self.root/"missing.sqlite"
        with self.assertRaisesRegex(storage.StoreError, "missing_existing_queue"):
            CameraStore(missing, state_root=self.root, mode="test", agent_code="AG-1",
                        profile=cc.V1, refresh_ms=4000)
        self.assertFalse(missing.exists())


if __name__ == "__main__":
    unittest.main()
