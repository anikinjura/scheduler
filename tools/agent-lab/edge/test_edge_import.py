import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from edge_import import Rejected, import_file, prepare


def uuid(n):
    return f"00000000-0000-4000-8000-{n:012d}"


def event(n=1, **change):
    return dict(at="2026-12-20T08:30:00.000Z", area="выдача", kind="ui",
                signal="сообщение о выдаче", page=uuid(101), tab=uuid(201),
                sequence=n, visible=True, **{}) | change


class ImportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "export.json"
        self.db_path = Path(self.temp.name) / "local.sqlite3"
        self.db = sqlite3.connect(self.db_path)
        prepare(self.db)

    def tearDown(self):
        self.db.close()
        self.temp.cleanup()

    def fixture(self, rows, version=7, **extras):
        doc = dict(version=version, stats={"http": {}, "transitions": {}}, events=rows) | extras
        self.path.write_text(json.dumps(doc), encoding="utf-8")
        return self.path

    def load(self, profile="lab-01"):
        return import_file(self.db, profile, self.path)

    def counts(self):
        return tuple(self.db.execute("SELECT COUNT(*) FROM " + table).fetchone()[0] for table
                     in ("edge_import_batch", "edge_observation"))

    def test_repeat_changed_export_and_v8_promotion(self):
        self.fixture([event()])
        self.assertEqual(self.load()["inserted"], 1)
        self.db.close()
        self.db = sqlite3.connect(self.db_path)
        self.assertTrue(self.load()["duplicate_file"])
        self.fixture([event(), event(2, page=uuid(102), tab=uuid(202))])
        self.assertEqual(self.load()["inserted"], 1)
        self.fixture([event(eventId=uuid(1)), event(2, page=uuid(102), tab=uuid(202), eventId=uuid(2))],
                     8, day="2026-12-20", timezone="Europe/Moscow")
        self.assertEqual(self.load()["promoted"], 2)
        self.assertEqual(self.load("lab-02")["inserted"], 2)
        self.assertEqual(self.counts(), (4,4))

    def test_v8_then_v7_and_two_file_origins(self):
        self.fixture([event(eventId=uuid(1))],8)
        self.assertEqual(self.load()["inserted"],1)
        self.fixture([event(eventId=uuid(1))],8,day="2026-12-20",timezone="Europe/Moscow")
        self.assertEqual(self.load()["inserted"],0)
        self.fixture([event()])
        self.assertEqual(self.load()["inserted"],0)
        self.assertEqual(self.counts(),(3,1))

    def test_conflicts_rollback_earlier_insert(self):
        self.fixture([event(eventId=uuid(1))],8)
        self.load()
        for bad in (event(3,eventId=uuid(1)), event(eventId=uuid(9)),
                    event(eventId=uuid(1),visible=False)):
            self.fixture([event(2,eventId=uuid(2)),bad],8)
            with self.assertRaises(Rejected):
                self.load()
            self.assertEqual(self.counts(),(1,1))
            self.assertFalse(self.db.in_transaction)

    def test_incomplete_or_sensitive_file_is_not_loaded(self):
        for bad in (event(url="https://invalid"), event(signal="заказ 012345"),
                    event(tab=None), event(kind="http",method="GET",status=200,completedAt=0,
                                          signal="https://invalid/secret")):
            self.fixture([bad])
            with self.assertRaises(Rejected):
                self.load()
        self.fixture([event()],day="2026-12-19",timezone="Europe/Moscow")
        with self.assertRaises(Rejected):
            self.load()
        self.path.write_text('{"events":[',encoding="utf-8")
        with self.assertRaises(Rejected):
            self.load()
        self.path.write_text('{"version":7,"version":8}',encoding="utf-8")
        with self.assertRaises(Rejected):
            self.load()
        self.assertEqual(self.counts(),(0,0))

    def test_moscow_midnight_and_required_http_timing_shape(self):
        http = event(kind="http", signal="выдача/confirm", method="POST", status=200, completedAt=1.5)
        timing = event(2,kind="timing", signal="Entity/full-info", durationMs=15,
                       encodedBytes=16,decodedBytes=17,status=None,
                       at="2026-12-19T21:00:00.000Z")
        self.fixture([http,timing],day="2026-12-20",timezone="Europe/Moscow")
        self.assertEqual(self.load()["inserted"],2)

    def test_disk_write_abort_no_batch(self):
        self.db.execute("""CREATE TRIGGER test_fail BEFORE INSERT ON edge_import_batch
                        BEGIN SELECT RAISE(ABORT, 'simulate failure'); END;""")
        self.fixture([event()])
        with self.assertRaises(Rejected):
            self.load()
        self.assertEqual(self.counts(), (0,0))


if __name__ == "__main__":
    unittest.main()
