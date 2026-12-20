"""Proof of local invariants on synthetic input; no browser, network or Corteza."""
from pathlib import Path
import sqlite3
import tempfile
import unittest

SCHEMA = Path(__file__).with_name("schema.sql")
OUT = ("m-01",1,"business_kpi","site:minute:issued",1,'{"value":2}',100,100)
WINDOW = ("site", "issued", 0, 900000, 1, 1, "partial", 2, 2, "count")
INSERT_OUT = """INSERT INTO outbox(message_id,schema_version,stream,entity_key,revision,
                                  payload_json,queued_at_ms,retry_at_ms) VALUES(?,?,?,?,?,?,?,?)"""

class SchemaTest(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.path=Path(self.temp.name)/"test.sqlite"
        self.db=sqlite3.connect(self.path,timeout=0.1)
        self.db.executescript(SCHEMA.read_text(encoding="utf-8"))

    def tearDown(self):
        self.db.close()
        self.temp.cleanup()

    def reopen(self):
        self.db.close()
        self.db=sqlite3.connect(self.path,timeout=0.1)

    def test_import_identity(self):
        self.db.execute("INSERT INTO import_batch VALUES (1,'profile',7,'2026-03-07','digest',100)")
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute("INSERT INTO import_batch VALUES (2,'profile',7,'2026-03-07','digest',110)")
        obs=("profile","event-copy",1,100,101,"site","http","generic","page",1,"legacy_document_seq","{}")
        self.db.execute("INSERT INTO observation VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",obs)
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute("INSERT INTO observation VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                            (obs[0],"conflict",*obs[2:]))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM observation").fetchone()[0],1)

    def test_atomic_snapshot_and_outbox_then_reopen(self):
        with self.assertRaises(RuntimeError):
            with self.db:
                self.db.execute("INSERT INTO kpi_window_revision VALUES (?,?,?,?,?,?,?,?,?,?)",WINDOW)
                self.db.execute(INSERT_OUT,OUT)
                raise RuntimeError("simulate rollback before commit")
        for table in ("kpi_window_revision","outbox"):
            self.assertEqual(self.db.execute("SELECT COUNT(*) FROM "+table).fetchone()[0],0)
        with self.db:
            self.db.execute("INSERT INTO kpi_window_revision VALUES (?,?,?,?,?,?,?,?,?,?)",WINDOW)
            self.db.execute(INSERT_OUT,OUT)
        self.reopen()
        self.assertEqual(self.db.execute("SELECT state,payload_json FROM outbox").fetchone(),("pending",OUT[5]))

    def test_record_revision_and_retry_keep_identity(self):
        self.db.execute(INSERT_OUT,OUT)
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute(INSERT_OUT,("other-id",*OUT[1:]))
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute("UPDATE outbox SET payload_json='{}' WHERE message_id='m-01'")
        self.db.execute("UPDATE outbox SET state='leased',lease_token='tx1',lease_until_ms=200,attempts=1")
        self.db.commit()
        self.reopen()
        self.db.execute("""UPDATE outbox SET state='pending',lease_token=NULL,lease_until_ms=NULL,retry_at_ms=210
                            WHERE state='leased' AND lease_until_ms<=210""")
        self.assertEqual(self.db.execute("SELECT message_id,attempts,payload_json,state FROM outbox").fetchone(),
                         ("m-01",1,OUT[5],"pending"))
        self.db.execute("UPDATE outbox SET state='leased',lease_token='tx2',lease_until_ms=300,attempts=2")
        wrong=self.db.execute("""UPDATE outbox SET state='acked',receipt_id='r1',acked_at_ms=220,
                               lease_token=NULL,lease_until_ms=NULL WHERE lease_token='tx1'""")
        self.assertEqual(wrong.rowcount,0)
        ok=self.db.execute("""UPDATE outbox SET state='acked',receipt_id='r1',acked_at_ms=220,
                            lease_token=NULL,lease_until_ms=NULL WHERE lease_token='tx2'""")
        self.assertEqual(ok.rowcount,1)

    def test_empty_incomplete_window_is_not_zero(self):
        row=list(WINDOW); row[7]=0; row[8]=0
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute("INSERT INTO kpi_window_revision VALUES (?,?,?,?,?,?,?,?,?,?)",row)
        row[7]=None
        self.db.execute("INSERT INTO kpi_window_revision VALUES (?,?,?,?,?,?,?,?,?,?)",row)
        self.assertIsNone(self.db.execute("SELECT total_int FROM kpi_window_revision").fetchone()[0])

if __name__=="__main__":
    unittest.main()
