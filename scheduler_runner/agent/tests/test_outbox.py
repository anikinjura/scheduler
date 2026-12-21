"""One physical contract across all outbox layouts; no network or data migration."""
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from scheduler_runner.agent.storage import outbox as queue
from scheduler_runner.utils.delivery.pause import DeliveryPaused, save_pause

BYTES=b'{ "fixture":1 }'


def setup(db,layout):
    token, expiry, receipt, error, retry, queued, _, cols, inline_ack=layout.value
    scope="".join(f"{key} TEXT," for key in cols)
    ack="acked_at_ms INTEGER," if inline_ack else ""
    db.execute(f"""CREATE TABLE outbox({scope}{ack} message_id TEXT PRIMARY KEY, payload BLOB,
        revision INTEGER, attempts INTEGER DEFAULT 0, state TEXT DEFAULT 'pending',
        {token} TEXT,{expiry} INTEGER,{receipt} TEXT,{error} TEXT,{retry} INTEGER,{queued} INTEGER)""")


def insert(db,layout,values,mid,body=BYTES):
    *_, retry,queued,_,cols,_=layout.value
    columns=",".join((*cols,"message_id","payload","revision",retry,queued))
    params=(*values,mid,body,1,1,1)
    db.execute(f"INSERT INTO outbox({columns}) VALUES ({','.join('?'*len(params))})",params)


class OutboxMatrix(unittest.TestCase):
    def test_scoped_replay_fencing_and_durable_pause_all_layouts(self):
        for layout in queue.Layout:
            with self.subTest(layout=layout),tempfile.TemporaryDirectory() as work:
                path=Path(work)/"outbox.sqlite"
                values=("stream","device")[:len(layout.value[-2])]
                scope=values or ("private",)
                with closing(sqlite3.connect(path)) as db,db:
                    setup(db,layout)
                    insert(db,layout,values,"own")
                    if values:
                        insert(db,layout,("foreign",*values[1:]),"foreign")
                    save_pause(db,scope,50)
                with closing(sqlite3.connect(path)) as db,db:
                    with self.assertRaises(DeliveryPaused):
                        queue.claim(db,layout,values,49,10,5,1000,pause_scope=scope)
                    self.assertEqual(db.execute("SELECT SUM(attempts) FROM outbox").fetchone()[0],0)
                    self.assertEqual(queue.claim(db,layout,values,50,10,5,1,pause_scope=scope),[])
                    first,=queue.claim(db,layout,values,50,10,5,1000,pause_scope=scope)
                    self.assertEqual(first["payload_json"].encode(),BYTES)
                    self.assertFalse(queue.settle(db,layout,values,"own",first["lease_token"],"acked",55,
                                                 receipt_id="late"))
                    second,=queue.claim(db,layout,values,55,10,10,1000,pause_scope=scope)
                    self.assertEqual(second["attempts"],2)
                    self.assertNotEqual(second["lease_token"],first["lease_token"])
                    self.assertFalse(queue.settle(db,layout,values,"own",first["lease_token"],"acked",56,
                                                 receipt_id="stale"))
                    ack_scope=("stream","device") if not layout.value[-1] else None
                    if ack_scope:
                        with self.assertRaises(sqlite3.OperationalError):
                            with db,patch.object(queue,"remember_ack",side_effect=sqlite3.OperationalError):
                                queue.settle(db,layout,values,"own",second["lease_token"],"acked",56,
                                             receipt_id="ack",ack_scope=ack_scope)
                        # Previous transaction including the lease rolled back.
                        second,=queue.claim(db,layout,values,56,10,10,1000,pause_scope=scope)
                    self.assertTrue(queue.settle(db,layout,values,"own",second["lease_token"],"acked",57,
                                                 receipt_id="ack",ack_scope=ack_scope))
                    if ack_scope:
                        self.assertEqual(db.execute("SELECT last_ack_ms FROM delivery_ack_marks").fetchone()[0],57)
                    else:
                        self.assertEqual(db.execute("SELECT acked_at_ms FROM outbox WHERE message_id='own'").fetchone()[0],57)
                    self.assertEqual(db.execute("SELECT payload FROM outbox WHERE message_id='own'").fetchone()[0],BYTES)
                    if values:
                        self.assertEqual(db.execute("SELECT state FROM outbox WHERE message_id='foreign'").fetchone()[0],"pending")
