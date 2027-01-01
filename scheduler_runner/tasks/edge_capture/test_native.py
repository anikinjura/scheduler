import io
import json
import os
import subprocess
import sys
import unittest

from .native_host import HEADER, MAX_FRAME, read_frame
from . import test_store
from .test_ingress import FIX, SCOPE
from .store import migrate

ORIGIN = "chrome-extension://" + "a"*32 + "/"


class NativeTests(unittest.TestCase):
    setUp=test_store.EdgeSQLiteTests.setUp
    seed=test_store.EdgeSQLiteTests.seed
    sql=test_store.EdgeSQLiteTests.sql

    def send(self, raw, *, origin=ORIGIN, production=False):
        config=self.root/"host.json"
        config.write_text(json.dumps(dict(mode="production" if production else "test",origin=ORIGIN,
                            db=str(self.path),stateRoot=str(self.root),agent=SCOPE.agent,
                            point=SCOPE.point,profile=SCOPE.profile)))
        ini = self.root / "pvz_config.ini"
        ini.write_text("[DEFAULT]\nPVZ_ID=Точка-001\nENV_MODE=test\n", encoding="utf-8")
        proc=subprocess.run([sys.executable,"-m","scheduler_runner.tasks.edge_capture.native_host",
                             "--config",str(config),origin,"--parent-window=0"],
                            env=dict(os.environ, PVZ_CONFIG_PATH=str(ini)),
                            input=raw,capture_output=True,timeout=10)
        self.assertEqual(proc.returncode,0,proc.stderr)
        return read_frame(io.BytesIO(proc.stdout))

    def message(self,version=1):
        document=json.loads((FIX/"v11-manual.json").read_bytes())
        snap=document["events"][1]
        snap["issues"]=snap.pop("snapshot")["issues"]
        payload=dict(protocolVersion=version,kind="sendBatch",
                     batch=dict(ingressVersion=1,batchId="00000000-0000-4000-8000-000000000022",
                                events=document["events"]))
        raw=json.dumps(payload).encode()
        return HEADER.pack(len(raw))+raw

    def test_subprocess_valid_restart_and_lost_ack(self):
        migrate(self.seed(),SCOPE,self.root/"v2.sqlite")
        first=self.send(self.message())
        # Client discards the first response as if worker closed; reopen actual host process.
        next_ack=self.send(self.message())
        self.assertEqual((next_ack["receiptId"],next_ack["status"]),(first["receiptId"],"duplicate"))
        self.assertEqual(self.sql("SELECT count(*) FROM edge_ingress_receipt"),[(1,)])

    def test_utf8_near_limit_and_quota_retries(self):
        migrate(self.seed(),SCOPE,self.root/"v2.sqlite")
        row=json.loads((FIX/"v11-manual.json").read_bytes())["events"][0]
        events=[dict(row,kind="schema",result="ok",fields=["ж"*200]*3,paths=[],sequence=i+1)
                for i in range(80)]
        for row in events:
            for field in ("method","status","completedAt"):
                row.pop(field)
        payload=dict(protocolVersion=1,kind="sendBatch",
                     batch=dict(ingressVersion=1,batchId="00000000-0000-4000-8000-000000000022",events=events))
        raw=json.dumps(payload,ensure_ascii=False,separators=(",",":")).encode()
        self.assertGreater(len(raw),100_000)
        self.assertLess(len(raw),128*1024)
        wire=HEADER.pack(len(raw))+raw
        self.assertEqual(self.send(wire)["status"],"accepted")

    def test_framing_config_production_and_sqlite_rollback(self):
        migrate(self.seed(),SCOPE,self.root/"v2.sqlite")
        for raw,kwargs,code in (
            (b"\x00",{},"truncated_header"),
            (HEADER.pack(MAX_FRAME+1),{},"frame_size"),
            (HEADER.pack(10)+b"a",{},"truncated_body"),
            (self.message(2),{},"unsupported_protocol"),
            (self.message(),{"origin":"chrome-extension://"+"b"*32+"/"},"edge_test_scope_required"),
            (self.message(),{"production":True},"edge_test_scope_required"),
        ):
            self.assertEqual(self.send(raw,**kwargs)["code"],code)
        self.assertIsNone(self.send(b""))
        self.sql("CREATE TRIGGER fail_native BEFORE INSERT ON edge_ingress_receipt BEGIN SELECT RAISE(ABORT,'no'); END",
                 write=True)
        self.assertEqual(self.send(self.message())["status"],"retry")
        self.assertEqual(self.sql("SELECT count(*) FROM edge_observation"),[(0,)])


if __name__=="__main__":
    unittest.main()
