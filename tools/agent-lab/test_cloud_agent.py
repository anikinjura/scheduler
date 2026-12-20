"""Operations #1: real local CLI, isolated SQLite, loopback TLS and restart."""
from contextlib import contextmanager, closing
from datetime import datetime, timezone
import json
from pathlib import Path
import queue
import sqlite3
import subprocess
import sys
import tempfile
from threading import Thread
import time
import unittest
from unittest.mock import patch
from uuid import uuid4

import delivery
from scheduler_runner.tasks.cameras import cloud_agent
from scheduler_runner.tasks.operations import cloud, contract as c
from scheduler_runner.tasks.operations.store import OperationsStore

REPO=Path(__file__).resolve().parents[2]
PROFILE=REPO/"docs/pvz-operations/profiles"


def rows(path, sql):
    with closing(sqlite3.connect(path)) as db:
        return db.execute(sql).fetchall()


class CloudAgent(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name).resolve()
        self.inbox=self.root/"inbox"; self.inbox.mkdir()
        self.archive=self.root/"archives"/"O"
        self.db=self.root/"operations.sqlite"
        self.ini=self.root/"cloud.ini"
        self.token=self.root/"token"
        self.cert, self.key=(self.inbox/name for name in ("cert.pem","key.pem"))
        self.args=["--ini",self.ini,"--state-root",self.root,"--db",self.db]

    def configure(self, mode="test", version=1, heartbeat=60000):
        self.ini.write_text(f"""[DEFAULT]
ENV_MODE={mode}
PVZ_ID=Тестовый_ПВЗ
[CLOUD_ARCHIVE]
agent=LAB-A
point=LAB-P
device=LAB-CLOUD
archive={self.archive}
heartbeat_ms={heartbeat}
profile_version={version}
""",encoding="utf-8")

    def invoke(self, action, args, expected=0):
        result=subprocess.run([sys.executable,"-m","scheduler_runner.tasks.cameras.cloud_agent",
            action,*map(str,self.args+args)],cwd=REPO,capture_output=True,text=True,timeout=8)
        self.assertEqual(result.returncode,expected,(result.stdout,result.stderr))
        return json.loads(result.stdout)

    def collect(self,version=1,*extra):
        return self.invoke("collect",["--profile",PROFILE/f"cloud-v{version}.json",*extra])

    def send(self,url,expected=0):
        return self.invoke("send",["--url",url,"--token-file",self.token,
                                  "--trust-file",self.root/"trust.pem"],expected)

    @contextmanager
    def server(self,lose=False):
        args=[sys.executable,"tools/agent-lab/operations_receiver.py","--root",str(self.inbox),
              "--db",str(self.inbox/"received.sqlite"),"--cert",str(self.cert),"--key",str(self.key),
              "--token-file",str(self.inbox/"token"),"--agent","LAB-A","--point","LAB-P",
              "--device","LAB-CLOUD","--stream",cloud.CLOUD.name,
              "--profile",str(PROFILE/"cloud-v1.json"),"--profile",str(PROFILE/"cloud-v2.json")]
        if lose:
            args.append("--lose-ack-once")
        p=subprocess.Popen(args,cwd=REPO,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        result=queue.Queue()
        Thread(target=lambda:result.put(p.stdout.readline()),daemon=True).start()
        try:
            yield json.loads(result.get(timeout=8))["url"]
        finally:
            p.terminate()
            p.communicate(timeout=8)

    def test_cli_probe_versions_ack_loss_and_recovery(self):
        self.configure()
        self.archive.mkdir(parents=True)
        self.assertEqual(self.collect(),{"status":"recorded","reason":"accessible"})
        self.assertEqual(self.collect()["status"],"unchanged")
        self.assertEqual(list(self.archive.iterdir()),[])
        self.archive.rmdir()
        self.assertEqual(self.collect(),{"status":"recorded","reason":"missing"})
        timeout=self.collect(1,"--test-timeout")
        self.assertEqual(timeout,{"status":"recorded","reason":"timeout"})
        self.archive.mkdir()
        self.assertEqual(self.collect(),{"status":"recorded","reason":"accessible"})
        initial=dict(rows(self.db,"SELECT message_id,payload FROM outbox"))
        self.assertEqual(len(initial),4)
        self.token.write_text(uuid4().hex)
        (self.inbox/"token").write_text(self.token.read_text())
        subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj","/CN=127.0.0.1",
                        "-addext","subjectAltName=IP:127.0.0.1","-out",str(self.cert),"-keyout",str(self.key)],
                       check=True,capture_output=True,timeout=15)
        (self.root/"trust.pem").write_bytes(self.cert.read_bytes())
        with self.server(lose=True) as url:
            self.assertEqual(self.send(url)["pending"],4)
            self.assertEqual(dict(rows(self.inbox/"received.sqlite","SELECT mid,payload FROM inbox")),initial)
        receipts=dict(rows(self.inbox/"received.sqlite","SELECT mid,receipt FROM inbox"))
        self.configure(version=2,heartbeat=1)
        self.assertEqual(self.collect(2)["status"],"recorded") # heartbeat, same available state
        payloads=dict(rows(self.db,"SELECT message_id,payload FROM outbox"))
        self.assertEqual({k:payloads[k] for k in initial},initial)
        fresh=[json.loads(payload) for mid,payload in payloads.items() if mid not in initial]
        self.assertEqual(fresh[0]["payload"],{"archiveDirectoryCanList":True})
        due=rows(self.db,"SELECT max(retry) FROM outbox")[0][0]
        time.sleep(max(0,due/1000-time.time())+.02)
        with self.server() as url:
            self.assertEqual(self.send(url)["acked"],5)
            self.assertEqual(self.send(url.replace("127.0.0.1","localhost"),2)["status"],"rejected_or_error")
        self.assertEqual(dict(rows(self.inbox/"received.sqlite","SELECT mid,payload FROM inbox")),payloads)
        all_receipts=dict(rows(self.inbox/"received.sqlite","SELECT mid,receipt FROM inbox"))
        self.assertEqual(all_receipts,dict(rows(self.db,"SELECT message_id,receipt FROM outbox")))
        self.assertEqual({k:all_receipts[k] for k in receipts},receipts)

    def test_production_no_send_readonly_and_invalid_profiles(self):
        self.configure("production")
        cmd=list(map(str,self.args))
        with patch("scheduler_runner.tasks.operations.runtime.LoopbackTransport",side_effect=AssertionError("network")), \
             patch.object(cloud,"collect",return_value=({"listable":True},"accessible")) as probe:
            self.assertEqual(cloud_agent.main(["send",*cmd,"--url","https://127.0.0.1:99/operations/cloud/ingest",
                                               "--token-file",str(self.token),"--trust-file",str(self.cert)]),2)
            profile=["--profile",str(PROFILE/"cloud-v1.json")]
            self.assertEqual(cloud_agent.main(["collect",*cmd,*profile,"--test-timeout"]),2)
            probe.assert_not_called()
            self.assertEqual(cloud_agent.main(["collect",*cmd,*profile]),0)
            probe.assert_called_once_with(self.archive)
        self.configure()
        self.archive.parent.mkdir()
        self.archive.write_text("synthetic")
        self.assertEqual(cloud.probe_directory(self.archive),"not_directory")
        with patch("scheduler_runner.tasks.operations.cloud.os.scandir",side_effect=PermissionError):
            self.assertEqual(cloud.probe_directory(self.archive.parent),"permission")
        cfg=c.strict_json((PROFILE/"cloud-v1.json").read_bytes())
        row=json.loads(rows(self.db,"SELECT payload FROM outbox")[0][0])
        with self.assertRaises(ValueError):
            c.validate(cloud.CLOUD,row,{1:{**cfg,"schemaVersion":2}})
        with self.assertRaises(ValueError):
            c.validate(cloud.CLOUD,{**row,"payload":{"cloudArchiveListable":True,"path":"x"}},{1:cfg})

    def test_scope_and_expired_lease(self):
        now=1_780_000_000_000
        cfg=c.strict_json((PROFILE/"cloud-v1.json").read_bytes())
        scope=dict(root=self.root,mode="test",pvz="Тестовый",agent="A",point="P",device="D")
        s=OperationsStore(self.db,stream=cloud.CLOUD,create=True,**scope)
        other=c.Stream("test_other","/unused",("listable",),cloud.validate_reading)
        r=OperationsStore(self.db,stream=other,**scope)
        def record(store):
            conf={**cfg,"stream":store.stream.name}
            store.record({"listable":True},"accessible",c.stamp(datetime.fromtimestamp(now/1000,timezone.utc)),
                         conf,now_ms=now,heartbeat_ms=1000)
        record(s); record(r)
        a=s.claim(now,10,20)[0]
        self.assertFalse(r.settle(a["message_id"],a["lease_token"],"acked",now+1,receipt_id="ack"))
        self.assertFalse(s.settle(a["message_id"],a["lease_token"],"acked",now+20,receipt_id="ack"))
        b=r.claim(now+20,10,20)[0]
        self.assertNotEqual(a["message_id"],b["message_id"])
        self.assertEqual(rows(self.db,"SELECT state FROM outbox WHERE stream='cloud_archive_status'"),[("leased",)])
        rescue=s.claim(now+20,10,20)[0]
        self.assertEqual((rescue["message_id"],rescue["payload_json"]),(a["message_id"],a["payload_json"]))
        self.assertNotEqual(a["lease_token"],rescue["lease_token"])


if __name__=="__main__":
    unittest.main()
