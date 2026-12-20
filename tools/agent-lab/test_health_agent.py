"""Cross-process test using structured PowerShell fixtures and only TLS loopback."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager, closing
from datetime import datetime, timezone, timedelta
from unittest import TestCase, main
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
PROFILE=ROOT/"docs/health-agent/contracts/profile-v1.json"
CLI=("-m","scheduler_runner.tasks.system.health_agent")


class HealthAcceptance(TestCase):
    def test_mocked_production_probe_only_and_foreign_db_refused(self):
        from unittest.mock import patch
        from scheduler_runner.tasks.system import health_agent
        with tempfile.TemporaryDirectory() as working:
            root=Path(working).resolve()
            ini=root/"production.ini"
            ini.write_text("[DEFAULT]\nPVZ_ID=SYNTHETIC_01\nENV_MODE=production\n[HEALTH]\n"
                           "agent=lab-agent\npoint=lab-point\ndevice=lab-host\ntimezone=UTC\n")
            db=root/"health.sqlite"
            args=health_agent.parser().parse_args(["collect","--ini",str(ini),"--state-root",str(root),
                                                   "--db",str(db),"--profile",str(PROFILE)])
            with patch.dict(os.environ,{"PVZ_CONFIG_PATH":str(ini)}):
                from scheduler_runner.tasks.system import HealthMonitorScript as legacy
                timestamp=datetime.now(timezone.utc).isoformat()
                deny=lambda *_a,**_k:self.fail("legacy side effect")
                with patch.object(health_agent.sys,"platform","win32"), \
                     patch.object(legacy,"run_probe",return_value={"collected_at":timestamp}) as probe, \
                     patch.object(legacy,"main",deny),patch.object(legacy,"collect",deny), \
                     patch.object(legacy,"upload_health",deny),patch.object(legacy,"send_alert_message",deny), \
                     patch.object(legacy,"save_state",deny),patch.object(legacy,"collect_code_state",deny):
                    with closing(sqlite3.connect(db)) as foreign:
                        foreign.execute("CREATE TABLE unrelated(a INTEGER)")
                    previous=db.read_bytes()
                    with self.assertRaises(ValueError):
                        health_agent.execute(args)
                    self.assertEqual(db.read_bytes(),previous)
                    probe.assert_not_called()
                    db.unlink()
                    result=health_agent.execute(args)
                    self.assertEqual(result,{"status":"recorded","reason":"limited"})
                    probe.assert_called_once()
                    with closing(sqlite3.connect(db)) as data:
                        self.assertEqual(data.execute("SELECT mode FROM binding").fetchone(),("production",))
                        self.assertEqual(data.execute("SELECT state FROM outbox").fetchone(),("pending",))

    def test_timeout_recovery_watermark_and_stale_lease(self):
        from scheduler_runner.tasks.system.health_contract import normalize, strict_json
        from scheduler_runner.tasks.system.health_store import HealthStore, timestamp_ms
        with tempfile.TemporaryDirectory() as working:
            root=Path(working).resolve()
            store=HealthStore(root/"health.sqlite",root=root,mode="test",agent="lab-agent",
                              pvz="TRAINING_01",point="lab-point",device="lab-host",create=True)
            profile=strict_json(PROFILE.read_bytes())
            start=datetime(2026,1,1,tzinfo=timezone.utc)
            now=timestamp_ms("2026-01-01T00:00:00.000Z")+20_000
            def snapshot(offset, error=None):
                raw={} if error else {"boot_at":(start-timedelta(hours=1)).isoformat(),
                                      "uptime_hours":1,"quality":"good"}
                return normalize(raw,observed=(start+timedelta(seconds=offset)).isoformat(),diagnostic=error)
            self.assertEqual(store.record(snapshot(0),profile,now,60_000),"recorded")
            self.assertEqual(store.record(snapshot(2,"timeout"),profile,now,60_000),"recorded")
            self.assertEqual(store.record(snapshot(4),profile,now,60_000),"recorded")
            self.assertEqual(store.record(snapshot(3,"probe_error"),profile,now,60_000),"stale")
            with closing(sqlite3.connect(store.path)) as db:
                self.assertEqual(db.execute("SELECT observed,revision FROM latest").fetchall(),
                                 [("2026-01-01T00:00:04.000Z",3)])
                self.assertEqual(db.execute("SELECT count(*) FROM history").fetchone()[0],4)
            first,=store.claim(now,1,1000)
            self.assertFalse(store.settle(first["message_id"],first["lease_token"],"acked",now+1000,receipt_id="late"))
            again,=store.claim(now+1001,1,1000)
            self.assertEqual((again["message_id"],again["payload_json"]),
                             (first["message_id"],first["payload_json"]))
            self.assertNotEqual(again["lease_token"],first["lease_token"])
            self.assertTrue(store.settle(again["message_id"],again["lease_token"],"acked",now+1002,receipt_id="ok"))

    def test_isolated_health_pipeline(self):
        with tempfile.TemporaryDirectory() as working:
            root=Path(working).resolve()
            inbox_root=root/"inbox"
            inbox_root.mkdir()
            ini=root/"lab.ini"
            ini.write_text("[DEFAULT]\nPVZ_ID=SYNTHETIC_01\nENV_MODE=test\n[HEALTH]\n"
                           "agent=lab-agent\npoint=lab-point\ndevice=lab-host\ntimezone=UTC\n")
            token,cert,key=(root/f for f in ("token","cert.pem","key.pem"))
            token.write_text(uuid4().hex)
            subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1",
                            "-subj","/CN=127.0.0.1","-addext","subjectAltName=IP:127.0.0.1",
                            "-out",str(cert),"-keyout",str(key)],check=True,capture_output=True,timeout=12)
            legacy=root/"legacy-state.json"
            legacy.write_bytes(b"untouched")
            inbox=inbox_root/"receipt.sqlite"
            outbox=root/"health.sqlite"
            fixture=root/"probe.json"
            cfg2=root/"profile-v17.json"
            alternate=json.loads(PROFILE.read_bytes())
            alternate["schemaVersion"]=17
            alternate["fields"]["bootAt"]="bootTimestamp"
            cfg2.write_text(json.dumps(alternate))
            args=("--ini",ini,"--state-root",root,"--db",outbox)
            env=dict(os.environ,PYTHONPATH=str(ROOT),PYTHONDONTWRITEBYTECODE="1")
            def run(cmd, rc=0, guard=False):
                # Prevent test collect from spawning Powershell/git, contacting
                # network, or importing notification/Google modules.
                if guard:
                    code="""import runpy, sys
def stop(event,args):
    if event.startswith(('subprocess.', 'socket.','os.system')):
        raise AssertionError('external effect denied')
    if event=='import' and str(args[0]).startswith(('gspread','google','scheduler_runner.utils.notifications')):
        raise AssertionError('legacy publish denied')
sys.addaudithook(stop)
sys.argv[0]=sys.argv.pop(1)
runpy.run_module(sys.argv[0],run_name='__main__')
"""
                    cmd=("-c",code,cmd[1],*cmd[2:])
                p=subprocess.run([sys.executable,*map(str,cmd)],cwd=ROOT,env=env,capture_output=True,
                                 timeout=15,text=True)
                self.assertEqual(p.returncode,rc,p.stderr+p.stdout)
                return json.loads(p.stdout)
            def rows(path,sql):
                with closing(sqlite3.connect(path)) as db:
                    return db.execute(sql).fetchall()
            @contextmanager
            def listen(lose=False):
                # Receiver's database root is separate. Only synthetic TLS credentials copied.
                for path in (token,cert,key):
                    (inbox_root/path.name).write_bytes(path.read_bytes())
                cmd=[sys.executable,"tools/agent-lab/health_receiver.py","--root",str(inbox_root),
                     "--db",str(inbox),"--cert",str(inbox_root/cert.name),"--key",str(inbox_root/key.name),
                     "--token-file",str(inbox_root/token.name),"--agent","lab-agent","--point","lab-point",
                     "--device","lab-host","--profile",str(PROFILE),"--profile",str(cfg2)]
                if lose: cmd.append("--lose-ack-once")
                p=subprocess.Popen(cmd,cwd=ROOT,env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
                try:
                    from threading import Thread
                    from queue import Queue
                    ready=Queue()
                    Thread(target=lambda:ready.put(p.stdout.readline()),daemon=True).start()
                    url=json.loads(ready.get(timeout=10))["url"]
                    yield url
                finally:
                    p.terminate()
                    p.communicate(timeout=10)
            def collect(profile=PROFILE,rc=0):
                return run((*CLI,"collect",*args,"--profile",profile,"--fixture",fixture,
                            "--heartbeat-ms","3000"),rc,guard=True)
            now=datetime.now(timezone.utc).replace(microsecond=0)-timedelta(seconds=30)
            observed=lambda delta:(now+timedelta(seconds=delta)).isoformat()
            probe={"collected_at":observed(0),"elevated":True,"system":{"boot_time":observed(-3600),"uptime_hours":1},
                   "volumes":{"letter":"C","free_gb":70,"free_pct":50},
                   "disks":[{"serial":"THIS_MUST_NOT_LEAK","predict_failure":False,
                             "smart":{"5":{"raw":0}}}],
                   "tasks":[{"name":"\\Задачи camera","found":True,"last_result":267009}]}
            def write(delta):
                probe["collected_at"]=observed(delta)
                fixture.write_text(json.dumps(probe))
            fixture.write_text(json.dumps({"disks":[None]}))
            self.assertEqual(collect(rc=2)["status"],"rejected_or_error")
            self.assertFalse(outbox.exists())
            write(0)
            self.assertEqual(collect()["status"],"recorded")
            first=rows(outbox,"SELECT message_id,payload FROM outbox")[0]
            m=json.loads(first[1])
            self.assertIsNone(m["payload"]["volumes"]["d"]["freePct"])
            self.assertIsNone(m["payload"]["tasks"]["system"])
            self.assertEqual(m["payload"]["tasks"]["camera"],267009)
            self.assertNotIn(b"THIS_MUST_NOT_LEAK",first[1])
            self.assertEqual(collect()["status"],"unchanged")
            write(1)
            self.assertEqual(collect()["status"],"unchanged")
            def send(url,rc=0):
                return run((*CLI,"send",*args,"--url",url,"--token-file",token,
                            "--trust-file",cert),rc)
            with listen(lose=True) as url:
                self.assertEqual(send(url)["pending"],1)
                accepted=rows(inbox,"SELECT mid,payload,receipt FROM inbox")
                self.assertEqual(accepted[0][:2],first)
            write(3)
            self.assertEqual(collect(cfg2)["status"],"recorded")  # heartbeat only
            rebound=json.loads(cfg2.read_bytes())
            rebound["fields"]["bootAt"]="other"
            wrong=root/"rebound.json"
            wrong.write_text(json.dumps(rebound))
            write(4)
            self.assertEqual(collect(wrong,2)["status"],"rejected_or_error")
            probe["disks"][0]["predict_failure"]=True
            write(4)
            self.assertEqual(collect(cfg2)["status"],"recorded")  # transition
            self.assertEqual(rows(outbox,"SELECT count(*) FROM history"),[(4,)])
            pending=rows(outbox,"SELECT message_id,payload FROM outbox ORDER BY revision")
            self.assertEqual(pending[0],first)
            retry=rows(outbox,"SELECT max(retry) FROM outbox")[0][0]
            time.sleep(max(0,retry/1000-time.time())+.05)
            with listen() as url:
                self.assertEqual(send(url)["acked"],3)
                self.assertEqual(rows(inbox,"SELECT mid,payload FROM inbox ORDER BY revision"),pending)
                self.assertEqual(rows(inbox,"SELECT receipt FROM inbox WHERE revision=1"),[(accepted[0][2],)])
                self.assertEqual(send(url.replace("127.0.0.1","localhost"),2)["status"],"rejected_or_error")
                ini.write_text(ini.read_text().replace("ENV_MODE=test","ENV_MODE=production"))
                self.assertEqual(send(url,2)["status"],"rejected_or_error")
                self.assertEqual(collect(cfg2,2)["status"],"rejected_or_error")
            self.assertEqual(legacy.read_bytes(),b"untouched")
            print(json.dumps({"acknowledged":3,"receipt":accepted[0][2],"first_message":m,
                              "versions":[json.loads(b)["schemaVersion"] for _,b in pending],
                              "unchanged_history_recorded":True},sort_keys=True))


if __name__=="__main__":
    main()
