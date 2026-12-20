"""Reproducible OpeningMonitor pilot acceptance, no real cameras, services, or data."""
from contextlib import closing,contextmanager
from datetime import datetime,time,timedelta,timezone
import json
import os
from pathlib import Path
from queue import Queue
import sqlite3
import subprocess
import sys
import tempfile
from threading import Thread
import time as delay
from unittest import TestCase,main
from unittest.mock import patch
from uuid import uuid4

REPO=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(REPO))
from scheduler_runner.tasks.operations import contract as c, opening
from scheduler_runner.tasks.cameras.camera_paths import unv_path_builder,xiaomi_path_builder
from scheduler_runner.tasks.system import health_contract as hc
from scheduler_runner.tasks.system.health_store import HealthStore
from scheduler_runner.tasks.cameras import opening_agent

P1=REPO/"docs/pvz-operations/profiles/opening-v1.json"
P2=P1.with_name("opening-v2.json")
CLOUD=P1.with_name("cloud-v1.json")
HP=REPO/"docs/health-agent/contracts/profile-v1.json"
MOD=("-m","scheduler_runner.tasks.cameras.opening_agent")
TZ=timezone(timedelta(hours=3))


class OpeningAcceptance(TestCase):
    def test_calendar_limits_wrong_provider_timeout_and_timeout_boot(self):
        day=datetime(2026,1,2,9,tzinfo=TZ)
        self.assertEqual(opening.wake([{"provider":"wrong","id":1,"at":day.isoformat()}],day,TZ)["status"],"missing")
        with self.assertRaises(ValueError):
            opening.wake([{"provider":opening.PROVIDER,"id":1,"at":"2026-01-02T08:00:00"}],day,TZ)
        self.assertEqual(opening.bounded(lambda:delay.sleep(.2),.01,family=None)["status"],"timeout")
        with tempfile.TemporaryDirectory() as td:
            root=Path(td).resolve()
            self.assertEqual(opening.first_file([("unv",root,"u")],day,TZ,time(8),time(10))["status"],"unknown")
            self.assertEqual(opening.first_file([("unv",root,"u")],day+timedelta(hours=1),
                                                 TZ,time(8),time(10))["status"],"missing")
            boot_db=root/"health.sqlite"
            store=HealthStore(boot_db,root=root,mode="test",agent="a",pvz="TRAINING",point="p",device="h",create=True)
            reason=hc.normalize({},observed=(day-timedelta(minutes=1)).isoformat(),diagnostic="timeout")
            store.record(reason,hc.profile(hc.strict_json(HP.read_bytes())),c.millis(c.stamp(day)),1000)
            self.assertEqual(opening.boot(boot_db,"test","TRAINING",{"agent":"a","point":"p"},"h",day,120000)["status"],"timeout")

    def test_cli_mixed_queue_and_lost_ack(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td).resolve()
            a,b=(root/"archives"/s for s in ("unv","mi"))
            a.mkdir(parents=True)
            b.mkdir(parents=True)
            ini,health,db,fixture,token,cert,key=(root/f for f in ("pvz.ini","health.sqlite","ops.sqlite",
                                                                   "wake.json","token","cert.pem","key.pem"))
            separate=root/"listener"
            separate.mkdir()
            inbox=separate/"inbox.sqlite"
            token.write_text(uuid4().hex)
            subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1",
                           "-subj","/CN=127.0.0.1","-addext","subjectAltName=IP:127.0.0.1",
                           "-out",str(cert),"-keyout",str(key)],check=True,capture_output=True,timeout=15)
            for path in (token,cert,key):
                (separate/path.name).write_bytes(path.read_bytes())
            utc=datetime.now(timezone.utc)
            offset=(12-utc.hour+12)%24-12
            local_tz=timezone(timedelta(hours=offset))
            zone_text=f"{'+' if offset>=0 else '-'}{abs(offset):02}:00"
            now=utc.astimezone(local_tz).replace(microsecond=0)
            archive_time=now-timedelta(seconds=10)
            # Prior boot and health sample remain prior day's actual instants.
            sample=now.replace(hour=0,minute=0,second=0)-timedelta(minutes=30)
            boot=sample-timedelta(hours=20)
            hs=HealthStore(health,root=root,mode="test",agent="lab-agent",pvz="TRAINING_01",
                           point="lab-point",device="lab-host",create=True)
            hs.record(hc.normalize({"boot_at":boot.isoformat(),"uptime_hours":20},observed=sample.isoformat()),
                      hc.profile(hc.strict_json(HP.read_bytes())),c.millis(c.stamp(now)),1000)
            health_bytes=health.read_bytes()
            unv=unv_path_builder(a,"u",archive_time)/archive_time.strftime("%H-%M-%S.jpg")
            mi_at=min(archive_time+timedelta(seconds=1),now)
            mi=xiaomi_path_builder(b,"m",mi_at)/f"v_{int(mi_at.timestamp())}.mp4"
            for filename in (unv,mi):
                filename.parent.mkdir(parents=True)
                filename.touch()
                os.utime(filename,(archive_time.timestamp(),archive_time.timestamp()))
            unrelated={"provider":"unrelated","id":1,"at":now.isoformat()}
            fixture.write_text(json.dumps([unrelated,{"provider":opening.PROVIDER,"id":1,"at":archive_time.isoformat()}]))
            def configure(version=1,age=172_800_000,mode="test",host="lab-host"):
                ini.write_text(f"""[DEFAULT]
PVZ_ID=TRAINING_01
ENV_MODE={mode}
[OPENING]
agent=lab-agent
point=lab-point
device=lab-opening
health_db={health}
health_host={host}
health_max_age_ms={age}
unv_root={a}
unv_uid=u
xiaomi_root={b}
xiaomi_uid=m
timezone={zone_text}
window_start=00:00
window_end=23:59
heartbeat_ms=3600000
profile_version={version}
[CLOUD_ARCHIVE]
agent=lab-agent
point=lab-point
device=lab-cloud
archive={a}
heartbeat_ms=3600000
profile_version=1
""")
            def rows(path, sql):
                with closing(sqlite3.connect(path)) as con:
                    return con.execute(sql).fetchall()
            def run(args,rc=0,guard=False):
                if guard:
                    audit="""import sys,runpy
def stop(event,args):
    if event.startswith(('subprocess.','socket.','os.system')):
        raise RuntimeError('external effect denied')
    if event=='import' and str(args[0]).startswith(('gspread','google','scheduler_runner.utils.notifications','scheduler_runner.tasks.cameras.OpeningMonitorScript')):
        raise RuntimeError('legacy import denied')
sys.addaudithook(stop)
sys.argv[0]=sys.argv.pop(1)
runpy.run_module(sys.argv[0],run_name='__main__')
"""
                    args=("-c",audit,args[1],*args[2:])
                p=subprocess.run([sys.executable,*map(str,args)],cwd=REPO,timeout=15,capture_output=True,
                                 text=True,env={**os.environ,"PYTHONDONTWRITEBYTECODE":"1"})
                self.assertEqual(p.returncode,rc,p.stdout+p.stderr)
                return json.loads(p.stdout)
            opts=("--ini",ini,"--state-root",root,"--db",db)
            def collect(profile=P1,rc=0):
                return run((*MOD,"collect",*opts,"--wake-fixture",fixture,"--profile",profile),rc,guard=True)
            def send(url,rc=0):
                return run((*MOD,"send",*opts,"--url",url,"--token-file",token,"--trust-file",cert),rc)
            @contextmanager
            def listen(lose=False):
                cmd=[sys.executable,"tools/agent-lab/operations_receiver.py","--root",str(separate),
                     "--db",str(inbox),"--stream",opening.OPENING.name,"--agent","lab-agent","--point","lab-point",
                     "--device","lab-opening","--token-file",str(separate/token.name),
                     "--cert",str(separate/cert.name),"--key",str(separate/key.name),
                     "--profile",str(P1),"--profile",str(P2)]
                if lose: cmd.append("--lose-ack-once")
                p=subprocess.Popen(cmd,cwd=REPO,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
                q=Queue()
                Thread(target=lambda:q.put(p.stdout.readline()),daemon=True).start()
                try:
                    line=q.get(timeout=10)
                    self.assertTrue(line)
                    yield json.loads(line)["url"]
                finally:
                    p.terminate()
                    p.communicate(timeout=10)
            configure(host="wrong")
            self.assertEqual(collect(rc=2)["status"],"rejected_or_error")
            self.assertFalse(db.exists())
            configure()
            # Shared DB first created by the actual previous candidate.
            self.assertEqual(run(("-m","scheduler_runner.tasks.cameras.cloud_agent","collect",*opts,
                                  "--profile",CLOUD),guard=True)["status"],"recorded")
            cloud=rows(db,"SELECT message_id,payload,state,attempts FROM outbox WHERE stream='cloud_archive_status'")
            self.assertEqual(collect()["status"],"recorded")
            first=rows(db,"SELECT message_id,payload FROM outbox WHERE stream='opening_evidence'")[0]
            m=json.loads(first[1])
            self.assertEqual(m["payload"]["boot"]["at"],c.stamp(boot))
            self.assertEqual(m["payload"]["wake"]["provider"],opening.PROVIDER)
            self.assertEqual(m["payload"]["firstFile"]["family"],"unv")
            with listen(lose=True) as url:
                self.assertEqual(send(url)["pending"],1)
                saved=rows(inbox,"SELECT mid,payload,receipt FROM inbox")[0]
                self.assertEqual(saved[:2],first)
            configure(2,age=1)
            unv.unlink()
            fixture.write_text(json.dumps([unrelated]))
            self.assertEqual(collect(P2)["status"],"recorded")
            second=rows(db,"SELECT message_id,payload FROM outbox WHERE stream='opening_evidence' ORDER BY revision")
            self.assertEqual(second[0],first)
            m2=json.loads(second[1][1])
            self.assertEqual(m2["payload"]["hostBoot"]["status"],"stale")
            self.assertEqual(m2["payload"]["hostWake"]["status"],"missing")
            self.assertEqual(m2["payload"]["archiveEvidence"]["family"],"xiaomi")
            retry=rows(db,"SELECT MAX(retry) FROM outbox WHERE stream='opening_evidence'")[0][0]
            delay.sleep(max(0,retry/1000-delay.time())+.05)
            with listen() as url:
                self.assertEqual(send(url)["acked"],2)
                self.assertEqual(rows(inbox,"SELECT mid,payload FROM inbox ORDER BY revision"),second)
                self.assertEqual(rows(inbox,"SELECT receipt FROM inbox WHERE revision=1"),[(saved[2],)])
                self.assertEqual(send(url.replace("/opening/","/cloud/"),2)["status"],"rejected_or_error")
                configure(2,mode="production")
                self.assertEqual(send(url,2)["status"],"rejected_or_error")
            self.assertEqual(rows(db,"SELECT message_id,payload,state,attempts FROM outbox WHERE stream='cloud_archive_status'"),cloud)
            self.assertEqual(health.read_bytes(),health_bytes)
            print(json.dumps({"acknowledged":2,"originalReceipt":saved[2],"wire":[m,m2],
                              "cloud_unchanged":True,"health_unchanged":True},sort_keys=True))

    def test_mock_production_local_only(self):
        # No actual Windows, PowerShell, external host, or production paths.
        with tempfile.TemporaryDirectory() as td:
            path=Path(td).resolve()
            ini,db=(path/s for s in ("pvz.ini","ops.sqlite"))
            a,b=(path/s for s in ("unv","mi"))
            a.mkdir()
            b.mkdir()
            ini.write_text(f"""[DEFAULT]
PVZ_ID=TRAINING_01
ENV_MODE=production
[OPENING]
agent=lab-agent
point=lab-point
device=lab-opening
health_db={path/'health.sqlite'}
health_host=lab-host
health_max_age_ms=1000
unv_root={a}
unv_uid=u
xiaomi_root={b}
xiaomi_uid=m
timezone=+03:00
window_start=08:00
window_end=10:00
heartbeat_ms=3600000
profile_version=1
""")
            args=opening_agent.parser().parse_args(["collect","--ini",str(ini),"--state-root",str(path),
                                                    "--db",str(db),"--profile",str(P1)])
            with patch.object(opening_agent.sys,"platform","win32"):
                outcome=opening_agent.execute(args,wake_reader=lambda *_:opening.evidence("unknown",provider=None))
            self.assertEqual(outcome,{"status":"recorded","reason":"partial"})
            with closing(sqlite3.connect(db)) as con:
                self.assertEqual(con.execute("SELECT mode FROM binding").fetchall(),[("production",)])
                self.assertEqual(con.execute("SELECT state FROM outbox").fetchall(),[("pending",)])


if __name__=="__main__":
    main()
