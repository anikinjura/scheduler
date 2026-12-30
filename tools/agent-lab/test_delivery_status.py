"""Only synthetic local SQLite fixtures; no real queue or configuration."""
from contextlib import closing
from pathlib import Path
import sqlite3
import sys
import tempfile
from unittest import TestCase, main
from unittest.mock import patch

REPO=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(REPO))
from scheduler_runner.utils.delivery import status as s
from scheduler_runner.tasks.operations import contract as c

P1=REPO/"docs/pvz-maintenance/profiles/delivery-status-v1.json"
P2=P1.with_name("delivery-status-v2.json")


def snapshot(root):
    return {p.name:(p.stat().st_size,p.stat().st_mtime_ns,p.read_bytes()) for p in root.iterdir() if p.is_file()}


class StatusReadTests(TestCase):
    def setUp(self):
        work=tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root=Path(work.name).resolve()
        self.db=self.root/"queue.sqlite"
        self.common=s.Scope("common","pvz_daily_kpi","test","synthetic")
        self.ops=s.Scope("operations","copy_result","test","synthetic","TRAINING","point","device")
        self.health=s.Scope("health","windows_health","test","synthetic","TRAINING","point","device")

    def read(self, scope=None):
        return s.inspect(self.root,self.db,scope or self.common,now_ms=1000)

    def test_exact_common_scopes_and_versions(self):
        for version in (1,2,3,4,5):
            self.db.unlink(missing_ok=True)
            with closing(sqlite3.connect(self.db)) as db,db:
                db.execute(f"PRAGMA application_id={s.COMMON_APPS['test']}")
                db.execute(f"PRAGMA user_version={version}")
                db.execute("CREATE TABLE binding(id, mode, agent_code)")
                db.execute("INSERT INTO binding VALUES(1,'test','synthetic')")
                db.execute("CREATE TABLE outbox(stream, state,queued_at_ms,acked_at_ms,payload)")
                db.executemany("INSERT INTO outbox VALUES(?,?,?,?,?)",
                    [("pvz_daily_kpi","pending",800,None,b"never-project"),
                     ("pvz_daily_kpi","leased",100,None,b"never-project"),
                     ("pvz_daily_kpi","acked",10,650,b"never-project")]+
                    ([("technical_state","pending",10,None,b"sibling"),
                      ("edge_capture_diagnostics","acked",10,400,b"sibling")] if version>=2 else []))
            before=snapshot(self.root)
            payload=self.read()
            self.assertEqual((payload["status"],payload["pending"],payload["leased"],payload["oldestWaitingMs"]),
                             ("waiting",1,1,900))
            self.assertEqual(payload["lastAckAt"],"1970-01-01T00:00:00.650Z")
            for name in ("technical_state","edge_capture_diagnostics"):
                other=self.read(s.Scope("common",name,"test","synthetic"))
                if version not in s.COMMON[name]:
                    self.assertEqual(other["reason"],"unsupported_schema")
                else:
                    self.assertEqual(other["pending"],1 if name=="technical_state" else 0)
                    self.assertEqual(other["lastAckAt"],None if name=="technical_state" else "1970-01-01T00:00:00.400Z")
            self.assertEqual(snapshot(self.root),before)

    def legacy(self, scope, app, insert=True):
        with closing(sqlite3.connect(self.db)) as db,db:
            db.execute(f"PRAGMA application_id={app}")
            db.execute("PRAGMA user_version=1")
            if scope.family=="health":
                db.execute("CREATE TABLE binding(mode,pvz,agent,point,device)")
                db.execute("INSERT INTO binding VALUES(?,?,?,?,?)",(scope.mode,scope.pvz,scope.agent,scope.point,scope.device))
            else:
                db.execute("CREATE TABLE binding(mode,pvz,agent,point)")
                db.execute("INSERT INTO binding VALUES(?,?,?,?)",(scope.mode,scope.pvz,scope.agent,scope.point))
            db.execute("CREATE TABLE outbox(stream,device,state,queued,payload)")
            if insert:
                db.execute("INSERT INTO outbox VALUES(?,?,'acked',123,'never-project')",(scope.stream,scope.device))

    def test_legacy_unknown_ack_empty_and_scope(self):
        for scope,app in ((self.ops,s.OPS_V1),(self.health,s.HEALTH_V1)):
            self.db.unlink(missing_ok=True)
            self.legacy(scope,app)
            payload=self.read(scope)
            self.assertEqual((payload["status"],payload["ackStatus"],payload["lastAckAt"]),("empty","unknown",None))
        self.db.unlink()
        self.legacy(self.ops,s.OPS_V1,insert=False)
        with closing(sqlite3.connect(self.db)) as db,db:
            db.execute("INSERT INTO outbox VALUES('cleanup_result','device','pending',1,'sibling')")
            db.execute("INSERT INTO outbox VALUES('copy_result','other','leased',2,'sibling')")
        self.assertEqual((self.read(self.ops)["status"],self.read(self.ops)["ackStatus"]),("empty","none"))
        wrong=s.Scope("operations","copy_result","production","synthetic","TRAINING","point","device")
        self.assertEqual(self.read(wrong)["reason"],"binding_mismatch")
        wrong=s.Scope("operations","copy_result","test","another","TRAINING","point","device")
        self.assertEqual(self.read(wrong)["reason"],"binding_mismatch")

    def test_absence_unsafe_sidecars_junk_and_new_map(self):
        self.assertEqual(self.read()["status"],"missing")
        self.db.write_bytes(b"not SQLite")
        self.assertEqual(self.read()["status"],"unknown")
        peer=self.db.with_name(self.db.name+"-wal")
        peer.touch()
        files=snapshot(self.root)
        self.assertEqual(self.read()["reason"],"active_or_uncheckpointed")
        self.assertEqual(snapshot(self.root),files)
        peer.unlink()
        self.db.unlink()
        self.legacy(self.health,s.HEALTH_V1)
        expected=self.read(self.health)
        for profile in (P1,P2):
            mapping=c.strict_json(profile.read_bytes())
            envelope=s.preview(mapping,expected,1000)
            self.assertEqual(envelope["payload"][mapping["fields"]["status"]],"empty")
            self.assertEqual(envelope["payload"][mapping["fields"]["lastAckAt"]],None)
        self.assertNotIn("never-project",str(envelope))

    def test_concurrent_file_change_has_no_metrics(self):
        self.legacy(self.ops,s.OPS_V1)
        observe=s._snapshot
        def changed(root, path):
            stat=observe(root,path)
            if changed.called:
                return (*stat[:-1],stat[-1]+1)
            changed.called=True
            return stat
        changed.called=False
        with patch.object(s,"_snapshot",side_effect=changed):
            outcome=self.read(self.ops)
        self.assertEqual((outcome["status"],outcome["reason"],outcome["pending"]),("unavailable","source_changed",None))


class StatusFixture:
    def setUp(self):
        work=tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root=Path(work.name).resolve()
        self.db=self.root/"operations.sqlite"
        self.ini=self.root/"diagnostics.ini"
        self.scope=s.Scope("operations","cloud_archive_status","test","synthetic","TRAINING","point","device")
        self.bind=dict(root=self.root,mode="test",agent="synthetic",pvz="TRAINING",point="point",device="device")
        self.configure()

    def configure(self, mode="test", agent="synthetic", stream="cloud_archive_status"):
        self.ini.write_text(f"""[DEFAULT]
ENV_MODE={mode}
[DELIVERY_STATUS]
family=operations
stream={stream}
agent={agent}
pvz=TRAINING
point=point
device=device
""")

    def guarded_cli(self, *args, rc=0):
        import os
        import subprocess
        module="scheduler_runner.tasks.system.delivery_status"
        guarded="""import sys,runpy,sqlite3
connect=sqlite3.connect
def metadata_only(*args,**kwargs):
    db=connect(*args,**kwargs)
    def authorize(action,table,column,*unused):
        if action==sqlite3.SQLITE_READ and column in ("payload","receipt","token","lease_token","receipt_id"):
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK
    db.set_authorizer(authorize)
    return db
sqlite3.connect=metadata_only
def stop(event,args):
    if event.startswith(('subprocess.','socket.','os.system')):
        raise RuntimeError('external side effect')
    if event=='open' and len(args)>2 and isinstance(args[2],int) and args[2]&0x243:
        raise RuntimeError('file write')
sys.addaudithook(stop)
sys.dont_write_bytecode=True
sys.argv[0]=sys.argv.pop(1)
runpy.run_module(sys.argv[0],run_name='__main__')
"""
        result=subprocess.run([sys.executable,"-c",guarded,module,*args],
                              cwd=REPO,capture_output=True,text=True,encoding="utf-8",timeout=10,
                              env={**os.environ,"PYTHONDONTWRITEBYTECODE":"1","PYTHONIOENCODING":"utf-8",
                                   "PVZ_CONFIG_PATH":str(self.ini)})
        self.assertEqual(result.returncode,rc,result.stdout+result.stderr)
        self.assertEqual(result.stderr,"")
        self.assertNotIn(str(self.root),result.stdout)
        return result.stdout

    def cli(self, profile=P1, rc=0):
        import json
        output=self.guarded_cli("--ini",str(self.ini),"--state-root",str(self.root),
                                "--db",str(self.db),"--profile",str(profile),rc=rc)
        decoded=json.loads(output)
        self.assertNotIn(str(self.root),str(decoded))
        return decoded

    def cloud(self, device=None):
        from scheduler_runner.tasks.operations import cloud
        from scheduler_runner.tasks.operations.store import OperationsStore
        bind=dict(self.bind)
        if device is not None:
            bind["device"]=device
        return OperationsStore(self.db,stream=cloud.CLOUD,create=not self.db.exists(),**bind)

    @staticmethod
    def fill(store, ms, readable=True):
        profile={
            "stream":"cloud_archive_status","schemaVersion":1,"fields":{"listable":"listable"}}
        store.record({"listable":readable},"accessible" if readable else "missing",s._stamp(ms),
                     profile,now_ms=ms,heartbeat_ms=1)

class AllQueuesTests(StatusFixture, TestCase):
    def config(self, sections):
        self.ini = self.root / "pvz_config.ini"
        self.ini.write_text("""[DEFAULT]
ENV_MODE=test
PVZ_ID=TRAINING
AGENT_CODE=synthetic
[unrelated]
password=never-print
""" + sections, encoding="utf-8")

    def report(self, rc=0):
        before = snapshot(self.root)
        output = self.guarded_cli("--all", rc=rc)
        self.assertEqual(snapshot(self.root), before)
        self.assertNotIn("never-print", output)
        self.assertNotIn("listable", output)
        return {row[0]:row[1:] for row in (line.split("\t") for line in output.splitlines()[1:])}

    def test_scoped_counts_mixed_failures_and_ack(self):
        from scheduler_runner.tasks.system.health_store import HealthStore
        health = self.root / "health.sqlite"
        HealthStore(health, create=True, **self.bind)
        ops = self.cloud()
        for ms in (1000, 2000, 3000, 4000):
            self.fill(ops, ms, readable=ms%2000==0)
        self.fill(self.cloud("other"), 1000)
        first, second, _ = ops.claim(5000, 3, 5000)
        self.assertTrue(ops.settle(first["message_id"],first["lease_token"],"acked",5100,receipt_id="ok"))
        self.assertTrue(ops.settle(second["message_id"],second["lease_token"],"quarantined",5100))
        self.config(f"""[DELIVERY_STATUS:cloud]
db={self.db}
stream=cloud_archive_status
point=point
device=device
[DELIVERY_STATUS:health]
db={health}
stream=windows_health
point=point
device=device
[DELIVERY_STATUS:wrong]
db={health}
stream=windows_health
point=point
device=other
[DELIVERY_STATUS:missing]
db={self.root}/missing.sqlite
stream=technical_state
[DELIVERY_STATUS:unsafe]
db=relative.sqlite
stream=pvz_daily_kpi
""")
        rows = self.report(rc=1)
        self.assertEqual(rows["cloud"][:4],["cloud_archive_status","1","1","1"])
        self.assertRegex(rows["cloud"][4],r"^\d+:\d{2}:\d{2}$")
        self.assertEqual(rows["cloud"][5],s._stamp(5100))
        self.assertEqual(rows["health"][1:6],["0","0","0","-","-"])
        self.assertEqual(rows["wrong"][-1],"неверная привязка")
        self.assertEqual(rows["missing"][-1],"нет БД")
        for name in ("wrong","missing","unsafe"):
            self.assertEqual(rows[name][1:6],["н/д"]*5)

    def test_live_wal_then_closed(self):
        from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore
        from scheduler_runner.tasks.reports.kpi_contract import load_profile
        KPIStore(self.db,state_root=self.root,mode="test",agent_code="synthetic",
                 profile=load_profile(REPO/"docs/kpi-agent/contracts/profile-v1.json"))
        self.config(f"[DELIVERY_STATUS:kpi]\ndb={self.db}\nstream=pvz_daily_kpi\n")
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("INSERT INTO profiles VALUES(2,?)",(b"synthetic",))
            self.assertTrue(Path(str(self.db)+"-wal").exists())
            row=self.report(rc=1)["kpi"]
            self.assertIn("недоступно",row[-1])
            self.assertEqual(row[1:6],["н/д"]*5)
            db.rollback()
        self.assertEqual(self.report()["kpi"][1:4],["0"]*3)

    def test_no_diagnostics_sections_no_discovery(self):
        self.config("")
        self.assertIn("Нет секций",self.guarded_cli("--all",rc=2))


class MarksAndCliTests(StatusFixture, TestCase):
    def test_ops_ack_is_atomic_and_scope_checked_while_old_ack_unknown(self):
        store=self.cloud()
        other=self.cloud("other")
        self.fill(store,100)
        one=store.claim(110,1,20)[0]
        self.assertEqual(self.cli()["payload"]["leased"],1)
        self.assertFalse(store.settle(one["message_id"],one["lease_token"],"acked",130,receipt_id="synthetic"))
        # Expired lease is left as stored; reading neither reclaims it nor marks a receipt.
        self.assertEqual(self.cli()["payload"]["leased"],1)
        retry=store.claim(131,1,100)[0]
        self.assertFalse(other.settle(retry["message_id"],retry["lease_token"],"acked",132,receipt_id="synthetic"))
        with patch("scheduler_runner.agent.storage.outbox.remember_ack",side_effect=sqlite3.OperationalError("fixture")):
            with self.assertRaises(sqlite3.OperationalError):
                store.settle(retry["message_id"],retry["lease_token"],"acked",133,receipt_id="synthetic")
        with closing(sqlite3.connect(self.db)) as db,db:
            self.assertFalse(s._table(db,"delivery_ack_marks"))
            self.assertEqual(db.execute("SELECT state FROM outbox").fetchone(),("leased",))
            # Reproduce original on-disk settlement without the new metadata.
            db.execute("UPDATE outbox SET state='acked',token=NULL,expires=NULL,receipt='legacySynthetic'")
        self.assertEqual(self.cli()["payload"]["ackStatus"],"unknown")
        self.fill(store,150,False)
        next_row=store.claim(151,1,100)[0]
        self.assertTrue(store.settle(next_row["message_id"],next_row["lease_token"],"pending",152,retry_at_ms=160))
        self.assertEqual(self.cli()["payload"]["ackStatus"],"unknown")
        next_row=store.claim(160,1,100)[0]
        self.assertTrue(store.settle(next_row["message_id"],next_row["lease_token"],"acked",180,receipt_id="synthetic"))
        self.fill(store,175,True)
        next_row=store.claim(175,1,100)[0]
        self.assertTrue(store.settle(next_row["message_id"],next_row["lease_token"],"acked",178,receipt_id="synthetic"))
        self.fill(other,190)
        other_row=other.claim(191,1,100)[0]
        self.assertTrue(other.settle(other_row["message_id"],other_row["lease_token"],"acked",200,receipt_id="synthetic"))
        before=snapshot(self.root)
        viewed=self.cli()["payload"]
        self.assertEqual((viewed["status"],viewed["lastAckAt"]),("empty","1970-01-01T00:00:00.180Z"))
        renamed=self.cli(P2)["payload"]
        self.assertEqual((renamed["queueState"],renamed["lastReceiptAt"]),("empty",viewed["lastAckAt"]))
        self.assertEqual(snapshot(self.root),before)
        self.configure(mode="production")
        self.assertEqual(self.cli()["payload"]["reason"],"binding_mismatch")
        self.configure(agent="another")
        self.assertEqual(self.cli()["payload"]["reason"],"binding_mismatch")

    def test_quarantine_is_visible_never_an_ack(self):
        store=self.cloud()
        self.fill(store,10)
        row=store.claim(12,1,100)[0]
        self.assertTrue(store.settle(row["message_id"],row["lease_token"],"quarantined",14))
        payload=self.cli()["payload"]
        self.assertEqual((payload["status"],payload["quarantined"],payload["ackStatus"]),("empty",1,"none"))
        self.assertEqual(payload["lastAckAt"],None)

    def test_health_ack_persists_without_db_version_change(self):
        from scheduler_runner.tasks.system import health_contract as hc
        from scheduler_runner.tasks.system.health_store import HealthStore
        store=HealthStore(self.db,create=True,**self.bind)
        profile=hc.profile(hc.strict_json((REPO/"docs/health-agent/contracts/profile-v1.json").read_bytes()))
        store.record(hc.normalize({},observed=s._stamp(50),diagnostic="timeout"),profile,50,100)
        row=store.claim(55,1,100)[0]
        self.assertTrue(store.settle(row["message_id"],row["lease_token"],"acked",60,receipt_id="synthetic"))
        scope=s.Scope("health","windows_health","test","synthetic","TRAINING","point","device")
        seen=s.inspect(self.root,self.db,scope,now_ms=900)
        self.assertEqual((seen["status"],seen["lastAckAt"]),("empty","1970-01-01T00:00:00.060Z"))
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(),(1,))



class DeliveryAcceptance(StatusFixture, TestCase):
    def test_cli_real_tls_ack_loss_offline_and_restart(self):
        from contextlib import contextmanager
        import json
        import os
        from queue import Queue
        import subprocess
        from threading import Thread
        import time
        from uuid import uuid4

        def rows(path, query):
            with closing(sqlite3.connect(path)) as db:
                return db.execute(query).fetchall()

        archive=self.root/"archives"/"fixture"
        archive.mkdir(parents=True)
        client_ini=self.root/"cloud.ini"
        client_ini.write_text(f"""[DEFAULT]
ENV_MODE=test
PVZ_ID=TRAINING
[CLOUD_ARCHIVE]
agent=synthetic
point=point
device=device
archive={archive}
heartbeat_ms=3600000
profile_version=1
""")
        env={**os.environ,"PYTHONDONTWRITEBYTECODE":"1"}
        profile=REPO/"docs/pvz-operations/profiles/cloud-v1.json"
        if not profile.exists():
            profile=self.root/"cloud.json"
            profile.write_text('{"stream":"cloud_archive_status","schemaVersion":1,"fields":{"listable":"listable"}}')

        server=self.root/"listener"
        server.mkdir()
        cert,key,token=(server/name for name in ("cert.pem","key.pem","token"))
        client_token,trust=self.root/"token",self.root/"trust.pem"
        token.write_text(uuid4().hex)
        client_token.write_bytes(token.read_bytes())
        subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1",
                        "-subj","/CN=127.0.0.1","-addext","subjectAltName=IP:127.0.0.1",
                        "-out",str(cert),"-keyout",str(key)],check=True,capture_output=True,timeout=15)
        trust.write_bytes(cert.read_bytes())
        inbox=server/"inbox.sqlite"

        def run(action,*args):
            check=subprocess.run([sys.executable,"-m","scheduler_runner.tasks.cameras.cloud_agent",action,
                                  "--ini",str(client_ini),"--state-root",str(self.root),"--db",str(self.db),
                                  *map(str,args)],cwd=REPO,env=env,capture_output=True,text=True,timeout=10)
            self.assertEqual(check.returncode,0,check.stderr+check.stdout)
            return json.loads(check.stdout)

        @contextmanager
        def listen(lose=False):
            args=[sys.executable,"tools/agent-lab/operations_receiver.py","--root",str(server),
                  "--db",str(inbox),"--cert",str(cert),"--key",str(key),"--token-file",str(token),
                  "--stream","cloud_archive_status","--agent","synthetic","--point","point","--device","device",
                  "--profile",str(profile)]
            if lose:
                args.append("--lose-ack-once")
            proc=subprocess.Popen(args,cwd=REPO,env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            data=Queue()
            Thread(target=lambda:data.put(proc.stdout.readline()),daemon=True).start()
            try:
                line=data.get(timeout=12)
                if not line:
                    self.fail(proc.stderr.read())
                yield json.loads(line)["url"]
            finally:
                proc.terminate()
                proc.communicate(timeout=10)

        self.assertEqual(self.cli()["payload"]["status"],"missing")
        self.assertEqual(run("collect","--profile",profile)["status"],"recorded")
        before=snapshot(self.root)
        staged=self.cli()["payload"]
        self.assertEqual((staged["status"],staged["pending"],staged["leased"],staged["ackStatus"]),
                         ("waiting",1,0,"none"))
        self.assertEqual(snapshot(self.root),before)
        with listen(lose=True) as url:
            self.assertEqual(run("send","--url",url,"--token-file",client_token,"--trust-file",trust)["pending"],1)
            saved=rows(inbox,"SELECT mid,payload,receipt FROM inbox")
            self.assertEqual(len(saved),1)
        # Listener is stopped here. The inspector is executed under a network/syscall audit hook.
        after_drop=snapshot(self.root)
        waiting=self.cli()["payload"]
        self.assertEqual((waiting["pending"],waiting["leased"],waiting["lastAckAt"]),(1,0,None))
        self.assertGreaterEqual(waiting["oldestWaitingMs"],staged["oldestWaitingMs"])
        self.assertEqual(snapshot(self.root),after_drop)
        retry=rows(self.db,"SELECT retry FROM outbox")[0][0]
        time.sleep(max(0,(retry+10-time.time_ns()//1_000_000)/1000))
        with listen() as url:
            self.assertEqual(run("send","--url",url,"--token-file",client_token,"--trust-file",trust)["acked"],1)
        self.assertEqual(rows(inbox,"SELECT mid,payload,receipt FROM inbox"),saved)
        self.assertEqual(rows(self.db,"SELECT message_id,payload,receipt FROM outbox"),saved)
        before=snapshot(self.root)
        finished=self.cli()["payload"]
        self.assertEqual((finished["status"],finished["pending"],finished["leased"],finished["ackStatus"]),
                         ("empty",0,0,"known"))
        stamp=rows(self.db,"SELECT last_ack_ms FROM delivery_ack_marks")[0][0]
        self.assertEqual(finished["lastAckAt"],s._stamp(stamp))
        self.assertEqual(snapshot(self.root),before)
        self.assertNotIn(saved[0][2],json.dumps(finished))

    def test_real_wal_remains_unread_then_checkpointed_is_read(self):
        from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore
        from scheduler_runner.tasks.reports.kpi_contract import load_profile
        profile=load_profile(REPO/"docs/kpi-agent/contracts/profile-v1.json")
        KPIStore(self.db,state_root=self.root,mode="test",agent_code="synthetic",profile=profile)
        scope=s.Scope("common","pvz_daily_kpi","test","synthetic")
        with closing(sqlite3.connect(self.db)) as db,db:
            db.execute("INSERT INTO profiles VALUES(2,?)",(b"synthetic",))
            db.commit()
            self.assertTrue(self.db.with_name(self.db.name+"-wal").exists())
            sealed=snapshot(self.root)
            unavailable=s.inspect(self.root,self.db,scope,now_ms=1000)
            self.assertEqual((unavailable["status"],unavailable["reason"],unavailable["pending"]),
                             ("unavailable","active_or_uncheckpointed",None))
            self.assertEqual(snapshot(self.root),sealed)
        old=snapshot(self.root)
        after=s.inspect(self.root,self.db,scope,now_ms=1000)
        self.assertEqual((after["status"],after["pending"]),("empty",0))
        self.assertEqual(snapshot(self.root),old)


if __name__=="__main__":
    main()
