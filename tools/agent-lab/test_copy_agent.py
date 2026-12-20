"""Synthetic CopyScript cases; no real source, destination, notification or shutdown."""
import logging
import sys
from pathlib import Path
import tempfile
from unittest import TestCase, main
from unittest.mock import patch
from uuid import uuid4

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0,str(REPO))

from scheduler_runner.tasks.cameras import copy_attempt
from scheduler_runner.tasks.operations import copy_result
from scheduler_runner.utils import filesystem


class CopyAttemptTests(TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name).resolve()
        self.src, self.dst = (self.root / name for name in ("source", "destination"))
        self.src.mkdir()
        self.dst.mkdir()
        self.logger = logging.Logger("copy-test",level=logging.CRITICAL+1)

    def attempt(self, *sources, **deps):
        result, failure, _ = copy_attempt.run_attempt(
            sources or (self.src,), self.dst, logger=self.logger, max_age_days=7, conflict_mode="skip", **deps,
        )
        copy_result.COPY.validate_reading(result.reason, result.reading(str(uuid4())))
        return result, failure

    def test_empty_missing_timeout_and_real_copy_then_skip(self):
        empty, _ = self.attempt()
        self.assertEqual((empty.reason, empty.encountered), ("no_files", 0))
        start, _ = self.attempt(self.root / "missing")
        self.assertEqual((start.reason, start.encountered), ("source_unavailable", None))
        self.dst.rmdir()
        dest, _ = self.attempt()
        self.assertEqual((dest.reason, dest.encountered), ("destination_unavailable", None))
        self.dst.mkdir()
        delay, _ = self.attempt(timeout=lambda *_: (False, None))
        self.assertEqual(delay.reason, "destination_timeout")
        (self.src / "test.bin").write_bytes(b"fixture")
        done, _ = self.attempt()
        self.assertEqual((done.reason, done.copied, done.encountered), ("copied", 1, 1))
        self.assertEqual((self.dst / "test.bin").read_bytes(), b"fixture")
        again, _ = self.attempt()
        self.assertEqual((again.reason, again.skipped, again.encountered), ("skipped", 1, 1))

    def test_partial_and_total_errors(self):
        (self.src / "ok").write_text("ok")
        (self.src / "bad").write_text("bad")
        copier = filesystem.shutil.copy2
        def fail_some(source, dest):
            if source.name == "bad":
                raise PermissionError("fixture")
            return copier(source, dest)
        with patch.object(filesystem.shutil, "copy2", side_effect=fail_some):
            partial, failure = self.attempt()
        self.assertTrue(failure)
        self.assertEqual((partial.reason, partial.copied, partial.errors, partial.complete), ("partial", 1, 1, True))
        with patch.object(filesystem.shutil, "copy2", side_effect=PermissionError("fixture")):
            failed, failure = self.attempt(self.src)
        # Existing destination from the previous case was skipped, not copied.
        self.assertEqual((failed.reason, failed.copied, failed.skipped, failed.errors), ("partial", 0, 1, 1))
        (self.dst / "ok").unlink()
        with patch.object(filesystem.shutil, "copy2", side_effect=PermissionError("fixture")):
            failed, failure = self.attempt(self.src)
        self.assertEqual((failed.reason, failed.copied, failed.skipped, failed.errors), ("copy_error", 0, 0, 2))

    def test_real_helper_abort_reports_counters_as_lower_bound(self):
        prior = self.root / "prior"
        prior.mkdir()
        (prior / "done").write_text("done")
        for idx in range(7):
            (self.src / str(idx)).write_text("synthetic")
        safe_copy = filesystem.shutil.copy2
        def fail_after_first_root(source, dest):
            if source.parent == self.src:
                raise RuntimeError("fixture failure")
            return safe_copy(source, dest)
        with patch.object(filesystem.shutil, "copy2", side_effect=fail_after_first_root):
            aborted, failure = self.attempt(prior, self.src)
        self.assertTrue(failure)
        self.assertEqual((aborted.reason, aborted.encountered, aborted.copied, aborted.errors, aborted.complete),
                         ("partial", 8, 1, 0, False))
        self.assertTrue((self.dst / "done").is_file())


class CopyFixture:
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name).resolve()
        self.db = self.root / "operations.sqlite"
        self.ini = self.root / "pvz.ini"
        self.source, self.dest = self.root / "source", self.root / "destination"
        self.source.mkdir()
        self.dest.mkdir()
        self.configure()

    def configure(self, version=1, mode="test"):
        self.ini.write_text(f"""[DEFAULT]
PVZ_ID=TRAINING_01
ENV_MODE={mode}
[COPY_RESULT]
agent=lab-agent
point=lab-point
device=lab-copy
profile_version={version}
""")

    def cli(self, *args, rc=0, audit=False):
        import json
        import os
        import subprocess
        import sys
        module = "scheduler_runner.tasks.cameras.copy_agent"
        boot = ("-m", module)
        if audit:
            boot = ("-c", """
import runpy, sys
def stop(event, args):
    if event.startswith(('subprocess.', 'socket.', 'os.system')):
        raise RuntimeError('external effect denied')
    if event=='import' and str(args[0]).startswith((
            'scheduler_runner.utils.notifications','scheduler_runner.tasks.cameras.CopyScript',
            'scheduler_runner.utils.system', 'config.base_config')):
        raise RuntimeError('legacy import denied')
sys.addaudithook(stop)
sys.argv[0]=sys.argv.pop(1)
runpy.run_module(sys.argv[0],run_name='__main__')
""", module)
        proc = subprocess.run([sys.executable,*boot,args[0],"--ini",str(self.ini),"--state-root",str(self.root),
                               "--db",str(self.db),*map(str,args[1:])],cwd=REPO,timeout=12,
                              env={**os.environ,"PYTHONDONTWRITEBYTECODE":"1"},capture_output=True,text=True)
        self.assertEqual(proc.returncode,rc,proc.stdout+proc.stderr)
        return json.loads(proc.stdout)

class CopyQueueTests(CopyFixture, TestCase):
    def test_cli_mapped_versions_distinct_runs_preserve_v1(self):
        import json
        (self.source / "fixture.bin").write_bytes(b"synthetic")
        one = self.cli("collect-test", "--profile", P1, audit=True)
        two = self.cli("collect-test", "--profile", P1, audit=True)
        self.assertEqual((one["reason"], two["reason"]), ("copied", "skipped"))
        before = rows(self.db, "SELECT message_id,payload FROM outbox ORDER BY revision")
        self.configure(version=2)
        three = self.cli("collect-test", "--profile", P2, audit=True)
        after = rows(self.db, "SELECT message_id,payload FROM outbox ORDER BY revision")
        self.assertEqual(before, after[:2])
        self.assertEqual(len({one["runId"],two["runId"],three["runId"]}), 3)
        self.assertEqual(json.loads(after[-1][1])["payload"]["alreadyPresent"],1)
        self.assertEqual(json.loads(after[-1][1])["payload"]["attemptId"],three["runId"])
        self.assertEqual(rows(self.db,"SELECT count(*) FROM latest"),[(0,)])
        self.assertEqual((self.dest / "fixture.bin").read_bytes(), b"synthetic")

    def test_cli_reports_missing_source_with_nonzero_copy_exit(self):
        self.source.rmdir()
        result = self.cli("collect-test","--profile",P1,rc=1,audit=True)
        self.assertEqual((result["status"],result["reason"],result["encountered"]),
                         ("recorded","source_unavailable",None))
        self.assertEqual(rows(self.db,"SELECT state FROM outbox"),[("pending",)])

    def test_cli_guard_aliases_and_production_denial(self):
        import os
        fake_outside = self.root / "other.bin"
        fake_outside.write_bytes(b"private-synthetic")
        link = self.source / "link"
        link.symlink_to(fake_outside)
        self.cli("collect-test","--profile",P1,rc=2,audit=True)
        self.assertFalse(self.db.exists())
        self.assertFalse((self.dest/"link").exists())
        link.unlink()
        (self.source/"real").write_bytes(b"synthetic")
        os.link(fake_outside,self.dest/"real")
        self.cli("collect-test","--profile",P1,rc=2,audit=True)
        self.assertEqual(fake_outside.read_bytes(),b"private-synthetic")
        self.assertFalse(self.db.exists())
        self.configure(mode="production")
        self.cli("collect-test","--profile",P1,rc=2,audit=True)
        self.cli("send","--url","https://127.0.0.1:1/operations/copy/ingest","--token-file",self.ini,
                 "--trust-file",self.ini,rc=2,audit=True)
        self.assertFalse(self.db.exists())

    def test_same_run_dedupe_conflict_and_equal_timestamp_independent_runs(self):
        from datetime import datetime, timezone
        from scheduler_runner.tasks.operations import cloud, contract as c
        from scheduler_runner.tasks.operations.store import OperationsStore
        bind = dict(root=self.root,mode="test",pvz="TRAINING_01",agent="lab-agent",point="lab-point",device="lab-copy")
        target = OperationsStore(self.db, stream=copy_result.COPY, create=True, **bind)
        p1, p2 = (c.strict_json(path.read_bytes()) for path in (P1,P2))
        t = c.stamp(datetime.now(timezone.utc))
        now = c.millis(t)
        reading = copy_result.CopyAttempt("copied",1,1,0,0,True).reading(str(uuid4()))
        submit = lambda doc, profile, observed=t: target.record_copy_attempt(doc,"copied",observed,profile,now_ms=now)
        self.assertEqual(submit(reading,p1),"recorded")
        before=rows(self.db,"SELECT * FROM outbox")
        self.assertEqual(submit(reading,p2),"duplicate")
        self.assertEqual(rows(self.db,"SELECT * FROM outbox"),before)
        with self.assertRaises(ValueError):
            submit({**reading,"copied":2},p2)
        with self.assertRaises(ValueError):
            submit(reading,p2,"2025-01-01T00:00:00.000Z")
        another = {**reading,"runId":str(uuid4())}
        self.assertEqual(submit(another,p2),"recorded")
        self.assertEqual(rows(self.db,"SELECT revision FROM outbox ORDER BY revision"),[(1,),(2,)])
        other = OperationsStore(self.db,stream=cloud.CLOUD,**bind)
        with self.assertRaises(ValueError):
            other.record_copy_attempt(reading,"copied",t,p1,now_ms=now)


def rows(path, query):
    from contextlib import closing
    import sqlite3
    with closing(sqlite3.connect(path)) as db:
        return db.execute(query).fetchall()


P1 = REPO / "docs/pvz-operations/profiles/copy-v1.json"
P2 = P1.with_name("copy-v2.json")


class ProductionPreflightTests(TestCase):
    def test_explicit_test_config_or_mismatched_point_never_calls_legacy(self):
        import sys
        from io import StringIO
        from contextlib import redirect_stdout
        from types import SimpleNamespace
        from scheduler_runner.tasks.cameras import copy_agent

        for mode, pvz, local in (("test","X","X"),("production","Y","X")):
            with self.subTest(mode=mode, pvz=pvz), patch.object(sys,"platform","win32"), \
                    patch.dict(sys.modules,{"config.base_config":SimpleNamespace(ENV_MODE="production",PVZ_ID=local)}), \
                    patch.object(copy_agent,"settings",return_value=(mode,pvz,{},{})), \
                    patch.object(copy_agent,"_production_copy") as legacy, \
                    redirect_stdout(StringIO()):
                result=copy_agent.main(["copy-production","--ini","p","--db","d","--state-root","r","--profile","m"])
                self.assertEqual(result,2)
                legacy.assert_not_called()


class CopyDeliveryTests(CopyFixture, TestCase):
    def test_real_cli_tls_restart_after_lost_ack_and_scope(self):
        import json
        import os
        from contextlib import contextmanager
        from queue import Queue
        import subprocess
        from threading import Thread
        import time

        service = self.root/"listener"
        service.mkdir()
        cert, key, token = (service/name for name in ("cert.pem","key.pem","token"))
        client_token, trust = self.root/"token", self.root/"trust.pem"
        inbox = service/"inbox.sqlite"
        secret = uuid4().hex
        token.write_text(secret)
        client_token.write_text(secret)
        subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1",
                        "-subj","/CN=127.0.0.1","-addext","subjectAltName=IP:127.0.0.1",
                        "-out",str(cert),"-keyout",str(key)],check=True,capture_output=True,timeout=15)
        trust.write_bytes(cert.read_bytes())
        archives = self.root/"archives"
        a,b = archives/"unv",archives/"xiaomi"
        a.mkdir(parents=True)
        b.mkdir()
        with self.ini.open("a") as out:
            out.write(f"""
[CLOUD_ARCHIVE]
agent=lab-agent
point=lab-point
device=lab-cloud
archive={a}
heartbeat_ms=3600000
profile_version=1
[OPENING]
agent=lab-agent
point=lab-point
device=lab-opening
health_db={self.root/'health.sqlite'}
health_host=lab-host
health_max_age_ms=120000
unv_root={a}
unv_uid=u
xiaomi_root={b}
xiaomi_uid=m
timezone=+03:00
window_start=00:00
window_end=23:59
heartbeat_ms=3600000
profile_version=1
""")
        env = {**os.environ,"PYTHONDONTWRITEBYTECODE":"1"}
        for monitor in ("cloud","opening"):
            proc = subprocess.run([sys.executable,"-m",f"scheduler_runner.tasks.cameras.{monitor}_agent","collect",
                                   "--ini",str(self.ini),"--state-root",str(self.root),"--db",str(self.db),
                                   "--profile",str(P1.with_name(f"{monitor}-v1.json"))],cwd=REPO,env=env,
                                  check=True,capture_output=True,text=True,timeout=15)
            self.assertEqual(json.loads(proc.stdout)["status"],"recorded")
        other_sql = "SELECT * FROM outbox WHERE stream!='copy_result' ORDER BY stream"
        others = rows(self.db,other_sql)
        self.assertEqual(len(others),2)

        (self.source/"real.bin").write_bytes(b"fixture")
        collected = self.cli("collect-test","--profile",P1,"--conflict-mode","rename",audit=True)
        self.assertEqual(collected["reason"],"copied")
        self.assertEqual((self.dest/"real.bin").read_bytes(),b"fixture")
        first = rows(self.db,"SELECT message_id,payload FROM outbox WHERE stream='copy_result'")[0]

        @contextmanager
        def listen(lose=False):
            args = [sys.executable,"tools/agent-lab/operations_receiver.py","--root",str(service),
                    "--db",str(inbox),"--cert",str(cert),"--key",str(key),"--token-file",str(token),
                    "--stream",copy_result.COPY.name,"--agent","lab-agent","--point","lab-point","--device","lab-copy",
                    "--profile",str(P1),"--profile",str(P2)]
            if lose:
                args.append("--lose-ack-once")
            proc = subprocess.Popen(args,cwd=REPO,env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            data = Queue()
            Thread(target=lambda:data.put(proc.stdout.readline()),daemon=True).start()
            try:
                line = data.get(timeout=12)
                if not line:
                    self.fail(proc.stderr.read())
                yield json.loads(line)["url"]
            finally:
                proc.terminate()
                proc.communicate(timeout=10)

        def send(url, *, rc=0):
            return self.cli("send","--url",url,"--token-file",client_token,"--trust-file",trust,rc=rc)

        with listen(lose=True) as url:
            send(url.replace("/copy/","/opening/"),rc=2)
            self.assertEqual(rows(inbox,"SELECT count(*) FROM inbox"),[(0,)])
            self.assertEqual(send(url)["pending"],1)
            saved=rows(inbox,"SELECT mid,payload,receipt FROM inbox")
            self.assertEqual(len(saved),1)
            self.assertEqual(saved[0][:2],first)
        self.assertEqual(rows(self.db,"SELECT state,attempts,receipt FROM outbox WHERE stream='copy_result'"),
                         [("pending",1,None)])
        self.assertEqual(rows(self.db,other_sql),others)
        self.assertEqual(len(list(self.dest.iterdir())),1)
        (self.source/"real.bin").unlink()
        self.source.rmdir()
        observed_retry = rows(self.db,"SELECT retry FROM outbox WHERE stream='copy_result'")[0][0]
        time.sleep(max(0,(observed_retry+15-time.time_ns()//1_000_000)/1000))
        with listen() as url:
            self.assertEqual(send(url)["acked"],1)
            self.assertEqual(send(url)["claimed"],0)
        self.assertEqual(rows(inbox,"SELECT mid,payload,receipt FROM inbox"),saved)
        self.assertEqual(rows(self.db,"SELECT state,attempts,receipt FROM outbox WHERE stream='copy_result'"),
                         [("acked",2,saved[0][2])])
        self.assertEqual(rows(self.db,"SELECT message_id,payload FROM outbox WHERE stream='copy_result'"),[first])
        self.assertEqual(rows(self.db,other_sql),others)
        self.assertFalse(self.source.exists())
        self.assertEqual([(p.name,p.read_bytes()) for p in self.dest.iterdir()],[("real.bin",b"fixture")])


if __name__ == "__main__":
    main()
