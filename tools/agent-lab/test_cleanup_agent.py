"""Actual guarded Cleanup CLI and shared operations TLS across processes."""
from contextlib import contextmanager, closing
from datetime import datetime, timezone
import json
import os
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
from scheduler_runner.tasks.cameras import cleanup_agent
from scheduler_runner.tasks.operations import cleanup_result, contract as c
from scheduler_runner.tasks.operations.store import OperationsStore

REPO=Path(__file__).resolve().parents[2]
PROFILE=REPO/"docs/pvz-maintenance/profiles"
MOD="scheduler_runner.tasks.cameras.cleanup_agent"


def rows(path, sql):
    with closing(sqlite3.connect(path)) as db:
        return db.execute(sql).fetchall()


class CleanupAgent(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name).resolve()
        self.inbox=self.root/"inbox"; self.inbox.mkdir()
        self.db=self.root/"operations.sqlite"
        self.ini=self.root/"cleanup.ini"
        self.token=self.root/"token"
        self.cert, self.key=(self.inbox/name for name in ("cert.pem","key.pem"))
        self.args=["--ini",self.ini,"--state-root",self.root,"--db",self.db]

    def configure(self,mode="test",version=1):
        self.ini.write_text(f"""[DEFAULT]
ENV_MODE={mode}
PVZ_ID=Тестовый_ПВЗ
[CLEANUP_RESULT]
agent=LAB-A
point=LAB-P
device=LAB-CLEANUP
profile_version={version}
""",encoding="utf-8")

    def invoke(self,action,args,expected=0):
        proc=subprocess.run([sys.executable,"-m",MOD,action,*map(str,self.args+args)],
                            cwd=REPO,capture_output=True,text=True,timeout=10)
        self.assertEqual(proc.returncode,expected,(proc.stdout,proc.stderr))
        return json.loads(proc.stdout)

    def collect(self,scenario,case,expected=0,version=1):
        return self.invoke("collect-test",["--profile",PROFILE/f"cleanup-v{version}.json",
                            "--scenario",scenario,"--fixture",case],expected)

    def send(self,url,expected=0):
        return self.invoke("send",["--url",url,"--token-file",self.token,
                                  "--trust-file",self.root/"trust.pem"],expected)

    @contextmanager
    def server(self,lose=False):
        args=[sys.executable,"tools/agent-lab/operations_receiver.py","--root",str(self.inbox),
              "--db",str(self.inbox/"received.sqlite"),"--cert",str(self.cert),"--key",str(self.key),
              "--token-file",str(self.inbox/"token"),"--agent","LAB-A","--point","LAB-P",
              "--device","LAB-CLEANUP","--stream","cleanup_result",
              "--profile",str(PROFILE/"cleanup-v1.json"),"--profile",str(PROFILE/"cleanup-v2.json")]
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

    def test_cli_mixed_counts_and_tls_replay_without_recleanup(self):
        self.configure()
        complete=self.collect("local","old")
        self.assertEqual((complete["reason"],complete["removedFiles"],complete["removedDirectories"],
                          complete["skippedFiles"],complete["countsComplete"]),("cleaned",1,1,1,True))
        self.assertNotEqual(self.collect("local","old")["runId"],complete["runId"])
        dated=self.collect("network","old")
        self.assertEqual((dated["removedFiles"],dated["removedDirectories"],dated["skippedDirectories"]),
                         (None,1,1))
        self.assertEqual(self.collect("local","empty")["reason"],"no_candidates")
        self.assertEqual(self.collect("local","missing",1)["reason"],"archive_missing")
        partial=self.collect("local","partial",1)
        self.assertEqual((partial["reason"],partial["removedFiles"],partial["errors"],partial["countsComplete"]),
                         ("partial",1,1,False))
        deferred=self.collect("network","budget",1)
        self.assertEqual((deferred["reason"],deferred["removedDirectories"],deferred["remainingOldDirectories"],
                          deferred["countsComplete"]),("partial",0,1,False))
        before=dict(rows(self.db,"SELECT message_id,payload FROM outbox"))
        self.assertEqual(len(before),7)
        self.token.write_text(uuid4().hex)
        (self.inbox/"token").write_text(self.token.read_text())
        subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj","/CN=127.0.0.1",
                        "-addext","subjectAltName=IP:127.0.0.1","-out",str(self.cert),"-keyout",str(self.key)],
                       check=True,capture_output=True,timeout=15)
        (self.root/"trust.pem").write_bytes(self.cert.read_bytes())
        with self.server(lose=True) as url:
            self.assertEqual(self.send(url)["pending"],7)
        recorded=self.inbox/"received.sqlite"
        ack=dict(rows(recorded,"SELECT mid,receipt FROM inbox"))
        self.assertEqual(dict(rows(recorded,"SELECT mid,payload FROM inbox")),before)
        self.configure(version=2)
        self.collect("local","empty",version=2)
        after=dict(rows(self.db,"SELECT message_id,payload FROM outbox"))
        self.assertEqual({key:after[key] for key in before},before)
        self.assertEqual(len(after),8)
        retry=rows(self.db,"SELECT max(retry) FROM outbox")[0][0]
        time.sleep(max(0,retry/1000-time.time())+.03)
        with self.server() as url:
            self.assertEqual(self.send(url)["acked"],8)
            self.send(url.replace("/cleanup/","/copy/"),2)
        self.assertEqual(dict(rows(recorded,"SELECT mid,payload FROM inbox")),after)
        all_acks=dict(rows(recorded,"SELECT mid,receipt FROM inbox"))
        self.assertEqual({key:all_acks[key] for key in ack},ack)
        self.assertEqual(dict(rows(self.db,"SELECT message_id,receipt FROM outbox")),all_acks)
        self.assertEqual(list(self.root.glob("cleanup-fixture-*")),[])

    def test_production_no_send_and_fixture_path_guards(self):
        self.configure("production")
        cmd=list(map(str,self.args))
        with patch("scheduler_runner.tasks.operations.runtime.LoopbackTransport",side_effect=AssertionError("network")), \
             patch.object(cleanup_agent,"synthetic_attempt",side_effect=AssertionError("test cleaner")):
            self.assertEqual(cleanup_agent.main(["send",*cmd,"--url","https://127.0.0.1:99/operations/cleanup/ingest",
                                               "--token-file",str(self.token),"--trust-file",str(self.cert)]),2)
            self.assertEqual(cleanup_agent.main(["collect-test",*cmd,"--scenario","local","--fixture","old",
                "--profile",str(PROFILE/"cleanup-v1.json")]),2)
        fixture=self.root/"normal"
        fixture.mkdir()
        sentinel=self.root/"sentinel"
        sentinel.write_text("untouched")
        (fixture/"alias").symlink_to(sentinel)
        with self.assertRaises(ValueError):
            cleanup_agent.synthetic_attempt(fixture,"local","old")
        (fixture/"alias").unlink()
        os.link(sentinel,fixture/"alias")
        with self.assertRaises(ValueError):
            cleanup_agent.synthetic_attempt(fixture,"local","old")
        self.assertEqual(sentinel.read_text(),"untouched")

    def test_production_adapter_and_legacy_exit_preserved_on_synthetic_paths(self):
        # The real legacy main runs on self-created synthetic data with fake
        # INI/config and mocked writable gate. No production path is resolved.
        import importlib
        from types import SimpleNamespace
        self.configure("production")
        with patch.dict(os.environ, {"PVZ_CONFIG_PATH":str(self.ini)}):
            legacy=importlib.import_module("scheduler_runner.tasks.cameras.CleanupScript")
        fixture=self.root/"owned"
        fixture.mkdir()
        (fixture/"kept").touch()
        cfg={"local":{"CLEANUP_DIR":fixture,"MAX_AGE_DAYS":3,"DETAILED_LOGS":False}}
        calls=[]
        def record(mid, attempt):
            calls.append((mid,attempt.reason))
            raise OSError("storage failure")
        flags=["--input_dir_scenario","local"]
        from logging import Logger
        with patch.object(legacy,"SCRIPT_CONFIG",cfg), \
                patch.object(legacy,"configure_logger",return_value=Logger("fixture-cleanup")), \
                patch.object(legacy,"call_with_timeout",return_value=(False,None)):
            for cb in (None, record):
                with self.assertRaises(SystemExit) as exc:
                    legacy.main(flags,result_callback=cb)
                self.assertEqual(exc.exception.code,1)
        self.assertEqual([reason for _,reason in calls],["archive_timeout"])
        with patch.object(legacy,"main",side_effect=SystemExit(1)) as stub:
            with self.assertRaises(SystemExit):
                cleanup_agent._production_cleanup(SimpleNamespace(scenario="local"),
                                                  ("production","Тестовый",{},None,None))
            self.assertEqual(stub.call_args.args[0],flags)
        self.assertTrue((fixture/"kept").is_file())

    def test_run_idempotence_and_guarded_inaccessible_archive(self):
        cfg=c.strict_json((PROFILE/"cleanup-v1.json").read_bytes())
        store=OperationsStore(self.db,root=self.root,mode="test",pvz="Тестовый",agent="A",point="P",
                              device="D",stream=cleanup_result.CLEANUP,create=True)
        args={"now_ms":time.time_ns()//1_000_000}
        when=c.stamp(datetime.now(timezone.utc))
        attempt=cleanup_result.CleanupAttempt("local",False)
        reading=attempt.reading(str(uuid4()))
        self.assertEqual(store.record_run(reading,attempt.reason,when,cfg,**args),"recorded")
        self.assertEqual(store.record_run(reading,attempt.reason,when,cfg,**args),"duplicate")
        archive=self.root/"archive"
        archive.mkdir()
        with patch.object(cleanup_agent,"validate_reported",return_value=(None,"archive_inaccessible")):
            result=cleanup_agent.synthetic_attempt(archive,"local","empty")
        self.assertFalse(result.complete)
        self.assertEqual(result.reason,"archive_inaccessible")


if __name__=="__main__":
    unittest.main()
