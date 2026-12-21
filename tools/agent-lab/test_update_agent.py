"""Actual synthetic CLI/TLS replay and fully mocked production updater lifecycle."""
from contextlib import closing,contextmanager
from datetime import datetime,timezone
import json
import logging
import os
from pathlib import Path
from queue import Queue
import sqlite3
import subprocess
import sys
import tempfile
from threading import Thread
import time
from unittest import TestCase,main
from unittest.mock import patch
from uuid import uuid4

REPO=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(REPO))
from scheduler_runner.tasks.operations import contract as c, update_result as update
from scheduler_runner.tasks.system import update_agent as agent

P1=REPO/"docs/pvz-maintenance/profiles/update-v1.json"
P2=P1.with_name("update-v2.json")
CLEANUP=P1.with_name("cleanup-v1.json")
MOD=("-m","scheduler_runner.tasks.system.update_agent")
A="1"*40
B="2"*40
C="3"*40


def rows(path,sql):
    with closing(sqlite3.connect(path)) as db:
        return db.execute(sql).fetchall()


class UpdateAcceptance(TestCase):
    def test_outcome_integrity_and_exact_head_command(self):
        mid=str(uuid4())
        for dry,before,after,remote,phase,want in (
            (True,A,A,B,"dry_check","update_available"),(False,A,B,B,"pull_success","updated"),
            (False,A,A,A,"no_updates","unchanged"),(False,A,A,B,"no_updates","head_not_at_target"),
            (False,A,A,B,"pull_success","head_not_at_target"),(False,A,C,B,"pull_success","head_moved_unexpectedly"),
            (False,A,None,B,"pull_success","head_unverified"),(False,A,B,B,"pull_failed","pull_failed"),
            (False,A,A,None,"commit_unavailable","commit_unavailable")):
            reading,reason=update.result(mid,dry,before,after,remote,phase)
            self.assertEqual(reason,want)
            self.assertEqual(reading["headAfter"],after)
        with patch.object(agent.subprocess,"run",return_value=subprocess.CompletedProcess([],0,B+"\n")) as run:
            self.assertEqual(agent.exact_head(REPO),B)
            self.assertEqual(run.call_args.args[0],["git","rev-parse","--verify","HEAD^{commit}"])
        with patch.object(agent.subprocess,"run",side_effect=subprocess.CalledProcessError(1,"git")):
            self.assertIsNone(agent.exact_head(REPO))

    def test_mock_production_emit_before_restart_and_failed_observer_keeps_exit(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d).resolve()
            repo=root/"synthetic-repo"
            repo.mkdir()
            (repo/".git").mkdir()
            db=root/"operations.sqlite"
            ini=root/"pvz.ini"
            ini.write_text("[DEFAULT]\nPVZ_ID=TRAINING_1\nENV_MODE=production\n[UPDATE_RESULT]\n"
                           "agent=lab-agent\npoint=lab-point\ndevice=lab-update\nprofile_version=1\n")
            args=agent.parser().parse_args(["update-production","--ini",str(ini),"--state-root",str(root),
                                            "--db",str(db),"--profile",str(P1)])
            with patch.dict(os.environ,{"PVZ_CONFIG_PATH":str(ini)}):
                from scheduler_runner.tasks.system import UpdaterScript as legacy
            scope=dict(agent="lab-agent",point="lab-point",device="lab-update")
            profile=c.profile(update.UPDATE,c.strict_json(P1.read_bytes()))
            prepared=("production","TRAINING_1",scope,None,profile,legacy,repo)
            cfg={**legacy.SCRIPT_CONFIG,"REPO_DIR":repo,"ENV_MODE":"production","BRANCH":"main"}
            def no_os(*_a,**_k):
                raise AssertionError("real Git is forbidden")
            def would_restart(*_a):
                body,=rows(db,"SELECT payload FROM outbox")[0]
                self.assertEqual(json.loads(body)["reason"],"updated")
            with patch.object(legacy,"SCRIPT_CONFIG",cfg),patch.object(legacy,"configure_logger",return_value=logging.getLogger("test")), \
                 patch.object(legacy,"ensure_origin"),patch.object(legacy,"get_local_commit",return_value=A), \
                 patch.object(legacy,"get_remote_commit",return_value=B),patch.object(legacy,"pull_updates",return_value=True) as pull, \
                 patch.object(legacy.subprocess,"run",side_effect=no_os),patch.object(os.path,"getmtime",side_effect=[1,2]), \
                 patch.object(os,"execv",side_effect=would_restart) as restart:
                with self.assertRaises(SystemExit) as result:
                    agent.production_update(args,prepared,head=lambda _,it=iter((A,B)):next(it))
                self.assertEqual(result.exception.code,0)
                pull.assert_called_once()
                restart.assert_called_once()
            self.assertEqual(rows(db,"SELECT state FROM outbox"),[("pending",)])
            with patch.object(legacy,"SCRIPT_CONFIG",cfg),patch.object(legacy,"configure_logger",return_value=logging.getLogger("test")), \
                 patch.object(legacy,"ensure_origin"),patch.object(legacy,"get_local_commit",return_value=A), \
                 patch.object(legacy,"get_remote_commit",return_value=B),patch.object(legacy,"pull_updates",return_value=False), \
                 patch.object(legacy.subprocess,"run",side_effect=no_os),patch.object(agent,"persist",side_effect=sqlite3.OperationalError):
                with self.assertRaises(SystemExit) as result:
                    agent.production_update(args,prepared,head=lambda _:A)
                self.assertEqual(result.exception.code,4)
            self.assertEqual(rows(db,"SELECT count(*) FROM outbox"),[(1,)])

    def test_cli_profiles_shared_scope_and_lost_ack(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td).resolve()
            ini,db,fixture,token,cert,key=(root/f for f in ("pvz.ini","ops.sqlite","result.json","token","cert.pem","key.pem"))
            receiver=root/"receiver"
            receiver.mkdir()
            inbox=receiver/"inbox.sqlite"
            token.write_text(uuid4().hex)
            subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1",
                            "-subj","/CN=127.0.0.1","-addext","subjectAltName=IP:127.0.0.1",
                            "-out",str(cert),"-keyout",str(key)],check=True,capture_output=True,timeout=15)
            for path in (token,cert,key): (receiver/path.name).write_bytes(path.read_bytes())
            timeless=c.stamp(datetime.now(timezone.utc))
            preview=dict(runId=str(uuid4()),observedAt=timeless,dryRun=True,headBefore=A,headAfter=A,
                         remoteCommit=B,phase="dry_check")
            def configure(version=1,mode="test"):
                ini.write_text(f"""[DEFAULT]
PVZ_ID=TRAINING_1
ENV_MODE={mode}
[UPDATE_RESULT]
agent=lab-agent
point=lab-point
device=lab-update
profile_version={version}
[CLEANUP_RESULT]
agent=lab-agent
point=lab-point
device=lab-clean
profile_version=1
""")
            def run(args,rc=0,guard=False):
                if guard:
                    audit="""import sys,runpy
def stop(event,args):
    if event.startswith(('subprocess.','socket.','os.system','os.exec')):
        raise RuntimeError('external effect denied')
    if event=='import' and str(args[0]).endswith('UpdaterScript'):
        raise RuntimeError('legacy import denied')
sys.addaudithook(stop)
sys.argv[0]=sys.argv.pop(1)
runpy.run_module(sys.argv[0],run_name='__main__')
"""
                    args=("-c",audit,args[1],*args[2:])
                p=subprocess.run([sys.executable,*map(str,args)],cwd=REPO,text=True,capture_output=True,timeout=15,
                                 env={**os.environ,"PYTHONDONTWRITEBYTECODE":"1"})
                self.assertEqual(p.returncode,rc,p.stdout+p.stderr)
                return json.loads(p.stdout)
            opts=("--ini",ini,"--state-root",root,"--db",db)
            def collect(profile=P1,rc=0):
                return run((*MOD,"collect-test",*opts,"--fixture",fixture,"--profile",profile),rc,guard=True)
            def send(url,rc=0):
                return run((*MOD,"send",*opts,"--url",url,"--token-file",token,"--trust-file",cert),rc)
            @contextmanager
            def listen(lose=False):
                cmd=[sys.executable,"tools/agent-lab/operations_receiver.py","--root",str(receiver),
                     "--db",str(inbox),"--stream",update.UPDATE.name,"--agent","lab-agent","--point","lab-point",
                     "--device","lab-update","--token-file",str(receiver/token.name),
                     "--cert",str(receiver/cert.name),"--key",str(receiver/key.name),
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
            configure()
            self.assertEqual(run(("-m","scheduler_runner.tasks.cameras.cleanup_agent","collect-test",*opts,
                                  "--profile",CLEANUP,"--fixture","empty","--scenario","local"),guard=True)["status"],"recorded")
            cleanup=rows(db,"SELECT message_id,payload,state,attempts FROM outbox WHERE stream='cleanup_result'")
            fixture.write_text(json.dumps(preview))
            self.assertEqual(collect()["reason"],"update_available")
            self.assertEqual(collect()["status"],"duplicate")
            original=rows(db,"SELECT message_id,payload FROM outbox WHERE stream='update_result'")
            with listen(lose=True) as url:
                self.assertEqual(send(url)["pending"],1)
                saved=rows(inbox,"SELECT mid,payload,receipt FROM inbox")[0]
                self.assertEqual(saved[:2],original[0])
            configure(2)
            self.assertEqual(collect(P2)["status"],"duplicate")
            fixture.write_text(json.dumps(dict(preview,runId=str(uuid4()),dryRun=False,headAfter=None,
                                               phase="pull_success")))
            self.assertEqual(collect(P2)["reason"],"head_unverified")
            both=rows(db,"SELECT message_id,payload FROM outbox WHERE stream='update_result' ORDER BY revision")
            self.assertEqual(both[0],original[0])
            retry=rows(db,"SELECT MAX(retry) FROM outbox WHERE stream='update_result'")[0][0]
            time.sleep(max(0,retry/1000-time.time())+.05)
            with listen() as url:
                self.assertEqual(send(url)["acked"],2)
                self.assertEqual(rows(inbox,"SELECT mid,payload FROM inbox ORDER BY revision"),both)
                self.assertEqual(rows(inbox,"SELECT receipt FROM inbox WHERE revision=1"),[(saved[2],)])
                self.assertEqual(send(url.replace("/update/","/cleanup/"),2)["status"],"rejected_or_error")
                configure(2,mode="production")
                self.assertEqual(send(url,2)["status"],"rejected_or_error")
                self.assertEqual(collect(P2,2)["status"],"rejected_or_error")
                self.assertEqual(run((*MOD,"update-production",*opts,"--profile",P2),2,guard=True)["status"],"rejected_or_error")
            self.assertEqual(rows(db,"SELECT message_id,payload,state,attempts FROM outbox WHERE stream='cleanup_result'"),cleanup)
            print(json.dumps({"acknowledged":2,"originalReceipt":saved[2],
                              "wire":[json.loads(b) for _,b in both],"cleanup_unchanged":True},sort_keys=True))


if __name__=="__main__":
    main()
