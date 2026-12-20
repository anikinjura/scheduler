"""Cross-process camera runtime over the real S4 database and test HTTPS."""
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
from scheduler_runner.tasks.cameras import camera_agent
from scheduler_runner.tasks.cameras.camera_paths import unv_path_builder, xiaomi_path_builder
from scheduler_runner.tasks.reports.kpi_contract import load_profile
from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore, migrate_camera_schema

REPO = Path(__file__).resolve().parents[2]
CAM = "scheduler_runner.tasks.cameras.camera_agent"
MIGRATE = "scheduler_runner.tasks.cameras.camera_migrate"
KPI = "scheduler_runner.tasks.reports.reports_processor"
KPI_SEND = "scheduler_runner.tasks.reports.kpi_send"
PROFILES = REPO / "docs/camera-agent/contracts"
KPROFILE = REPO / "docs/kpi-agent/contracts/profile-v1.json"
KFIXTURE = REPO / "scheduler_runner/tasks/reports/tests/fixtures/kpi/legacy-single.json"


def rows(p, sql):
    with closing(sqlite3.connect(p)) as db:
        return db.execute(sql).fetchall()


class CameraAgent(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.ini, self.db, self.manifest, self.route = (self.root/name for name in
                                                        ("local.ini","agent.sqlite","manifest.json","route.json"))
        self.a, self.b = self.root/"archives"/"D", self.root/"archives"/"D2"
        self.cfg = dict(mode="test", localPvz="ПВЗ_01", pickupPointCode="LAB-site",
            agentCode="LAB-agent", timezone="+00:00", roots={"a":str(self.a),"b":str(self.b)},
            cameras=[dict(cameraId="unv_local", uid="warehouse", rootKey="a", deviceCode="C-1"),
                     dict(cameraId="xiaomi_local", uid="hall", rootKey="b", deviceCode="C-2")],
            profileVersion=1, minFiles=1, validityMs=300000, refreshMs=240000)
        self.env = dict(os.environ, PVZ_CONFIG_PATH=str(self.ini), PYTHONPATH=str(REPO))

    def configure(self):
        self.ini.write_text(f"[DEFAULT]\nPVZ_ID=ПВЗ_01\nENV_MODE={self.cfg['mode']}\n", encoding="utf-8")
        self.manifest.write_text(json.dumps(self.cfg))

    def archive(self):
        now = datetime.now(timezone.utc)
        self.unv = unv_path_builder(self.a, "warehouse", now)
        self.xiaomi = xiaomi_path_builder(self.b, "hall", now)
        for folder in (self.unv, self.xiaomi):
            folder.mkdir(parents=True)
            (folder/"fixture").touch()

    def camera_args(self, action):
        base = [action, "--ini", self.ini, "--manifest", self.manifest,
                "--state-root", self.root, "--db", self.db]
        if action == "collect":
            return base + ["--profile", PROFILES / f"profile-v{self.cfg['profileVersion']}.json"]
        return base + ["--route", self.route]

    def run_cli(self, args, expected=0, json_result=True):
        p = subprocess.run([sys.executable,*map(str,args)], cwd=REPO, env=self.env,
                           check=False, capture_output=True, timeout=15, text=True)
        self.assertEqual(p.returncode, expected, (p.stdout,p.stderr))
        return json.loads(p.stdout) if json_result else p.stdout

    @contextmanager
    def server(self, camera, lose=False):
        root = self.root / ("camera-inbox" if camera else "kpi-inbox")
        root.mkdir(exist_ok=True)
        args = ["tools/agent-lab/"+("camera_receiver.py" if camera else "kpi_receiver.py"),
                "--state-root", root, "--inbox", root/"inbox.sqlite",
                "--agent-code", "LAB-agent", "--point-code", "LAB-site" if camera else "ПВЗ_01",
                "--token-file", self.token, "--cert", self.cert, "--key", self.key]
        if camera:
            args += ["--device","C-1","--device","C-2","--profile",PROFILES/"profile-v1.json",
                     "--profile",PROFILES/"profile-v17.json"]
            if lose:
                args += ["--lose-ack-once"]
        else:
            args += ["--profile",KPROFILE]
        p = subprocess.Popen([sys.executable,*map(str,args)], cwd=REPO, env=self.env,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        output = queue.Queue()
        Thread(target=lambda: output.put(p.stdout.readline()), daemon=True).start()
        try:
            line = output.get(timeout=8)
            self.assertTrue(line, "TLS receiver failed to start")
            yield json.loads(line)["url"], root/"inbox.sqlite"
        finally:
            p.terminate()
            p.communicate(timeout=8)

    def test_two_routes_change_profile_and_commit_without_ack(self):
        self.configure()
        self.archive()
        self.assertEqual(self.run_cli(["-m", KPI, "--kpi-local", "--mode", "single",
            "--execution_date", "2026-12-20","--kpi-state-root",self.root,"--kpi-db",self.db,
            "--kpi-agent-code","LAB-agent","--kpi-contract",KPROFILE,"--kpi-fixture",KFIXTURE])["status"],"recorded")
        sql = "SELECT message_id,payload,state,attempts FROM outbox"
        before_migration = rows(self.db,sql)
        self.assertEqual(rows(self.db,"PRAGMA user_version"),[(1,)])
        self.assertEqual(self.run_cli(["-m", CAM,*self.camera_args("collect")], expected=1)["status"],"error")
        self.run_cli(["-m", MIGRATE, "--state-root", self.root,"--db",self.db, "--backup",self.root/"v1.sqlite",
                      "--agent-code","LAB-agent","--mode","test"], json_result=False)
        self.assertEqual(rows(self.db,"PRAGMA user_version"),[(2,)])
        self.assertEqual(rows(self.root/"v1.sqlite","PRAGMA user_version"),[(1,)])
        self.assertEqual(rows(self.root/"v1.sqlite",sql),before_migration)
        self.assertEqual(rows(self.db,sql+" WHERE stream='pvz_daily_kpi'"),before_migration)
        self.assertEqual(self.run_cli(["-m", CAM,*self.camera_args("collect")])["recorded"],2)
        original = dict(rows(self.db,"SELECT message_id,payload FROM outbox WHERE stream='technical_state'"))
        baseline_kpi = rows(self.db,"SELECT message_id,payload,state,attempts FROM outbox WHERE stream='pvz_daily_kpi'")
        self.cert, self.key, self.token = (self.root/name for name in ("cert.pem","key.pem","token"))
        self.token.write_text(uuid4().hex)
        subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj","/CN=127.0.0.1",
                        "-addext","subjectAltName=IP:127.0.0.1","-out",str(self.cert),"-keyout",str(self.key)],
                       check=True,capture_output=True,timeout=12)

        def route(url):
            self.route.write_text(json.dumps(dict(url=url, tokenFile=str(self.token),trustFile=str(self.cert))))

        with self.server(camera=True,lose=True) as (url, inbox):
            route(url)
            self.assertEqual(self.run_cli(["-m",CAM,*self.camera_args("send")])["pending"],2)
            commits = dict(rows(inbox,"SELECT message_id,canonical FROM inbox"))
            self.assertEqual({k:v.encode() for k,v in commits.items()}, original)
            first_receipts = dict(rows(inbox,"SELECT message_id,receipt_id FROM inbox"))
        self.assertEqual(rows(self.db,"SELECT message_id,payload,state,attempts FROM outbox WHERE stream='pvz_daily_kpi'"),baseline_kpi)
        self.cfg["profileVersion"] = 17
        self.configure()
        (self.unv/"fixture").unlink()
        self.b.rename(self.b.with_name("unmounted"))
        self.assertEqual(self.run_cli(["-m",CAM,*self.camera_args("collect")])["recorded"],2)
        mixed = dict(rows(self.db,"SELECT message_id,payload FROM outbox WHERE stream='technical_state'"))
        self.assertEqual({k:mixed[k] for k in original}, original)
        alternate = [json.loads(v) for k,v in mixed.items() if k not in original]
        self.assertEqual({(d["schemaVersion"],d["payload"]["reading"]["cause"]) for d in alternate},
                         {(17,"missing"),(17,"source_unavailable")})
        retry = rows(self.db,"SELECT MAX(retry_at_ms) FROM outbox")[0][0]
        time.sleep(max(0,retry/1000-time.time())+.05)
        with self.server(camera=True) as (url, inbox):
            route(url)
            self.assertEqual(self.run_cli(["-m",CAM,*self.camera_args("send")])["acked"],4)
            self.assertEqual({k:v.encode() for k,v in rows(inbox,"SELECT message_id,canonical FROM inbox")},mixed)
            self.assertEqual({k:v for k,v in rows(inbox,"SELECT message_id,receipt_id FROM inbox") if k in original},first_receipts)
            self.assertEqual(dict(rows(inbox,"SELECT message_id,receipt_id FROM inbox")),
                             dict(rows(self.db,"SELECT message_id,receipt_id FROM outbox WHERE stream='technical_state'")))
            from scheduler_runner.utils.delivery.https_transport import LoopbackTransport
            tx = LoopbackTransport(url, self.token.read_text(), str(self.cert), route="/camera/ingest")
            doc = alternate[0].copy()
            for field, value, code in (("schemaVersion", 63, "unsupported_schema"),
                                       ("deviceCode", "foreign", "ASSIGNMENT_MISSING"),
                                       ("pickupPointCode", "foreign", "SITE_MISMATCH")):
                changed = dict(doc, messageId=str(uuid4()))
                changed[field] = value
                from scheduler_runner.tasks.cameras.camera_contract import SCOPE
                changed["entityKey"] = ":".join(changed[key] for key in SCOPE)
                response = tx(json.dumps({"messages":[changed]}).encode(), timeout_ms=1000)
                self.assertEqual(json.loads(response.body)["receipts"][0]["code"], code)
            route(url.replace("127.0.0.1", "localhost"))
            self.assertEqual(self.run_cli(["-m",CAM,*self.camera_args("send")],2)["status"],"rejected")
            self.assertEqual(self.run_cli(["-m",KPI_SEND,"--db",self.db,"--state-root",self.root,
                "--agent-code","LAB-agent","--url",url,"--token-file",self.token,"--trust-file",self.cert],2)["status"],"rejected")
        self.assertEqual(rows(self.db,"SELECT message_id,payload,state,attempts FROM outbox WHERE stream='pvz_daily_kpi'"),baseline_kpi)
        with self.server(camera=False) as (url, inbox):
            route(url)
            self.assertEqual(self.run_cli(["-m",CAM,*self.camera_args("send")],2)["status"],"rejected")
            self.assertEqual(self.run_cli(["-m",KPI_SEND,"--db",self.db,"--state-root",self.root,
                "--agent-code","LAB-agent","--url",url,"--token-file",self.token,"--trust-file",self.cert])["acked"],1)
            self.assertEqual(rows(inbox,"SELECT mid FROM kpi_inbox"),[(baseline_kpi[0][0],)])
        from hashlib import sha256
        print(json.dumps({
            "scenario":"camera CLI and KPI sender over independent TLS loopback routes",
            "sqlite_versions":{"source":1,"backup":1,"migrated":2},
            "kpi_payload_sha256_before_after_migration_and_camera_delivery":sha256(before_migration[0][1]).hexdigest(),
            "kpi_final_state":rows(self.db,"SELECT state,attempts FROM outbox WHERE stream='pvz_daily_kpi'"),
            "camera_wire_schemas":sorted(json.loads(p)["schemaVersion"] for p in mixed.values()),
            "camera_original_receipts":first_receipts,
            "camera_acked":rows(self.db,"SELECT count(*) FROM outbox WHERE stream='technical_state' AND state='acked'")[0][0],
        },sort_keys=True))

    def test_bad_config_rejected_before_io(self):
        self.configure()
        self.ini.write_text("[DEFAULT]\nPVZ_ID=ПВЗ_01\n", encoding="utf-8")
        with patch.object(camera_agent,"LoopbackTransport",side_effect=AssertionError("network")), \
             patch.object(camera_agent.CameraStore,"__init__",side_effect=AssertionError("DB")):
            self.assertEqual(camera_agent.main(list(map(str,self.camera_args("send")))),2)
            self.configure()
            for invalid in (9, "https://127.0.0.1:1000/ingest", "https://example.invalid:1000/camera/ingest"):
                self.route.write_text(json.dumps(dict(url=invalid,tokenFile="",trustFile="")))
                self.assertEqual(camera_agent.main(list(map(str,self.camera_args("send")))),2)
            args = self.camera_args("collect")
            args[args.index("--profile")+1] = PROFILES/"profile-v17.json"
            self.assertEqual(camera_agent.main(list(map(str,args))),2)
            self.cfg["roots"]["a"] = str(self.root/"outside-archives")
            self.configure()
            self.assertEqual(camera_agent.main(list(map(str,self.camera_args("collect")))),2)

    def test_production_no_send_false_binding_and_mock_own_collection(self):
        self.cfg["mode"]="production"
        self.configure()
        self.archive()
        store = KPIStore(self.db, state_root=self.root, mode="production", agent_code="LAB-agent",
                         profile=load_profile(KPROFILE))
        migrate_camera_schema(store, self.root/"backup.sqlite")
        with patch.object(camera_agent,"LoopbackTransport",side_effect=AssertionError("network")):
            with patch.object(camera_agent,"_route",side_effect=AssertionError("route read")),                  patch.object(camera_agent,"CameraStore",side_effect=AssertionError("DB open")):
                self.assertEqual(camera_agent.main(list(map(str,self.camera_args("send")))),2)
            real_scan = camera_agent.scan_local_archive
            with patch.object(camera_agent,"scan_local_archive", wraps=real_scan) as fixture_scan:
                self.assertEqual(camera_agent.main(list(map(str,self.camera_args("collect")))),0)
                fixture_scan.assert_called_once()
            self.cfg["agentCode"]="foreign"
            self.configure()
            with patch.object(camera_agent,"scan_local_archive",side_effect=AssertionError("foreign DB scanned")):
                self.assertEqual(camera_agent.main(list(map(str,self.camera_args("collect")))),1)
            self.cfg["localPvz"]="other"
            self.configure()
            with patch.object(camera_agent,"CameraStore",side_effect=AssertionError("wrong site DB open")):
                self.assertEqual(camera_agent.main(list(map(str,self.camera_args("collect")))),2)


if __name__ == "__main__":
    unittest.main()
