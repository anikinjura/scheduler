"""Two registered synthetic sites. Only the Windows folders and probe are simulated."""
from contextlib import closing, redirect_stdout
from dataclasses import replace
from datetime import datetime, timezone, timedelta
import io
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import time
import unittest
from unittest.mock import patch

from scheduler_runner.agent import installation as setup
from scheduler_runner.tasks.cameras import registered_camera, webdav_copy
from scheduler_runner.tasks.cameras.camera_paths import unv_path_builder
from scheduler_runner.tasks.cameras.camera_sqlite_store import CameraStore
from scheduler_runner.tasks.edge_capture import test_pilot115 as lab
from scheduler_runner.tasks.system import delivery_status, health_agent


class InstallationTests(unittest.TestCase):
    setUp = lab.RegisteredEdgeTests.setUp
    install = lab.RegisteredEdgeTests.install
    host = lab.RegisteredEdgeTests.host

    def configure(self, second=False, previous=None, *, grants=None, broker='false'):
        self.doc["grants"] = json.loads((Path(__file__).parents[1] /
            "scheduler_runner/agent/tests/fixtures/agent-profile-v1.json").read_bytes())["grants"]
        if second:
            self.doc.update(agentCode="lab-agent-b", pickupPointCode="LAB-002",
                            localPvzId="Точка-002", installationId="inst-b", registrationId="reg-b")
            for g in self.doc["grants"]:
                g["scope"].update(agentCode="lab-agent-b", pickupPointCode="LAB-002")
                g["publisher"] = g["publisher"].replace("agent-a", "agent-b")
        if grants is not None:
            self.doc["grants"] = grants
        self.install(broker=broker)
        text = self.ini.read_text(encoding="utf-8") + f"""
[CAMERA_ROOTS]
a={self.root}/archive
[CAMERA:unv1]
device=lab001-unv-001
source=local_archive
uid=unit
root=a
[HEALTH]
device=lab001-pc
[CREDENTIAL:technical_state]
publisher=lab-agent-a.camera.recording
secret_version=1
[CREDENTIAL:windows_health]
publisher=lab-agent-a.windows_health
secret_version=1
[WEBDAV_COPY]
enabled=false
"""
        if not any(g["stream"] == "edge_capture_diagnostics" for g in self.doc["grants"]):
            text = text[:text.index("[EDGE]")] + text[text.index("[CAMERA_ROOTS]"):]
        if second:
            for a,b in (("agent-a","agent-b"), ("LAB-001","LAB-002"), ("Точка-001","Точка-002"), ("inst-lab-a-0001","inst-b"),
                        ("reg-lab-a-0001","reg-b")):
                text = text.replace(a,b)
        if previous:
            text = text.replace("[EDGE]", f"[EDGE]\nprevious_root={previous}")
        self.ini.write_text(text, encoding="utf-8")
        for g in self.doc["grants"][:2]:
            secret = self.root / (g["publisher"]+"-v1.secret")
            secret.write_text("synthetic")
            secret.chmod(0o600)

    def test_second_clean_and_partial_refused(self):
        self.configure(second=True)
        self.assertEqual(len(setup.provision("fresh")), 3)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(delivery_status.main(["--all"]), 0)
        self.assertEqual(setup.provision("fresh"), setup.provision("check"))
        (self.root/"health.sqlite").unlink()
        with self.assertRaisesRegex(ValueError, "partial_installation"):
            setup.provision("fresh")
        self.assertFalse((self.root/"health.sqlite").exists())

    def test_missing_home_blocks_copy(self):
        self.configure()
        setup.provision("fresh")
        with closing(sqlite3.connect(self.root/"camera.sqlite")) as db:
            db.execute("DROP TABLE installation_home")
        old=self.root
        self.root=old.parent/"new"
        self.root.mkdir()
        self.configure(previous=old)
        with self.assertRaisesRegex(ValueError, "missing_or_foreign_home"):
            setup.provision("copy", old)
        self.assertFalse(list(self.root.glob("*.sqlite")))

    def seed_history(self, *, ack=True):
        self.configure()
        setup.provision("fresh")
        now = datetime.now(timezone.utc)
        path = unv_path_builder(self.root/"archive", "unit", now.astimezone(timezone(timedelta(hours=3))))
        path.mkdir(parents=True)
        (path/"sample.jpg").write_bytes(b"synthetic")
        registered_camera.run(self.ini, "collect")
        store = CameraStore(self.root/"camera.sqlite", state_root=self.root, mode="production",
                            agent_code="lab-agent-a")
        ms = time.time_ns()//1000000
        if ack:
            row, = store.claim(ms, 1, 20000)
            store.settle(row["message_id"], row["lease_token"], "acked", ms, receipt_id="lab")
        with patch.object(health_agent,"collect_probe",return_value=health_agent.c.normalize(
                {}, observed=now.isoformat(), diagnostic="probe_error")):
            health_agent.execute(health_agent.parser().parse_args(["registered","collect"]))
        self.host().commit(replace(lab.live_batch(), scope=lab.site.SCOPE))
        lab.registered.run("catch-up")
        return store

    def test_history_and_status(self):
        self.seed_history()

        def history(root):
            result = {}
            for name in ("camera.sqlite","health.sqlite","edge.sqlite"):
                with closing(sqlite3.connect(root/name)) as db:
                    result[name] = db.execute("SELECT * FROM outbox ORDER BY message_id").fetchall()
                    self.assertTrue(result[name])
            return result
        old=self.root
        expected=history(old)
        self.root=old.parent/"copy"
        self.root.mkdir()
        self.configure(previous=old)
        result=setup.provision("copy", old)
        self.assertEqual(result["camera.sqlite"], {"acked":1})
        self.assertEqual(result["health.sqlite"], {"pending":1})
        self.assertEqual(setup.provision("copy", old),result)
        self.assertEqual(history(self.root),expected)
        self.assertEqual(history(old),expected)
        webdav_copy.save_result(self.ini,dict(reason="skipped_by_size",copied=0,skipped_by_size=2,bytes=0))
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(delivery_status.main(["--all"]),0)
        for label in ("technical_state","windows_health","edge_capture_diagnostics","skipped_by_size=2"):
            self.assertIn(label,out.getvalue())

    def plan(self):
        with patch("sys.argv", ["installation", "plan"]), redirect_stdout(io.StringIO()) as out:
            self.assertEqual(setup.main(), 0)
        return json.loads(out.getvalue())

    def test_live_edge_broker_does_not_block_independent_tasks(self):
        self.configure(broker="true")
        plan = self.plan()
        for module, prefix in ((registered_camera, "RegisteredCamera"), (health_agent, "RegisteredHealth")):
            for op in ("Collect", "Send"):
                name = prefix + op
                self.assertIn(name, plan["tasks"])
                self.assertEqual(module.runner_task(name)["name"], name)
        with patch("sys.argv", ["installation", "plan", "--offline"]), redirect_stdout(io.StringIO()):
            self.assertEqual(setup.main(), 2)
        with self.assertRaisesRegex(ValueError, "edge_requires_production_and_local_only"):
            setup.provision("fresh")
        self.assertFalse(list(self.root.glob("*.sqlite")))

    def test_xml_matches_grants_and_opt_in_on_repeat(self):
        self.configure()
        grants = self.doc["grants"]
        self.ini.write_text(self.ini.read_text(encoding="utf-8").replace(
            "enabled=false", "enabled=true\nmode=shadow\ndestination=mail:shadow/LAB-001"), encoding="utf-8")
        full = self.plan()
        self.assertEqual(len(full["tasks"]), 6)
        grants[0]["send"] = grants[1]["collect"] = grants[2]["collect"] = False
        self.configure(grants=grants)
        expected = ["RegisteredCameraCollect", "RegisteredHealthSend"]
        self.assertEqual(self.plan()["tasks"], expected)
        self.configure(grants=grants[:2])
        restricted = self.plan()
        self.assertEqual(restricted["tasks"], expected)
        for g in grants[:2]:
            g.update(collect=False, send=False)
        self.configure(grants=grants[:2])
        empty = self.plan()
        self.assertEqual(empty["tasks"], [])
        ps = shutil.which("pwsh") or shutil.which("powershell.exe")
        if not ps:
            self.skipTest("PowerShell required for staging XML")
        script = Path(__file__).parents[1]/"tools/agent-kit/Tasks.ps1"
        for plan in (full, restricted, empty):
            path = self.root/"plan.json"
            path.write_text(json.dumps(plan))
            subprocess.run([ps, "-NoProfile", "-NonInteractive", "-Command",
                "$ErrorActionPreference='Stop'; . '"+str(script).replace("'", "''")+
                "'; $p=Get-Content -Raw plan.json|ConvertFrom-Json; "
                "Write-AgentTasks 'S-1-5-21-1' 'lab.ini' $p.state $p.camera $p.state -Allowed $p.tasks"],
                cwd=self.root, check=True, timeout=20)
            self.assertEqual(sorted(p.stem[10:] for p in self.root.glob("Scheduler-*.xml")), plan["tasks"])

    def test_leased_source_blocks_preflight_and_locked_copy(self):
        camera = self.seed_history(ack=False)
        old = self.root
        site = setup.settings()[1]
        health = setup._health(site, old/"health.sqlite")
        edge = lab.registered.open_registered("collect").queue
        self.root = old.parent/"target"
        self.root.mkdir()
        self.configure(previous=old)
        # Reverse preflight order: each new lease is the first blocker.
        for name, store in (("edge.sqlite", edge), ("health.sqlite", health), ("camera.sqlite", camera)):
            with self.subTest(name=name):
                row, = store.claim(time.time_ns()//1000000, 1, 60000)
                with self.assertRaisesRegex(ValueError, "source_leased"):
                    setup.provision("copy", old)
                # The copy operation must also reject the lease independently of preflight.
                with self.assertRaisesRegex(ValueError, "source_leased"):
                    if store is edge:
                        lab.registered.transfer()
                    else:
                        setup._copy(site, old/name, self.root/name)
                self.assertFalse(list(self.root.glob("*.sqlite*")))
                with closing(sqlite3.connect(old/name)) as db:
                    token = "token" if store is health else "lease_token"
                    self.assertEqual(db.execute(f"SELECT state,{token},payload FROM outbox WHERE message_id=?",
                        (row["message_id"],)).fetchone(), ("leased", row["lease_token"], row["payload_json"].encode()))
