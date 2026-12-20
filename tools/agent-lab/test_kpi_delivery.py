"""Cross-process test of S3 -> S2 -> actual TLS sender and synthetic inbox."""
from contextlib import contextmanager, closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from uuid import uuid4

from https_transport import LoopbackTransport

ROOT = Path(__file__).resolve().parents[2]
FIX = ROOT / "scheduler_runner/tasks/reports/tests/fixtures/kpi"
V1 = ROOT / "docs/kpi-agent/contracts/profile-v1.json"
V2_FIXTURE = FIX / "profile-v2.json"
AGENT, POINT = "LAB-agent", "ПВЗ_01"


class DeliveryCase(unittest.TestCase):
    def test_https_restart_and_mixed_versions(self):
        self._round_trip(migrate=False)

    def test_same_kpi_cli_https_after_camera_migration(self):
        self._round_trip(migrate=True)

    def _round_trip(self, *, migrate):
        with tempfile.TemporaryDirectory() as working:
            root = Path(working)
            next_profile = root / "profile-v17.json"
            next_profile.write_text(json.dumps(dict(json.loads(V2_FIXTURE.read_text()), schemaVersion=17)))
            ini = root / "lab.ini"
            ini.write_text(f"[DEFAULT]\nPVZ_ID={POINT}\nENV_MODE=test\n", encoding="utf-8")
            env = dict(os.environ, PVZ_CONFIG_PATH=str(ini), PYTHONPATH=str(ROOT))
            token_file = root / "token"
            token_file.write_text(uuid4().hex)
            cert, key = root / "cert.pem", root / "key.pem"
            subprocess.run(["openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048",
                            "-days", "1", "-subj", "/CN=127.0.0.1",
                            "-addext", "subjectAltName=IP:127.0.0.1", "-out", str(cert), "-keyout", str(key)],
                           check=True, capture_output=True, timeout=15)
            receiver_root = root / "receiver"
            receiver_root.mkdir()
            outbox, inbox = root / "test.sqlite", receiver_root / "inbox.sqlite"
            def run(args, code=0):
                p = subprocess.run([sys.executable, *map(str, args)], cwd=ROOT, env=env,
                                   capture_output=True, text=True, timeout=15)
                self.assertEqual(p.returncode, code, p.stderr)
                return json.loads(p.stdout)
            def collect(fixture, day, profile):
                return run(["-m", "scheduler_runner.tasks.reports.reports_processor", "--kpi-local",
                            "--mode", "single", "--execution_date", day, "--kpi-state-root", root,
                            "--kpi-db", outbox, "--kpi-agent-code", AGENT, "--kpi-contract", profile,
                            "--kpi-fixture", fixture])
            def send(url, code=0):
                return run(["-m", "scheduler_runner.tasks.reports.kpi_send", "--url", url,
                            "--state-root", root, "--db", outbox, "--agent-code", AGENT,
                            "--token-file", token_file, "--trust-file", cert], code)
            def rows(path, sql):
                with closing(sqlite3.connect(path)) as db:
                    return db.execute(sql).fetchall()
            def due():
                eligible = rows(outbox, "SELECT max(retry_at_ms) FROM outbox")[0][0]
                time.sleep(max(0, eligible / 1000 - time.time()) + .04)
            @contextmanager
            def server(fault=None):
                cmd = [sys.executable, str(ROOT/"tools/agent-lab/kpi_receiver.py"), "--state-root", str(receiver_root),
                       "--inbox", str(inbox), "--agent-code", AGENT, "--point-code", POINT,
                       "--token-file", str(token_file), "--cert", str(cert), "--key", str(key),
                       "--profile", str(V1), "--profile", str(next_profile)]
                if fault:
                    cmd += ["--fault", fault]
                p = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE,
                                     stderr=subprocess.PIPE, text=True)
                def wait_ready():
                    import queue
                    import threading
                    q = queue.Queue()
                    threading.Thread(target=lambda: q.put(p.stdout.readline()), daemon=True).start()
                    return q.get(timeout=10)
                try:
                    line = wait_ready()
                    self.assertTrue(line, "receiver failed before ready")
                    yield json.loads(line)["url"]
                finally:
                    p.terminate()
                    p.communicate(timeout=10)
            self.assertEqual(collect(FIX/"legacy-single.json", "2026-12-20", V1)["status"], "recorded")
            original = rows(outbox, "SELECT message_id,payload FROM outbox")
            fact_sql = "SELECT day,revision,issued,direct,returned FROM facts ORDER BY day,revision"
            initial_facts = [("2026-12-20",1,0,22,7)]
            self.assertEqual(rows(outbox,fact_sql),initial_facts)
            self.assertEqual(rows(outbox,"SELECT state FROM outbox"),[("pending",)])
            self.assertEqual(collect(FIX/"legacy-single.json", "2026-12-20", V1)["status"], "unchanged")
            self.assertEqual(rows(outbox,fact_sql),initial_facts)
            self.assertEqual(rows(outbox,"SELECT message_id,payload FROM outbox"),original)
            from kpi_receiver import KPIInbox
            with self.assertRaises(ValueError):
                KPIInbox(outbox, state_root=root, agent=AGENT, point=POINT, profiles={},
                         token=token_file.read_text())
            self.assertEqual(rows(outbox, "SELECT message_id,payload FROM outbox"), original)
            with server("before-commit") as url:
                self.assertEqual(send(url)["batch_error_server_unavailable"], 1)
                self.assertEqual(rows(inbox, "SELECT count(*) FROM kpi_inbox"), [(0,)])
            day2 = json.loads((FIX/"legacy-single.json").read_text())
            day2["execution_date"] = "2026-12-21"
            second = root / "day2.json"
            second.write_text(json.dumps(day2, ensure_ascii=False))
            self.assertEqual(collect(second, "2026-12-21", next_profile)["status"], "recorded")
            due()
            queued = rows(outbox, "SELECT message_id,payload FROM outbox ORDER BY message_id")
            self.assertIn(original[0], queued)
            if migrate:
                proc = subprocess.run([sys.executable, "-m", "scheduler_runner.tasks.cameras.camera_migrate",
                            "--mode", "test", "--agent-code", AGENT, "--state-root", str(root),
                            "--db", str(outbox), "--backup", str(root/"backup.sqlite")],
                            cwd=ROOT, env=env, capture_output=True, text=True, timeout=15)
                self.assertEqual((proc.returncode,proc.stdout.strip()),(0,"migrated"),proc.stderr)
                from scheduler_runner.tasks.cameras.camera_sqlite_store import CameraStore
                from scheduler_runner.tasks.cameras.camera_contract import CameraFact, V1 as camera_profile
                camera = CameraStore(outbox,state_root=root,mode="test",agent_code=AGENT,
                                     profile=camera_profile,refresh_ms=1000)
                camera.record(CameraFact(AGENT,"PVZ-LAB","CAM-1","local_archive",True,"good","fresh",
                              "2026-12-20T08:01:00.000Z","2026-12-20T08:02:00.000Z"),
                              now_ms=time.time_ns()//1_000_000)
            kpi_only = " WHERE pvz IS NOT NULL" if migrate else ""
            with server("after-commit") as url:
                result = send(url)
                self.assertEqual(result["pending"], 2)
                saved = rows(inbox, "SELECT mid,body FROM kpi_inbox ORDER BY mid")
                self.assertEqual(saved, queued)
            due()
            with server() as url:
                self.assertEqual(send(url)["acked"], 2)
                persisted = rows(inbox, "SELECT mid,receipt FROM kpi_inbox ORDER BY mid")
                self.assertEqual(persisted, rows(outbox, "SELECT message_id,receipt_id FROM outbox"+kpi_only+" ORDER BY message_id"))
                tx = LoopbackTransport(url, token_file.read_text(), str(cert))
                doc = json.loads(original[0][1])
                def send_doc(item):
                    rsp = tx(json.dumps({"messages":[item]}).encode(), timeout_ms=1000)
                    return json.loads(rsp.body)["receipts"][0]
                self.assertEqual(send_doc(doc)["status"], "duplicate")
                repeated = tx(json.dumps({"messages":[doc, doc]}).encode(), timeout_ms=1000)
                self.assertEqual(repeated.status, 400)
                mutated = json.loads(original[0][1])
                mutated["payload"]["counts"]["issuedPackages"] += 1
                self.assertEqual(send_doc(mutated)["status"], "conflict")
                mutated["messageId"] = str(uuid4())
                self.assertEqual(send_doc(mutated)["status"], "conflict")
                self.assertEqual(send_doc(dict(doc, schemaVersion=3))["code"], "unsupported_schema")
                self.assertEqual(send_doc(dict(doc, pickupPointCode="other"))["code"], "agent_scope_mismatch")
                self.assertEqual(send(url.replace("127.0.0.1", "localhost"), 2)["status"], "rejected")
                ini.write_text(f"[DEFAULT]\nPVZ_ID={POINT}\nENV_MODE=production\n", encoding="utf-8")
                self.assertEqual(send(url, 2)["status"], "rejected")
            self.assertEqual(rows(inbox, "SELECT mid,receipt FROM kpi_inbox ORDER BY mid"), persisted)
            if migrate:
                self.assertEqual(rows(outbox, "SELECT state,attempts FROM outbox WHERE stream='technical_state'"),
                                 [("pending",0)])
            ini.write_text(f"[DEFAULT]\nPVZ_ID={POINT}\nENV_MODE=test\n", encoding="utf-8")
            improved = json.loads((FIX/"legacy-single.json").read_text())
            improved["summary"]["giveout"]["value"] = 1
            changed = root / "changed.json"
            changed.write_text(json.dumps(improved, ensure_ascii=False))
            self.assertEqual(collect(changed,"2026-12-20",next_profile)["status"],"recorded")
            expected = initial_facts + [("2026-12-20",2,1,22,7),("2026-12-21",1,0,22,7)]
            self.assertEqual(rows(outbox,fact_sql),expected)
            del improved["summary"]["giveout"]
            changed.write_text(json.dumps(improved, ensure_ascii=False))
            rejected = run(["-m", "scheduler_runner.tasks.reports.reports_processor", "--kpi-local",
                           "--mode","single","--execution_date","2026-12-20","--kpi-state-root",root,
                           "--kpi-db",outbox,"--kpi-agent-code",AGENT,"--kpi-contract",next_profile,
                           "--kpi-fixture",changed], 2)
            self.assertEqual(rejected["status"],"rejected")
            self.assertEqual(rows(outbox,fact_sql),expected)
            print(json.dumps({"initial_sql_facts":initial_facts,
                              "final_sql_facts":expected,
                              "sql_outbox_states":rows(outbox,"SELECT state,count(*) FROM outbox GROUP BY state ORDER BY state"),
                              "v1_envelope":json.loads(original[0][1]),
                              "v17_envelope":next(d for _,body in queued if (d:=json.loads(body))["schemaVersion"]==17),
                              "durable_receipt":next(receipt for mid,receipt in persisted if mid==original[0][0]),
                              "invalid_report":"rejected_no_write"}, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    unittest.main()
