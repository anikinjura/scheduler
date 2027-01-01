"""Registered operations with a real temporary health.sqlite and simulated broker."""
from contextlib import closing, redirect_stdout
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
import sqlite3
import time
from unittest.mock import patch

import pika

from scheduler_runner.agent.tests.test_registration import Base
from scheduler_runner.tasks.system import delivery_status, health_agent as cli
from scheduler_runner.tasks.system.health_store import HealthStore


class RegisteredHealth(Base):
    def setUp(self):
        super().setUp()
        self.db = self.root / "health.sqlite"
        self.now = datetime.now(timezone.utc).replace(microsecond=0)
        self.doc = self.variant()
        self.doc["grants"].pop()  # camera and health only
        self.health = self.doc["grants"][1]
        self.install()
        secret = self.root / "lab-agent-a.windows_health-v1.secret"
        secret.write_text("synthetic")
        secret.chmod(0o600)
        (self.root/"health-probe.json").write_text(json.dumps({"collected_at": self.now.isoformat()}))
        self.enterContext(patch.dict(os.environ, self.env))
        self.broker = self.enterContext(patch.object(pika, "BlockingConnection"))
        self.publish = self.broker.return_value.__enter__.return_value.channel.return_value.basic_publish

    def install(self, second=False, offset=-60):
        start = self.now + timedelta(seconds=offset)
        self.doc.update(issuedAt=start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        expiresAt=(start+timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))
        if second:
            self.doc.update(agentCode="lab-agent-b", pickupPointCode="LAB-002",
                            localPvzId="Точка-002", mode="production", installationId="inst-b",
                            registrationId="reg-b")
            for g in self.doc["grants"]:
                g["scope"].update(agentCode="lab-agent-b", pickupPointCode="LAB-002")
            self.health["scope"]["deviceCode"] = "pc-b"
        p = self.doc
        profile = self.profile_path(p)
        self.write_ini(text=f"""[DEFAULT]
ENV_MODE={p['mode']}
PVZ_ID={p['localPvzId']}
AGENT_CODE={p['agentCode']}
[AGENT]
enabled=true
installation_id={p['installationId']}
registration_id={p['registrationId']}
point={p['pickupPointCode']}
profile={profile}
state_root={self.root}
vhost=pvz-test
timezone=Europe/Moscow
port=15683
revision={p['configRevision']}
sha256={hashlib.sha256(profile.read_bytes()).hexdigest()}
[CAMERA_ROOTS]
a={self.root}/archive
[CAMERA:unv1]
device=lab001-unv-001
source=local_archive
uid=unit
root=a
[HEALTH]
device={self.health['scope']['deviceCode']}
[CREDENTIAL:technical_state]
publisher=lab-agent-a.camera.recording
secret_version=1
[CREDENTIAL:windows_health]
publisher=lab-agent-a.windows_health
secret_version=1
""")

    def invoke(self, op):
        return cli.execute(cli.parser().parse_args(["registered", op]))

    def rows(self):
        with closing(sqlite3.connect(self.db)) as db:
            return db.execute("SELECT * FROM outbox ORDER BY revision").fetchall()

    def test_loss_then_replay_and_read_only_status(self):
        self.assertEqual(self.invoke("collect"), {"status":"recorded", "reason":"limited"})
        original = self.rows()[0][:2]
        self.publish.side_effect = [pika.exceptions.StreamLostError(), None]
        self.assertEqual(self.invoke("send")["pending"], 1)
        self.doc["configRevision"] += 1
        self.install()
        with patch("time.time_ns", return_value=time.time_ns()+2_000_000_000):
            self.assertEqual(self.invoke("send")["acked"], 1)
        self.assertEqual(self.rows()[0][:2], original)
        self.assertEqual([(x.kwargs["properties"].message_id, x.kwargs["body"])
                          for x in self.publish.call_args_list], [original]*2)
        before = self.db.read_bytes()
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(delivery_status.main(["--all"]), 1)  # missing camera DB
        self.assertIn("technical_state", output.getvalue())
        self.assertIn("windows_health\t0\t0\t0", output.getvalue())
        self.assertEqual(self.db.read_bytes(), before)
        self.assertFalse((self.root/"camera.sqlite").exists())

    def test_mixed_backlog_blocks_whole_claim(self):
        self.invoke("collect")
        mid, payload = self.rows()[0][:2]
        other = json.loads(payload)
        other.update(deviceCode="other", revision=2, messageId="12345678-1234-4234-8234-123456789012")
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("INSERT INTO outbox(message_id,payload,revision,queued,retry) VALUES(?,?,2,1,1)",
                       (other["messageId"], cli.c.canonical(other)))
        before = self.rows()
        with self.assertRaises(ValueError):
            self.invoke("send")
        self.assertEqual(self.rows(), before)
        self.broker.assert_not_called()

    def test_permissions_window_and_revocation_after_claim(self):
        self.health["send"] = False
        self.install()
        self.invoke("collect")
        before = self.rows()
        with self.assertRaises(ValueError):
            self.invoke("send")
        self.health.update(collect=False, send=True)
        self.install(offset=1)
        with patch.object(cli, "utc_now", return_value=self.now+timedelta(seconds=2)):
            with self.assertRaises(ValueError):
                self.invoke("send")
        self.install()
        with self.assertRaises(ValueError):
            self.invoke("collect")
        self.assertEqual(self.rows(), before)
        claim = HealthStore.claim

        def revoke(store, *args, **kwargs):
            result = claim(store, *args, **kwargs)
            self.doc["state"] = "revoked"
            self.install()
            return result

        with patch.object(HealthStore, "claim", revoke):
            self.assertEqual(self.invoke("send")["pending"], 1)
        self.assertEqual(self.rows()[0][:2], before[0][:2])
        self.broker.assert_not_called()

    def test_production_second_point_with_mock_probe(self):
        self.install(second=True)
        snapshot = cli.c.normalize({}, observed=self.now.isoformat())
        with patch.object(cli, "collect_probe", return_value=snapshot) as probe:
            self.invoke("collect")
        self.assertIsNone(probe.call_args.args[0].fixture)
        self.assertEqual(self.invoke("send")["acked"], 1)
        msg = json.loads(self.publish.call_args.kwargs["body"])
        self.assertEqual((msg["agentCode"], msg["pickupPointCode"], msg["deviceCode"]),
                         ("lab-agent-b", "LAB-002", "pc-b"))

    def test_disabled(self):
        self.write_ini()
        with patch.object(cli, "HealthStore", side_effect=AssertionError):
            for op in ("collect", "send"):
                self.assertEqual(self.invoke(op), {"status":"disabled"})
                self.assertIsNone(cli.runner_task("RegisteredHealth"+op.title()))
        self.broker.assert_not_called()

    def test_existing_history_survives_registration_change(self):
        self.invoke("collect")
        self.invoke("send")
        first = self.rows()[0]
        later = (self.now + timedelta(seconds=1)).isoformat()
        with patch.object(cli, "collect_probe", return_value=cli.c.normalize(
                {}, observed=later, diagnostic="timeout")):
            self.invoke("collect")
        before = self.rows()
        self.assertEqual([row[6] for row in before], ["acked", "pending"])
        self.assertEqual(before[0], first)
        self.doc["configRevision"] += 1
        self.install()
        self.assertEqual(self.invoke("send")["acked"], 1)
        self.assertEqual(self.rows()[0], first)
        self.assertEqual(self.rows()[1][:2], before[1][:2])
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM history").fetchone()[0], 2)

    def test_runner_targets_do_not_require_camera_runtime(self):
        from scheduler_runner import runner
        from unittest.mock import Mock
        args = Mock(user="operator", task=None, detailed_logs=False, current_time=None)
        with patch.object(runner, "parse_arguments", return_value=args), \
                patch.object(runner, "configure_logger"), patch.object(runner, "run_subprocess") as launch:
            original = list(runner.SCHEDULE)
            for op in ("collect", "send"):
                args.task = "RegisteredHealth" + op.title()
                with self.assertRaises(SystemExit) as result:
                    runner.main()
                self.assertEqual(result.exception.code, 0)
                self.assertEqual(launch.call_args.kwargs["args"], ["registered", op, "--ini", str(self.ini)])
            self.assertEqual(original, runner.SCHEDULE)

    def test_all_derived_queues_without_manual_sections(self):
        from pathlib import Path
        from scheduler_runner.tasks.reports.kpi_contract import load_profile
        from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore, migrate_camera_schema

        camera = self.root / "camera.sqlite"
        profile = Path(__file__).resolve().parents[1] / "docs/kpi-agent/contracts/profile-v1.json"
        writer = KPIStore(camera, state_root=self.root, mode="test", agent_code=self.doc["agentCode"],
                          home_point=self.doc["localPvzId"], profile=load_profile(profile))
        migrate_camera_schema(writer, self.root / "before-v2.sqlite")
        self.invoke("collect")
        before = {p.name: p.read_bytes() for p in (camera, self.db)}
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(delivery_status.main(["--all"]), 0)
        self.assertIn("technical_state\t0\t0\t0", output.getvalue())
        self.assertIn("windows_health\t1\t0\t0", output.getvalue())
        self.assertEqual({p.name: p.read_bytes() for p in (camera, self.db)}, before)
        self.broker.assert_not_called()

    def test_inactive_pin_is_for_diagnostics_only(self):
        self.invoke("collect")
        for reason in ("expired", "revoked", "suspended"):
            self.doc["state"] = "active" if reason == "expired" else reason
            self.install(offset=-90000 if reason == "expired" else -60)
            before = {p: p.read_bytes() for p in self.root.iterdir()}
            with redirect_stdout(io.StringIO()) as out:
                self.assertEqual(delivery_status.main(["--all"]), 1)
            self.assertIn("windows_health\t1\t0\t0", out.getvalue())
            self.assertIn(f"отправка запрещена ({reason})", out.getvalue())
            for op in ("collect", "send"):
                with self.assertRaises(ValueError):
                    self.invoke(op)
            self.assertEqual(before, {p: p.read_bytes() for p in self.root.iterdir()})
        self.broker.assert_not_called()

    def test_no_inspection_without_trusted_binding(self):
        original = self.ini.read_text(encoding="utf-8")
        with patch.object(delivery_status.s, "inspect", side_effect=AssertionError):
            for text in (original.replace("sha256=", "sha256=f"), original.replace("Точка-001", "other")):
                self.write_ini(text=text)
                self.assertEqual(delivery_status.main(["--all"]), 2)
            self.write_ini(text=original.replace("enabled=true", "enabled=false"))
            with redirect_stdout(io.StringIO()) as out:
                self.assertEqual(delivery_status.main(["--all"]), 0)
            self.assertIn("disabled", out.getvalue())
