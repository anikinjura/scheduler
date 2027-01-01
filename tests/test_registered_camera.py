"""Reproducible registration -> synthetic UNV -> real outbox -> Pika boundary."""
from contextlib import closing, redirect_stdout
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import pika

from scheduler_runner.agent.profile_contract import encode_profile
from scheduler_runner.tasks.cameras import camera_agent
from scheduler_runner.tasks.cameras.camera_paths import unv_path_builder, xiaomi_path_builder
from scheduler_runner.tasks.cameras.camera_sqlite_store import CameraStore
from scheduler_runner.tasks.reports.kpi_contract import load_profile
from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore, migrate_camera_schema

ROOT = Path(__file__).resolve().parents[1]


class RegisteredCamera(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.db = self.root / "agent.sqlite"
        self.ini = self.root / "pvz_config.ini"
        self.profile = json.loads((ROOT / "scheduler_runner/agent/tests/fixtures/agent-profile-v1.json").read_bytes())
        now = datetime.now(timezone.utc)
        issued = now.replace(microsecond=0) - timedelta(minutes=5)
        self.profile["issuedAt"] = issued.strftime("%Y-%m-%dT%H:%M:%SZ")
        self.profile["expiresAt"] = (issued + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        self.profile["grants"] = self.profile["grants"][:1]
        self.grant = self.profile["grants"][0]
        self.configure()
        self.secret = self.root / "lab-agent-a.camera.recording-v1.secret"
        self.secret.write_text("synthetic-only", encoding="utf-8")
        self.secret.chmod(0o600)
        bucket = unv_path_builder(self.root/"archives", "fixture", now.astimezone(timezone(timedelta(hours=3))))
        bucket.mkdir(parents=True)
        (bucket/"event.jpg").touch()
        writer = KPIStore(self.db, state_root=self.root, mode="test", agent_code="lab-agent-a",
                          home_point="Точка-001", profile=load_profile(ROOT/"docs/kpi-agent/contracts/profile-v1.json"))
        migrate_camera_schema(writer, self.root/"v1.sqlite")
        broker = patch.object(pika, "BlockingConnection")
        self.connect = broker.start()
        self.addCleanup(broker.stop)
        self.channel = self.connect.return_value.__enter__.return_value.channel.return_value

    def configure(self, *, second=False, state_root=None):
        data = encode_profile(self.profile)
        (self.root/"registration.json").write_bytes(data)
        self.ini.write_text(f"""[DEFAULT]
ENV_MODE={"production" if second else "test"}
PVZ_ID={"Точка-002" if second else "Точка-001"}
AGENT_CODE={"lab-agent-b" if second else "lab-agent-a"}
[AGENT]
enabled=true
camera_db={self.db.name}
profile={self.root}/registration.json
state_root={state_root or self.root}
timezone=Europe/Moscow
installation_id={"inst-b" if second else "inst-lab-a-0001"}
registration_id={"reg-b" if second else "reg-lab-a-0001"}
point={"LAB-002" if second else "LAB-001"}
vhost=pvz-test
revision={self.profile["configRevision"]}
sha256={hashlib.sha256(data).hexdigest()}
port=15683
[CAMERA_ROOTS]
local={self.root}/archives
other={self.root}/second
[CAMERA:unv1]
device=lab001-unv-001
source=local_archive
uid=fixture
root=local
[CREDENTIAL:technical_state]
publisher={"lab-agent-b" if second else "lab-agent-a"}.camera.recording
secret_version=1
""", encoding="utf-8")

        if second:
            with self.ini.open("a", encoding="utf-8") as file:
                file.write("[CAMERA:xiaomi2]\ndevice=second\nsource=local_archive\nuid=unit\nroot=other\n")

    def invoke(self, action, code=0):
        output = io.StringIO()
        with redirect_stdout(output):
            result = camera_agent.main(["registered", action, "--ini", str(self.ini)])
        self.assertNotIn("synthetic-only", output.getvalue())
        self.assertEqual(result, code, output.getvalue())
        return json.loads(output.getvalue())

    def row(self):
        with closing(sqlite3.connect(self.db)) as db:
            return db.execute("SELECT state,attempts,message_id,payload FROM outbox").fetchone()

    def test_confirm_and_no_repeat(self):
        mid = self.invoke("collect")["messageId"]
        self.connect.assert_not_called()
        state, attempts, saved, body = self.row()
        self.assertEqual((state, attempts, saved), ("pending", 0, mid))
        self.assertTrue(json.loads(body)["value"])
        self.assertEqual(json.loads(body)["pickupPointCode"], "LAB-001")
        self.assertEqual(self.invoke("send")["acked"], 1)
        self.assertEqual(self.row(), ("acked", 1, mid, body))
        self.assertEqual(self.invoke("send")["claimed"], 0)
        self.channel.confirm_delivery.assert_called_once_with()
        self.channel.basic_publish.assert_called_once()
        kw = self.channel.basic_publish.call_args.kwargs
        props = kw["properties"]
        self.assertEqual((kw["body"], kw["exchange"], kw["routing_key"], kw["mandatory"]),
                         (body, "pvz.telemetry", "camera.recording", True))
        self.assertEqual((props.user_id, props.message_id, props.delivery_mode, props.content_type),
                         (self.grant["publisher"], mid, 2, "application/json"))
        params = self.connect.call_args.args[0]
        self.assertEqual((params.host, params.port, params.virtual_host), ("127.0.0.1", 15683, "pvz-test"))

    def test_explicit_lab_vhost_and_external_point(self):
        self.profile["vhost"] = "dot-register-lab-v1"
        self.configure()
        self.ini.write_text(self.ini.read_text(encoding="utf-8").replace(
            "vhost=pvz-test", "vhost=dot-register-lab-v1"), encoding="utf-8")
        self.invoke("collect")
        self.assertEqual(self.invoke("send")["acked"], 1)
        self.assertEqual(self.connect.call_args.args[0].virtual_host, "dot-register-lab-v1")
        self.assertEqual(json.loads(self.row()[3])["pickupPointCode"], "LAB-001")

    def test_missing_or_wrong_vhost_never_claims(self):
        self.invoke("collect")
        before = self.row()
        original = self.ini.read_text(encoding="utf-8")
        for replacement in ("", "vhost=dot-register-lab-v1"):
            with self.subTest(setting=replacement):
                self.ini.write_text(original.replace("vhost=pvz-test", replacement), encoding="utf-8")
                self.invoke("collect", 2)
                self.invoke("send", 2)
                self.assertEqual(self.row(), before)
        self.connect.assert_not_called()

    def test_foreign_external_or_missing_home_never_claims(self):
        self.invoke("collect")
        before = self.row()
        for home in ("Точка-002", "LAB-001", None):
            with self.subTest(home=home):
                with closing(sqlite3.connect(self.db)) as db, db:
                    if home is None:
                        db.execute("DROP TABLE installation_home")
                    else:
                        db.execute("UPDATE installation_home SET point=?", (home,))
                self.invoke("collect", 2)
                self.invoke("send", 2)
                self.assertEqual(self.row(), before)
        self.connect.assert_not_called()

    def test_scope_and_production_denied_before_capture(self):
        self.grant["scope"]["deviceCode"] = "other"
        self.configure()
        self.invoke("collect", 2)
        self.grant["scope"]["deviceCode"] = "lab001-unv-001"
        self.configure()
        self.ini.write_text(self.ini.read_text(encoding="utf-8").replace("=test", "=production"), encoding="utf-8")
        self.invoke("collect", 2)
        self.invoke("send", 2)
        self.assertIsNone(self.row())
        self.connect.assert_not_called()

    def test_offline_then_replay_same_bytes(self):
        self.invoke("collect")
        _, _, mid, body = self.row()
        self.connect.side_effect = pika.exceptions.AMQPConnectionError()
        self.assertEqual(self.invoke("send", 1)["pending"], 1)
        self.assertEqual(self.row(), ("pending", 1, mid, body))
        self.connect.side_effect = None
        with patch("time.time_ns", return_value=time.time_ns()+2_000_000_000):
            self.assertEqual(self.invoke("send")["acked"], 1)
        self.assertEqual(self.row(), ("acked", 2, mid, body))
        self.assertEqual(self.channel.basic_publish.call_args.kwargs["body"], body)

    def test_cli_real_pika_on_unavailable_loopback_port(self):
        # Reserve a port without listening. No broker or tunnel can receive this call.
        with socket.socket() as port:
            port.bind(("127.0.0.1", 0))
            ini = self.ini.read_text(encoding="utf-8").replace("port=15683", f"port={port.getsockname()[1]}")
            self.ini.write_text(ini, encoding="utf-8")
            for action, expected in (("collect", 0), ("send", 1)):
                proc = subprocess.run([sys.executable, "-B", "-m", "scheduler_runner.tasks.cameras.camera_agent",
                                       "registered", action, "--ini", str(self.ini)],
                                      cwd=ROOT, capture_output=True, text=True, timeout=20)
                self.assertNotIn("synthetic-only", proc.stdout + proc.stderr)
                self.assertEqual(proc.returncode, expected, proc.stdout + proc.stderr)
            self.assertEqual(json.loads(proc.stdout)["pending"], 1)
            self.assertEqual(self.row()[:2], ("pending", 1))

    def test_no_collection_or_claim_on_unapproved_profile(self):
        self.invoke("collect")
        before = self.row()
        self.profile["configRevision"] = 2
        (self.root/"registration.json").write_bytes(encode_profile(self.profile))
        self.invoke("send", 2)
        self.invoke("collect", 2)
        self.assertEqual(self.row(), before)
        self.connect.assert_not_called()

    def test_pending_scope_secret_and_permissions(self):
        self.secret.unlink()
        self.invoke("collect")
        before = self.row()
        self.invoke("send", 2)
        self.secret.write_text("synthetic-only", encoding="utf-8")
        self.secret.chmod(0o600)
        self.grant["send"] = False
        self.configure()
        self.invoke("send", 2)
        self.grant["send"] = True
        self.grant["scope"]["deviceCode"] = "another"
        self.configure()
        self.ini.write_text(self.ini.read_text(encoding="utf-8").replace("lab001-unv-001", "another"), encoding="utf-8")
        self.invoke("send", 2)
        self.assertEqual(self.row(), before)
        self.connect.assert_not_called()

    def test_revoked_after_claim(self):
        self.invoke("collect")
        claim = CameraStore.claim
        def revoke(store, *args, **kwargs):
            rows = claim(store, *args, **kwargs)
            self.profile["state"] = "revoked"
            self.configure()
            return rows
        with patch.object(CameraStore, "claim", revoke):
            self.assertEqual(self.invoke("send", 1)["pending"], 1)
        self.assertEqual(self.row()[:2], ("pending", 1))
        self.connect.assert_not_called()

    def test_disabled_and_invalid_before_store(self):
        original = self.ini.read_text(encoding="utf-8")
        with patch.object(CameraStore, "__init__", side_effect=AssertionError):
            for value in ("[DEFAULT]\nPVZ_ID=old", original.replace("enabled=true", "enabled=false")):
                self.ini.write_text(value, encoding="utf-8")
                for action in ("collect", "send"):
                    self.assertEqual(self.invoke(action)["status"], "disabled")
            for old, new in (("unv1", "other1"), ("port=15683", "host=remote"), ("=test\n", "=production\n"),
                             ("local_archive", "cloud_archive")):
                self.ini.write_text(original.replace(old, new), encoding="utf-8")
                self.invoke("collect", 2)
            self.grant["scope"]["source"] = "cloud_archive"
            self.configure()
            self.ini.write_text(self.ini.read_text(encoding="utf-8").replace(
                "local_archive", "cloud_archive"), encoding="utf-8")
            self.invoke("collect", 2)
            self.grant["scope"]["source"] = "local_archive"
            self.grant.update(collect=False, send=False)
            self.configure()
            for action in ("collect", "send"):
                self.invoke(action, 2)
        self.connect.assert_not_called()

    def test_new_window_blocks_old_pending_without_lease(self):
        self.invoke("collect")
        before = self.row()
        issued = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(seconds=2)
        self.profile.update(configRevision=2, issuedAt=issued.strftime("%Y-%m-%dT%H:%M:%SZ"),
                            expiresAt=(issued+timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))
        self.configure()
        with patch("scheduler_runner.tasks.cameras.registered_camera._now", return_value=issued):
            self.invoke("send", 2)
        self.assertEqual(self.row(), before)
        self.connect.assert_not_called()

    def test_lost_confirmation_and_approved_revision_replay(self):
        self.invoke("collect")
        _, _, mid, raw = self.row()
        self.channel.basic_publish.side_effect = [pika.exceptions.StreamLostError(), None]
        self.assertEqual(self.invoke("send", 1)["pending"], 1)
        self.profile["configRevision"] += 1
        self.configure()
        with patch("time.time_ns", return_value=time.time_ns()+2_000_000_000):
            self.assertEqual(self.invoke("send")["acked"], 1)
        self.assertEqual(self.row(), ("acked", 2, mid, raw))
        self.assertEqual([(c.kwargs["properties"].message_id, c.kwargs["body"])
                          for c in self.channel.basic_publish.call_args_list], [(mid, raw)]*2)

    def test_second_production_site_copy_and_mixed_permissions(self):
        self.db = self.root / "camera.sqlite"
        self.profile.update(mode="production", localPvzId="Точка-002", agentCode="lab-agent-b",
                            pickupPointCode="LAB-002", registrationId="reg-b", installationId="inst-b")
        self.grant["scope"].update(agentCode="lab-agent-b", pickupPointCode="LAB-002")
        self.grant["publisher"] = "lab-agent-b.camera.recording"
        self.secret.rename(self.root / "lab-agent-b.camera.recording-v1.secret")
        other = dict(self.grant, scope=dict(self.grant["scope"], deviceCode="second"))
        self.profile["grants"].append(other)
        self.configure(second=True)
        now = datetime.now(timezone(timedelta(hours=3)))
        bucket = xiaomi_path_builder(self.root/"second", "unit", now)
        bucket.mkdir(parents=True)
        (bucket/"event.mp4").touch()
        opts = dict(state_root=self.root, mode="production", agent_code="lab-agent-b", home_point="Точка-002")
        original = self.root / "source.sqlite"
        KPIStore(original, **opts, profile=load_profile(ROOT/"docs/kpi-agent/contracts/profile-v1.json"))
        with closing(sqlite3.connect(original)) as src, closing(sqlite3.connect(self.db)) as dst:
            src.backup(dst)
        writer = KPIStore(self.db, **opts)
        self.assertTrue(migrate_camera_schema(writer, self.root/"second-v1.sqlite"))
        self.assertEqual(len(self.invoke("collect")["observations"]), 2)
        self.assertEqual(self.invoke("send")["acked"], 1)

        def rows():
            with closing(sqlite3.connect(self.db)) as db:
                return db.execute("SELECT message_id,payload,state,attempts,receipt_id FROM outbox ORDER BY state").fetchall()

        before = rows()
        self.assertEqual([r[2] for r in before], ["acked", "pending"])
        self.assertTrue(all(json.loads(r[1])["value"] for r in before))
        copy = self.root/"copy"
        copy.mkdir()
        with closing(sqlite3.connect(self.db)) as src, closing(sqlite3.connect(copy/self.db.name)) as dst:
            src.backup(dst)
        self.db = copy/self.db.name
        opts["state_root"] = copy
        self.assertFalse(migrate_camera_schema(KPIStore(self.db, **opts), copy/"backup.sqlite"))
        self.assertEqual(rows(), before)
        (copy/"lab-agent-b.camera.recording-v1.secret").write_bytes(b"synthetic-only")
        (copy/"lab-agent-b.camera.recording-v1.secret").chmod(0o600)
        pending_device = json.loads(before[1][1])["deviceCode"]
        for grant in self.profile["grants"]:
            grant["send"] = grant["scope"]["deviceCode"] != pending_device
        self.configure(second=True, state_root=copy)
        self.invoke("send", 2)
        self.assertEqual(rows(), before)
        self.channel.basic_publish.assert_called_once()

    def test_targeted_runner_only(self):
        with patch.dict(os.environ, PVZ_CONFIG_PATH=str(self.ini)):
            from scheduler_runner import runner
        args = Mock(user="operator", task="RegisteredCameraCollect", detailed_logs=False, current_time=None)
        with patch.dict(os.environ, PVZ_CONFIG_PATH=str(self.ini)), \
                patch.object(runner, "parse_arguments", return_value=args), \
                patch.object(runner, "configure_logger"), patch.object(runner, "run_subprocess") as launch:
            original = list(runner.SCHEDULE)
            for op in ("collect", "send"):
                args.task = "RegisteredCamera" + op.title()
                with self.assertRaises(SystemExit) as result:
                    runner.main()
                self.assertEqual(result.exception.code, 0)
                self.assertEqual(launch.call_args.kwargs["args"], ["registered", op, "--ini", str(self.ini)])
            self.ini.write_text("[DEFAULT]\nPVZ_ID=old\n", encoding="utf-8")
            with self.assertRaises(SystemExit) as result:
                runner.main()
            self.assertEqual(result.exception.code, 0)
            self.assertEqual(launch.call_count, 2)
            self.assertEqual(original, runner.SCHEDULE)

    def test_unknown_not_false_and_no_duplicate_before_refresh(self):
        (self.root/"archives").rename(self.root/"missing")
        self.invoke("collect")
        before = self.row()
        doc = json.loads(before[3])
        self.assertEqual(doc["quality"], "unknown")
        self.assertIsNone(doc["value"])
        self.assertEqual(self.invoke("collect")["result"], "unchanged")
        self.assertEqual(self.row(), before)
