"""No workstation access. Patch trusted paths, not the identity checks or migrations."""
from contextlib import closing, redirect_stdout
import io
from dataclasses import replace
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from . import manage, registered, native_host
from types import SimpleNamespace
from .ingress import Scope
from .contract import load_profile
from .ingress import Rejected
from .outgoing import SummaryStore
from .test_ingress import FIX
from .test_store import live_batch


site = SimpleNamespace(LOCAL="Точка-001", EXTENSION="a"*32,
                       ORIGIN="chrome-extension://"+"a"*32+"/",
                       SCOPE=Scope("lab-agent-a", "LAB-001", "lab-default"))


class RegisteredEdgeTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name).resolve()
        self.root = home / "state"
        self.path = self.root / "edge.sqlite"
        self.ini = home / "pvz_config.ini"
        self.root.mkdir()
        self.exe = home / "host.exe"
        self.exe.write_bytes(b"synthetic")
        self.manifest = home / "manifest.json"
        self.manifest.write_text(json.dumps(dict(name=registered.HOST, path=str(self.exe), type="stdio",
                                                allowed_origins=[site.ORIGIN])))
        self.profile = home / "registration.json"
        self.doc = json.loads((Path(__file__).parents[2]/"agent/tests/fixtures/agent-profile-v1.json").read_bytes())
        self.doc.update(mode="production", issuedAt="2026-12-19T00:00:00Z",
                        expiresAt="2030-01-01T00:00:00Z", grants=self.doc["grants"][2:])
        self.install()
        data = home / "AppData/Local/Microsoft/Edge/User Data"
        (data / "Default/Local Extension Settings" / site.EXTENSION).mkdir(parents=True)
        self.index = data / "Local State"
        self.index.write_text('{"profile":{"info_cache":{"Default":{}}}}')
        self.config = home / "host.json"
        self.settings = dict(mode="production", db=str(self.path), stateRoot=str(self.root),
                             agent=site.SCOPE.agent, point=site.SCOPE.point, profile=site.SCOPE.profile,
                             origin=site.ORIGIN)
        self.enterContext(patch.object(registered, "_windows", return_value=(home, home/"AppData/Local", self.manifest)))
        self.enterContext(patch.dict("os.environ", PVZ_CONFIG_PATH=str(self.ini)))

    def install(self, broker="false"):
        raw = json.dumps(self.doc, ensure_ascii=False, sort_keys=True, separators=(",",":")).encode()
        self.profile.write_bytes(raw)
        self.ini.write_text(f"""[DEFAULT]
PVZ_ID={site.LOCAL}
AGENT_CODE={site.SCOPE.agent}
ENV_MODE=production
[AGENT]
enabled=true
installation_id=inst-lab-a-0001
registration_id=reg-lab-a-0001
point=LAB-001
vhost=pvz-test
timezone=Europe/Moscow
state_root={self.root}
profile={self.profile}
revision=1
sha256={hashlib.sha256(raw).hexdigest()}
port=15683
[EDGE]
profile=lab-default
origin={site.ORIGIN}
directory=Default
windows_home={self.root.parent}
host_path={self.exe}
host_sha256={hashlib.sha256(self.exe.read_bytes()).hexdigest()}
live_since=2026-12-19T00:00:00Z
broker_enabled={broker}
[CREDENTIAL:edge_capture_diagnostics]
publisher=lab-agent-a.edge_capture_diagnostics
secret_version=1
""", encoding="utf-8")

    def prepare(self):
        registered.prepare()

    def host(self, origin=site.ORIGIN, **changes):
        self.config.write_text(json.dumps(self.settings | changes))
        return native_host.open_config(self.config, origin)

    def test_registered_edge_diagnostics(self):
        from ..system import delivery_status
        self.prepare()
        self.host().commit(replace(live_batch(), scope=site.SCOPE))
        registered.run("catch-up")

        def report():
            before = {p: p.read_bytes() for p in self.root.iterdir() if p.is_file()}
            with redirect_stdout(io.StringIO()) as out:
                delivery_status._all()
            self.assertEqual(before, {p: p.read_bytes() for p in self.root.iterdir() if p.is_file()})
            return out.getvalue()

        row = "edge\tedge_capture_diagnostics\t1\t"
        self.assertIn(row, report())
        self.doc["state"] = "revoked"
        self.install()
        result = report()
        self.assertIn(row, result)
        self.assertIn("revoked", result)
        for table, field in (("installation_home", "point"), ("edge_binding", "point"),
                             ("edge_binding", "profile")):
            with closing(sqlite3.connect(self.path)) as db:
                original = db.execute(f"SELECT {field} FROM {table}").fetchone()[0]
                db.execute(f"UPDATE {table} SET {field}='foreign'")
                db.commit()
            result = report()
            self.assertIn("неверная привязка", result)
            self.assertNotIn(row, result)
            with closing(sqlite3.connect(self.path)) as db:
                db.execute(f"UPDATE {table} SET {field}=?", (original,))
                db.commit()
        self.profile.write_bytes(b"{}")
        with patch.object(delivery_status.s, "inspect") as inspect:
            self.assertIn("ошибка регистрации", report())
            inspect.assert_not_called()

    def test_isolated_chain_native_and_catch_up(self):
        camera = self.root.parent / "camera.sqlite"
        camera.write_bytes(b"untouched")
        argv = ["manage", "--mode", "production", "--db", str(self.path), "--state-root", str(self.root),
                "--agent", site.SCOPE.agent, "--point", site.SCOPE.point, "--profile", site.SCOPE.profile]
        with redirect_stdout(io.StringIO()):
            with patch("sys.argv", argv + ["apply", "archive.json"]):
                self.assertEqual(manage.main(), 2)
            with patch("sys.argv", ["manage","registered","prepare"]):
                self.assertEqual(manage.main(), 0)
        for v in range(1, 6):
            path = self.path if v == 5 else self.root / f"edge-before-v{v+1}.sqlite"
            with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)) as db:
                self.assertEqual(db.execute("pragma user_version").fetchone(), (v,))
                self.assertEqual(db.execute("pragma integrity_check").fetchone(), ("ok",))
                self.assertEqual(db.execute("select point from installation_home").fetchone(), (site.LOCAL,))
        with self.assertRaises(Rejected):
            self.prepare()
        edge = self.host()
        batch = replace(live_batch(), scope=site.SCOPE)
        self.assertEqual(edge.commit(batch)["status"], "accepted")
        self.assertEqual(self.host().commit(batch)["status"], "duplicate")
        summary = SummaryStore(self.path, state_root=self.root, mode="production",
                               scope=site.SCOPE, origin=site.ORIGIN)
        now = datetime(2026, 12, 22, tzinfo=timezone.utc)
        self.assertTrue(any(r["status"]=="queued" for r in summary.build_due(load_profile(FIX/"profile-v1.json"),now=now)))
        with self.assertRaises(ValueError):
            summary.build_due(load_profile(FIX/"profile-v17.json"),now=now)
        self.assertEqual(camera.read_bytes(), b"untouched")

    def test_wrong_local_identity_before_creation(self):
        good = self.ini.read_text(encoding="utf-8")
        for text in (good.replace("production","test"),good.replace("Точка-001","Точка-002"),good.replace("AGENT_CODE=lab-agent-a","AGENT_CODE=other")):
            self.ini.write_text(text, encoding="utf-8")
            with self.assertRaises(Rejected):
                self.prepare()
        self.ini.write_text(good, encoding="utf-8")
        with patch.dict("os.environ", PVZ_CONFIG_PATH=str(self.ini.parent/"other.ini")):
            with self.assertRaises(Rejected):
                self.prepare()
        self.profile.write_bytes(self.profile.read_bytes().replace(b"lab-agent-a", b"foreign"))
        with self.assertRaises(Rejected):
            self.prepare()
        self.assertFalse(self.path.exists())

    def test_persisted_binding_is_required(self):
        self.prepare()
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("UPDATE installation_home SET point='OTHER'")
            db.commit()
        with self.assertRaisesRegex(Rejected, "edge_pilot_binding"):
            self.host()

    def test_priced_live_replay_keeps_prices_local(self):
        from .test_price_model import fixture

        self.prepare()
        event = fixture("orders")
        bid = "00000000-0000-4000-8000-000000000115"
        audit = dict(kind="snapshot-batch", batchId=bid, at=event["at"], area=event["area"],
                     source="orders", detected=1, saved=1, duplicates=0, rejected=0, failed=0,
                     skipped=0, partial=0, reasons={}, partialReasons={}, attempts=1)
        batch = dict(ingressVersion=2, batchId=bid, events=[event, audit])
        frame = io.BytesIO()
        native_host.write_frame(frame, dict(protocolVersion=1, kind="sendBatch", batch=batch))

        def submit():
            reply = io.BytesIO()
            self.assertEqual(native_host.serve_one(io.BytesIO(frame.getvalue()), reply, self.host), 0)
            return native_host.read_frame(io.BytesIO(reply.getvalue()))

        # Simulate the browser losing the response after the durable commit.
        with patch.object(native_host, "write_frame", side_effect=BrokenPipeError):
            self.assertEqual(native_host.serve_one(io.BytesIO(frame.getvalue()), io.BytesIO(),
                lambda: registered.open_registered("collect", site.ORIGIN)), 2)
        with closing(sqlite3.connect(self.path)) as db:
            prior = db.execute("SELECT receipt FROM edge_ingress_receipt").fetchone()[0]
        ack = submit()
        self.assertEqual((ack["status"], ack["receiptId"], ack["priceInserted"]), ("duplicate", prior, 1))
        store = SummaryStore(self.path, state_root=self.root, mode="production",
                             scope=site.SCOPE, origin=site.ORIGIN)
        profile = load_profile(FIX/"profile-v1.json")
        now = datetime(2026, 12, 22, tzinfo=timezone.utc)
        first = store.build_due(profile, now=now)
        mid, = [r["messageId"] for r in first if r["status"] == "queued"]
        replay = submit()
        self.assertEqual((replay["status"], replay["receiptId"]), ("duplicate", ack["receiptId"]))
        self.assertFalse(any(r["status"] == "queued" for r in store.build_due(profile, now=now)))
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT receipt FROM edge_ingress_receipt").fetchall(),
                             [(ack["receiptId"],)])
            (local,), = db.execute("SELECT semantics FROM edge_price_observation")
            self.assertEqual([x["minor"] for x in json.loads(local)["prices"]], [0, 1501, None, None])
            self.assertEqual(db.execute("SELECT count(*) FROM edge_price_provenance").fetchone(), (1,))
            (raw,), = db.execute("SELECT payload FROM outbox")
        self.assertEqual(json.loads(raw), dict(
            schemaVersion=1, stream="edge_capture_diagnostics", messageId=mid, revision=1,
            agentCode=site.SCOPE.agent, pickupPointCode=site.SCOPE.point,
            entityKey=f"{site.SCOPE.agent}:{site.SCOPE.point}:orders:2026-12-20",
            windowStartUtc="2026-12-19T21:00:00.000Z", windowEndUtc="2026-12-20T21:00:00.000Z",
            payload=dict(source="orders", coverage="partial", detected=1, saved=1, duplicates=0,
                         rejected=0, failed=0, skipped=0, partial=0)))

        # Quiesced v5 transfer keeps receipts, local prices and exact queue bytes.
        copy = self.root.parent / "restored"
        copy.mkdir()
        target = copy / "edge.sqlite"
        previous = self.root
        self.root = copy
        self.install()
        settings = self.ini.read_text(encoding="utf-8").replace("[EDGE]", f"[EDGE]\nprevious_root={previous}")
        self.ini.write_text(settings, encoding="utf-8")
        registered.transfer()
        with self.assertRaises(Rejected):
            registered.transfer()
        with closing(sqlite3.connect(self.path)) as src, closing(sqlite3.connect(target)) as dst:
            self.assertEqual(list(src.iterdump()), list(dst.iterdump()))
        self.assertEqual(registered.run("catch-up"), {"queued": 0})
        with self.assertRaises(Rejected):
            registered.run("send", confirm=True)
        self.doc["grants"][0]["collect"] = False
        self.install(broker="true")
        with self.assertRaises(Rejected):
            registered.run("catch-up")
        with self.assertRaises(Rejected):
            registered.run("send")
        secret = copy / "lab-agent-a.edge_capture_diagnostics-v1.secret"
        secret.write_text("synthetic")
        secret.chmod(0o600)
        with patch("pika.BlockingConnection") as broker:
            self.assertEqual(registered.run("send", confirm=True)["acked"], 1)
            call = broker.return_value.__enter__.return_value.channel.return_value.basic_publish
            self.assertEqual(call.call_args.kwargs["body"], raw)
            self.assertEqual(call.call_args.kwargs["routing_key"], "edge.capture.daily")

    def test_drift_revocation_and_physical_profile(self):
        self.prepare()
        store = self.host()
        before = self.path.read_bytes()
        for state in ("revoked", "suspended"):
            self.doc["state"] = state
            self.install()
            with self.assertRaises(Rejected):
                store.commit(replace(live_batch(), scope=site.SCOPE))
        self.doc["state"] = "active"
        self.doc["issuedAt"] = "2020-01-01T00:00:00Z"
        self.doc["expiresAt"] = "2020-01-02T00:00:00Z"
        self.install()
        with self.assertRaises(Rejected):
            self.host()
        self.doc["expiresAt"] = "2030-01-01T00:00:00Z"
        self.install()
        with self.assertRaises(Rejected):
            store.commit(replace(live_batch(), scope=site.SCOPE))
        extra = self.index.parent / "Profile 1"
        extra.mkdir()
        with self.assertRaises(Rejected):
            self.host()
        extra.rmdir()
        self.exe.write_bytes(b"modified")
        with self.assertRaises(Rejected):
            self.host()
        self.install()
        doc = json.loads(self.manifest.read_bytes())
        doc["allowed_origins"].append("chrome-extension://" + "c"*32 + "/")
        self.manifest.write_text(json.dumps(doc))
        with self.assertRaises(Rejected):
            self.host()
        self.assertEqual(self.path.read_bytes(), before)

    def test_refuse_foreign_host_and_archive(self):
        self.prepare()
        wrong = "chrome-extension://"+"b"*32+"/"
        for changes in (dict(agent="other"),dict(point="PVZ-182"),dict(profile="Profile2"),
                        dict(db=str(self.root/"camera.sqlite")),dict(stateRoot=str(self.root.parent))):
            with self.assertRaises(Rejected):
                self.host(**changes)
        with self.assertRaises(Rejected):
            self.host(wrong)
        self.config.write_text(json.dumps(self.settings | {"origin":wrong}))
        with self.assertRaises(Rejected):
            native_host.open_config(self.config, wrong)
        edge = self.host()
        for method, args in [(edge.apply_file,(None,)),(edge.apply_prices,("x",()))]:
            with self.assertRaisesRegex(Rejected,"edge_test_scope_required"):
                method(*args)
        self.index.write_text('{"profile":{"info_cache":{"Default":{},"Profile 2":{}}}}')
        with self.assertRaises(Rejected):
            self.host()

    def test_registered_catch_up_boundary_and_stop(self):
        self.prepare()
        edge = registered.open_registered("collect", site.ORIGIN)
        edge.commit(replace(live_batch(), scope=site.SCOPE))
        profile = load_profile(FIX/"profile-v1.json")
        self.assertEqual(edge.build_due(profile, now=datetime(2026,12,20,21,4,59,tzinfo=timezone.utc)), [])
        due = edge.build_due(profile, now=datetime(2026,12,20,21,5,tzinfo=timezone.utc))
        self.assertTrue(any(r["status"] == "queued" for r in due))
        self.assertEqual(registered.run("catch-up"), {"queued": 0})
        from scheduler_runner import runner
        args = SimpleNamespace(user="operator", task="RegisteredEdgeCatchUp", detailed_logs=False, current_time=None)
        with patch.object(runner, "parse_arguments", return_value=args), \
                patch.object(runner, "configure_logger"), patch.object(runner, "run_subprocess") as launch:
            with self.assertRaises(SystemExit) as result:
                runner.main()
            self.assertEqual(result.exception.code, 0)
            self.assertEqual(launch.call_args.kwargs["args"], ["registered","catch-up"])
        (self.exe.parent/"HOST_STOP").touch()
        with self.assertRaises(Rejected):
            registered.run("catch-up")

    def test_revoke_after_claim_keeps_pending(self):
        from ...agent.storage.shared_sqlite import SharedSQLiteStore
        self.prepare()
        self.install(broker="true")
        (self.root/"lab-agent-a.edge_capture_diagnostics-v1.secret").write_text("synthetic")
        (self.root/"lab-agent-a.edge_capture_diagnostics-v1.secret").chmod(0o600)
        self.host().commit(replace(live_batch(), scope=site.SCOPE))
        registered.run("catch-up")
        claim = SharedSQLiteStore.claim

        def revoke(store, *args, **kwargs):
            result = claim(store, *args, **kwargs)
            self.doc["state"] = "revoked"
            self.install(broker="true")
            return result

        with patch.object(SharedSQLiteStore, "claim", revoke), patch("pika.BlockingConnection") as broker:
            self.assertEqual(registered.run("send", confirm=True)["pending"], 1)
            broker.assert_not_called()
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT DISTINCT state FROM outbox").fetchall(), [("pending",)])
