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

from . import manage, pilot115 as site, native_host
from .contract import load_profile
from .ingress import Rejected
from .outgoing import SummaryStore
from .test_ingress import FIX
from .test_store import live_batch


class Pilot115Tests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name).resolve()
        self.root = home / "state"
        self.path = self.root / "edge.sqlite"
        self.ini = home / "pvz_config.ini"
        self.ini.write_text(f"[DEFAULT]\nPVZ_ID={site.LOCAL}\nENV_MODE=production\n", encoding="utf-8")
        manifest = home / "camera.json"
        manifest.write_text(json.dumps(dict(mode="production", localPvz=site.LOCAL,
                                             agentCode=site.SCOPE.agent, pickupPointCode=site.SCOPE.point)))
        data = home / "AppData/Local/Microsoft/Edge/User Data"
        (data / "Default/Local Extension Settings" / site.EXTENSION).mkdir(parents=True)
        self.index = data / "Local State"
        self.index.write_text('{"profile":{"info_cache":{"Default":{}}}}')
        self.config = home / "host.json"
        self.settings = dict(mode="production", db=str(self.path), stateRoot=str(self.root),
                             agent=site.SCOPE.agent, point=site.SCOPE.point, profile=site.SCOPE.profile,
                             origin=site.ORIGIN)
        for mock in (patch.multiple(site, ROOT=self.root, INI=self.ini, SITE=manifest, OPERATOR=home,
                                    SITE_SHA=hashlib.sha256(manifest.read_bytes()).hexdigest()),
                     patch.object(Path, "home", return_value=home),
                     patch.dict("os.environ", PVZ_CONFIG_PATH=str(self.ini))):
            mock.start()
            self.addCleanup(mock.stop)

    def prepare(self):
        site.prepare(self.path, self.root, site.SCOPE, site.ORIGIN)

    def host(self, origin=site.ORIGIN, **changes):
        self.config.write_text(json.dumps(self.settings | changes))
        return native_host.open_config(self.config, origin)

    def test_isolated_chain_native_and_catch_up(self):
        camera = self.root.parent / "camera.sqlite"
        camera.write_bytes(b"untouched")
        argv = ["manage", "--mode", "production", "--db", str(self.path), "--state-root", str(self.root),
                "--agent", site.SCOPE.agent, "--point", site.SCOPE.point, "--profile", site.SCOPE.profile]
        with redirect_stdout(io.StringIO()):
            with patch("sys.argv", argv + ["apply", "archive.json"]):
                self.assertEqual(manage.main(), 2)
            with patch("sys.argv", argv + ["prepare-115", "--origin", site.ORIGIN]):
                self.assertEqual(manage.main(), 0)
        for v in range(1, 6):
            path = self.path if v == 5 else self.root / f"before-v{v+1}.sqlite"
            with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)) as db:
                self.assertEqual(db.execute("pragma user_version").fetchone(), (v,))
                self.assertEqual(db.execute("pragma integrity_check").fetchone(), ("ok",))
                self.assertEqual(db.execute("select point from installation_home").fetchone(), (site.LOCAL,))
        with self.assertRaises(FileExistsError):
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
        for text in (good.replace("production","test"),good.replace("_115","_182"),good+"AGENT_CODE=other"):
            self.ini.write_text(text, encoding="utf-8")
            with self.assertRaises(Rejected):
                self.prepare()
        self.ini.write_text(good, encoding="utf-8")
        with patch.dict("os.environ", PVZ_CONFIG_PATH=str(self.ini.parent/"other.ini")):
            with self.assertRaises(Rejected):
                self.prepare()
        site.SITE.write_bytes(site.SITE.read_bytes()+b" ")
        with self.assertRaises(Rejected):
            self.prepare()
        self.assertFalse(self.root.exists())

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

        ack = submit()
        self.assertEqual((ack["status"], ack["priceInserted"]), ("accepted", 1))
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

    def test_refuse_foreign_host_and_archive(self):
        self.prepare()
        wrong = "chrome-extension://"+"a"*32+"/"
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
