from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from scheduler_runner.tasks.reports import kpi_local

REPO = Path(__file__).resolve().parents[4]
MODULE = "scheduler_runner.tasks.reports.reports_processor"
PROFILE = REPO / "docs/kpi-agent/contracts/profile-v1.json"
FIXTURES = Path(__file__).parent / "fixtures/kpi"


class NativeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.ini = self.root / "pvz_config.ini"
        self.ini.write_text("[DEFAULT]\nPVZ_ID=ПВЗ_01\nENV_MODE=test\n", encoding="utf-8")
        self.db = self.root / "test.sqlite"
        self.fixture = FIXTURES / "legacy-single.json"

    def args(self, profile=PROFILE, include_fixture=True):
        args = ["--kpi-local", "--mode", "single", "--execution_date", "2026-12-20",
                "--kpi-db", str(self.db), "--kpi-state-root", str(self.root),
                "--kpi-agent-code", "LAB-agent", "--kpi-contract", str(profile)]
        if include_fixture:
            args += ["--kpi-fixture", str(self.fixture)]
        return args

    def execute(self, args, guarded=False):
        anchor = ["-m", MODULE] if not guarded else ["-c", """
import importlib.abc, runpy, sys
class Forbidden(importlib.abc.MetaPathFinder):
    def find_spec(self, name, *args):
        if name.startswith(("gspread","google","requests","selenium","config.base_config",
                            "scheduler_runner.utils.parser","scheduler_runner.utils.uploader",
                            "scheduler_runner.tasks.reports.reports_notifications",
                            "scheduler_runner.tasks.reports.reports_upload",
                            "scheduler_runner.tasks.reports.failover_orchestration")):
            raise AssertionError("forbidden import: " + name)
sys.meta_path.insert(0, Forbidden())
def audit(event,args):
    if event.startswith("socket.") or event.startswith("subprocess."):
        raise AssertionError(event)
sys.addaudithook(audit)
sys.argv[0] = sys.argv.pop(1)
runpy.run_module(sys.argv[0], run_name="__main__")
""", MODULE]
        return subprocess.run([sys.executable, *anchor, *args], cwd=REPO, capture_output=True, text=True,
                              env={**os.environ,"PVZ_CONFIG_PATH":str(self.ini),"PYTHONDONTWRITEBYTECODE":"1"})

    def test_native_test_writes_one_fact_and_pending_and_repeats(self):
        initial = self.execute(self.args(), guarded=True)
        self.assertEqual(initial.returncode,0,initial.stderr)
        self.assertEqual(json.loads(initial.stdout)["status"],"recorded")
        repeat = self.execute(self.args())
        self.assertEqual(repeat.returncode,0,repeat.stderr)
        self.assertEqual(json.loads(repeat.stdout)["status"],"unchanged")
        with sqlite3.connect(self.db) as db:
            self.assertEqual(db.execute("SELECT pvz,day,issued,direct,returned FROM facts").fetchall(),
                             [("ПВЗ_01","2026-12-20",0,22,7)])
            self.assertEqual(db.execute("SELECT state FROM outbox").fetchall(),[("pending",)])

    def test_forbidden_args_and_bad_local_config_do_not_create_db(self):
        for extra in (["--pvz","ПВЗ_01"],["--enable_failover_coordination"],
                      ["--date_from","2026-12-20"],["--date_to","2026-12-20"],
                      ["--backfill_days","7"],["--max_missing_dates","7"],["--mode","backfill"],
                      ["--kpi-db","relative.sqlite"]):
            with self.subTest(extra=extra):
                run = self.execute(self.args()+extra, guarded=True)
                self.assertEqual(run.returncode,2,run.stderr)
                self.assertFalse(self.db.exists())
        self.assertEqual(self.execute(self.args(self.root / "missing.json"),guarded=True).returncode,2)
        self.assertEqual(self.execute(self.args(include_fixture=False),guarded=True).returncode,2)
        self.ini.write_text("[DEFAULT]\nPVZ_ID=ПВЗ_01\n",encoding="utf-8")
        self.assertEqual(self.execute(self.args(),guarded=True).returncode,2)
        self.assertFalse(self.db.exists())

    def test_invalid_payload_no_queue_and_sqlite_error_preserves_foreign_file(self):
        self.fixture = self.root / "other.json"
        data = json.loads((FIXTURES / "legacy-single.json").read_text())
        data["location_info"] = "FOREIGN"
        self.fixture.write_text(json.dumps(data))
        run = self.execute(self.args(),guarded=True)
        self.assertEqual(run.returncode,2,run.stderr)
        self.assertFalse(self.db.exists())
        self.fixture = FIXTURES / "legacy-single.json"
        self.db.write_bytes(b"foreign")
        run = self.execute(self.args(),guarded=True)
        self.assertEqual(run.returncode,1,run.stderr)
        self.assertEqual(self.db.read_bytes(),b"foreign")

    def test_second_profile_same_counts_in_fresh_store(self):
        for version, profile in ((1,PROFILE),(2,FIXTURES/"profile-v2.json")):
            self.db = self.root / f"test-{version}.sqlite"
            run = self.execute(self.args(profile),guarded=True)
            self.assertEqual(run.returncode,0,run.stderr)
            with sqlite3.connect(self.db) as db:
                self.assertEqual(db.execute("SELECT issued,direct,returned FROM facts").fetchone(),(0,22,7))
                outer = json.loads(db.execute("SELECT payload FROM outbox").fetchone()[0])
            self.assertEqual(outer["schemaVersion"],version)
            self.assertIn("reportDate" if version == 1 else "businessDate",outer["payload"])

    def test_production_no_fixture_and_stub_dispatch(self):
        from scheduler_runner.tasks.reports import reports_processor
        self.ini.write_text("[DEFAULT]\nPVZ_ID=ПВЗ_01\nENV_MODE=production\nAGENT_CODE=LAB-agent\n",encoding="utf-8")
        parser = reports_processor._argument_parser()
        with patch.dict(os.environ, {"PVZ_CONFIG_PATH":str(self.ini)}), redirect_stdout(io.StringIO()), \
             patch.object(kpi_local,"_production_collect",return_value=json.loads(self.fixture.read_text())) as collect, \
             patch.object(reports_processor,"run_upload_microservice",side_effect=AssertionError), \
             patch.object(reports_processor,"send_notification_microservice",side_effect=AssertionError), \
             patch.object(reports_processor,"get_google_sheets_request_stats",side_effect=AssertionError):
            self.assertEqual(kpi_local.run_local(parser,parser.parse_args(self.args())),2)
            collect.assert_not_called()
            self.assertEqual(kpi_local.run_local(parser,parser.parse_args(self.args(include_fixture=False))),0)
            collect.assert_called_once_with("2026-12-20","ПВЗ_01","legacy")
        with sqlite3.connect(self.db) as db:
            self.assertEqual(db.execute("SELECT state FROM outbox").fetchone(),("pending",))

    def test_existing_mode_and_profile_mismatch_rejected_before_collection(self):
        from scheduler_runner.tasks.reports import reports_processor
        parser = reports_processor._argument_parser()
        self.assertEqual(self.execute(self.args(), guarded=True).returncode,0)
        modified = self.root / "other-profile.json"
        mapping = json.loads(PROFILE.read_text())
        mapping["fields"]["report_date"] = "businessDate"
        modified.write_text(json.dumps(mapping))
        outcome = self.execute(self.args(modified), guarded=True)
        self.assertEqual(outcome.returncode,1)
        self.assertEqual(json.loads(outcome.stdout)["reason"],"storage_failed")
        self.ini.write_text("[DEFAULT]\nPVZ_ID=ПВЗ_01\nENV_MODE=production\nAGENT_CODE=LAB-agent\n",encoding="utf-8")
        with patch.dict(os.environ, {"PVZ_CONFIG_PATH":str(self.ini)}), redirect_stdout(io.StringIO()), \
             patch.object(kpi_local,"_production_collect",side_effect=AssertionError) as collect:
            self.assertEqual(kpi_local.run_local(parser,parser.parse_args(self.args(include_fixture=False))),1)
            collect.assert_not_called()
        with sqlite3.connect(self.db) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM outbox").fetchone(),(1,))

    def test_installation_home_cannot_be_rebound_by_new_local_ini(self):
        self.assertEqual(self.execute(self.args(), guarded=True).returncode,0)
        self.ini.write_text("[DEFAULT]\nPVZ_ID=foreign-point\nENV_MODE=test\nAGENT_CODE=LAB-agent\n",encoding="utf-8")
        refused=self.execute(self.args(),guarded=True)
        self.assertEqual(refused.returncode,1)
        with sqlite3.connect(self.db) as db:
            self.assertEqual(db.execute("SELECT point FROM installation_home").fetchone(),("ПВЗ_01",))
            self.assertEqual(db.execute("SELECT count(*) FROM outbox").fetchone(),(1,))

    def test_unknown_existing_home_is_never_inferred(self):
        self.assertEqual(self.execute(self.args(), guarded=True).returncode,0)
        with sqlite3.connect(self.db) as db:
            db.execute("DROP TABLE installation_home")
        self.assertEqual(self.execute(self.args(),guarded=True).returncode,1)
        with sqlite3.connect(self.db) as db:
            self.assertIsNone(db.execute("SELECT name FROM sqlite_schema WHERE name='installation_home'").fetchone())
            self.assertEqual(db.execute("SELECT count(*) FROM outbox").fetchone(),(1,))

    def test_parser_effective_mode_and_no_raw_save(self):
        from scheduler_runner.utils.parser import parser_invocation as inv
        from types import SimpleNamespace
        for api in ("legacy","new"):
            for mode in ("dom","shadow","api_with_dom_fallback","api"):
                with self.subTest(api=api,mode=mode), patch.object(inv,"MultiStepOzonParser") as ctor:
                    parser = ctor.return_value
                    parser._get_data_source_mode.return_value = mode
                    parser.run_parser.return_value = {"fixture":True}
                    parser.run_job.return_value = SimpleNamespace(success=True,data={"fixture":True})
                    if mode != "api":
                        with self.assertRaisesRegex(ValueError,"kpi_api_only_required"):
                            inv.invoke_parser_for_single_date(execution_date="2026-12-20",parser_api=api,
                                                              local_kpi_only=True)
                        parser.run_parser.assert_not_called()
                        parser.run_job.assert_not_called()
                    else:
                        self.assertEqual(inv.invoke_parser_for_single_date(execution_date="2026-12-20",
                            parser_api=api,local_kpi_only=True),{"fixture":True})
                        logger = ctor.call_args.kwargs["logger"]
                        self.assertTrue(logger.disabled)
                        self.assertFalse(logger.propagate)
                        if api == "legacy":
                            self.assertIs(parser.run_parser.call_args.kwargs["save_to_file"],False)
                        else:
                            self.assertIs(parser.run_job.call_args.kwargs["runtime"].save_to_file,False)


    def test_api_mode_missing_step_extractor_rejected_before_browser(self):
        from copy import deepcopy
        from scheduler_runner.utils.parser import parser_invocation as inv
        config = deepcopy(inv.MULTI_STEP_OZON_CONFIG)
        del config["multi_step_config"]["step_configurations"]["giveout"]["api_extraction"]
        with patch.object(inv, "MultiStepOzonParser") as ctor, patch.object(inv, "MULTI_STEP_OZON_CONFIG", config):
            ctor.return_value._get_data_source_mode.return_value = "api"
            with self.assertRaisesRegex(ValueError, "kpi_api_only_required"):
                inv.invoke_parser_for_single_date(execution_date="2026-12-20", local_kpi_only=True)
            ctor.return_value.run_parser.assert_not_called()
