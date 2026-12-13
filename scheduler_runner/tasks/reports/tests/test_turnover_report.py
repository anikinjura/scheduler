import importlib
import io
import json
import sys
import tempfile
import types
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from scheduler_runner.tasks.reports import turnover_report, turnover_upload
from scheduler_runner.tasks.reports.turnover_report import (
    TurnoverScopeError,
    TurnoverScopeSkip,
    collect_in_edge,
    collect_turnover,
    giveout_page_url,
)
from scheduler_runner.tasks.reports.turnover_upload import build_turnover_rows

DAY = date(2026, 12, 10)
PVZ = "НОВОЧЕБОКСАРСК_115"


def posting(posting_id):
    return {
        "postingId": posting_id,
        "postingNumber": f"ii{posting_id}",
        "moment": "2026-12-10T16:25:30.325183+00:00",
        "exemplars": [
            {"exemplarId": posting_id * 10 + i, "exemplarName": "Чай", "isReturned": False}
            for i in (1, 2)
        ],
    }


def article(posting_id, price):
    return {
        "article": {
            "id": posting_id,
            "destinationPlaceName": PVZ,
            "articleType": "ArticlePosting",
            "currencyCode": "RUB",
            "priceInCurrency": price,
            "exemplarCount": 2,
            "paymentAmount": 999,
        }
    }


def giveout_pages(total):
    rows = [posting(i) for i in range(1, total + 1)]
    pages = {}
    for offset in range(0, total, 50):
        body = {"entries": rows[offset:offset + 50], "totalCount": total}
        pages[offset] = {"logV2": body} if offset % 100 == 0 else body
    return pages


class TurnoverTest(unittest.TestCase):
    def test_pagination_envelopes_and_deduplication(self):
        pages = {
            0: {"logV2": {"entries": [posting(i) for i in range(1, 51)], "totalCount": 52}},
            50: {"entries": [posting(50), posting(51)], "totalCount": 52},
        }
        offsets = []

        def load_page(offset):
            offsets.append(offset)
            return pages[offset]

        report = collect_turnover(DAY, PVZ, load_page, lambda row: article(int(row["posting_id"]), 209.61))
        self.assertEqual(offsets, [0, 50])
        self.assertEqual(report["status"], "complete")
        self.assertEqual(report["duplicate_rows"], 1)
        self.assertEqual(report["amount_kopecks"], 51 * 20961)

    def test_full_pagination_505_postings_and_exact_total(self):
        pages = giveout_pages(505)
        calls, reads = [], []

        def load_page(offset):
            body = pages[offset].get("logV2", pages[offset])
            calls.append((offset, len(body["entries"])))
            return pages[offset]

        def load_article(row):
            reads.append(row["posting_id"])
            price = Decimal("1.00") + Decimal(row["posting_id"]) / 100
            return article(int(row["posting_id"]), price)

        report = collect_turnover(DAY, PVZ, load_page, load_article)

        self.assertEqual([offset for offset, _ in calls], list(range(0, 505, 50)))
        self.assertEqual(calls[-1], (500, 5))
        self.assertEqual(len(reads), 505)
        self.assertEqual(report["status"], "complete")
        self.assertEqual(report["reported_rows"], 505)
        self.assertEqual(report["unique_postings"], 505)
        self.assertEqual(report["duplicate_rows"], 0)
        self.assertEqual([int(row["posting_id"]) for row in report["details"]], list(range(1, 506)))
        self.assertEqual(report["amount_kopecks"], 178265)
        self.assertTrue(all(row["amount_kopecks"] == 100 + int(row["posting_id"]) for row in report["details"]))

    def test_changed_total_count_is_rejected_before_article_reads(self):
        pages = giveout_pages(505)
        pages[50]["totalCount"] = 504
        offsets, reads = [], []

        def load_page(offset):
            offsets.append(offset)
            return pages[offset]

        with self.assertRaisesRegex(ValueError, "changed or is incomplete"):
            collect_turnover(DAY, PVZ, load_page, lambda row: reads.append(row))
        self.assertEqual(offsets, [0, 50])
        self.assertEqual(reads, [])

    def test_short_intermediate_page_is_rejected_before_article_reads(self):
        pages = giveout_pages(505)
        pages[50]["entries"] = pages[50]["entries"][:49]
        offsets, reads = [], []

        def load_page(offset):
            offsets.append(offset)
            return pages[offset]

        with self.assertRaisesRegex(ValueError, "changed or is incomplete"):
            collect_turnover(DAY, PVZ, load_page, lambda row: reads.append(row))
        self.assertEqual(offsets, [0, 50])
        self.assertEqual(reads, [])

    def test_repeated_whole_page_is_rejected_before_article_reads(self):
        scenarios = {
            "adjacent": (
                {
                    0: {"logV2": {"entries": [posting(i) for i in range(1, 51)], "totalCount": 120}},
                    50: {"entries": [posting(i) for i in range(1, 51)], "totalCount": 120},
                    100: {"entries": [posting(i) for i in range(51, 71)], "totalCount": 120},
                },
                [0, 50],
            ),
            "non_adjacent": (
                {
                    0: {"logV2": {"entries": [posting(i) for i in range(1, 51)], "totalCount": 170}},
                    50: {"entries": [posting(i) for i in range(51, 101)], "totalCount": 170},
                    100: {"entries": [posting(i) for i in range(1, 51)], "totalCount": 170},
                    150: {"entries": [posting(i) for i in range(101, 121)], "totalCount": 170},
                },
                [0, 50, 100],
            ),
        }
        for name, (pages, expected_offsets) in scenarios.items():
            with self.subTest(name):
                offsets, reads = [], []

                def load_page(offset):
                    offsets.append(offset)
                    return pages[offset]

                with self.assertRaisesRegex(ValueError, "repeated"):
                    collect_turnover(DAY, PVZ, load_page, lambda row: reads.append(row))
                self.assertEqual(offsets, expected_offsets)
                self.assertEqual(reads, [])

    def test_non_scalar_posting_id_raises_value_error_before_article_reads(self):
        for bad_id in ([], {}):
            for placement in ("first_page", "later_page"):
                with self.subTest(posting_id=bad_id, placement=placement):
                    bad_row = posting(100)
                    bad_row["postingId"] = bad_id
                    pages = {}
                    if placement == "first_page":
                        pages[0] = {"logV2": {"entries": [posting(1), bad_row], "totalCount": 2}}
                    else:
                        pages[0] = {
                            "logV2": {"entries": [posting(i) for i in range(1, 51)], "totalCount": 100}
                        }
                        pages[50] = {
                            "entries": [posting(i) for i in range(51, 100)] + [bad_row],
                            "totalCount": 100,
                        }
                    offsets, reads = [], []

                    def load_page(offset):
                        offsets.append(offset)
                        return pages[offset]

                    with self.assertRaisesRegex(ValueError, "missing postingId or postingNumber"):
                        collect_turnover(DAY, PVZ, load_page, lambda row: reads.append(row))
                    self.assertEqual(reads, [])

    def test_missing_price_and_explicit_zero(self):
        report = collect_turnover(
            DAY, PVZ,
            lambda _: {"entries": [posting(1), posting(2)], "totalCount": 2},
            lambda row: article(int(row["posting_id"]), 0 if row["posting_id"] == "1" else None),
        )
        self.assertEqual(report["status"], "partial")
        self.assertEqual(report["priced_postings"], 1)
        self.assertEqual(report["details"][0]["amount_kopecks"], 0)
        self.assertIn("error", report["details"][1])

    def test_unified_detail_rows_count_posting_value_once(self):
        report = collect_turnover(
            DAY, PVZ,
            lambda _: {"entries": [posting(1), posting(2)], "totalCount": 2},
            lambda row: article(int(row["posting_id"]), 240 if row["posting_id"] == "1" else None),
        )
        rows = build_turnover_rows(report)
        self.assertEqual(list(rows), ["Оборот_детали", "Оборот"])
        self.assertEqual(len(rows["Оборот_детали"]), 4)
        self.assertEqual(rows["Оборот_детали"][0]["ID экземпляра"], "11")
        self.assertEqual(rows["Оборот_детали"][0]["Наименование товара"], "Чай")
        self.assertEqual(rows["Оборот_детали"][0]["Оценочная стоимость, ₽"], 240)
        self.assertEqual(rows["Оборот_детали"][1]["Оценочная стоимость, ₽"], 240)
        self.assertEqual([r["Вклад в оборот, ₽"] for r in rows["Оборот_детали"]], [240, 0, "", ""])
        self.assertEqual(rows["Оборот_детали"][0]["Время выдачи, МСК"], "10.12.2026 19:25:30")
        self.assertEqual(rows["Оборот"][0]["Оценочная стоимость выдач, ₽"], 240)
        self.assertEqual(rows["Оборот"][0]["Статус полноты"], "Частично")

    def test_missing_exemplars_keeps_one_posting_row(self):
        report = collect_turnover(
            DAY, PVZ,
            lambda _: {"entries": [{**posting(1), "exemplars": []}], "totalCount": 1},
            lambda row: article(int(row["posting_id"]), 10),
        )
        rows = build_turnover_rows(report)["Оборот_детали"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["ID экземпляра"], "НЕТ")
        self.assertEqual(rows[0]["Вклад в оборот, ₽"], 10)

    def test_page_url_and_incomplete_list(self):
        query = parse_qs(urlsplit(giveout_page_url(DAY, 50)).query)
        self.assertEqual(json.loads(query["pagination"][0]), {"page": 2, "rowsPerPage": 50})
        self.assertEqual(json.loads(query["filter"][0])["operationTypes"], ["GiveoutAll"])
        with self.assertRaisesRegex(ValueError, "Unexpected number"):
            collect_turnover(DAY, PVZ, lambda _: {"entries": [], "totalCount": 1}, self.fail)


class TurnoverCliScopeTest(unittest.TestCase):
    RESULT = {
        "date": DAY.isoformat(),
        "pvz": PVZ,
        "status": "complete",
        "reported_rows": 1,
        "unique_postings": 1,
        "duplicate_rows": 0,
        "priced_postings": 1,
        "amount_kopecks": 100,
        "details": [],
    }

    def run_cli(self, argv, *, configured, env_mode):
        calls = []

        def fake_collect(day, pvz, *, close_edge=False):
            calls.append((day, pvz, close_edge))
            return dict(self.RESULT)

        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.object(turnover_report, "resolve_local_environment", return_value=(configured, env_mode)), \
                patch.object(turnover_report, "collect_in_edge", side_effect=fake_collect), \
                patch.object(sys, "argv", ["turnover_report.py", *argv]), \
                redirect_stdout(stdout), redirect_stderr(stderr):
            try:
                code = turnover_report.main()
            except SystemExit as exc:
                code = exc.code
        return code, calls, stdout.getvalue(), stderr.getvalue()

    def test_unlisted_pvz_skips_before_output_collision(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "report.json"
            output.write_text("existing", encoding="utf-8")
            code, calls, _, stderr = self.run_cli(
                ["--date", DAY.isoformat(), "--pvz", "ЧЕБОКСАРЫ_144", "--output", str(output)],
                configured="ЧЕБОКСАРЫ_144",
                env_mode="production",
            )
            self.assertEqual(code, 0)
            self.assertEqual(output.read_text(encoding="utf-8"), "existing")
        self.assertEqual(calls, [])
        self.assertIn("GIVEOUT_CARD_ENRICHMENT_ALLOWLIST", stderr)
        self.assertIn("пропущен", stderr)

    def test_absent_configured_pvz_skips_with_diagnostic(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "report.json"
            code, calls, _, stderr = self.run_cli(
                ["--date", DAY.isoformat(), "--output", str(output)],
                configured="",
                env_mode="production",
            )
            self.assertFalse(output.exists())
        self.assertEqual(code, 0)
        self.assertEqual(calls, [])
        self.assertIn("PVZ_ID", stderr)

    def test_configured_allowlisted_pvz_collects_by_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "report.json"
            code, calls, _, stderr = self.run_cli(
                ["--date", DAY.isoformat(), "--output", str(output)],
                configured=PVZ,
                env_mode="production",
            )
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(output.read_text(encoding="utf-8")), self.RESULT)
        self.assertEqual(calls, [(DAY, PVZ, False)])
        self.assertNotIn("SKIP", stderr)

    def test_test_env_may_target_different_allowlisted_pvz(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "report.json"
            code, calls, _, _ = self.run_cli(
                ["--date", DAY.isoformat(), "--pvz", PVZ, "--output", str(output)],
                configured="ЧЕБОКСАРЫ_144",
                env_mode="test",
            )
        self.assertEqual(code, 0)
        self.assertEqual(calls, [(DAY, PVZ, False)])

    def test_production_explicit_pvz_mismatch_is_parser_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "report.json"
            code, calls, _, stderr = self.run_cli(
                ["--date", DAY.isoformat(), "--pvz", PVZ, "--output", str(output)],
                configured="ЧЕБОКСАРЫ_144",
                env_mode="production",
            )
            self.assertFalse(output.exists())
        self.assertEqual(code, 2)
        self.assertEqual(calls, [])
        self.assertIn("не совпадает", stderr)
        self.assertIn("production", stderr)

    def test_collect_in_edge_guards_direct_calls(self):
        with patch.object(turnover_report, "resolve_local_environment", return_value=("ЧЕБОКСАРЫ_144", "test")):
            with self.assertRaises(TurnoverScopeSkip):
                collect_in_edge(DAY, "ДРУГОЙ_1")
        with patch.object(turnover_report, "resolve_local_environment", return_value=("ЧЕБОКСАРЫ_144", "production")):
            with self.assertRaises(TurnoverScopeError):
                collect_in_edge(DAY, PVZ)


class TurnoverScheduleConfigTest(unittest.TestCase):
    MODULE = "scheduler_runner.tasks.reports.config.scripts.turnover_report_config"

    def load_config(self, pvz_id, env_mode):
        """Import the schedule config with synthetic base_config values."""
        fake_base_config = types.ModuleType("config.base_config")
        fake_base_config.PVZ_ID = pvz_id
        fake_base_config.ENV_MODE = env_mode
        previous = sys.modules.get("config.base_config")
        previous_schedule = sys.modules.get(self.MODULE)
        sys.modules["config.base_config"] = fake_base_config
        sys.modules.pop(self.MODULE, None)
        try:
            return importlib.import_module(self.MODULE)
        finally:
            if previous is None:
                sys.modules.pop("config.base_config", None)
            else:
                sys.modules["config.base_config"] = previous
            if previous_schedule is None:
                sys.modules.pop(self.MODULE, None)
            else:
                sys.modules[self.MODULE] = previous_schedule

    def test_allowlisted_production_schedule_has_exact_task(self):
        module = self.load_config(PVZ, "production")
        self.assertEqual(module.SCHEDULE, [{
            "name": "TurnoverReport",
            "module": "scheduler_runner.tasks.reports.turnover_report",
            "args": ["--scheduled", "--close-edge"],
            "schedule": "daily",
            "time": "21:20",
            "user": "operator",
            "timeout": 600,
        }])

    def test_schedule_is_empty_for_other_pvz_or_environment(self):
        for pvz_id, env_mode in (
            ("ЧЕБОКСАРЫ_144", "production"),
            (PVZ, "test"),
            (PVZ, "development"),
        ):
            with self.subTest(pvz_id=pvz_id, env_mode=env_mode):
                self.assertEqual(self.load_config(pvz_id, env_mode).SCHEDULE, [])

    def test_is_schedule_enabled_normalizes_whitespace_and_case(self):
        module = self.load_config(PVZ, "production")
        self.assertTrue(module.is_schedule_enabled(f"  {PVZ}  ", " Production "))
        self.assertFalse(module.is_schedule_enabled("ЧЕБОКСАРЫ_144", "production"))
        self.assertFalse(module.is_schedule_enabled(PVZ, "test"))


class TurnoverScheduledModeTest(unittest.TestCase):
    COMPLETE = dict(TurnoverCliScopeTest.RESULT)
    PARTIAL = {**TurnoverCliScopeTest.RESULT, "status": "partial", "priced_postings": 0}

    def run_cli(self, argv, *, reports_dir, result, configured=PVZ, env_mode="production"):
        calls, uploads = [], []

        def fake_collect(day, pvz, *, close_edge=False):
            calls.append((day, pvz, close_edge))
            return dict(result)

        def fake_upload(report):
            # Capture which snapshots already exist at upload time.
            uploads.append((dict(report), sorted(path.name for path in reports_dir.glob("*.json"))))

        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.object(turnover_report, "resolve_local_environment", return_value=(configured, env_mode)), \
                patch.object(turnover_report, "collect_in_edge", side_effect=fake_collect), \
                patch.object(turnover_report, "scheduled_reports_dir", return_value=reports_dir), \
                patch.object(turnover_upload, "upload_turnover", side_effect=fake_upload), \
                patch.object(sys, "argv", ["turnover_report.py", *argv]), \
                redirect_stdout(stdout), redirect_stderr(stderr):
            try:
                code = turnover_report.main()
            except SystemExit as exc:
                code = exc.code
        return code, calls, uploads, stdout.getvalue(), stderr.getvalue()

    def test_scheduled_complete_retains_json_before_upload(self):
        with tempfile.TemporaryDirectory() as tmp:
            reports_dir = Path(tmp)
            code, calls, uploads, _, _ = self.run_cli(
                ["--scheduled", "--close-edge", "--date", DAY.isoformat()],
                reports_dir=reports_dir,
                result=self.COMPLETE,
            )
            files = sorted(reports_dir.glob("*.json"))
            self.assertEqual(code, 0)
            self.assertEqual(calls, [(DAY, PVZ, True)])
            self.assertEqual(len(files), 1)
            self.assertEqual(json.loads(files[0].read_text(encoding="utf-8")), self.COMPLETE)
        self.assertEqual(len(uploads), 1)
        self.assertEqual(uploads[0][0], self.COMPLETE)
        self.assertEqual(uploads[0][1], [files[0].name])

    def test_scheduled_partial_retains_json_without_upload(self):
        with tempfile.TemporaryDirectory() as tmp:
            reports_dir = Path(tmp)
            code, calls, uploads, _, stderr = self.run_cli(
                ["--scheduled", "--close-edge", "--date", DAY.isoformat()],
                reports_dir=reports_dir,
                result=self.PARTIAL,
            )
            files = sorted(reports_dir.glob("*.json"))
            self.assertEqual(code, 2)
            self.assertEqual(calls, [(DAY, PVZ, True)])
            self.assertEqual(uploads, [])
            self.assertEqual(len(files), 1)
            self.assertEqual(json.loads(files[0].read_text(encoding="utf-8")), self.PARTIAL)
        self.assertIn("Scheduled publication skipped", stderr)

    def test_scheduled_uses_moscow_today_and_configured_pvz(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(turnover_report, "moscow_today", return_value=DAY):
                code, calls, uploads, _, _ = self.run_cli(
                    ["--scheduled", "--close-edge"],
                    reports_dir=Path(tmp),
                    result=self.COMPLETE,
                )
        self.assertEqual(code, 0)
        self.assertEqual(calls, [(DAY, PVZ, True)])
        self.assertEqual(len(uploads), 1)

    def test_scheduled_outside_production_fails_before_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            reports_dir = Path(tmp)
            code, calls, uploads, _, stderr = self.run_cli(
                ["--scheduled", "--close-edge"],
                reports_dir=reports_dir,
                result=self.COMPLETE,
                env_mode="test",
            )
            self.assertEqual(list(reports_dir.iterdir()), [])
        self.assertEqual(code, 2)
        self.assertEqual(calls, [])
        self.assertEqual(uploads, [])
        self.assertIn("production", stderr)

    def test_repeated_scheduled_runs_keep_distinct_snapshots(self):
        with tempfile.TemporaryDirectory() as tmp:
            reports_dir = Path(tmp)
            for _ in range(2):
                code, _, _, _, _ = self.run_cli(
                    ["--scheduled", "--close-edge", "--date", DAY.isoformat()],
                    reports_dir=reports_dir,
                    result=self.COMPLETE,
                )
                self.assertEqual(code, 0)
            files = sorted(path.name for path in reports_dir.glob("*.json"))
        self.assertEqual(len(files), 2)
        self.assertNotEqual(files[0], files[1])

    def test_runner_detailed_logs_flag_is_accepted(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, _, _, _, _ = self.run_cli(
                ["--scheduled", "--close-edge", "--detailed_logs", "--date", DAY.isoformat()],
                reports_dir=Path(tmp),
                result=self.COMPLETE,
            )
        self.assertEqual(code, 0)

    def test_manual_run_still_requires_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, calls, uploads, _, stderr = self.run_cli(
                ["--date", DAY.isoformat()],
                reports_dir=Path(tmp),
                result=self.COMPLETE,
            )
        self.assertEqual(code, 2)
        self.assertEqual(calls, [])
        self.assertEqual(uploads, [])
        self.assertIn("--output", stderr)

    def test_manual_upload_still_publishes_partial_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "manual.json"
            code, calls, uploads, _, _ = self.run_cli(
                ["--date", DAY.isoformat(), "--output", str(output), "--upload"],
                reports_dir=Path(tmp),
                result=self.PARTIAL,
            )
            self.assertEqual(json.loads(output.read_text(encoding="utf-8")), self.PARTIAL)
        self.assertEqual(code, 2)
        self.assertEqual(calls, [(DAY, PVZ, False)])
        self.assertEqual(len(uploads), 1)
        self.assertEqual(uploads[0][0], self.PARTIAL)
