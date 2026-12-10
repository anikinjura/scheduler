import json
import unittest
from datetime import date
from urllib.parse import parse_qs, urlsplit

from scheduler_runner.tasks.reports.turnover_report import collect_turnover, giveout_page_url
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

    def test_sheet_rows_keep_exemplars_separate_from_posting_value(self):
        report = collect_turnover(
            DAY, PVZ,
            lambda _: {"entries": [posting(1), posting(2)], "totalCount": 2},
            lambda row: article(int(row["posting_id"]), 240 if row["posting_id"] == "1" else None),
        )
        rows = build_turnover_rows(report)
        self.assertEqual(list(rows), ["Оборот_детали", "Товары_выдачи", "Оборот"])
        self.assertEqual(len(rows["Товары_выдачи"]), 4)
        self.assertEqual(rows["Товары_выдачи"][0]["ID экземпляра"], "11")
        self.assertEqual(rows["Оборот_детали"][0]["Время выдачи, МСК"], "10.12.2026 19:25:30")
        self.assertEqual(rows["Оборот_детали"][1]["Оценочная стоимость, ₽"], "")
        self.assertEqual(rows["Оборот"][0]["Оценочная стоимость выдач, ₽"], 240)
        self.assertEqual(rows["Оборот"][0]["Статус полноты"], "Частично")

    def test_page_url_and_incomplete_list(self):
        query = parse_qs(urlsplit(giveout_page_url(DAY, 50)).query)
        self.assertEqual(json.loads(query["pagination"][0]), {"page": 2, "rowsPerPage": 50})
        self.assertEqual(json.loads(query["filter"][0])["operationTypes"], ["GiveoutAll"])
        with self.assertRaisesRegex(ValueError, "Unexpected number"):
            collect_turnover(DAY, PVZ, lambda _: {"entries": [], "totalCount": 1}, self.fail)
