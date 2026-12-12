import json
import unittest
from datetime import date
from decimal import Decimal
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
