"""Collect the estimated value of Ozon PVZ giveouts and optionally upload it."""

import argparse
import json
import sys
import uuid
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode, urlsplit

from .turnover_upload import MOSCOW

OZON = "https://turbo-pvz.ozon.ru"
GIVEOUT_API = "/api2/reports/give_out/logV2"
ARTICLE_API = "/api2/article-tracking/Entity/full-info"
PAGE_SIZE = 50

# Rollout gate for full giveout card enrichment (one article request per posting).
# Add a PVZ here only after its card data has been verified. This is the single
# place that enables the collector for a PVZ; the list starts with one entry.
GIVEOUT_CARD_ENRICHMENT_ALLOWLIST = frozenset({
    "НОВОЧЕБОКСАРСК_115",
})


class TurnoverScopeError(ValueError):
    """The requested PVZ is inconsistent with the local environment."""


class TurnoverScopeSkip(Exception):
    """Full card enrichment is not enabled for the requested PVZ yet."""


def resolve_local_environment():
    """Read PVZ_ID and ENV_MODE from config.base_config lazily.

    The import stays inside this function so the CLI can parse arguments before
    touching the machine-specific config file.
    """
    from config.base_config import ENV_MODE, PVZ_ID

    return str(PVZ_ID).strip(), str(ENV_MODE).strip().lower()


def resolve_target_pvz(requested_pvz, env_mode, configured_pvz):
    """Validate the collection target before any side effect.

    In production the target must equal the locally configured PVZ_ID. In test
    mode another explicitly allowlisted PVZ is allowed. A missing or unlisted
    target raises TurnoverScopeSkip so callers exit cleanly without collecting.
    """
    configured = str(configured_pvz or "").strip()
    target = configured if requested_pvz is None else str(requested_pvz).strip()
    mode = str(env_mode or "").strip().lower()

    if mode not in ("production", "test"):
        raise TurnoverScopeError(
            f"ENV_MODE должен быть 'production' или 'test', получено: {mode or 'пусто'}"
        )
    if not target:
        raise TurnoverScopeSkip(
            "PVZ_ID не задан в конфигурации и --pvz не передан; сбор отчёта пропущен. "
            "Укажите PVZ_ID в pvz_config.ini или передайте --pvz."
        )
    if mode == "production" and target != configured:
        raise TurnoverScopeError(
            f"PVZ '{target}' не совпадает с PVZ_ID '{configured or 'не задан'}' в production; "
            "передайте --pvz без изменений или исправьте pvz_config.ini."
        )
    if target not in GIVEOUT_CARD_ENRICHMENT_ALLOWLIST:
        raise TurnoverScopeSkip(
            f"PVZ '{target}' не включён в GIVEOUT_CARD_ENRICHMENT_ALLOWLIST "
            f"(ENV_MODE={mode}); сбор отчёта пропущен. "
            "Добавьте ПВЗ в этот список в scheduler_runner/tasks/reports/turnover_report.py "
            "после проверки обогащения карточек."
        )
    return target


def giveout_page_url(day, offset):
    filters = {
        "startDate": f"{day}T00:00+03:00",
        "endDate": f"{day}T23:59+03:00",
        "operationTypes": ["GiveoutAll"],
    }
    pagination = {"page": offset // PAGE_SIZE + 1, "rowsPerPage": PAGE_SIZE}
    query = urlencode({"filter": json.dumps(filters), "pagination": json.dumps(pagination)})
    return f"{OZON}/reports/giveout?{query}"


def parse_giveout_page(payload):
    data = payload.get("logV2", payload) if isinstance(payload, dict) else None
    if not isinstance(data, dict):
        raise ValueError("Invalid giveout response")
    entries, total = data.get("entries"), data.get("totalCount")
    if type(total) is not int or total < 0 or not isinstance(entries, list):
        raise ValueError("Invalid giveout entries or totalCount")
    return entries, total


def article_amount_kopecks(payload, posting_id, pvz):
    article = payload.get("article") if isinstance(payload, dict) else None
    if not isinstance(article, dict) or str(article.get("id")) != posting_id:
        raise ValueError("Article ID does not match postingId")
    if article.get("articleType") != "ArticlePosting":
        raise ValueError("Article is not an ArticlePosting")
    if article.get("destinationPlaceName") != pvz:
        raise ValueError("Article destination does not match the requested PVZ")
    if article.get("currencyCode") != "RUB":
        raise ValueError("Article currency is not RUB")
    price = article.get("priceInCurrency")
    if type(price) not in (int, float, Decimal):
        raise ValueError("Estimated value is missing or is not a number")
    price = Decimal(str(price))
    if not price.is_finite() or price < 0:
        raise ValueError("Invalid estimated value")
    kopecks = price * 100
    if kopecks != kopecks.to_integral_value():
        raise ValueError("Estimated value has fractional kopecks")
    return int(kopecks)


def page_posting_ids(page):
    return tuple(entry.get("postingId") if isinstance(entry, dict) else None for entry in page)


def collect_turnover(day, pvz, load_page, load_article):
    entries, total = parse_giveout_page(load_page(0))
    if len(entries) != min(total, PAGE_SIZE):
        raise ValueError("Unexpected number of rows on the first giveout page")
    seen_pages = [page_posting_ids(entries)]

    for offset in range(PAGE_SIZE, total, PAGE_SIZE):
        page, page_total = parse_giveout_page(load_page(offset))
        if page_total != total or len(page) != min(PAGE_SIZE, total - offset):
            raise ValueError(f"Giveout list changed or is incomplete at skip={offset}")
        page_ids = page_posting_ids(page)
        if page and page_ids in seen_pages:
            raise ValueError(f"Giveout page is repeated at skip={offset}")
        seen_pages.append(page_ids)
        entries.extend(page)

    postings = {}
    for entry in entries:
        posting_id = entry.get("postingId") if isinstance(entry, dict) else None
        number = entry.get("postingNumber") if isinstance(entry, dict) else None
        if type(posting_id) is not int or posting_id <= 0 or not isinstance(number, str) or not number.strip():
            raise ValueError("Giveout row is missing postingId or postingNumber")
        exemplars = entry.get("exemplars")
        if not isinstance(exemplars, list):
            raise ValueError(f"Giveout row has no exemplars array for posting {posting_id}")
        existing = postings.setdefault(str(posting_id), entry)
        if existing["postingNumber"] != number:
            raise ValueError("Conflicting posting numbers for the same postingId")

    details = []
    for posting_id, entry in postings.items():
        exemplars = []
        for exemplar in entry["exemplars"]:
            exemplar_id = exemplar.get("exemplarId") if isinstance(exemplar, dict) else None
            if type(exemplar_id) is not int or exemplar_id <= 0:
                raise ValueError(f"Invalid exemplarId for posting {posting_id}")
            name, returned = exemplar.get("exemplarName"), exemplar.get("isReturned")
            if not isinstance(name, str) or type(returned) is not bool:
                raise ValueError(f"Invalid exemplar details for posting {posting_id}")
            exemplars.append({"id": str(exemplar_id), "name": name, "is_returned": returned})
        row = {
            "posting_id": posting_id,
            "posting_number": entry["postingNumber"],
            "giveout_moment": entry.get("moment"),
            "exemplars": exemplars,
        }
        try:
            row["amount_kopecks"] = article_amount_kopecks(load_article(row), posting_id, pvz)
        except ValueError as exc:
            row["error"] = str(exc)
        details.append(row)

    amounts = [row["amount_kopecks"] for row in details if "amount_kopecks" in row]
    return {
        "date": day.isoformat(),
        "pvz": pvz,
        "reported_rows": total,
        "unique_postings": len(details),
        "duplicate_rows": total - len(details),
        "priced_postings": len(amounts),
        "status": "complete" if len(amounts) == len(details) else "partial",
        "amount_kopecks": sum(amounts),
        "details": details,
    }


def collect_in_edge(day, pvz, *, close_edge=False):
    configured_pvz, env_mode = resolve_local_environment()
    pvz = resolve_target_pvz(pvz, env_mode, configured_pvz)

    from copy import deepcopy

    from scheduler_runner.utils.parser.configs.base_configs.ozon_report_config import OZON_BASE_CONFIG
    from scheduler_runner.utils.parser.core.api_response_capture import ApiCaptureError, ApiResponseNotFound
    from scheduler_runner.utils.parser.implementations.multi_step_ozon_parser import MultiStepOzonParser

    config = deepcopy(OZON_BASE_CONFIG)
    config["DATA_SOURCE_MODE"] = "api"
    config["HEADLESS"] = False
    config["browser_config"]["headless"] = False
    config["FORCE_TERMINATE_BROWSER_PROCESSES"] = close_edge
    parser = MultiStepOzonParser(config, args=[])

    def open_page(url):
        parser.driver.get(url)
        if "/login" in parser.driver.current_url:
            raise RuntimeError("AUTH_REQUIRED: sign in to Turbo PVZ in Edge")

    def load_page(offset):
        open_page(giveout_page_url(day, offset))
        active_pvz = parser._current_pvz_from_api() or parser.get_current_pvz()
        if active_pvz != pvz:
            page = urlsplit(parser.driver.current_url)
            raise RuntimeError(
                f"Expected PVZ {pvz}; selected PVZ: {active_pvz or 'unknown'} "
                f"on {page.netloc}{page.path}, title: {parser.driver.title}"
            )
        return parser.api_capture.wait_for(
            parser.driver,
            GIVEOUT_API,
            {
                "startDate": f"{day}T00:00+03:00",
                "endDate": f"{day}T23:59+03:00",
                "operationTypes": "GiveoutAll",
                "take": str(PAGE_SIZE),
                "skip": str(offset),
            },
        )

    def load_article(row):
        query = urlencode({"filter": json.dumps({"search": row["posting_id"]})})
        url = f"{OZON}/search?{query}"
        request = {"entityId": row["posting_id"], "entitySubType": "ArticlePosting", "entityType": "Article"}
        try:
            open_page(url)
            try:
                return parser.api_capture.wait_for(parser.driver, ARTICLE_API, request)
            except ApiResponseNotFound:
                parser.logger.info("Retrying article lookup for posting %s", row["posting_id"])
                open_page(url)
                return parser.api_capture.wait_for(parser.driver, ARTICLE_API, request)
        except ApiCaptureError as exc:
            raise ValueError(str(exc)) from exc

    try:
        if not parser.setup_browser() or parser.api_capture is None:
            raise RuntimeError("Could not start Edge with API response capture")
        return collect_turnover(day, pvz, load_page, load_article)
    finally:
        parser.close_browser()


def moscow_today(now=None):
    """Return the Moscow date at invocation (used as the scheduled default)."""
    return (now or datetime.now(MOSCOW)).astimezone(MOSCOW).date()


def scheduled_reports_dir():
    """Project reports directory that receives retained per-run JSON snapshots."""
    from config.base_config import PATH_CONFIG

    return Path(PATH_CONFIG["REPORTS_ROOT"])


def scheduled_report_path(day, pvz, now=None):
    """Build a unique path for a scheduled run.

    Repeated runs must never overwrite a previous snapshot: the name combines
    the report date, the invocation time and a random suffix, so the local JSON
    is always retained even after a successful upload.
    """
    created = (now or datetime.now(MOSCOW)).astimezone(MOSCOW)
    stamp = created.strftime("%Y%m%dT%H%M%S_%f")
    safe_pvz = "".join(ch if ch.isalnum() or ch in "_-" else "_" for ch in str(pvz or ""))
    return scheduled_reports_dir() / f"turnover_{safe_pvz}_{day.isoformat()}_{stamp}_{uuid.uuid4().hex}.json"


def write_report(result, output):
    """Persist the report before any upload; the file is never removed afterwards."""
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--date", type=date.fromisoformat, default=None,
                     help="Report date (defaults to the current Moscow date at invocation)")
    cli.add_argument("--pvz", default=None, help="PVZ for collection (defaults to configured PVZ_ID)")
    cli.add_argument("--output", type=Path, default=None,
                     help="Manual run: new JSON file path (required without --scheduled)")
    cli.add_argument("--close-edge", action="store_true", help="Close running Edge before taking the profile snapshot")
    cli.add_argument("--upload", action="store_true", help="Upsert the report into its Google Sheets tabs")
    cli.add_argument("--scheduled", action="store_true",
                     help="Scheduler mode: retain a local snapshot and publish only complete reports")
    # The runner appends --detailed_logs to every task when it is started with
    # that flag; accept it here so an inherited runner flag cannot break the run.
    cli.add_argument("--detailed_logs", action="store_true", help=argparse.SUPPRESS)
    args = cli.parse_args()

    configured_pvz, env_mode = resolve_local_environment()

    # Gate before creating any output or starting Edge: scheduled publication is
    # production-only, so test/development runs cannot write a report to sheets.
    if args.scheduled and env_mode != "production":
        cli.error(f"--scheduled публикует отчёт только в production; ENV_MODE={env_mode}")

    if not args.scheduled and args.output is None:
        cli.error("--output обязателен без --scheduled")
    if args.scheduled and args.output is not None:
        cli.error("--output не используется с --scheduled: отчёт сохраняется автоматически")

    try:
        pvz = resolve_target_pvz(args.pvz, env_mode, configured_pvz)
    except TurnoverScopeError as exc:
        cli.error(str(exc))
    except TurnoverScopeSkip as exc:
        print(f"SKIP: {exc}", file=sys.stderr)
        return 0

    day = args.date or moscow_today()
    if args.scheduled:
        output = scheduled_report_path(day, pvz)
    else:
        output = args.output
        if output.exists():
            cli.error(f"Output already exists: {output}")

    result = collect_in_edge(day, pvz, close_edge=args.close_edge)
    write_report(result, output)
    print(f"{result['status']}: {result['priced_postings']}/{result['unique_postings']} postings, "
          f"{result['amount_kopecks']} kopecks")

    if args.scheduled:
        if result["status"] == "complete":
            from .turnover_upload import upload_turnover

            upload_turnover(result)
        else:
            # Publishing a partial report would overwrite a good summary row with
            # incomplete totals; keep the JSON for diagnostics and exit with 2.
            print(f"Scheduled publication skipped: report is {result['status']}; JSON retained at {output}",
                  file=sys.stderr)
    elif args.upload:
        from .turnover_upload import upload_turnover

        upload_turnover(result)
    return 0 if result["status"] == "complete" else 2


if __name__ == "__main__":
    raise SystemExit(main())
