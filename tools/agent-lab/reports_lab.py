"""Offline drills for scheduler reports, delivery, failover and update checks."""
from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import logging
import subprocess
import sys
import types
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

DAY = date(2026, 3, 7)
SITE = "LAB_PVZ_01"
NEIGHBOR = "LAB_PVZ_02"
HELPER = "LAB_HELPER_03"
UTC = timezone.utc


def _blocked(*args, **kwargs):
    raise AssertionError("Unexpected external provider call in offline reports lab")


def _module(name, **attrs):
    result = types.ModuleType(name)
    result.__dict__.update(attrs)
    sys.modules[name] = result
    return result


def _has(name):
    if name in sys.modules:
        return True
    try:
        return importlib.util.find_spec(name) is not None
    except (ModuleNotFoundError, ValueError):
        return False


def add_test_imports():
    """Only fills absent optional SDKs. Every unbound transport fails closed."""
    class RequestException(Exception):
        pass
    class Timeout(RequestException):
        pass
    class ConnectionError(RequestException):
        pass
    if not _has("requests"):
        exceptions = _module("requests.exceptions", RequestException=RequestException,
                             Timeout=Timeout, ConnectionError=ConnectionError)
        _module("requests", exceptions=exceptions, post=_blocked, get=_blocked)
    if not _has("gspread"):
        class APIError(Exception):
            pass
        class WorksheetNotFound(Exception):
            pass
        class CellNotFound(Exception):
            pass
        exceptions = _module("gspread.exceptions", APIError=APIError,
                             WorksheetNotFound=WorksheetNotFound, CellNotFound=CellNotFound)
        _module("gspread", __path__=[], exceptions=exceptions, authorize=_blocked)
        class HTTPClient:
            request = staticmethod(_blocked)
        _module("gspread.http_client", HTTPClient=HTTPClient)
    if not _has("selenium"):
        selenium = _module("selenium", __path__=[])
        selenium.webdriver = _module("selenium.webdriver", __path__=[], Edge=_blocked)
        for group in ("edge", "common", "support"):
            setattr(selenium.webdriver, group, _module(f"selenium.webdriver.{group}", __path__=[]))
        selenium.common = _module("selenium.common", __path__=[])
        _module("selenium.common.exceptions", ElementClickInterceptedException=type(
            "ElementClickInterceptedException", (Exception,), {}))
        _module("selenium.webdriver.edge.options", Options=_blocked)
        _module("selenium.webdriver.common.by", By=types.SimpleNamespace(XPATH="xpath"))
        _module("selenium.webdriver.common.action_chains", ActionChains=_blocked)
        _module("selenium.webdriver.support.ui", WebDriverWait=_blocked, Select=_blocked)
        selenium.webdriver.support.expected_conditions = _module(
            "selenium.webdriver.support.expected_conditions")
    if not _has("google.oauth2.service_account"):
        if not _has("google"):
            _module("google", __path__=[])
        if not _has("google.oauth2"):
            _module("google.oauth2", __path__=[])
        class Credentials:
            from_service_account_file = staticmethod(_blocked)
        _module("google.oauth2.service_account", Credentials=Credentials)


class _Response:
    def __init__(self, value):
        self.payload = value
        self.status_code = 200
        self.text = json.dumps(value, ensure_ascii=False)

    def json(self):
        return self.payload

    def raise_for_status(self):
        return None


def _notification(exit_log, body, provider):
    from scheduler_runner.utils.notifications.interface import send_notification
    import requests

    calls = []

    def rest(method, url, *, data=None, json=None, **_):
        if provider == "vk" and method == "POST" and url.endswith("/messages.getConversations"):
            return _Response({"response": {"count": 0, "items": []}})
        if provider == "telegram" and method == "GET" and url.endswith("/getMe"):
            return _Response({"ok": True, "result": {"id": 1}})
        if provider == "vk" and method == "POST" and url.endswith("/messages.send"):
            msg = data["message"]
            answer = {"response": 1}
        elif provider == "telegram" and method == "POST" and url.endswith("/sendMessage"):
            msg = json["text"]
            answer = {"ok": True, "result": {"message_id": 1}}
        else:
            raise AssertionError("Unexpected notification endpoint")
        calls.append(msg)
        exit_log("reports", "would_send_notification", provider=provider, text=msg)
        return _Response(answer)

    fake = {"NOTIFICATION_PROVIDER": provider, "VK_ACCESS_TOKEN": "fixture",
            "VK_PEER_ID": "1", "TELEGRAM_BOT_TOKEN": "fixture", "TELEGRAM_CHANNEL_ID": "1",
            "TELEGRAM_CHAT_ID": "1", "CHAT_ID": "1", "SEND_RETRY_ATTEMPTS": 1}
    with patch.object(requests, "get", lambda url, **kw: rest("GET", url, **kw)), \
         patch.object(requests, "post", lambda url, **kw: rest("POST", url, **kw)):
        result = send_notification(body, fake)
    assert result.get("success") and len(calls) == 1 and body in calls[0], (
        "notification fixture failed", provider, result)


def _parsed(pvz, day=DAY.isoformat(), count=12):
    return {"execution_date": day, "location_info": pvz, "summary": {
        "giveout": {"value": count}, "direct_flow_total": {"total_carriages": 5},
        "return_flow_total": {"total_carriages": 3}}}


def _kpi(fixture, emit, logger):
    from scheduler_runner.tasks.reports import reports_processor as processor
    from scheduler_runner.tasks.reports import reports_upload as upload
    from scheduler_runner.tasks.reports import reports_notifications as notice
    from scheduler_runner.tasks.reports import reports_summary as summary
    from scheduler_runner.tasks.reports.config import reports_paths
    row_payloads = []
    notice_payloads = []

    def browser_stub(*, execution_date, **_):
        assert execution_date == DAY.isoformat()
        return json.loads(fixture.read_text(encoding="utf-8"))

    def sheets_stub(rows, connection_params, logger, mode):
        del connection_params, logger
        assert rows and rows[0]["object_name"] == SITE
        row_payloads.extend(rows)
        emit("reports", "would_write_sheets", dataset="kpi", mode=mode, rows=rows)
        return {"success": True, "uploaded_records": len(rows)}

    def route_notification(*, message, connection_params, **_):
        provider = connection_params["NOTIFICATION_PROVIDER"]
        notice_payloads.append(provider)
        _notification(emit, message, provider)
        return {"success": True}

    # Real CLI orchestration, parsing-output projection and message formatting.
    with contextlib.ExitStack() as stack:
        def replace(obj, name, val):
            stack.enter_context(patch.object(obj, name, val))
        replace(sys, "argv", ["reports_processor", "--execution_date", DAY.isoformat()])
        replace(processor, "create_parser_logger", lambda: logger)
        replace(processor, "create_notification_logger", lambda: logger)
        replace(processor, "create_uploader_logger", lambda: logger)
        replace(processor, "configure_logger", lambda **_: logger)
        replace(processor, "invoke_parser_for_single_date", browser_stub)
        replace(upload, "create_uploader_logger", lambda: logger)
        replace(upload, "prepare_connection_params", lambda: {})
        replace(upload, "upload_records", sheets_stub)
        replace(notice, "send_notification", route_notification)
        for provider in ("vk", "telegram"):
            stack.enter_context(patch.dict(reports_paths.REPORTS_PATHS,
                {"NOTIFICATION_CONNECTION_PARAMS": {"NOTIFICATION_PROVIDER": provider}}))
            processor.main()

    assert len(row_payloads) == 2 and notice_payloads == ["vk", "telegram"]
    assert row_payloads[0]["issued_packages"] == 12
    assert row_payloads[0]["direct_flow"] == 5 and row_payloads[0]["return_flow"] == 3
    d1, d2 = DAY.isoformat(), (DAY - timedelta(days=1)).isoformat()
    batch = {"successful_dates": [d1], "failed_dates": [d2], "results_by_date": {d1: {"success": True, "data": _parsed(SITE)},
                                 d2: {"success": False, "error": "synthetic_parser_timeout"}}}
    rows = upload.prepare_upload_data_batch(batch)
    assert len(rows) == 1
    s = summary.build_owner_run_summary(pvz_id=SITE,
          coverage_result={"success": True, "missing_dates": [d1, d2]},
          batch_result=batch, upload_result={"success": True, "uploaded_records": 1})
    assert summary.resolve_final_run_status(owner=s) == "partial"
    with contextlib.ExitStack() as stack:
        def replace(obj, name, val):
            stack.enter_context(patch.object(obj, name, val))
        replace(sys, "argv", ["reports_processor", "--date_from", d2, "--date_to", d1])
        for name in ("configure_logger", "create_parser_logger", "create_notification_logger", "create_uploader_logger"):
            replace(processor, name, lambda **_: logger)
        replace(processor, "resolve_accessible_pvz_ids", lambda **_: {"accessible_pvz_ids": [SITE]})
        replace(processor, "detect_missing_report_dates", lambda **_: {"success": True, "missing_dates": [d2, d1]})
        replace(processor, "invoke_parser_for_pvz", lambda **_: batch)
        replace(processor, "should_run_automatic_failover_coordination", lambda **_: False)
        replace(upload, "create_uploader_logger", lambda: logger)
        replace(upload, "prepare_connection_params", lambda: {})
        replace(upload, "upload_records", sheets_stub)
        replace(upload, "wait_upload_start_jitter", lambda **_: None)
        replace(notice, "send_notification", route_notification)
        stack.enter_context(patch.dict(reports_paths.REPORTS_PATHS,
            {"NOTIFICATION_CONNECTION_PARAMS": {"NOTIFICATION_PROVIDER": "vk"}}))
        processor.main()
    assert len(row_payloads) == 3 and notice_payloads == ["vk", "telegram", "vk"]
    emit("reports", "backfill_partial", rows=rows, missing_dates=[d1, d2], failed_dates=[d2],
         status="partial")

    attempts = []
    waits = []
    def flaky_sheet():
        attempts.append(1)
        return {"success": False, "error": "HTTP 429 quota exceeded"} if len(attempts) == 1 else {
            "success": True, "uploaded_records": 1}
    with patch.object(upload.time, "sleep", waits.append):
        result = upload.run_google_sheets_upload_with_retry(upload_callable=flaky_sheet, logger=logger)
    assert result["success"] and len(attempts) == 2 and len(waits) == 1 and waits[0] >= 60
    emit("reports", "sheets_retry", simulated_http=429, attempts=len(attempts), virtual_sleep_s=waits[0])


def _turnover(root, emit):
    from scheduler_runner.tasks.reports import turnover_report as report, turnover_upload as upload
    from scheduler_runner.tasks.reports.config.scripts import turnover_report_config as cfg

    def posting(n):
        return {"postingId": n, "postingNumber": f"LAB-{n:03}",
                "moment": DAY.isoformat() + "T10:00:00+00:00",
                "exemplars": [{"exemplarId": n * 10, "exemplarName": "LAB item", "isReturned": False}]}

    pages = {0: {"logV2": {"entries": [posting(i) for i in range(1, 51)], "totalCount": 52}},
             50: {"entries": [posting(50), posting(51)], "totalCount": 52}}
    page_file = root / "ozon_giveout_fixture.json"
    page_file.write_text(json.dumps(pages), encoding="utf-8")
    page_data = json.loads(page_file.read_text(encoding="utf-8"))
    offsets = []

    def load_page(offset):
        offsets.append(offset)
        return page_data[str(offset)]

    def article(row):
        return {"article": {"id": int(row["posting_id"]), "destinationPlaceName": SITE,
           "articleType": "ArticlePosting", "currencyCode": "RUB",
           "priceInCurrency": 209.61, "exemplarCount": 1, "paymentAmount": 999}}
    result = report.collect_turnover(DAY, SITE, load_page, article)
    assert offsets == [0, 50] and result["status"] == "complete"
    assert result["duplicate_rows"] == 1 and result["amount_kopecks"] == 51 * 20961
    output = root / "turnover_result.json"
    report.write_report(result, output)
    assert json.loads(output.read_text(encoding="utf-8"))["amount_kopecks"] == 51 * 20961
    rows = upload.build_turnover_rows(result, datetime.combine(DAY, datetime.min.time(), tzinfo=UTC))
    assert not cfg.SCHEDULE, "Turnover currently expected paused for this baseline"
    emit("reports", "would_write_sheets", dataset="turnover", rows=rows,
         schedule_enabled=bool(cfg.SCHEDULE), page_offsets=offsets, deduplicated=1)

    with contextlib.redirect_stderr(io.StringIO()), patch.object(sys, "argv",
            ["turnover_report", "--scheduled"]), patch.object(report, "resolve_local_environment",
            return_value=(SITE, "test")), patch.object(report, "collect_in_edge", _blocked):
        try:
            report.main()
        except SystemExit as exc:
            assert exc.code == 2
        else:
            raise AssertionError("scheduled turnover did not reject test mode")
    emit("reports", "turnover_scheduled_rejected_in_test_mode", exit_code=2)


def _failover(emit):
    from scheduler_runner.tasks.reports import failover_policy as policy
    from scheduler_runner.tasks.reports.storage.failover_state_protocol import (
        build_failover_state_record, is_claim_active_stateless)
    now = datetime.combine(DAY, datetime.min.time()).replace(hour=12)
    expire = lambda dt: dt.strftime("%d.%m.%Y %H:%M:%S")
    base = build_failover_state_record(DAY.isoformat(), NEIGHBOR, NEIGHBOR, "owner_failed",
                                      updated_at=now - timedelta(hours=2))
    claimed = dict(base, status="failover_claimed", claimed_by=HELPER,
                   claim_expires_at=expire(now + timedelta(minutes=5)))
    expired = dict(claimed, claim_expires_at=expire(now - timedelta(minutes=1)))
    assert is_claim_active_stateless(claimed, now) and not is_claim_active_stateless(expired, now)
    future = dict(base, work_date=(DAY + timedelta(days=1)).isoformat())
    states = {"active_claim": claimed, "expired_claim": expired, "future_date": future}
    results = {name: policy.check_claim_and_window(row, now) for name, row in states.items()}
    assert results["active_claim"] and not results["expired_claim"] and results["future_date"], results
    with patch.dict(policy.FAILOVER_POLICY_CONFIG, {
            "selection_mode": policy.SELECTION_MODE_CAPABILITY_RANKED,
            "capability_map": {HELPER: [NEIGHBOR]}, "helper_bias": {HELPER: 1},
            "max_attempts_per_date": 2}):
        decision = policy.can_attempt_failover_claim(
            state_row=base, configured_pvz_id=HELPER,
            available_pvz=[NEIGHBOR, HELPER], now=now)
        not_accessible = policy.can_attempt_failover_claim(
            state_row=base, configured_pvz_id=HELPER,
            available_pvz=[HELPER], now=now)
    assert decision.get("eligible") and not not_accessible.get("eligible"), (decision, not_accessible)
    emit("reports", "failover_claim_policy", claim_guard=results, would_write=False,
         helper_selection=decision, denied_scope=not_accessible, synthetic_store_key=base["request_id"])


def _updater(root, emit, logger):
    from scheduler_runner.tasks.system import UpdaterScript as updater
    calls = []
    repo_dir = root / "fake_repo"
    (repo_dir / ".git").mkdir(parents=True)
    branches = {"local": "a" * 40, "remote": "b" * 40}

    def git_stub(argv, *, cwd, **_):
        assert cwd == repo_dir and argv[0] == "git"
        cmd = argv[1]
        calls.append(cmd)
        if cmd == "remote" and argv[2:] == ["get-url", "origin"]:
            return subprocess.CompletedProcess(argv, 0, "https://example.invalid/synthetic.git\n", "")
        if cmd == "rev-parse":
            return subprocess.CompletedProcess(argv, 0, branches["local"] + "\n", "")
        if cmd == "ls-remote":
            return subprocess.CompletedProcess(argv, 0, branches["remote"] + "\trefs/heads/test\n", "")
        raise AssertionError(f"Unexpected git action in offline updater drill: {cmd}")

    conf = {"REPO_DIR": str(repo_dir), "REPO_URL": "https://example.invalid/synthetic.git",
            "BRANCH": "test", "ENV_MODE": "test", "USER": "system", "TASK_NAME": "Updater",
            "DETAILED_LOGS": False}
    with patch.object(updater, "SCRIPT_CONFIG", conf), patch.object(updater, "configure_logger", return_value=logger), \
         patch.object(updater, "subprocess", types.SimpleNamespace(run=git_stub,
                     CalledProcessError=subprocess.CalledProcessError)), \
         patch.object(sys, "argv", ["UpdaterScript", "--dry-run"]):
        try:
            updater.main()
        except SystemExit as exc:
            assert exc.code == 0
        else:
            raise AssertionError("Expected updater dry-run exit status")
    assert calls == ["remote", "rev-parse", "ls-remote"] and "pull" not in calls
    emit("reports", "updater_dry_run", update_available=True, git_commands=calls, applied=False)


def run(root: Path, emit):
    add_test_imports()
    from config.base_config import ENV_MODE
    assert ENV_MODE == "test", "reports lab requires ENV_MODE=test"
    root = Path(root).resolve()
    root.mkdir(exist_ok=True, parents=True)
    logger = logging.getLogger("scheduler.synthetic.reports")
    logger.addHandler(logging.NullHandler())
    logger.propagate = False
    if not hasattr(logger, "trace"):
        logger.trace = logger.debug

    fixture = root / "ozon_kpi_fixture.json"
    fixture.write_text(json.dumps(_parsed(SITE), ensure_ascii=False, indent=2), encoding="utf-8")
    _kpi(fixture, emit, logger)
    _turnover(root, emit)
    _failover(emit)
    _updater(root, emit, logger)
