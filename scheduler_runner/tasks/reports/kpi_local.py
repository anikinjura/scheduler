"""One explicit local KPI collection request; no publishing dependencies."""
from contextlib import redirect_stderr, redirect_stdout
from configparser import ConfigParser, Error as INIError
from datetime import date, datetime, timezone
import json
import os
from pathlib import Path
import sqlite3

from scheduler_runner.agent.identity import Installation

from .kpi_contract import CODE, ContractError, load_profile, normalize_result
from .storage.kpi_sqlite_store import KPIStore, StoreError


def _read_identity(expected_agent=None):
    config = ConfigParser(interpolation=None)
    with Path(os.environ.get("PVZ_CONFIG_PATH", r"C:\tools\pvz_config.ini")).open(encoding="utf-8") as file:
        config.read_file(file)
    settings = config.defaults()
    mode = settings.get("env_mode", "").lower()
    pvz = settings.get("pvz_id", "")
    if mode not in ("test", "production") or not CODE.fullmatch(pvz) or pvz.upper() == "UNKNOWN":
        raise ValueError("explicit_mode_and_pvz_required")
    if expected_agent is not None:
        declared=settings.get("agent_code", "")
        if (mode=="production" or declared) and declared!=expected_agent:
            raise ValueError("installation_agent_mismatch")
        Installation(mode,expected_agent,pvz)
    return mode, pvz


def _fixture(path):
    if not Path(path).is_file():
        raise ValueError("invalid_fixture")
    with Path(path).open("rb") as file:
        raw = file.read(65537)
    if len(raw) > 65536:
        raise ValueError("invalid_fixture")
    return json.loads(raw.decode("utf-8"))


def _production_collect(day, pvz, parser_api):
    # This is a one-shot CLI. Suppress third-party reporting/output in addition
    # to the quiet logger, keeping stdout to one machine-readable outcome.
    with open(os.devnull, "w", encoding="utf-8") as quiet, redirect_stdout(quiet), redirect_stderr(quiet):
        from config.base_config import ENV_MODE, PVZ_ID
        if ENV_MODE != "production" or PVZ_ID != pvz:
            raise ValueError("production_binding_mismatch")
        from scheduler_runner.utils.parser import invoke_parser_for_single_date
        return invoke_parser_for_single_date(execution_date=day, pvz_id=pvz, parser_api=parser_api,
                                             local_kpi_only=True)


def _emit(status, **fields):
    print(json.dumps({"status": status, **fields}, ensure_ascii=True, separators=(",", ":")))


def run_local(parser, args):
    if args.mode != "single" or not args.execution_date:
        parser.error("--kpi-local requires --mode single and --execution_date")
    if any(getattr(args, name) is not None for name in
           ("pvz", "date_from", "date_to", "backfill_days", "max_missing_dates", "enable_failover_coordination")):
        parser.error("--kpi-local does not accept scope overrides/backfill/failover options")
    if not all((args.kpi_db, args.kpi_state_root, args.kpi_agent_code, args.kpi_contract)):
        parser.error("--kpi-local requires --kpi-db, --kpi-state-root, --kpi-agent-code and --kpi-contract")

    # Fail before a browser, a database open, or any legacy wiring.
    try:
        if date.fromisoformat(args.execution_date).isoformat() != args.execution_date:
            raise ValueError("invalid_report_date")
        mode, pvz = _read_identity(args.kpi_agent_code)
        if not CODE.fullmatch(args.kpi_agent_code) or bool(args.kpi_fixture) != (mode == "test"):
            raise ValueError("invalid_agent_or_fixture")
        profile = load_profile(args.kpi_contract)
        _, db_path = KPIStore.validate_location(args.kpi_db, state_root=args.kpi_state_root)
    except (ValueError, INIError, OSError):
        _emit("rejected", reason="invalid_local_configuration")
        return 2

    # Existing bindings must match before collection. profile=None explicitly
    # disables initialization, even if a concurrent operation removes the file.
    if db_path.exists():
        try:
            KPIStore(db_path, state_root=args.kpi_state_root, mode=mode,
                     agent_code=args.kpi_agent_code, home_point=pvz).verify_profile(profile)
        except (StoreError, sqlite3.Error, ContractError, OSError):
            _emit("error", reason="storage_failed")
            return 1

    try:
        if mode == "test":
            raw, source = _fixture(args.kpi_fixture), "synthetic_fixture"
        else:
            raw, source = _production_collect(args.execution_date, pvz, args.parser_api), "api_only"
        fact = normalize_result(raw, pvz, args.execution_date, datetime.now(timezone.utc), source)
    except (ContractError, ValueError, UnicodeError, RecursionError):
        _emit("rejected", reason="invalid_collection")
        return 2
    except Exception:
        # Never echo parser exception text; it may contain browser or report details.
        _emit("error", reason="collection_failed")
        return 1

    try:
        store = KPIStore(args.kpi_db, state_root=args.kpi_state_root, mode=mode,
                         agent_code=args.kpi_agent_code, profile=profile, home_point=pvz)
        result = store.record(fact)
    except (StoreError, sqlite3.Error, ContractError, OSError):
        _emit("error", reason="storage_failed")
        return 1
    _emit(result.status, revision=result.revision, messageId=result.message_id)
    return 0
