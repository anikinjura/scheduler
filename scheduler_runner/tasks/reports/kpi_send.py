"""One explicit local test queue delivery cycle; never loads the parser."""
import argparse
from configparser import Error as IniError
from pathlib import Path
import sqlite3
import time

from .kpi_local import _emit, _read_identity
from .kpi_contract import CODE
from .storage.kpi_sqlite_store import KPIStore
from scheduler_runner.utils.delivery.https_transport import LoopbackTransport, validate_url
from scheduler_runner.utils.delivery.sender import Sender


def read_lab_token(path):
    with Path(path).open("r", encoding="ascii") as stream:
        token = stream.read(1025).strip()
    if not 16 <= len(token) <= 1024 or any(not 33 <= ord(c) <= 126 for c in token):
        raise ValueError("invalid_lab_token")
    return token


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("url", "token-file", "trust-file", "agent-code", "state-root", "db"):
        parser.add_argument("--" + argument, required=True)
    args = parser.parse_args()
    try:
        mode, _ = _read_identity()
        if mode != "test" or not CODE.fullmatch(args.agent_code):
            raise ValueError("test_only")
        validate_url(args.url)
        path = Path(args.trust_file)
        if not path.is_file():
            raise ValueError("trust_file_required")
        token = read_lab_token(args.token_file)
        store = KPIStore(args.db, state_root=args.state_root, mode="test", agent_code=args.agent_code)
        transport = LoopbackTransport(args.url, token, str(path))
    except (ValueError, IniError, OSError, sqlite3.Error):
        _emit("rejected", reason="invalid_sender_configuration")
        return 2
    try:
        stats = Sender(store, transport, lambda: time.time_ns() // 1_000_000).cycle()
    except (ValueError, OSError, sqlite3.Error, RuntimeError):
        _emit("error", reason="delivery_failed")
        return 1
    _emit("cycle", **stats)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
