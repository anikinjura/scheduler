"""Explicit offline migration command for a quiesced SQLite copy."""
import argparse
import sqlite3

from ..reports.storage.kpi_sqlite_store import KPIStore, StoreError, migrate_camera_schema


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--state-root", required=True)
    parser.add_argument("--mode", choices=("test",), required=True)
    parser.add_argument("--agent-code", required=True)
    parser.add_argument("--backup", required=True)
    args = parser.parse_args(argv)
    try:
        store = KPIStore(args.db, state_root=args.state_root, mode=args.mode, agent_code=args.agent_code)
        changed = migrate_camera_schema(store, args.backup)
    except (OSError, sqlite3.Error):
        print("sqlite_operation_failed")
        return 2
    except StoreError as exc:
        print(str(exc))
        return 2
    print("migrated" if changed else "already_migrated")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
