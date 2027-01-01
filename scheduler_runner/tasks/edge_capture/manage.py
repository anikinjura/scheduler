"""Synthetic migrate/apply and explicit registered Edge operations."""
import argparse
import json
import sqlite3
import sys

from .ingress import Rejected, Scope, read_export
from .store import EdgeStore, migrate
from ...agent.storage.shared_sqlite import SharedSQLiteStore, StoreError


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    if sys.argv[1:2] == ["registered"]:
        from .registered import run
        parser.add_argument("action", choices=("prepare","transfer","catch-up","send"))
        parser.add_argument("--confirm-route", action="store_true")
        parser.add_argument("--detailed_logs", action="store_true")
        args = parser.parse_args(sys.argv[2:])
        try:
            result = run(args.action, confirm=args.confirm_route)
        except (ValueError, KeyError, OSError, sqlite3.Error, ImportError, RuntimeError):
            print('{"status":"rejected_or_unavailable"}')
            return 2
        print(json.dumps(result, sort_keys=True))
        return int(bool(result.get("paused") or result.get("pending") or result.get("stale_settlement")))
    parser.add_argument("--mode",required=True,choices=("test","production"))
    for arg in ("db","state-root","agent","point","profile"):
        parser.add_argument("--"+arg,required=True)
    sub=parser.add_subparsers(dest="action",required=True)
    sub.add_parser("migrate").add_argument("--backup",required=True)
    sub.add_parser("migrate-v4").add_argument("--backup",required=True)
    sub.add_parser("migrate-v5").add_argument("--backup",required=True)
    apply=sub.add_parser("apply")
    apply.add_argument("--recover-mixed-v11", action="store_true", help="Recover legacy mixed daily v11 locally")
    apply.add_argument("export")
    ns=parser.parse_args()
    try:
        scope=Scope(ns.agent,ns.point,ns.profile)
        if ns.mode != "test":
            raise Rejected("edge_test_scope_required")
        elif ns.action in ("migrate","migrate-v4","migrate-v5"):
            agent=SharedSQLiteStore(ns.db,state_root=ns.state_root,mode=ns.mode,agent_code=scope.agent)
            result={"status":"migrated" if migrate(agent,scope,ns.backup,target_version={"migrate":3,"migrate-v4":4,"migrate-v5":5}[ns.action]) else "already_migrated"}
        else:
            batch=read_export(ns.export,scope,recover_mixed_v11=ns.recover_mixed_v11)
            result=EdgeStore(ns.db,state_root=ns.state_root,mode=ns.mode,scope=scope).apply_file(batch)
    except (OSError, sqlite3.Error, StoreError, Rejected) as exc:
        print(json.dumps({"status":"rejected","code":str(exc) if isinstance(exc,(Rejected,StoreError)) else "sqlite_or_file_error"}))
        return 2
    print(json.dumps(result,sort_keys=True))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
