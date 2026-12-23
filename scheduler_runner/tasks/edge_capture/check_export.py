"""Read-only dry-run for one v10/v11 export."""
import argparse
import json

from .ingress import Rejected, Scope, read_export, summarize


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent", required=True)
    parser.add_argument("--point", required=True)
    parser.add_argument("--profile", required=True)
    parser.add_argument("--recover-mixed-v11", action="store_true", help="Recover legacy mixed daily v11 locally")
    parser.add_argument("export")
    args = parser.parse_args()
    try:
        result = summarize(read_export(args.export,Scope(args.agent,args.point,args.profile),
                                       recover_mixed_v11=args.recover_mixed_v11))
    except (OSError, Rejected) as exc:
        print(json.dumps({"status":"rejected","code":str(exc) if isinstance(exc,Rejected) else "file_error"}))
        return 2
    print(json.dumps({"status":"dry-run",**result},sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
