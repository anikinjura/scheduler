"""One selected synthetic v10/v11 JSON, with separate price-only progress."""
from dataclasses import dataclass, replace
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
import stat

from .ingress import MAX_FILE, MAX_ROWS, Rejected, Scope, _row, export_document, require
from .price_model import PriceObservation, observe
from .store import EdgeStore
from ..reports.storage.kpi_sqlite_store import StoreError


@dataclass(frozen=True)
class PriceFile:
    digest: str
    observations: tuple[PriceObservation,...]
    duplicates: int


def price_file(raw, scope, *, recover_mixed_v11=False):
    document,version,expected_day=export_document(raw,recover_mixed_v11=recover_mixed_v11)
    events=document["events"]
    require(type(events) is list and len(events)<=MAX_ROWS,"row_limit")
    saved={}
    duplicates=0
    for row in events:
        if type(row) is not dict or row.get("kind")!="snapshot":
            # Check compatible archive structure but don't write diagnostics.
            _row(row,version,expected_day)
            continue
        model=observe(row,scope,historical=True)
        require(expected_day is None or expected_day==model.day,"date_mismatch")
        if version==10:
            require("completeness" not in row and not model.issues,"price_invalid_v10_fields")
        old=saved.get(model.key)
        if old is not None:
            require(old.semantics()==model.semantics(),"price_observation_conflict")
            if old.completeness!="unknown" and model.completeness!="unknown":
                require(old.quality_view()==model.quality_view(),"price_quality_conflict")
            elif old.completeness=="unknown" and model.completeness!="unknown":
                saved[model.key]=replace(model,at=old.at)
            duplicates+=1
        else:
            saved[model.key]=model
    return PriceFile(hashlib.sha256(raw).hexdigest(),tuple(saved.values()),duplicates)


def read_price_file(path,scope, *, recover_mixed_v11=False):
    path=Path(path)
    require(stat.S_ISREG(path.lstat().st_mode),"invalid_file")
    with path.open("rb") as stream:
        return price_file(stream.read(MAX_FILE+1),scope,recover_mixed_v11=recover_mixed_v11)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ("agent","point","profile"):
        parser.add_argument("--"+name,required=True)
    sub=parser.add_subparsers(dest="action",required=True)
    check=sub.add_parser("check")
    check.add_argument("--recover-mixed-v11", action="store_true", help="Recover legacy mixed daily v11 locally")
    check.add_argument("export")
    apply=sub.add_parser("apply")
    apply.add_argument("--recover-mixed-v11", action="store_true", help="Recover legacy mixed daily v11 locally")
    apply.add_argument("--mode",required=True,choices=("test",))
    apply.add_argument("--db",required=True)
    apply.add_argument("--state-root",required=True)
    apply.add_argument("--chunk-size",type=int,default=200)
    apply.add_argument("export")
    args=parser.parse_args()
    try:
        scope=Scope(args.agent,args.point,args.profile)
        found=read_price_file(args.export,scope,recover_mixed_v11=args.recover_mixed_v11)
        if args.action=="check":
            counters=dict(exact=0,fractional=0,unknown=0)
            for item in found.observations:
                for component in item.components:
                    counters[component.quality]+=1
            result=dict(status="dry-run",observations=len(found.observations),duplicates=found.duplicates,**counters)
        else:
            storage=EdgeStore(args.db,state_root=args.state_root,mode=args.mode,scope=scope)
            result=storage.apply_prices(found.digest,found.observations,chunk_size=args.chunk_size)
    except (OSError, sqlite3.Error, StoreError, Rejected) as exc:
        print(json.dumps({"status":"rejected","code":str(exc) if isinstance(exc,(Rejected,StoreError)) else "sqlite_or_file_error"}))
        return 2
    print(json.dumps(result,sort_keys=True))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
