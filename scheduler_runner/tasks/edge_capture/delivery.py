"""Explicit synthetic Edge build, preview, catch-up or one HTTPS sender cycle."""
import argparse
import json
import sqlite3
import time

from .contract import load_profile
from .ingress import Scope
from .outgoing import SummaryStore
from scheduler_runner.agent.credentials import read_lab_token
from ...utils.delivery.https_transport import LoopbackTransport, validate_url
from ...utils.delivery.sender import Sender


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode",required=True,choices=("test",))
    for arg in ("db","state-root","agent","point","profile"):
        parser.add_argument("--"+arg,required=True)
    sub=parser.add_subparsers(dest="action",required=True)
    for action in ("build","preview","catch-up"):
        config=sub.add_parser(action)
        config.add_argument("--map",required=True)
        config.add_argument("--wait",type=int,default=300)
        if action!="catch-up":
            config.add_argument("--day",required=True)
            config.add_argument("--source",required=True)
    send=sub.add_parser("send")
    for arg in ("url","trust-file","token-file"):
        send.add_argument("--"+arg,required=True)
    ns=parser.parse_args()
    try:
        if ns.action=="send":
            validate_url(ns.url,route="/edge/ingest")
        store=SummaryStore(ns.db,state_root=ns.state_root,mode=ns.mode,scope=Scope(ns.agent,ns.point,ns.profile))
        if ns.action=="send":
            adapter=LoopbackTransport(ns.url,read_lab_token(ns.token_file),ns.trust_file,route="/edge/ingest")
            result=Sender(store.queue,adapter,lambda:time.time_ns()//1_000_000).cycle()
        else:
            profile=load_profile(ns.map)
            if ns.action=="catch-up":
                result=store.build_due(profile,wait_seconds=ns.wait)
            else:
                result=store.build(ns.day,ns.source,profile,wait_seconds=ns.wait,preview=ns.action=="preview")
    except (ValueError,OSError,sqlite3.Error):
        print(json.dumps({"status":"rejected","code":"invalid_or_unavailable_edge_operation"}))
        return 2
    print(json.dumps(result,ensure_ascii=False,sort_keys=True))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
