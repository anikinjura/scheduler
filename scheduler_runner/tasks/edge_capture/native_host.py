"""Edge Native Messaging host: one bounded stdin/stdout request."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sqlite3
import struct
import sys

from .ingress import MAX_BATCH, UUID, Rejected, Scope, canonical, from_live, priced_live_document, parse
from .store import EdgeStore
from ...agent.storage.sqlite_checks import StoreError

HEADER = struct.Struct("<I")  # Windows Native Messaging uses little-endian stdio.
ORIGIN = re.compile(r"chrome-extension://[a-p]{32}/")
MAX_FRAME=MAX_BATCH+4096


def read_frame(stream):
    head=stream.read(HEADER.size)
    if not head:
        return None
    if len(head)!=HEADER.size:
        raise Rejected("truncated_header")
    size,=HEADER.unpack(head)
    if not 0<size<=MAX_FRAME:
        raise Rejected("frame_size")
    body=stream.read(size)
    if len(body)!=size:
        raise Rejected("truncated_body")
    return parse(body,MAX_FRAME)


def write_frame(stream, doc):
    raw=canonical(doc)
    stream.write(HEADER.pack(len(raw))+raw)
    stream.flush()


def open_config(path, origin):
    path=Path(path)
    if not path.is_absolute() or path.is_symlink() or not path.is_file() or path.resolve()!=path:
        raise Rejected("invalid_host_config")
    with path.open("rb") as source:
        conf=parse(source.read(8193),8192)
    if (type(conf) is not dict or conf.keys()!={"mode","origin","db","stateRoot","agent","point","profile"}
            or conf["mode"] not in ("test","production") or type(origin) is not str or not ORIGIN.fullmatch(origin)
            or conf["origin"]!=origin):
        raise Rejected("edge_test_scope_required")
    scope=Scope(conf["agent"],conf["point"],conf["profile"])
    return EdgeStore(conf["db"],state_root=conf["stateRoot"],mode=conf["mode"],scope=scope,origin=origin)


def serve_one(source, sink, get_store):
    batch_id=None
    try:
        request=read_frame(source)
        if request is None:
            return 0
        if type(request) is not dict or request.keys()!={"protocolVersion","kind","batch"}:
            raise Rejected("invalid_request")
        if type(request["protocolVersion"]) is not int or request["protocolVersion"]!=1 or request["kind"]!="sendBatch":
            raise Rejected("unsupported_protocol")
        body=request["batch"]
        if type(body) is dict and type(body.get("batchId")) is str and UUID.fullmatch(body["batchId"]):
            batch_id=body["batchId"]
        store=get_store()
        if store.auth:
            from datetime import datetime, timedelta, timezone
            from .ingress import require
            latest = datetime.now(timezone.utc) + timedelta(seconds=30)
            events = body.get("events") if type(body) is dict else None
            require(type(events) is list, "invalid_request")
            for event in events:
                require(type(event) is dict and type(event.get("at")) is str
                        and store.auth.live_since <= datetime.fromisoformat(event["at"]) <= latest,
                        "outside_live")
        if type(body) is dict and type(body.get("ingressVersion")) is int and body["ingressVersion"]==2:
            packet,prices=priced_live_document(body,store.scope)
            result=store.commit_prices(packet,prices)
        else:
            raw=json.dumps(body,ensure_ascii=False,separators=(",",":"),allow_nan=False).encode("utf-8")
            result=store.commit(from_live(raw,store.scope))
        response=dict(result,protocolVersion=1)
    except Rejected as exc:
        code=str(exc)
        retry=code in {"edge_storage_limit","edge_receipt_limit","edge_price_limit","edge_price_provenance_limit",
                       "edge_price_requires_v5"}
        response=dict(protocolVersion=1,batchId=batch_id,status="retry" if retry else "rejected",code=code)
    except (OSError, sqlite3.Error):
        response=dict(protocolVersion=1,batchId=batch_id,status="retry",code="local_unavailable")
    except (TypeError, ValueError, StoreError):
        response=dict(protocolVersion=1,batchId=batch_id,status="rejected",code="invalid_local_binding")
    try:
        write_frame(sink,response)
    except (BrokenPipeError,OSError):
        return 2
    return 0


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--config")
    mode.add_argument("--registered",action="store_true")
    parser.add_argument("origin")
    parser.add_argument("--parent-window",default="0")
    args=parser.parse_args()
    if sys.platform=="win32":
        import msvcrt
        import os
        for stream in (sys.stdin,sys.stdout):
            msvcrt.setmode(stream.fileno(),os.O_BINARY)
    if args.registered:
        from .registered import open_registered
        return serve_one(sys.stdin.buffer,sys.stdout.buffer,lambda:open_registered("collect",args.origin))
    return serve_one(sys.stdin.buffer,sys.stdout.buffer,lambda:open_config(args.config,args.origin))


if __name__=="__main__":
    raise SystemExit(main())
