"""Synthetic isolated operations receiver; ACK is not Corteza application."""
import argparse
from contextlib import closing, contextmanager
import hmac
import json
import os
from pathlib import Path
import sqlite3
import ssl
from threading import Lock
from uuid import uuid4

import delivery
from receiver import serve
from scheduler_runner.tasks.operations import cloud, opening, contract as c, runtime
from scheduler_runner.tasks.operations.copy_result import COPY
from scheduler_runner.tasks.operations.cleanup_result import CLEANUP
from scheduler_runner.tasks.operations.update_result import UPDATE
from scheduler_runner.tasks.system.health_store import local_path

APP = 0x50564F49
STREAMS = {stream.name: stream for stream in (cloud.CLOUD, opening.OPENING, COPY, CLEANUP, UPDATE)}


class Inbox:
    def __init__(self, path, root, stream, scope, token, profiles, drop=False):
        self.path, self.root, self.stream = local_path(root,path), root, stream
        self.scope, self.auth, self.profiles = scope, b"Bearer "+token, profiles
        self.drop, self.lock = drop, Lock()
        new = not self.path.exists()
        if new:
            fd = os.open(self.path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
            os.close(fd)
        with self.connect(initializing=new) as db:
            if new:
                db.execute(f"PRAGMA application_id={APP}")
                db.execute("CREATE TABLE binding(stream TEXT,agent TEXT,point TEXT,device TEXT)")
                db.execute("INSERT INTO binding VALUES(?,?,?,?)",(stream.name,*scope))
                db.execute("CREATE TABLE profiles(version INTEGER PRIMARY KEY,map BLOB NOT NULL)")
                db.execute("""CREATE TABLE inbox(mid TEXT PRIMARY KEY,payload BLOB NOT NULL,
                    receipt TEXT NOT NULL,revision INTEGER NOT NULL UNIQUE)""")
            self.verify(db)
            for version, cfg in profiles.items():
                body=c.canonical(cfg)
                row=db.execute("SELECT map FROM profiles WHERE version=?",(version,)).fetchone()
                if row and row[0]!=body:
                    raise ValueError("receiver profile rebound")
                db.execute("INSERT OR IGNORE INTO profiles VALUES(?,?)",(version,body))

    @contextmanager
    def connect(self, initializing=False):
        local_path(self.root,self.path)
        if not initializing:
            with self.path.open("rb") as file:
                header=file.read(72)
            if not header.startswith(b"SQLite format 3\x00") or int.from_bytes(header[68:72],"big")!=APP:
                raise ValueError("not operations inbox")
        with closing(sqlite3.connect(self.path.as_uri()+"?mode=rw",uri=True,timeout=3)) as db,db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            yield db

    def verify(self,db):
        if db.execute("SELECT * FROM binding").fetchall()!=[(self.stream.name,*self.scope)]:
            raise ValueError("wrong operations inbox binding")

    def handle(self,auth,data):
        if not hmac.compare_digest(auth.encode("utf-8"),self.auth):
            return 401,{"code":"unauthorized"}
        try:
            batch=c.strict_json(data)
            if type(batch) is not dict or set(batch)!={"messages"} or type(batch["messages"]) is not list:
                raise ValueError
            msgs=batch["messages"]
            ids=[d["messageId"] for d in msgs]
            if not 1<=len(ids)<=32 or not all(type(mid) is str and 0<len(mid)<=64 for mid in ids) or len(set(ids))!=len(ids):
                raise ValueError
        except (ValueError,TypeError,KeyError,RecursionError):
            return 400,{"code":"invalid_batch"}
        replies=[]
        try:
            with self.connect() as db:
                self.verify(db)
                for doc,mid in zip(msgs,ids):
                    reply={"messageId":mid}
                    try:
                        c.validate(self.stream,doc,self.profiles)
                    except (ValueError,RecursionError) as exc:
                        reply.update(status="rejected",code="unsupported_schema" if str(exc)=="unsupported_schema" else "invalid_envelope")
                    else:
                        if tuple(doc[k] for k in ("agentCode","pickupPointCode","deviceCode"))!=self.scope:
                            reply.update(status="rejected",code="agent_scope_mismatch")
                        else:
                            body=c.canonical(doc)
                            old=db.execute("SELECT mid,payload,receipt FROM inbox WHERE mid=? OR revision=?",
                                           (mid,doc["revision"])).fetchall()
                            if len(old)==1 and old[0][:2]==(mid,body):
                                reply.update(status="duplicate",receiptId=old[0][2])
                            elif old:
                                reply.update(status="conflict",code="conflicting_payload")
                            else:
                                receipt=uuid4().hex
                                db.execute("INSERT INTO inbox VALUES(?,?,?,?)",(mid,body,receipt,doc["revision"]))
                                reply.update(status="accepted",receiptId=receipt)
                    replies.append(reply)
        except (sqlite3.Error,ValueError):
            return 503,{"code":"operations_inbox_unavailable"}
        if any(r["status"]=="accepted" for r in replies):
            with self.lock:
                if self.drop:
                    self.drop=False
                    return None,{}
        return 200,{"receipts":replies}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("root","db","cert","key","token-file"):
        p.add_argument("--"+name,type=Path,required=True)
    for name in ("agent","point","device"):
        p.add_argument("--"+name,required=True)
    p.add_argument("--stream",choices=STREAMS,required=True)
    p.add_argument("--profile",action="append",type=Path,required=True)
    p.add_argument("--lose-ack-once",action="store_true")
    args=p.parse_args()
    try:
        runtime.test_root(args.root)
        stream=STREAMS[args.stream]
        profiles={}
        for path in args.profile:
            profile=c.profile(stream,c.strict_json(runtime.read_limited(path)))
            version=profile["schemaVersion"]
            if version in profiles:
                raise ValueError
            profiles[version]=profile
        scope=(args.agent,args.point,args.device)
        if not c.codes(*scope):
            raise ValueError
        token=runtime.read_limited(local_path(args.root,args.token_file),512).strip()
        if not 16<=len(token)<=256 or any(n<=32 or n>=127 for n in token):
            raise ValueError
        ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(local_path(args.root,args.cert),local_path(args.root,args.key))
        inbox=Inbox(args.db,args.root,stream,scope,token,profiles,args.lose_ack_once)
        with serve(inbox,tls_context=ctx,route=stream.route) as server:
            print(json.dumps({"url":f"https://127.0.0.1:{server.server_port}{stream.route}"}),flush=True)
            server.serve_forever()
    except (ValueError,OSError,sqlite3.Error,RecursionError):
        raise SystemExit("invalid_operations_lab_configuration")


if __name__=="__main__":
    main()
