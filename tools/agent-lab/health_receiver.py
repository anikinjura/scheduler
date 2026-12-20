"""Synthetic health ACK only, not a Corteza/Compose bridge."""
import argparse
from contextlib import closing
import hmac
import json
from pathlib import Path
import sqlite3
import ssl
import uuid

import delivery  # initialize repo imports from the standalone lab entry point
from receiver import serve
from scheduler_runner.tasks.system import health_contract as c
from scheduler_runner.tasks.system.health_store import local_path

APP_ID=0x50564948


class Inbox:
    def __init__(self,path,root,scope,token,profiles,drop=False):
        self.path,self.root,self.scope,self.token,self.profiles,self.drop=path,root,scope,token,profiles,drop
        local_path(root,path)
        if not path.exists():
            with path.open("xb"):
                pass
            with self.connect() as db:
                db.execute("BEGIN IMMEDIATE")
                db.execute(f"PRAGMA application_id={APP_ID}")
                db.execute("CREATE TABLE binding(agent TEXT, point TEXT, device TEXT)")
                db.execute("INSERT INTO binding VALUES(?,?,?)",scope)
                db.execute("CREATE TABLE profiles(version INTEGER PRIMARY KEY, map BLOB NOT NULL)")
                db.execute("""CREATE TABLE inbox(mid TEXT PRIMARY KEY, payload BLOB NOT NULL,
                    receipt TEXT NOT NULL, revision INTEGER UNIQUE NOT NULL)""")
        with self.connect() as db:
            self.verify(db)
            db.execute("BEGIN IMMEDIATE")
            for version,profile in profiles.items():
                body=c.canonical(profile)
                stored=db.execute("SELECT map FROM profiles WHERE version=?",(version,)).fetchone()
                if stored is not None and stored[0]!=body:
                    raise ValueError("health_receiver_profile_version_rebound")
                db.execute("INSERT OR IGNORE INTO profiles VALUES(?,?)",(version,body))

    def verify(self,db):
        if (db.execute("PRAGMA application_id").fetchone()[0]!=APP_ID
                or db.execute("SELECT * FROM binding").fetchall()!=[self.scope]):
            raise ValueError("wrong_health_inbox")

    def connect(self):
        from contextlib import contextmanager
        @contextmanager
        def managed():
            local_path(self.root,self.path)
            with closing(sqlite3.connect(self.path.as_uri()+"?mode=rw",uri=True)) as db,db:
                db.execute("PRAGMA synchronous=FULL")
                yield db
        return managed()

    def handle(self,auth,data):
        if not hmac.compare_digest(auth.encode(),b"Bearer "+self.token):
            return 401,{"code":"unauthorized"}
        try:
            batch=c.strict_json(data.decode("utf-8"))
            messages=batch["messages"]
            ids=[d["messageId"] for d in messages]
            if set(batch)!={"messages"} or type(messages) is not list or not 1<=len(ids)<=32 \
                    or not all(type(mid) is str and 0<len(mid)<=64 for mid in ids) or len(set(ids))!=len(ids):
                raise ValueError
        except (ValueError,TypeError,KeyError,AttributeError,RecursionError):
            return 400,{"code":"invalid_batch"}
        replies=[]
        try:
            with self.connect() as db:
                db.execute("BEGIN IMMEDIATE")
                self.verify(db)
                for doc,mid in zip(messages,ids):
                    reply={"messageId":mid}
                    try:
                        c.validate(doc,self.profiles)
                    except (ValueError,RecursionError):
                        reply.update(status="rejected",code="invalid_envelope")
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
                                receipt=uuid.uuid4().hex
                                db.execute("INSERT INTO inbox VALUES(?,?,?,?)",(mid,body,receipt,doc["revision"]))
                                reply.update(status="accepted",receiptId=receipt)
                    replies.append(reply)
        except (sqlite3.Error,ValueError):
            return 503,{"code":"health_inbox_unavailable"}
        if self.drop and any(r["status"]=="accepted" for r in replies):
            self.drop=False
            return None,{}
        return 200,{"receipts":replies}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("root","db","cert","key","token-file"):
        p.add_argument("--"+name,type=Path,required=True)
    for name in ("agent","point","device"):
        p.add_argument("--"+name,required=True)
    p.add_argument("--profile",action="append",type=Path,required=True)
    p.add_argument("--lose-ack-once",action="store_true")
    args=p.parse_args()
    try:
        profiles={}
        for path in args.profile:
            profile=c.profile(c.strict_json(path.read_bytes()))
            version=profile["schemaVersion"]
            if version in profiles: raise ValueError
            profiles[version]=profile
        scope=(args.agent,args.point,args.device)
        if not all(c.CODE.fullmatch(code) for code in scope): raise ValueError
        token=local_path(args.root,args.token_file).read_bytes().strip()
        if not 16<=len(token)<=256 or any(n<=32 or n>=127 for n in token): raise ValueError
        ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(local_path(args.root,args.cert),local_path(args.root,args.key))
        inbox=Inbox(args.db,args.root,scope,token,profiles,args.lose_ack_once)
        with serve(inbox,tls_context=ctx) as server:
            print(json.dumps({"url":f"https://127.0.0.1:{server.server_port}/ingest"}),flush=True)
            server.serve_forever()
    except (ValueError,OSError,sqlite3.Error,RecursionError):
        raise SystemExit("invalid_health_lab_configuration")


if __name__=="__main__":
    main()
