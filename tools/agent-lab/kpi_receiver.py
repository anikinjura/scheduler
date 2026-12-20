"""Synthetic KPI inbox over loopback TLS. No projection or Corteza integration."""
import argparse
from contextlib import closing
import hmac
import json
import os
import sqlite3
import ssl
import threading
from uuid import uuid4

import delivery  # initialize standalone lab source path
from receiver import MAX_ITEMS, serve, strict_json
from scheduler_runner.tasks.reports.kpi_contract import CODE, canonical_bytes, load_profile
from scheduler_runner.tasks.reports.kpi_send import read_lab_token
from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore


INBOX_APP_ID = 0x4B504949


class KPIInbox:
    application_id = INBOX_APP_ID
    table = "kpi_inbox"
    validate_payload = staticmethod(canonical_bytes)

    def __init__(self, path, *, state_root, agent, point, profiles, token, fault=None):
        self.root, self.path = KPIStore.validate_location(path, state_root=state_root)
        if not CODE.fullmatch(agent) or not CODE.fullmatch(point):
            raise ValueError("invalid_scope")
        self.agent, self.point, self.profiles = agent, point, profiles
        self.authorization = ("Bearer " + token).encode("ascii")
        self.fault = fault
        self.lock = threading.Lock()
        new = not self.path.exists()
        if new:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(fd)
        with closing(self.connect(initializing=new)) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("BEGIN IMMEDIATE")
            if new:
                db.execute(f"PRAGMA application_id={self.application_id}")
            db.execute(f"""CREATE TABLE IF NOT EXISTS {self.table}(
              agent TEXT NOT NULL, mid TEXT NOT NULL, point TEXT NOT NULL,
              day TEXT NOT NULL, revision INTEGER NOT NULL, body BLOB NOT NULL,
              receipt TEXT NOT NULL UNIQUE,
              PRIMARY KEY(agent, mid), UNIQUE(agent,point,day,revision))""")

    def connect(self, *, initializing=False):
        KPIStore.validate_location(self.path, state_root=self.root)
        if not initializing:
            with self.path.open("rb") as file:
                header = file.read(72)
            if not header.startswith(b"SQLite format 3\x00") or int.from_bytes(header[68:72], "big") != self.application_id:
                raise ValueError("not a KPI lab inbox")
        db = sqlite3.connect(self.path, timeout=3)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def entity(self, doc):
        day = doc["payload"]
        for part in self.profiles[doc["schemaVersion"]].paths[0]:
            day = day[part]
        return day

    def _record(self, doc, body):
        mid = doc["messageId"]
        receipt = {"messageId": mid}
        day = self.entity(doc)
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(f"SELECT body,receipt FROM {self.table} WHERE agent=? AND mid=?",
                             (self.agent, mid)).fetchone()
            if row:
                if row[0] == body:
                    return dict(receipt, status="duplicate", receiptId=row[1])
                return dict(receipt, status="conflict", code="ID_PAYLOAD_CONFLICT")
            previous = db.execute(f"""SELECT 1 FROM {self.table} WHERE agent=? AND point=? AND day=? AND revision=?""",
                                  (self.agent, self.point, day, doc["revision"])).fetchone()
            if previous:
                return dict(receipt, status="conflict", code="conflicting_payload")
            rid = uuid4().hex
            db.execute(f"INSERT INTO {self.table} VALUES(?,?,?,?,?,?,?)",
                       (self.agent, mid, self.point, day, doc["revision"], body, rid))
            if self.take_fault("before-commit"):
                raise sqlite3.OperationalError("synthetic rollback")
        return dict(receipt, status="accepted", receiptId=rid)

    def take_fault(self, which):
        with self.lock:
            if self.fault == which:
                self.fault = None
                return True
            return False

    def handle(self, authorization, body):
        if not hmac.compare_digest(authorization.encode("utf-8"), self.authorization):
            return 401, {"code": "UNAUTHENTICATED"}
        try:
            batch = strict_json(body)
            if type(batch) is not dict or set(batch) != {"messages"}:
                raise ValueError
            items = batch["messages"]
            if type(items) is not list or not 1 <= len(items) <= MAX_ITEMS:
                raise ValueError
        except (ValueError, RecursionError):
            return 400, {"code": "INVALID_BATCH"}
        ids = [doc.get("messageId") for doc in items if type(doc) is dict and type(doc.get("messageId")) is str]
        if len(set(ids)) != len(ids):
            return 400, {"code": "REPEATED_MESSAGE_ID"}
        receipts = []
        for doc in items:
            mid = doc.get("messageId") if type(doc) is dict else None
            if type(mid) is not str or len(mid) != 36:
                continue  # no correlatable receipt
            try:
                payload = self.validate_payload(doc, self.profiles)
            except ValueError as exc:
                code = "unsupported_schema" if str(exc) == "unsupported_version" else "invalid_envelope"
                receipts.append(dict(messageId=mid, status="rejected", code=code))
                continue
            if doc["agentCode"] != self.agent or doc["pickupPointCode"] != self.point:
                receipts.append(dict(messageId=mid, status="rejected", code="agent_scope_mismatch"))
                continue
            try:
                receipts.append(self._record(doc, payload))
            except sqlite3.Error:
                return 503, {"code": "INBOX_UNAVAILABLE"}
        if any(r["status"] == "accepted" for r in receipts) and self.take_fault("after-commit"):
            return None, None
        return 200, {"receipts": receipts}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("state-root", "inbox", "agent-code", "point-code", "token-file", "cert", "key"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--profile", required=True, action="append")
    parser.add_argument("--fault", choices=("before-commit", "after-commit"))
    args = parser.parse_args()
    try:
        profiles = {}
        for file in args.profile:
            profile = load_profile(file)
            version = profile.schema_version
            if version in profiles:
                raise ValueError
            profiles[version] = profile
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(args.cert, args.key)
        inbox = KPIInbox(args.inbox, state_root=args.state_root, agent=args.agent_code,
                         point=args.point_code, profiles=profiles,
                         token=read_lab_token(args.token_file), fault=args.fault)
        server = serve(inbox, tls_context=ctx)
    except (ValueError, OSError, sqlite3.Error):
        parser.exit(2, "invalid local receiver configuration\n")
    with server:
        print(json.dumps({"url": f"https://127.0.0.1:{server.server_port}/ingest"}), flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
