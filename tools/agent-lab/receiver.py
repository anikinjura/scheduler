"""TZ05: synthetic lab receiver; no connections or services started on import."""
from contextlib import closing, contextmanager
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import sqlite3
import time
import uuid

import delivery  # initialize the repository import path for standalone lab tools
from scheduler_runner.agent.identity import site_allowed
from pipeline_contract import IDENT, canonical, millis, validate_message

MAX_BODY=65536
MAX_ITEMS=32
DEFAULT_POST_LEASE_MS = 60_000
SCHEMA="""
CREATE TABLE IF NOT EXISTS inbox (
 agent TEXT NOT NULL, message_id TEXT NOT NULL, canonical TEXT NOT NULL,
 receipt_id TEXT NOT NULL UNIQUE, received_ms INTEGER NOT NULL,
 stage TEXT NOT NULL CHECK(stage IN ('pending','posting','uncertain','confirmed','verified')),
 record_id TEXT, note TEXT,
 PRIMARY KEY (agent,message_id)
);
CREATE INDEX IF NOT EXISTS inbox_pending ON inbox(stage,received_ms,receipt_id);
CREATE TABLE IF NOT EXISTS inbox_post_attempt (
 receipt_id TEXT PRIMARY KEY NOT NULL,
 token TEXT NOT NULL UNIQUE,
 deadline_ms INTEGER NOT NULL,
 post_started INTEGER NOT NULL DEFAULT 0 CHECK(post_started IN (0,1))
);
CREATE TABLE IF NOT EXISTS inbox_lookup_retry (
 receipt_id TEXT PRIMARY KEY NOT NULL,
 not_before_ms INTEGER NOT NULL
);
"""

def clock():
    return time.time_ns()//1_000_000

def members_unique(pairs):
    out={}
    for key,value in pairs:
        if key in out:
            raise ValueError("duplicate key")
        out[key]=value
    return out

def strict_json(data):
    def bad_constant(_):
        raise ValueError("nonfinite number")
    return json.loads(data.decode("utf-8"), object_pairs_hook=members_unique,
                      parse_constant=bad_constant)

class Inbox:
    def __init__(self, path, *, now=clock, lease_ms=DEFAULT_POST_LEASE_MS):
        if type(lease_ms) is not int or lease_ms <= 0:
            raise ValueError("positive post lease required")
        self.path, self.now, self.lease_ms = path, now, lease_ms
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.executescript(SCHEMA)

    @contextmanager
    def transaction(self):
        db=sqlite3.connect(self.path,timeout=4)
        db.row_factory=sqlite3.Row
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def insert(self,agent,doc,now,*,reject_new=None):
        message_id=doc["messageId"]
        body=canonical(doc)
        with self.transaction() as db:
            old=db.execute("SELECT canonical,receipt_id FROM inbox WHERE agent=? AND message_id=?",
                           (agent,message_id)).fetchone()
            if old:
                if old["canonical"] != body:
                    return {"messageId":message_id,"status":"conflict","code":"ID_PAYLOAD_CONFLICT"}
                return {"messageId":message_id,"status":"duplicate","receiptId":old["receipt_id"]}
            reason = reject_new(doc, now) if reject_new is not None else None
            if reason:
                return {"messageId":message_id,"status":"rejected","code":reason}
            receipt=uuid.uuid4().hex
            db.execute("INSERT INTO inbox VALUES (?,?,?,?,?,'pending',NULL,NULL)",
                       (agent,message_id,body,receipt,now))
        return {"messageId":message_id,"status":"accepted","receiptId":receipt}

    def rows(self):
        with self.transaction() as db:
            return [dict(row) for row in db.execute("SELECT * FROM inbox ORDER BY received_ms,receipt_id")]

    @staticmethod
    def _expire(db, now):
        # A legacy posting has no evidence it was interrupted before POST.
        db.execute("""UPDATE inbox SET stage='uncertain',note='POST_LEASE_EXPIRED'
                      WHERE stage='posting' AND NOT EXISTS (
                          SELECT 1 FROM inbox_post_attempt AS a
                          WHERE a.receipt_id=inbox.receipt_id AND a.deadline_ms>?
                      ) AND NOT EXISTS (
                          SELECT 1 FROM inbox_post_attempt AS a
                          WHERE a.receipt_id=inbox.receipt_id AND a.post_started=0
                      )""", (now,))
        db.execute("""UPDATE inbox SET stage='pending',note='READ_LEASE_EXPIRED'
                      WHERE stage='posting' AND receipt_id IN (
                          SELECT receipt_id FROM inbox_post_attempt
                          WHERE deadline_ms<=? AND post_started=0
                      )""", (now,))
        db.execute("DELETE FROM inbox_post_attempt WHERE deadline_ms<=?", (now,))

    def expire(self):
        with self.transaction() as db:
            self._expire(db, self.now())

    def claim(self):
        with self.transaction() as db:
            now = self.now()
            self._expire(db, now)
            if db.execute("SELECT 1 FROM inbox WHERE stage='posting' LIMIT 1").fetchone():
                return None
            row = db.execute("""SELECT i.* FROM inbox AS i
                               LEFT JOIN inbox_lookup_retry AS r USING (receipt_id)
                               WHERE i.stage='pending'
                                 AND (r.not_before_ms IS NULL OR r.not_before_ms<=?)
                               ORDER BY coalesce(r.not_before_ms,i.received_ms),
                                        i.received_ms,i.receipt_id LIMIT 1""", (now,)).fetchone()
            if row is None:
                return None
            token = uuid.uuid4().hex
            db.execute("DELETE FROM inbox_lookup_retry WHERE receipt_id=?", (row["receipt_id"],))
            db.execute("UPDATE inbox SET stage='posting' WHERE receipt_id=?", (row["receipt_id"],))
            db.execute("INSERT INTO inbox_post_attempt VALUES (?,?,?,0)",
                       (row["receipt_id"], token, now + self.lease_ms))
            return dict(row, stage="posting", attempt_token=token)

    def begin_post(self, receipt, token):
        """Mark that an external write may occur before crossing the boundary."""
        with self.transaction() as db:
            return db.execute(
                """UPDATE inbox_post_attempt SET post_started=1
                   WHERE receipt_id=? AND token=? AND deadline_ms>? AND post_started=0
                   AND EXISTS (SELECT 1 FROM inbox WHERE receipt_id=? AND stage='posting')""",
                (receipt, token, self.now(), receipt),
            ).rowcount == 1

    def defer_lookup(self, receipt, token, delay_ms):
        """Retry only a live attempt that has not crossed the POST boundary."""
        if type(delay_ms) is not int or not 1 <= delay_ms <= 86_400_000:
            raise ValueError("lookup retry delay must be between 1 ms and 1 day")
        with self.transaction() as db:
            now = self.now()
            changed = db.execute(
                """UPDATE inbox SET stage='pending',note='READ_UNAVAILABLE'
                   WHERE receipt_id=? AND stage='posting' AND EXISTS (
                       SELECT 1 FROM inbox_post_attempt WHERE receipt_id=? AND token=?
                       AND deadline_ms>? AND post_started=0
                   )""", (receipt, receipt, token, now),
            ).rowcount == 1
            if changed:
                db.execute(
                    "INSERT OR REPLACE INTO inbox_lookup_retry VALUES (?,?)",
                    (receipt, now + delay_ms),
                )
                db.execute("DELETE FROM inbox_post_attempt WHERE receipt_id=?", (receipt,))
            return changed

    def advance(self,receipt,old_stage,new_stage,record_id=None,note=None,*,attempt_token=None):
        with self.transaction() as db:
            if old_stage == "posting":
                if attempt_token is None or not db.execute(
                    "SELECT 1 FROM inbox_post_attempt WHERE receipt_id=? AND token=? AND deadline_ms>?",
                    (receipt, attempt_token, self.now()),
                ).fetchone():
                    return False
            changed = db.execute(
                "UPDATE inbox SET stage=?, record_id=coalesce(?,record_id),note=? WHERE receipt_id=? AND stage=?",
                (new_stage,record_id,note,receipt,old_stage)).rowcount == 1
            if changed and old_stage == "posting":
                db.execute("DELETE FROM inbox_post_attempt WHERE receipt_id=?", (receipt,))
            return changed

    def stop_recover(self):
        """Operator only: call after proving every writer is stopped."""
        with self.transaction() as db:
            count = db.execute("UPDATE inbox SET stage='uncertain',note='WRITER_STOPPED' WHERE stage='posting'").rowcount
            db.execute("DELETE FROM inbox_post_attempt")
            return count

class Receiver:
    def __init__(self, inbox, credentials, agents, assignments, now=clock,
                 max_age_ms=2*86400000, future_ms=30000, decode=None, *, grants=()):
        # credentials {secret: agentCode}; agents {agentCode: (pickupPointCode, active)};
        # assignments contains exact (agentCode, pickupPointCode, deviceCode, metricCode, source) tuples.
        if not credentials or any(not isinstance(secret,str) or not re.fullmatch(r"[A-Za-z0-9._~-]{16,256}",secret) for secret in credentials):
            raise ValueError("provide separate secure lab credentials")
        self.inbox,self.now=inbox,now
        self.credentials=dict(credentials)
        self.agents=dict(agents)
        self.assignments=frozenset(assignments)
        self.grants=frozenset(grants)
        self.max_age_ms,self.future_ms=max_age_ms,future_ms
        self.decode = decode

    def principal(self, authorization):
        if not isinstance(authorization,str) or len(authorization)>263 or not authorization.startswith("Bearer "):
            return None
        token=authorization[7:].encode("utf-8")
        principal=None
        for expected,agent in self.credentials.items():
            if hmac.compare_digest(token,expected.encode("ascii")):
                principal=agent
        return principal

    def handle(self, authorization, body):
        agent=self.principal(authorization)
        if agent is None:
            return 401,{"code":"UNAUTHENTICATED"}
        site,active=self.agents.get(agent,(None,False))
        if not active:
            return 403,{"code":"AGENT_INACTIVE"}
        if len(body)>MAX_BODY:
            return 413,{"code":"BODY_LIMIT"}
        try:
            top=strict_json(body)
            if type(top) is not dict or set(top)!={"messages"} or type(top["messages"]) is not list:
                raise ValueError
            messages=top["messages"]
            ids=[d.get("messageId") if type(d) is dict else None for d in messages]
            if not 1<=len(ids)<=MAX_ITEMS or any(type(i) is not str or not IDENT.fullmatch(i) for i in ids) or len(set(ids))!=len(ids):
                raise ValueError
        except (ValueError,TypeError,RecursionError):
            return 400,{"code":"INVALID_BATCH"}
        receipts=[]
        now=self.now()
        for doc,mid in zip(messages,ids):
            scope_reason = self._scope_reason(doc, agent, site)
            try:
                if scope_reason:
                    # Preserve contract-error precedence, but never consult the
                    # receipt index before current permission is established.
                    _, invalid = self._observation(doc)
                    receipt = {"messageId":mid,"status":"rejected","code":invalid or scope_reason}
                else:
                    receipt = self.inbox.insert(agent, doc, now, reject_new=self._reject_new)
            except sqlite3.Error:
                receipt = {"messageId":mid,"status":"retry","code":"INBOX_UNAVAILABLE"}
            except (ValueError, RecursionError):
                receipt = {"messageId":mid,"status":"rejected","code":"INVALID_CONTRACT"}
            receipts.append(receipt)
        return 200,{"receipts":receipts}

    def _scope_reason(self, doc, agent, site):
        keys = ("agentCode", "pickupPointCode", "deviceCode", "metricCode", "source")
        scope = tuple(doc.get(k) for k in keys)
        if scope[0] != agent:
            return "AGENT_MISMATCH"
        if not site_allowed(agent, site, scope[1], self.grants):
            return "SITE_MISMATCH"
        if not all(type(v) is str for v in scope) or scope not in self.assignments:
            return "ASSIGNMENT_MISSING"
        return None

    def _observation(self, doc):
        try:
            if self.decode is not None:
                return self.decode(doc), None
            validate_message(doc)
            return millis(doc["observedAt"]), None
        except ValueError as exc:
            code = "unsupported_schema" if self.decode and str(exc) == "unsupported_schema" else "INVALID_CONTRACT"
            return None, code

    def _reject_new(self, doc, now):
        observed, invalid = self._observation(doc)
        if invalid:
            return invalid
        if not now - self.max_age_ms <= observed <= now + self.future_ms:
            return "OBSERVATION_TIME"
        return None

def serve(receiver, *, tls_context, host="127.0.0.1", port=0, route="/ingest"):
    """Return a server for the caller to run; requires private loopback TLS."""
    if host!="127.0.0.1" or tls_context is None or route not in ("/ingest", "/camera/ingest", "/edge/ingest", "/operations/cloud/ingest", "/operations/opening/ingest", "/operations/copy/ingest", "/operations/cleanup/ingest", "/operations/update/ingest"):
        raise ValueError("lab requires IPv4 loopback HTTPS")
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.connection.settimeout(4)
            if self.path!=route:
                status,result=404,{"code":"NOT_FOUND"}
            elif self.headers.get("Transfer-Encoding") or len(self.headers.get_all("Content-Length",[]))!=1:
                status,result=400,{"code":"LENGTH_REQUIRED"}
            elif self.headers.get_content_type()!="application/json":
                status,result=415,{"code":"JSON_REQUIRED"}
            elif len(self.headers.get_all("Authorization",[]))!=1:
                status,result=401,{"code":"UNAUTHENTICATED"}
            else:
                try:
                    raw=self.headers["Content-Length"]
                    if not re.fullmatch(r"[0-9]{1,8}",raw):
                        raise ValueError
                    size=int(raw)
                    if size>MAX_BODY:
                        status,result=413,{"code":"BODY_LIMIT"}
                    else:
                        body=self.rfile.read(size)
                        status,result=(400,{"code":"INCOMPLETE_BODY"}) if len(body)!=size else receiver.handle(self.headers["Authorization"],body)
                except (ValueError,TimeoutError):
                    status,result=400,{"code":"INVALID_BODY"}
            if status is None:  # explicit isolated fixture: lose the response
                self.close_connection = True
                return
            out=canonical(result).encode("ascii")
            self.send_response(status)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(out)))
            self.end_headers(); self.wfile.write(out)
        def log_message(self,*_):
            pass
    server=ThreadingHTTPServer((host,port),Handler)
    try:
        server.socket=tls_context.wrap_socket(server.socket,server_side=True)
    except BaseException:
        server.server_close()
        raise
    return server

def delivery_key(doc):
    return hashlib.sha256(canonical([doc["agentCode"],doc["messageId"]]).encode("ascii")).hexdigest()
