"""One isolated SQLite engine for operations; route never comes from payload."""
from contextlib import closing, contextmanager
import os
from pathlib import Path
import sqlite3
from uuid import uuid4
from ...utils.delivery.pause import check_pause, save_pause

from . import contract as c
from ...utils.delivery.ack_marks import remember_ack
from ..system.health_store import local_path

APP_ID=0x50565A4F
DDL = (
    "CREATE TABLE binding(mode TEXT, pvz TEXT, agent TEXT, point TEXT)",
    "CREATE TABLE profiles(stream TEXT, version INTEGER, map BLOB NOT NULL, PRIMARY KEY(stream,version))",
    """CREATE TABLE latest(stream TEXT, device TEXT, observed TEXT NOT NULL, signature BLOB NOT NULL,
      revision INTEGER NOT NULL, published TEXT NOT NULL, PRIMARY KEY(stream,device))""",
    """CREATE TABLE outbox(stream TEXT NOT NULL, device TEXT NOT NULL, message_id TEXT PRIMARY KEY,
      payload BLOB NOT NULL, revision INTEGER NOT NULL, queued INTEGER NOT NULL,
      retry INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
      state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','leased','acked','quarantined')),
      token TEXT, expires INTEGER, receipt TEXT, error TEXT,
      CHECK((state='leased' AND token IS NOT NULL AND expires IS NOT NULL)
         OR (state!='leased' AND token IS NULL AND expires IS NULL)),
      CHECK((state='acked')=(receipt IS NOT NULL)), UNIQUE(stream,device,revision))""",
    "CREATE INDEX ops_ready ON outbox(stream,device,state,retry,queued)",
    """CREATE TRIGGER immutable_ops BEFORE UPDATE OF stream,device,message_id,payload,revision,queued ON outbox
       BEGIN SELECT RAISE(ABORT,'immutable operations outbox'); END""",
)


class OperationsStore:
    """Adapters bind stream and device for every write, claim and settlement."""
    def __init__(self, path, *, root, stream, mode, pvz, agent, point, device, create=False):
        self.root, self.path = Path(root), local_path(root,path)
        if mode not in ("test","production") or not c.codes(agent,point,device):
            raise ValueError("invalid bind")
        if type(pvz) is not str or not 1 <= len(pvz) <= 100 or any(ord(a)<32 for a in pvz):
            raise ValueError("invalid pvz")
        self.binding, self.stream, self.device = (mode,pvz,agent,point), stream, device
        self.scope = (stream.name, device)
        if not self.path.exists():
            if not create:
                raise ValueError("operations database required")
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(fd)
            with self._connect(initializing=True) as db, db:
                db.execute("BEGIN IMMEDIATE")
                for sql in DDL:
                    db.execute(sql)
                db.execute(f"PRAGMA application_id={APP_ID}")
                db.execute("PRAGMA user_version=1")
                db.execute("INSERT INTO binding VALUES(?,?,?,?)", self.binding)
        self.verify()

    @contextmanager
    def _connect(self, *, write=True, initializing=False):
        local_path(self.root,self.path)
        if not initializing:
            with self.path.open("rb") as file:
                header = file.read(72)
            if not header.startswith(b"SQLite format 3\x00") or int.from_bytes(header[68:72],"big") != APP_ID:
                raise ValueError("not an operations database")
        with closing(sqlite3.connect(self.path.as_uri()+("?mode=rw" if write else "?mode=ro"),
                                     uri=True, timeout=1)) as db:
            db.row_factory=sqlite3.Row
            if write:
                db.execute("PRAGMA synchronous=FULL")
            yield db

    def _verify(self, db):
        if (db.execute("PRAGMA application_id").fetchone()[0] != APP_ID or
                db.execute("PRAGMA user_version").fetchone()[0] != 1 or
                [tuple(r) for r in db.execute("SELECT * FROM binding")] != [self.binding]):
            raise ValueError("operations binding mismatch")

    def verify(self, profile=None):
        with self._connect(write=False) as db:
            self._verify(db)
            if profile:
                self._map(db, profile)

    @contextmanager
    def _write(self):
        with self._connect() as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._verify(db)
            yield db

    def _map(self, db, profile):
        version = profile["schemaVersion"]
        binary = c.canonical(c.profile(self.stream, profile))
        row = db.execute("SELECT map FROM profiles WHERE stream=? AND version=?",(self.scope[0],version)).fetchone()
        if row and row[0] != binary:
            raise ValueError("profile version rebound")
        return row, binary

    def record(self, reading, reason, observed, profile, *, now_ms, heartbeat_ms):
        self.stream.validate_reading(reason, reading)
        if not 1 <= heartbeat_ms <= 86_400_000 or c.millis(observed)>now_ms+30_000:
            raise ValueError("invalid freshness inputs")
        signature = c.canonical([reason,reading])
        version = profile["schemaVersion"]
        with self._write() as db:
            row, pb = self._map(db,profile)
            if not row:
                db.execute("INSERT INTO profiles VALUES(?,?,?)",(self.scope[0],version,pb))
            latest = db.execute("SELECT * FROM latest WHERE stream=? AND device=?",self.scope).fetchone()
            if latest and observed <= latest["observed"]:
                if observed == latest["observed"] and signature != latest["signature"]:
                    raise ValueError("same-time observation conflict")
                return "unchanged" if observed == latest["observed"] else "stale"
            publish = (not latest or signature != latest["signature"] or
                       c.millis(observed)-c.millis(latest["published"]) >= heartbeat_ms)
            revision = (latest["revision"] if latest else 0)+int(publish)
            if publish:
                self._enqueue(db, reading, reason, observed, profile, now_ms, revision, str(uuid4()))
            db.execute("INSERT OR REPLACE INTO latest VALUES(?,?,?,?,?,?)",
                       (*self.scope,observed,signature,revision,observed if publish else latest["published"]))
            return "recorded" if publish else "unchanged"

    def record_copy_attempt(self, reading, reason, observed, profile, *, now_ms):
        """Backward-compatible scope check for the original Copy adapter."""
        from .copy_result import COPY

        if self.stream != COPY:
            raise ValueError("copy result scope required")
        return self.record_run(reading, reason, observed, profile, now_ms=now_ms)

    def record_run(self, reading, reason, observed, profile, *, now_ms):
        """One completion = one durable UUID outbox event regardless of timestamp order."""
        if self.stream.validate_envelope is None or "runId" not in self.stream.fields:
            raise ValueError("run result scope required")
        self.stream.validate_reading(reason, reading)
        if c.millis(observed)>now_ms+30_000:
            raise ValueError("invalid completion time")
        mid = reading["runId"]
        with self._write() as db:
            row, pb = self._map(db, profile)
            existing = db.execute("SELECT stream,device,payload FROM outbox WHERE message_id=?", (mid,)).fetchone()
            if existing is not None:
                if tuple(existing)[:2] != self.scope:
                    raise ValueError("attempt identity conflict")
                prior = c.strict_json(existing["payload"])
                saved_profile = db.execute("SELECT map FROM profiles WHERE stream=? AND version=?",
                                          (self.scope[0],prior["schemaVersion"])).fetchone()
                if saved_profile is None:
                    raise ValueError("missing run profile")
                mapping = c.profile(self.stream,c.strict_json(saved_profile[0]))["fields"]
                if (prior["observedAt"] != observed or prior["reason"] != reason or
                        prior["payload"] != {wire: reading[key] for key, wire in mapping.items()}):
                    raise ValueError("attempt identity conflict")
                return "duplicate"
            version=profile["schemaVersion"]
            if not row:
                db.execute("INSERT INTO profiles VALUES(?,?,?)",(self.scope[0],version,pb))
            revision=db.execute("SELECT coalesce(max(revision),0)+1 FROM outbox WHERE stream=? AND device=?",
                                self.scope).fetchone()[0]
            self._enqueue(db,reading,reason,observed,profile,now_ms,revision,mid)
            return "recorded"

    def _enqueue(self, db, reading, reason, observed, profile, now_ms, revision, mid):
        version = profile["schemaVersion"]
        if db.execute("""SELECT count(*) FROM outbox WHERE stream=? AND device=?
                         AND state IN ('pending','leased')""",self.scope).fetchone()[0] >= 10000:
            raise ValueError("operations queue full")
        _,_,agent,point = self.binding
        msg = c.validate(self.stream, dict(schemaVersion=version,stream=self.scope[0],
            messageId=mid,agentCode=agent,pickupPointCode=point,deviceCode=self.device,
            revision=revision,observedAt=observed,reason=reason,
            payload={wire:reading[key] for key, wire in profile["fields"].items()}), {version:profile})
        encoded = c.canonical(msg)
        if len(encoded)>16*1024:
            raise ValueError("operations payload too large")
        db.execute("""INSERT INTO outbox(stream,device,message_id,payload,revision,queued,retry)
                      VALUES(?,?,?,?,?,?,?)""",(*self.scope,mid,encoded,revision,now_ms,now_ms))

    def defer_delivery(self, until_ms):
        with self._write() as db:
            save_pause(db,self.scope,until_ms)

    def claim(self, now_ms, limit, lease_ms, max_bytes=65536):
        result = []
        if not (type(limit) is int and 1 <= limit <= 1000 and lease_ms > 0 and max_bytes > 0):
            raise ValueError("invalid lease")
        with self._write() as db:
            check_pause(db,self.scope,now_ms)
            db.execute("""UPDATE outbox SET state='pending',token=NULL,expires=NULL
                          WHERE stream=? AND device=? AND state='leased' AND expires<=?""",(*self.scope,now_ms))
            rows = db.execute("""SELECT message_id,payload,attempts FROM outbox WHERE stream=? AND device=?
                      AND state='pending' AND retry<=? ORDER BY retry,queued,revision LIMIT ?""",
                      (*self.scope,now_ms,limit)).fetchall()
            for row in rows:
                if len(row["payload"])>max_bytes:
                    break
                max_bytes -= len(row["payload"])
                token = uuid4().hex
                db.execute("""UPDATE outbox SET state='leased',token=?,expires=?,attempts=attempts+1
                              WHERE stream=? AND device=? AND message_id=?""",
                           (token,now_ms+lease_ms,*self.scope,row["message_id"]))
                result.append(dict(message_id=row["message_id"], payload_json=row["payload"].decode("utf-8"),
                                   attempts=row["attempts"]+1,lease_token=token))
        return result

    def settle(self,message_id,lease_token,outcome,now_ms,*,receipt_id=None,retry_at_ms=None,error_code=None):
        if outcome not in ("acked","pending","quarantined") or (outcome=="acked")!=bool(receipt_id):
            raise ValueError("invalid settlement")
        with self._write() as db:
            changed = db.execute("""UPDATE outbox SET state=?,token=NULL,expires=NULL,receipt=?,error=?,
                                 retry=coalesce(?,retry) WHERE stream=? AND device=?
                                 AND message_id=? AND state='leased' AND token=? AND expires>?""",
                (outcome,receipt_id,error_code,retry_at_ms,*self.scope,message_id,lease_token,now_ms)).rowcount==1
            if changed and outcome=="acked":
                remember_ack(db,*self.scope,now_ms)
            return changed
