"""Transactional SQLite writer for trusted, lab-only camera samples."""
from contextlib import contextmanager, closing
from pathlib import Path
import json
import sqlite3
import uuid

from pipeline_contract import canonical, key_of, millis, validate_message, validate_sample

MAX_MESSAGE_BYTES = 16 * 1024
DDL = """
CREATE TABLE technical_measurement (
  sample_id TEXT PRIMARY KEY NOT NULL,
  entity_key TEXT NOT NULL,
  observed_ms INTEGER NOT NULL,
  recorded_ms INTEGER NOT NULL,
  body TEXT NOT NULL CHECK (json_valid(body)),
  UNIQUE(entity_key, observed_ms)
) STRICT;
CREATE INDEX technical_measurement_time ON technical_measurement(recorded_ms);
CREATE TABLE technical_projection (
  entity_key TEXT PRIMARY KEY NOT NULL,
  sample_id TEXT NOT NULL REFERENCES technical_measurement(sample_id),
  observed_ms INTEGER NOT NULL,
  revision INTEGER NOT NULL CHECK(revision > 0),
  last_queued_ms INTEGER NOT NULL,
  last_queued_until_ms INTEGER NOT NULL
) STRICT;
"""

class SampleConflict(ValueError):
    """The same identity/time was used with different content."""

def _exec_transactional(db, script):
    sql = ""
    for line in script.splitlines(keepends=True):
        sql += line
        if not sqlite3.complete_statement(sql):
            continue
        if not sql.lstrip().lower().startswith("pragma"):
            db.execute(sql)
        sql = ""
    if sql.strip():
        raise ValueError("incomplete schema")

class Store:
    def __init__(self, lab_root, name="agent.sqlite", *, timeout_ms=1000, queue_limit=10_000):
        root = Path(lab_root)
        if not root.is_dir() or root.is_symlink() or root.resolve() != root.absolute():
            raise ValueError("use a real, existing synthetic run directory")
        if not isinstance(name,str) or not name.endswith(".sqlite") or Path(name).name != name or ":" in name or "\\" in name:
            raise ValueError("database name must be local and simple")
        if type(queue_limit) is not int or queue_limit < 1:
            raise ValueError("invalid queue limit")
        self.path = root.resolve() / name
        self.timeout_ms = max(0, min(5000, int(timeout_ms)))
        self.queue_limit = queue_limit
        with self.connect() as db:
            if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise RuntimeError("SQLite WAL unavailable")
            db.execute("BEGIN IMMEDIATE")
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0:
                script = Path(__file__).with_name("sqlite").joinpath("schema.sql").read_text()
                # Skip connection PRAGMAs (WAL/foreign_keys/busy configured by this class).
                script = "\n".join(l for l in script.splitlines() if not l.startswith("PRAGMA")) + "\n"
                _exec_transactional(db, script)
                version = 1
            if version == 1:
                if not {"outbox","observation","kpi_window_revision"} <= {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}:
                    raise ValueError("unknown prototype layout")
                _exec_transactional(db, DDL)
                db.execute("PRAGMA user_version=2")
            elif version != 2:
                raise ValueError("unsupported schema version")
            db.commit()

    def _check_paths(self):
        for suffix in ("","-wal","-shm","-journal"):
            p = self.path.with_name(self.path.name+suffix)
            if p.is_symlink() or (p.exists() and (not p.is_file() or p.stat().st_nlink != 1)):
                raise ValueError("unsafe SQLite path")

    @contextmanager
    def connect(self):
        self._check_paths()
        with closing(sqlite3.connect(self.path, isolation_level=None,timeout=self.timeout_ms/1000)) as db:
            db.row_factory=sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA synchronous=FULL")
            yield db

    @contextmanager
    def write(self):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def record(self, sample, now_ms, refresh_ms):
        validate_sample(sample)
        observation = millis(sample["observedAt"])
        deadline = millis(sample["validUntil"])
        if type(now_ms) is not int or now_ms < 0 or observation > now_ms + 30_000:
            raise ValueError("observation too far in future")
        if type(refresh_ms) is not int or not 0 < refresh_ms < deadline - observation:
            raise ValueError("refresh interval must fit validity horizon")
        entity = key_of(sample)
        body = canonical(sample)
        with self.write() as db:
            prior=db.execute("SELECT body FROM technical_measurement WHERE sample_id=? OR (entity_key=? AND observed_ms=?)",
                             (sample["sampleId"],entity,observation)).fetchall()
            if prior:
                previous=json.loads(prior[0]["body"])
                # Different producer IDs at the same time may carry an identical measurement.
                if len(prior)==1 and (previous == sample or previous | {"sampleId":sample["sampleId"]} == sample):
                    return {"status":"duplicate"}
                raise SampleConflict("duplicate identity with different data")
            db.execute("INSERT INTO technical_measurement VALUES(?,?,?,?,?)",(sample["sampleId"],entity,observation,now_ms,body))
            row=db.execute("""SELECT p.*, m.body FROM technical_projection p JOIN technical_measurement m
                              ON m.sample_id=p.sample_id WHERE p.entity_key=?""",(entity,)).fetchone()
            if row and observation < row["observed_ms"]:
                return {"status":"stale"}
            state=lambda s: (s["quality"],s["value"],s["reason"])
            changed = not row or state(sample)!=state(json.loads(row["body"]))
            refresh = row and (observation-row["last_queued_ms"] >= refresh_ms or deadline < row["last_queued_until_ms"])
            revision = row["revision"] if row else 0
            msg=None
            if changed or refresh:
                count=db.execute("SELECT count(*) FROM outbox WHERE state IN ('pending','leased')").fetchone()[0]
                if count >= self.queue_limit:
                    raise OverflowError("unconfirmed outbox has reached its limit")
                revision += 1
                msg={k:v for k,v in sample.items() if k!="sampleId"}
                msg.update(schemaVersion=1,messageId=str(uuid.uuid4()),stream="technical_state",entityKey=entity,revision=revision)
                payload=canonical(validate_message(msg))
                if len(payload.encode("utf-8")) > MAX_MESSAGE_BYTES:
                    raise ValueError("message exceeds bound")
                db.execute("""INSERT INTO outbox(message_id,schema_version,stream,entity_key,revision,
                    payload_json,queued_at_ms,retry_at_ms) VALUES(?,1,'technical_state',?,?,?,?,?)""",
                    (msg["messageId"],entity,revision,payload,now_ms,now_ms))
            db.execute("""INSERT INTO technical_projection VALUES (?,?,?,?,?,?)
                ON CONFLICT(entity_key) DO UPDATE SET sample_id=excluded.sample_id,
                observed_ms=excluded.observed_ms,revision=excluded.revision,last_queued_ms=excluded.last_queued_ms,
                last_queued_until_ms=excluded.last_queued_until_ms""",
                (entity,sample["sampleId"],observation,revision,observation if msg else row["last_queued_ms"],
                 deadline if msg else row["last_queued_until_ms"]))
            return {"status":"queued" if msg else "recorded","message":msg}

    def claim(self, now_ms, limit, lease_ms, max_bytes=1024*1024):
        if not 1 <= limit <= 1000 or lease_ms <= 0 or max_bytes <= 0:
            raise ValueError("invalid queue claim")
        with self.write() as db:
            db.execute("""UPDATE outbox SET state='pending',lease_token=NULL,lease_until_ms=NULL
                          WHERE state='leased' AND lease_until_ms<=?""",(now_ms,))
            rows=db.execute("""SELECT message_id,payload_json,attempts FROM outbox WHERE state='pending'
                AND retry_at_ms<=? ORDER BY retry_at_ms,queued_at_ms,message_id LIMIT ?""",(now_ms,limit)).fetchall()
            result=[]
            for row in rows:
                size=len(row["payload_json"].encode("utf-8"))
                if size > max_bytes:
                    break
                max_bytes -= size
                token=uuid.uuid4().hex
                db.execute("""UPDATE outbox SET state='leased', attempts=attempts+1,
                    lease_token=?,lease_until_ms=? WHERE message_id=?""",(token,now_ms+lease_ms,row["message_id"]))
                result.append(dict(row)|{"lease_token":token,"attempts":row["attempts"]+1})
            return result

    def settle(self, message_id, lease_token, outcome, now_ms, *, receipt_id=None,retry_at_ms=None,error_code=None):
        if outcome not in ("acked","pending","quarantined") or (outcome=="acked" and not receipt_id):
            raise ValueError("invalid queue disposition")
        if outcome=="pending" and (type(retry_at_ms) is not int or retry_at_ms<now_ms):
            raise ValueError("missing retry time")
        with self.write() as db:
            return db.execute("""UPDATE outbox SET state=?, lease_token=NULL,lease_until_ms=NULL,
                retry_at_ms=coalesce(?,retry_at_ms), acked_at_ms=?, receipt_id=?,last_error_code=?
                WHERE message_id=? AND state='leased' AND lease_token=? AND lease_until_ms>?""",
                (outcome,retry_at_ms,now_ms if outcome=="acked" else None,
                 receipt_id if outcome=="acked" else None,error_code,message_id,lease_token,now_ms)).rowcount==1

    def snapshot(self):
        with self.connect() as db:
            q = db.execute("""SELECT state,count(*) AS n,min(queued_at_ms) AS oldest
                              FROM outbox GROUP BY state""")
            return {r["state"]:{"count":r["n"],"oldest_ms":r["oldest"]} for r in q}

    def backup(self, name="backup.sqlite"):
        if name == self.path.name or not isinstance(name,str) or Path(name).name!=name or ":" in name or "\\" in name or not name.endswith(".sqlite"):
            raise ValueError("unsafe backup name")
        target=self.path.parent / name
        with target.open("xb"):
            pass
        try:
            with self.connect() as db, closing(sqlite3.connect(target)) as backup:
                db.backup(backup)
                if backup.execute("PRAGMA integrity_check").fetchone()[0]!="ok":
                    raise RuntimeError("backup integrity failure")
        except BaseException:
            target.unlink(missing_ok=True)
            raise
        return target
