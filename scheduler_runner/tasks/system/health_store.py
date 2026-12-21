"""Dedicated pilot SQLite. Never migrates or opens the shared runtime DB for writes."""
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3
from uuid import uuid4
from ...utils.delivery.pause import check_pause, save_pause

from . import health_contract as c
from ...utils.delivery.ack_marks import remember_ack

APP_ID=0x50565A48
SCHEMA = (
    "CREATE TABLE binding(mode TEXT, pvz TEXT, agent TEXT, point TEXT, device TEXT)",
    "CREATE TABLE profiles(version INTEGER PRIMARY KEY, map BLOB NOT NULL)",
    "CREATE TABLE history(observed TEXT PRIMARY KEY, reading BLOB NOT NULL)",
    """CREATE TABLE latest(id INTEGER PRIMARY KEY CHECK(id=1), observed TEXT NOT NULL,
                          signature BLOB NOT NULL, reading BLOB NOT NULL, revision INTEGER NOT NULL,
                          published TEXT NOT NULL)""",
    """CREATE TABLE outbox(message_id TEXT PRIMARY KEY, payload BLOB NOT NULL,
            revision INTEGER UNIQUE NOT NULL, queued INTEGER NOT NULL, retry INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'pending'
            CHECK(state IN ('pending','leased','acked','quarantined')),
            token TEXT, expires INTEGER, receipt TEXT, error TEXT,
            CHECK ((state='leased' AND token IS NOT NULL AND expires IS NOT NULL)
                OR (state!='leased' AND token IS NULL AND expires IS NULL)),
            CHECK ((state='acked')=(receipt IS NOT NULL)))""",
    "CREATE INDEX outbox_ready ON outbox(state,retry,queued)",
    """CREATE TRIGGER immutable BEFORE UPDATE OF message_id,payload,revision,queued ON outbox
       BEGIN SELECT RAISE(ABORT,'immutable health outbox'); END""",
)


def local_path(root,path):
    root, path = Path(root),Path(path)
    if (not root.is_absolute() or not root.is_dir() or root.resolve()!=root
            or not path.is_absolute() or path.parent!=root or path.resolve()!=path):
        raise ValueError("use_an_existing_absolute_local_root")
    for suffix in ("","-wal","-shm","-journal"):
        candidate=path.with_name(path.name+suffix)
        if candidate.is_symlink() or (candidate.exists() and
                (not candidate.is_file() or candidate.stat().st_nlink!=1)):
            raise ValueError("unsafe_health_file")
    return path


class HealthStore:
    def __init__(self, path, *, root, mode, agent, point, device, pvz, create=False):
        self.root, self.path=Path(root), local_path(root,path)
        if mode not in ("test","production") or not all(type(v) is str and c.CODE.fullmatch(v)
                                                       for v in (agent,point,device)):
            raise ValueError("invalid_health_scope")
        if type(pvz) is not str or not 1<=len(pvz)<=100 or any(ord(ch)<32 for ch in pvz):
            raise ValueError("invalid_local_pvz")
        self.binding=mode,pvz,agent,point,device
        if not self.path.exists():
            if not create:
                raise ValueError("health_store_required")
            # Refuse to overwrite files. A failed initialization remains isolated
            # and requires operator inspection, never automatic repair or reset.
            with self.path.open("xb"):
                pass
            with self._connect() as db:
                db.execute("BEGIN IMMEDIATE")
                for statement in SCHEMA:
                    db.execute(statement)
                db.execute(f"PRAGMA application_id={APP_ID}")
                db.execute("PRAGMA user_version=1")
                db.execute("INSERT INTO binding VALUES(?,?,?,?,?)",self.binding)
                db.commit()
        self.verify()

    @contextmanager
    def _connect(self, read=False):
        local_path(self.root,self.path)
        with closing(sqlite3.connect(self.path.as_uri()+("?mode=ro" if read else "?mode=rw"),
                                     uri=True, timeout=1)) as db:
            db.row_factory=sqlite3.Row
            if not read:
                db.execute("PRAGMA synchronous=FULL")
            yield db

    def _verify(self, db):
        if (db.execute("PRAGMA application_id").fetchone()[0]!=APP_ID
                or db.execute("PRAGMA user_version").fetchone()[0]!=1
                or [tuple(r) for r in db.execute("SELECT * FROM binding")]!=[self.binding]):
            raise ValueError("health_store_binding_or_format")

    def verify(self):
        with self._connect(read=True) as db:
            self._verify(db)

    @contextmanager
    def _write(self):
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            self._verify(db)
            yield db
            db.commit()

    def record(self, snapshot, cfg, now_ms, heartbeat_ms):
        if type(heartbeat_ms) is not int or heartbeat_ms<1:
            raise ValueError("invalid_heartbeat")
        observed,data,reason=snapshot
        if timestamp_ms(observed)>now_ms+30_000:
            raise ValueError("health_observed_in_future")
        signal=c.signature(data,reason)
        body=c.canonical([reason,data])
        _,_,agent,point,device=self.binding
        version=cfg["schemaVersion"]
        with self._write() as db:
            map_bytes=c.canonical(c.profile(cfg))
            row=db.execute("SELECT map FROM profiles WHERE version=?",(version,)).fetchone()
            if row and row[0]!=map_bytes:
                raise ValueError("health_profile_version_rebound")
            if row is None:
                db.execute("INSERT INTO profiles VALUES(?,?)",(version,map_bytes))
            latest=db.execute("SELECT * FROM latest").fetchone()
            previous=db.execute("SELECT reading FROM history WHERE observed=?",(observed,)).fetchone()
            if previous is not None:
                if body!=previous[0]:
                    raise ValueError("health_observation_conflict")
                return "unchanged"
            db.execute("INSERT INTO history VALUES(?,?)",(observed,body))
            # Compact accepted history of at most 2,048 observations; queued
            # messages and latest projection are independent and never pruned here.
            db.execute("""DELETE FROM history WHERE observed IN (
                       SELECT observed FROM history ORDER BY observed DESC LIMIT -1 OFFSET 2048)""")
            if latest and observed<=latest["observed"]:
                if observed==latest["observed"] and body!=latest["reading"]:
                    raise ValueError("health_observation_conflict")
                return "unchanged" if observed==latest["observed"] else "stale"
            publish=(not latest or signal!=latest["signature"]
                     or timestamp_ms(observed)-timestamp_ms(latest["published"])>=heartbeat_ms)
            revision=(latest["revision"] if latest else 0)+int(publish)
            if publish:
                if db.execute("SELECT count(*) FROM outbox WHERE state IN ('pending','leased')").fetchone()[0]>=10_000:
                    raise ValueError("health_outbox_full")
                mid=str(uuid4())
                msg=c.validate(dict(schemaVersion=version,stream=c.STREAM,messageId=mid,
                                    agentCode=agent,pickupPointCode=point,deviceCode=device,
                                    revision=revision,observedAt=observed,reason=reason,
                                    payload={v:data[k] for k,v in cfg["fields"].items()}),{version:cfg})
                encoded=c.canonical(msg)
                if len(encoded)>16*1024:
                    raise ValueError("health_message_too_large")
                db.execute("INSERT INTO outbox(message_id,payload,revision,queued,retry) VALUES(?,?,?,?,?)",
                           (mid,encoded,revision,now_ms,now_ms))
            db.execute("INSERT OR REPLACE INTO latest VALUES(1,?,?,?,?,?)",
                       (observed,signal,body,revision,observed if publish else latest["published"]))
            return "recorded" if publish else "unchanged"

    def defer_delivery(self, until_ms):
        with self._write() as db:
            save_pause(db,(c.STREAM,),until_ms)

    def claim(self, now_ms, limit, lease_ms, max_bytes=65536):
        result=[]
        with self._write() as db:
            check_pause(db,(c.STREAM,),now_ms)
            db.execute("""UPDATE outbox SET state='pending',token=NULL,expires=NULL
                          WHERE state='leased' AND expires<=?""",(now_ms,))
            rows=db.execute("""SELECT message_id,payload,attempts FROM outbox
                WHERE state='pending' AND retry<=? ORDER BY retry,queued,revision LIMIT ?""",(now_ms,limit)).fetchall()
            for row in rows:
                if len(row["payload"])>max_bytes: break
                max_bytes-=len(row["payload"])
                token=uuid4().hex
                db.execute("""UPDATE outbox SET state='leased',token=?,expires=?,attempts=attempts+1
                              WHERE message_id=?""",(token,now_ms+lease_ms,row["message_id"]))
                result.append(dict(message_id=row["message_id"],payload_json=row["payload"].decode(),
                                   attempts=row["attempts"]+1,lease_token=token))
        return result

    def settle(self, message_id, lease_token, outcome, now_ms, *,
               receipt_id=None,retry_at_ms=None,error_code=None):
        if outcome not in ("acked","pending","quarantined") or (outcome=="acked" and not receipt_id):
            raise ValueError("invalid_health_settlement")
        with self._write() as db:
            changed = db.execute("""UPDATE outbox SET state=?,token=NULL,expires=NULL,
                 receipt=?,error=?,retry=coalesce(?,retry)
                 WHERE message_id=? AND state='leased' AND token=? AND expires>?""",
                 (outcome,receipt_id,error_code,retry_at_ms,message_id,lease_token,now_ms)).rowcount==1
            if changed and outcome=="acked":
                remember_ack(db,c.STREAM,"",now_ms)
            return changed


def timestamp_ms(stamp):
    from datetime import datetime
    return int(datetime.fromisoformat(stamp[:-1]+"+00:00").timestamp()*1000)
