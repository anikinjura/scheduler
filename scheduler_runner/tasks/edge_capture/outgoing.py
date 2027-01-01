"""v4 diagnostics producer and fixed route view over the shared local outbox."""
from contextlib import closing
from datetime import datetime, timezone, timedelta
import json
from uuid import uuid4

from .contract import STREAM, METRICS, entity, window, build, wire_bytes, profile_bytes
from .ingress import SOURCES, canonical
from .store import EdgeStore, _require
from ...agent.storage import shared_schema as schema
from ...agent.storage.shared_sqlite import SharedSQLiteStore


def extend_outbox(db):
    for sql in schema.V4_EDGE:
        db.execute(sql)
    cols=",".join(row[1] for row in db.execute("PRAGMA table_info(outbox)"))
    db.execute(schema.V4_OUTBOX)
    db.execute(f"INSERT INTO outbox_v4({cols}) SELECT {cols} FROM outbox")
    for left,right in (("outbox","outbox_v4"),("outbox_v4","outbox")):
        _require(db.execute(f"SELECT {cols} FROM {left} EXCEPT SELECT {cols} FROM {right}").fetchone() is None,
                 "old_outbox_changed")
    db.execute("DROP TABLE outbox")
    db.execute("ALTER TABLE outbox_v4 RENAME TO outbox")
    for sql in schema.V4_INDEXES:
        db.execute(sql)


class _Queue(SharedSQLiteStore):
    _stream=STREAM


class SummaryStore(EdgeStore):
    def __init__(self,path,*,state_root,mode,scope,queue_limit=10_000,origin=None,operation="collect"):
        super().__init__(path,state_root=state_root,mode=mode,scope=scope,origin=origin,operation=operation)
        self.queue=_Queue(path,state_root=state_root,mode=mode,agent_code=scope.agent,queue_limit=queue_limit)
        with closing(self.queue._connect(read_only=True)) as db:
            _require(self.queue._verify(db) in (4,5),"edge_requires_v4")

    def build(self,day,source,profile,*,wait_seconds=300,now=None,preview=False):
        if self.agent.mode == "production":
            _require(self.auth.operation == "collect" and wait_seconds == 300 and not preview,
                     "edge_collect_disabled")
            from .amqp_transport import _trusted_profile
            _trusted_profile(profile)
        _require(type(source) is str and source in SOURCES,"invalid_source")
        _require(type(wait_seconds) is int and 0<=wait_seconds<=86400,"invalid_wait")
        now=datetime.now(timezone.utc) if now is None else now
        start,end=window(day)
        if self.auth:
            _require(now <= datetime.now(timezone.utc), "window_open")
        _require(now>=datetime.fromisoformat(end[:-1]+"+00:00")+timedelta(seconds=wait_seconds),"window_open")
        key=entity(self.scope,source,day)
        mapping=profile_bytes(profile)
        with self.queue._write() as db:
            self._verify(db)
            version=db.execute("SELECT map FROM edge_wire_profiles WHERE version=?",(profile.version,)).fetchone()
            _require(version is None or version[0]==mapping,"profile_version_rebound")
            evidence=[]
            totals=None
            for row in db.execute("""SELECT r.key,r.body FROM edge_capture_receipt r JOIN edge_live_keys l
                    ON l.kind='snapshot-batch' AND l.key=r.key WHERE r.day=? ORDER BY r.key""",(day,)):
                capture=json.loads(row["body"])
                if capture["source"]!=source:
                    continue
                totals={k:0 for k in METRICS} if totals is None else totals
                for field in METRICS:
                    totals[field]+=capture[field]
                evidence.append(row["key"])
            if totals is None:
                for row in db.execute("""SELECT r.key,r.body FROM edge_observation r JOIN edge_live_keys l
                    ON l.kind='snapshot' AND l.key=r.key WHERE r.day=? ORDER BY r.key""",(day,)):
                    if json.loads(row["body"])["source"]==source:
                        evidence.append(row["key"])
            if not evidence:
                return {"status":"no_evidence"}
            fact=canonical(totals)
            tail=db.execute("SELECT revision,fact FROM edge_summaries WHERE entity_key=? ORDER BY revision DESC LIMIT 1",(key,)).fetchone()
            revision=1 if tail is None else tail["revision"]+1
            if preview:
                return {"status":"preview","message":build(self.scope,source,day,totals,revision,str(uuid4()),profile)}
            if tail is not None and tail["fact"]==fact:
                return {"status":"unchanged","revision":tail["revision"]}
            self.queue._check_queue_limit(db)
            mid=str(uuid4())
            message=build(self.scope,source,day,totals,revision,mid,profile)
            body=wire_bytes(message,{profile.version:profile})
            db.execute("INSERT OR IGNORE INTO edge_wire_profiles VALUES (?,?)",(profile.version,mapping))
            db.execute("INSERT INTO edge_summaries VALUES (?,?,?,?)",(key,revision,fact,canonical(evidence)))
            ms=int(now.timestamp()*1000)
            db.execute("""INSERT INTO outbox(stream,message_id,edge_key,revision,edge_schema_version,
                       payload,queued_at_ms,retry_at_ms) VALUES (?,?,?,?,?,?,?,?)""",
                       (STREAM,mid,key,revision,profile.version,body,ms,ms))
            return {"status":"queued","messageId":mid,"revision":revision}

    def build_due(self,profile,*,wait_seconds=300,now=None):
        """Manual catch-up entry point; no timer/daemon installation."""
        now=datetime.now(timezone.utc) if now is None else now
        with closing(self.queue._connect(read_only=True)) as db:
            days=db.execute("""SELECT DISTINCT day FROM
                  (SELECT r.day FROM edge_capture_receipt r JOIN edge_live_keys l ON l.kind='snapshot-batch' AND l.key=r.key
                   UNION SELECT r.day FROM edge_observation r JOIN edge_live_keys l ON l.kind='snapshot' AND l.key=r.key)
                  ORDER BY day""").fetchall()
        return [self.build(day[0],source,profile,wait_seconds=wait_seconds,now=now)
                for day in days if now>=datetime.fromisoformat(window(day[0])[1][:-1]+"+00:00")+timedelta(seconds=wait_seconds)
                for source in sorted(SOURCES)]
