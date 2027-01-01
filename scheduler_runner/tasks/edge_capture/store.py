"""One logical Edge adapter on the agent's marked SQLite; no Edge outbox in v3."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import time
from uuid import uuid4

from .ingress import NormalizedBatch, Scope, Rejected, canonical
from .price_model import PriceObservation
from ...agent.storage import shared_schema as schema
from ...agent.storage.shared_schema import EDGE_TABLES as TABLES
from ...agent.storage.shared_sqlite import SharedSQLiteStore
from ...agent.storage.sqlite_backup import backup_and_verify
from ...agent.storage.sqlite_checks import check_integrity


def _require(test, reason):
    if not test:
        raise Rejected(reason)


def _edge_binding(db, scope):
    row=db.execute("SELECT point,profile FROM edge_binding WHERE id=1").fetchone()
    _require(row is not None and tuple(row)==(scope.point,scope.profile),"edge_binding_mismatch")


def migrate(agent: SharedSQLiteStore, scope: Scope, backup_path, *, target_version=3, origin=None):
    """Offline migration of a test copy or the dedicated pilot file."""
    _require(isinstance(agent, SharedSQLiteStore) and agent.owns_schema and
             type(scope) is Scope and
             agent.agent_code==scope.agent,"edge_test_scope_required")
    _require(target_version in (3,4,5),"invalid_schema_target")
    if agent.mode != "test":
        from . import registered
        auth = registered.check(agent.path, agent.root, scope, origin)
    backup=Path(backup_path)
    agent.validate_location(backup,state_root=agent.root)
    _require(backup!=agent.path,"invalid_backup_location")
    with agent._write() as db:
        version=agent._verify(db)
        if agent.mode != "test":
            _require(agent._home(db) == auth.site.local.pvz_id, "edge_home_mismatch")
        if version>=target_version:
            _edge_binding(db,scope)
            check_integrity(db)
            return False
        _require(version==target_version-1,f"edge_requires_v{target_version-1}")
        if version>=3:
            _edge_binding(db,scope)
        check_integrity(db)
        names=("binding","facts","latest","profiles","camera_facts","camera_latest","camera_profiles","outbox")
        if version>=3:
            names+=("edge_binding","edge_ingress_receipt","edge_file_progress",*TABLES.values())
        if version>=4:
            names+=("edge_live_keys","edge_wire_profiles","edge_summaries")
        # The helper's second, read-only connection snapshots the committed DB
        # under the RESERVED lock this writer is holding.
        backup_and_verify(backup,db,reader=lambda: agent._connect(read_only=True),
                          expected_version=version,read_version=agent._verify,tables=names,
                          error=Rejected,exists_code="backup_exists",
                          version_code="backup_invalid_version",data_code="backup_data_mismatch")
        if target_version==3:
            for sql in schema.V3_EDGE:
                db.execute(sql)
            db.execute("INSERT INTO edge_binding VALUES (1,?,?)",(scope.point,scope.profile))
        elif target_version==4:
            from .outgoing import extend_outbox
            extend_outbox(db)
        else:
            for sql in schema.V5_PRICE:
                db.execute(sql)
        check_integrity(db)
        db.execute(f"PRAGMA user_version={target_version}")
        return True


class EdgeStore:
    """Open a bound Edge file; one short transaction per packet/segment."""

    def __init__(self, path, *, state_root, mode, scope, limit=30_000, metadata_limit=20_000,
                 price_limit=30_000, provenance_limit=60_000, origin=None, operation="collect"):
        _require(mode in ("test","production") and type(scope) is Scope,"edge_test_scope_required")
        self.auth = None
        if mode == "production":
            from . import registered
            self.auth = registered.check(path, state_root, scope, origin, operation)
        _require(type(limit) is int and limit>0 and type(metadata_limit) is int and metadata_limit>0,"invalid_limit")
        self.agent=SharedSQLiteStore(path,state_root=state_root,mode=mode,agent_code=scope.agent)
        self.scope,self.limit,self.metadata_limit=scope,limit,metadata_limit
        _require(type(price_limit) is int and price_limit>0 and type(provenance_limit) is int and provenance_limit>0,
                 "invalid_price_limit")
        self.price_limit,self.provenance_limit=price_limit,provenance_limit
        with closing(self.agent._connect(read_only=True)) as db:
            self._verify(db)

    def _verify(self, db):
        version = self.agent._verify(db)
        _require(version in (3,4,5),"edge_requires_v3")
        if self.agent.mode == "production":
            self.auth.recheck()
            _require(self.agent._home(db) == self.auth.site.local.pvz_id and version == 5,
                     "edge_pilot_binding")
        _edge_binding(db,self.scope)

    def _check(self,batch,source):
        _require(type(batch) is NormalizedBatch and batch.scope==self.scope and batch.source==source,"edge_batch_scope")

    def _rows(self,db,rows):
        inserted=duplicates=0
        # Quotas are isolated from KPI and camera and bound only Edge rows.
        counts={}
        for row in rows:
            table=TABLES[row.kind]
            found=db.execute(f"SELECT body FROM {table} WHERE key=?",(row.key,)).fetchone()
            if found:
                _require(found[0]==row.data,"edge_row_conflict")
                duplicates+=1
                continue
            if table not in counts:
                counts[table]=db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            _require(counts[table] < self.limit,"edge_storage_limit")
            db.execute(f"INSERT INTO {table} VALUES (?,?,?)",(row.key,row.day,row.data))
            counts[table]+=1
            inserted+=1
        return inserted,duplicates

    def commit(self,batch):
        return self._commit(batch,None)

    def commit_prices(self,batch,prices):
        """One priced v2 batch; no alternative diagnostic-only acknowledgement."""
        _require(type(prices) is tuple,"invalid_price_batch")
        _require(all(type(price) is PriceObservation and price.scope==self.scope for price in prices),
                 "price_scope_mismatch")
        self._check(batch,"live")
        prefix=":".join((self.scope.agent,self.scope.point,self.scope.profile))+":"
        expected={prefix+row.key.removeprefix("snapshot:") for row in batch.rows if row.kind=="snapshot"}
        _require(len(prices)==len(expected) and {p.key for p in prices}==expected,"price_rows_mismatch")
        return self._commit(batch,prices)

    def _commit(self,batch,prices):
        _require(not self.auth or self.auth.operation == "collect", "edge_collect_disabled")
        self._check(batch,"live")
        objective=dict(rows=[(r.kind,r.key,r.day,r.data.decode("ascii")) for r in batch.rows],
                       duplicates=batch.duplicates)
        if prices is not None:
            objective["priceIngressVersion"]=2
            objective["prices"]=[(p.key,p.at,p.semantics().decode("ascii"),p.quality_view().decode("ascii"))
                                 for p in sorted(prices,key=lambda p:p.key)]
        digest=hashlib.sha256(canonical(objective)).digest()
        with self.agent._write() as db:
            self._verify(db)
            if prices is not None:
                self._verify_v5(db)
            prior=db.execute("SELECT digest,result FROM edge_ingress_receipt WHERE batch_id=?",(batch.batch_id,)).fetchone()
            if prior:
                _require(prior[0]==digest,"edge_batch_conflict")
                self._mark_live(db,batch)
                return dict(json.loads(prior[1]),status="duplicate")
            _require(db.execute("SELECT count(*) FROM edge_ingress_receipt").fetchone()[0]<self.metadata_limit,
                     "edge_receipt_limit")
            inserted,duplicates=self._rows(db,batch.rows)
            result=dict(batchId=batch.batch_id,receiptId=uuid4().hex,status="accepted",
                        inserted=inserted,duplicates=duplicates+batch.duplicates)
            if prices is not None:
                result["priceInserted"],result["priceDuplicates"]=self._store_prices(db,prices,"live",batch.batch_id)
            db.execute("INSERT INTO edge_ingress_receipt VALUES (?,?,?,?,?)",
                       (batch.batch_id,digest,result["receiptId"],canonical(result),time.time_ns()//1_000_000))
            self._mark_live(db,batch)
            return result

    def _verify_v5(self,db):
        _require(self.agent._verify(db)==5,"edge_price_requires_v5")

    def _store_prices(self,db,prices,origin,origin_id):
        inserted=duplicates=0
        if not prices:
            return inserted,duplicates
        n=db.execute("SELECT count(*) FROM edge_price_observation").fetchone()[0]
        provenance=db.execute("SELECT count(*) FROM edge_price_provenance").fetchone()[0]
        for price in prices:
            _require(type(price) is PriceObservation and price.scope==self.scope,"price_scope_mismatch")
            row=db.execute("SELECT semantics,quality FROM edge_price_observation WHERE key=?",(price.key,)).fetchone()
            semantics,quality=price.semantics(),price.quality_view()
            if row:
                _require(row["semantics"]==semantics,"price_observation_conflict")
                old=json.loads(row["quality"])["completeness"]
                if old=="unknown" and price.completeness!="unknown":
                    db.execute("UPDATE edge_price_observation SET quality=? WHERE key=?",(quality,price.key))
                elif old!="unknown" and price.completeness!="unknown":
                    _require(row["quality"]==quality,"price_quality_conflict")
                duplicates+=1
            else:
                _require(n<self.price_limit,"edge_price_limit")
                db.execute("INSERT INTO edge_price_observation VALUES (?,?,?,?,?,?)",
                           (price.key,price.day,price.at,price.source,quality,semantics))
                n+=1
                inserted+=1
            prior=db.execute("SELECT 1 FROM edge_price_provenance WHERE observation_key=? AND origin=? AND origin_id=?",
                             (price.key,origin,origin_id)).fetchone()
            if not prior:
                _require(provenance<self.provenance_limit,"edge_price_provenance_limit")
                db.execute("INSERT INTO edge_price_provenance VALUES (?,?,?,?,?)",
                           (price.key,origin,origin_id,price.at,quality))
                provenance+=1
        return inserted,duplicates

    def apply_prices(self,digest,prices,*,import_version=1,chunk_size=200):
        """Resume independent price-only import, never touches diagnostics/live/outbox."""
        _require(self.agent.mode == "test", "edge_test_scope_required")
        from .ingress import ID
        _require(type(digest) is str and ID.fullmatch(digest) and type(prices) is tuple and
                 import_version==1 and type(chunk_size) is int and 1<=chunk_size<=1000,
                 "invalid_price_import")
        total=len(prices)
        while True:
            with self.agent._write() as db:
                self._verify(db)
                self._verify_v5(db)
                row=db.execute("""SELECT * FROM edge_price_progress WHERE digest=? AND import_version=?""",
                               (digest,import_version)).fetchone()
                if row is None:
                    _require(db.execute("SELECT count(*) FROM edge_price_progress").fetchone()[0]<self.metadata_limit,
                             "edge_price_progress_limit")
                    old=inserted=duplicates=0
                else:
                    old,inserted,duplicates=row["next_index"],row["inserted"],row["duplicates"]
                    _require(row["total"]==total,"price_import_conflict")
                    if old==total:
                        return dict(status="duplicate",inserted=inserted,duplicates=duplicates)
                new=min(total,old+chunk_size)
                inc,dup=self._store_prices(db,prices[old:new],"file",f"{import_version}:{digest}")
                inserted+=inc
                duplicates+=dup
                db.execute("""INSERT INTO edge_price_progress VALUES (?,?,?,?,?,?)
                    ON CONFLICT(digest,import_version) DO UPDATE SET next_index=excluded.next_index,
                    inserted=excluded.inserted,duplicates=excluded.duplicates""",
                           (digest,import_version,new,inserted,duplicates,total))
                if new==total:
                    return dict(status="imported",inserted=inserted,duplicates=duplicates)

    def _mark_live(self,db,batch):
        if self.agent._verify(db) not in (4,5):
            return
        for row in batch.rows:
            if row.kind in ("snapshot","snapshot-batch"):
                db.execute("INSERT OR IGNORE INTO edge_live_keys VALUES (?,?)",(row.kind,row.key))

    def apply_file(self,batch,chunk_size=200):
        _require(self.agent.mode == "test", "edge_test_scope_required")
        self._check(batch,"file")
        _require(type(chunk_size) is int and 1<=chunk_size<=1000,"invalid_chunk_size")
        total=len(batch.rows)
        while True:
            with self.agent._write() as db:
                self._verify(db)
                row=db.execute("SELECT * FROM edge_file_progress WHERE digest=?",(batch.batch_id,)).fetchone()
                if row is None:
                    _require(db.execute("SELECT count(*) FROM edge_file_progress").fetchone()[0]<self.metadata_limit,
                             "edge_file_limit")
                    old=0; inserted=0; duplicates=batch.duplicates
                else:
                    old,inserted,duplicates=row["next_index"],row["inserted"],row["duplicates"]
                    _require(row["total"]==total,"edge_file_conflict")
                    if old==total:
                        return dict(status="duplicate",inserted=inserted,duplicates=duplicates,segments_complete=old)
                new=min(total,old+chunk_size)
                inc,dup=self._rows(db,batch.rows[old:new])
                inserted+=inc; duplicates+=dup
                db.execute("""INSERT INTO edge_file_progress VALUES (?,?,?,?,?) ON CONFLICT(digest)
                      DO UPDATE SET next_index=excluded.next_index,inserted=excluded.inserted,duplicates=excluded.duplicates""",
                           (batch.batch_id,new,inserted,duplicates,total))
                if new==total:
                    return dict(status="imported",inserted=inserted,duplicates=duplicates,segments_complete=new)
