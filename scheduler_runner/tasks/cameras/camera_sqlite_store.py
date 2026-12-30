"""Camera-specific writer and scoped queue over the single agent SQLite v2."""
from contextlib import closing
from datetime import datetime
from uuid import uuid4

from . import camera_contract as contract
from ...agent.storage.shared_sqlite import RecordResult, SharedSQLiteStore, StoreError, _integer


def _milliseconds(stamp):
    dt = datetime.fromisoformat(stamp[:-1] + "+00:00")
    delta = dt - datetime(1970, 1, 1, tzinfo=dt.tzinfo)
    return (delta.days*86400 + delta.seconds)*1000 + delta.microseconds//1000


class CameraStore(SharedSQLiteStore):
    """profile=None opens only the camera queue; never bootstraps or migrates."""

    _stream = contract.STREAM

    def __init__(self, db_path, *, state_root, mode, agent_code, profile=None,
                 refresh_ms=None, busy_timeout_ms=1000, queue_limit=10_000):
        self._camera_map = None if profile is None else contract.canonical_profile_bytes(profile)
        if profile is not None:
            _integer(refresh_ms, 1)
        self._camera_profile, self._refresh_ms = profile, refresh_ms
        super().__init__(db_path, state_root=state_root, mode=mode, agent_code=agent_code,
                         busy_timeout_ms=busy_timeout_ms, queue_limit=queue_limit)
        if profile is not None:
            self.verify_profile(profile)

    def verify_profile(self, profile):
        identity = contract.canonical_profile_bytes(profile)
        with closing(self._connect(read_only=True)) as db:
            self._verify(db)
            row = db.execute("SELECT map FROM camera_profiles WHERE version=?", (profile.schema_version,)).fetchone()
            if row is not None and row[0] != identity:
                raise StoreError("profile_version_rebound")

    def record(self, fact, *, now_ms):
        if self._camera_profile is None:
            raise StoreError("writer_profile_required")
        profile = self._camera_profile
        mid = str(uuid4())
        contract.build_message(fact, message_id=mid, revision=1, profile=profile)
        if fact.agent_code != self.agent_code:
            raise StoreError("sqlite_binding_mismatch")
        _integer(now_ms)
        observed = _milliseconds(fact.observed_at)
        if self._refresh_ms >= _milliseconds(fact.valid_until)-observed:
            raise StoreError("refresh_not_shorter_than_ttl")
        key = fact.entity_key
        measurement = (fact.quality, fact.reason, fact.value)
        evidence = (fact.observed_at, fact.valid_until, fact.evidence_at)
        with self._write() as db:
            row = db.execute("SELECT map FROM camera_profiles WHERE version=?", (profile.schema_version,)).fetchone()
            if row is not None and row[0] != self._camera_map:
                raise StoreError("profile_version_rebound")
            if row is None:
                db.execute("INSERT INTO camera_profiles VALUES (?,?)", (profile.schema_version, self._camera_map))
            row = db.execute("SELECT * FROM camera_latest WHERE entity_key=?", (key,)).fetchone()
            revision = row["revision"] if row is not None else 0
            if row is not None:
                old = tuple(row[name] for name in ("quality","reason","value"))
                if fact.observed_at < row["observed_at"]:
                    return RecordResult("stale", revision)
                if fact.observed_at == row["observed_at"]:
                    if measurement != old or evidence != tuple(
                            row[name] for name in ("observed_at","valid_until","evidence_at")):
                        raise StoreError("observation_conflict")
                    return RecordResult("unchanged", revision)
                last_sent = db.execute("SELECT observed_at FROM camera_facts WHERE entity_key=? AND revision=?",
                                       (key, revision)).fetchone()[0]
                publish = measurement != old or observed-_milliseconds(last_sent) >= self._refresh_ms
            else:
                publish = True
            if publish:
                self._check_queue_limit(db)
                revision += 1
                message = contract.build_message(fact, message_id=mid, revision=revision, profile=profile)
                body = contract.canonical_bytes(message, {profile.schema_version: profile})
                db.execute("INSERT INTO camera_facts VALUES (?,?,?,?,?,?,?,?)",
                           (key, revision, *evidence, *measurement))
                db.execute("""INSERT INTO outbox(stream,message_id,camera_key,revision,camera_schema_version,
                    payload,queued_at_ms,retry_at_ms) VALUES (?,?,?,?,?,?,?,?)""",
                           (self._stream, mid, key, revision, profile.schema_version, body, now_ms, now_ms))
            known = ((fact.value, *evidence, fact.quality, fact.reason) if fact.value is not None else
                     (None,)*6 if row is None else
                     tuple(row[name] for name in ("last_known_value","last_known_observed_at","last_known_valid_until",
                                                   "last_known_evidence_at","last_known_quality","last_known_reason")))
            db.execute("""INSERT INTO camera_latest VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(entity_key) DO UPDATE SET revision=excluded.revision,
                observed_at=excluded.observed_at,valid_until=excluded.valid_until,evidence_at=excluded.evidence_at,
                quality=excluded.quality,reason=excluded.reason,value=excluded.value,
                last_known_value=excluded.last_known_value,last_known_observed_at=excluded.last_known_observed_at,
                last_known_valid_until=excluded.last_known_valid_until,last_known_evidence_at=excluded.last_known_evidence_at,
                last_known_quality=excluded.last_known_quality,last_known_reason=excluded.last_known_reason""",
                       (key, revision, *evidence, *measurement, *known))
            return RecordResult("recorded" if publish else "unchanged", revision, mid if publish else None)
