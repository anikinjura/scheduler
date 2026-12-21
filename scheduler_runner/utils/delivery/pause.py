"""Durable retry deadline inside the same transaction domain as queue claims."""
import json


class DeliveryPaused(Exception):
    """Claim was suppressed before any lease mutations."""


def _key(scope):
    return json.dumps(scope, separators=(",", ":"), ensure_ascii=True)


def check_pause(db, scope, now_ms):
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='delivery_pauses' AND type='table'").fetchone():
        row = db.execute("SELECT until_ms FROM delivery_pauses WHERE scope=?", (_key(scope),)).fetchone()
        if row and row[0] > now_ms:
            raise DeliveryPaused


def save_pause(db, scope, until_ms):
    if type(until_ms) is not int or not 0 <= until_ms < 2**63:
        raise ValueError("invalid delivery pause deadline")
    db.execute("""CREATE TABLE IF NOT EXISTS delivery_pauses(
        scope TEXT PRIMARY KEY NOT NULL, until_ms INTEGER NOT NULL CHECK(until_ms>=0))""")
    db.execute("""INSERT INTO delivery_pauses VALUES(?,?)
        ON CONFLICT(scope) DO UPDATE SET until_ms=max(until_ms,excluded.until_ms)""",
        (_key(scope), until_ms))
