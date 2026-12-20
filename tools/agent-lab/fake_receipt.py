"""Durable in-process TZ-04 fake. No listening socket, no real agent credentials."""
from __future__ import annotations

import json
import sqlite3
import uuid
from collections import deque
from contextlib import closing
from dataclasses import dataclass, field

from delivery import Response, _unique_pairs
from pipeline_contract import validate_message


@dataclass(frozen=True)
class Fault:
    # network: fail before commit; lost: fail after commit; status: fail the whole request
    kind: str = "normal"
    status: int = 503
    retry_after: str | None = None
    omit: frozenset[str] = field(default_factory=frozenset)
    retry: frozenset[str] = field(default_factory=frozenset)
    reject: frozenset[str] = field(default_factory=frozenset)
    extra: tuple[dict, ...] = ()


class FakeReceipt:
    def __init__(self, database, *, agent, validate=validate_message, faults=()):
        if not agent:
            raise ValueError("synthetic authenticated agent is required")
        self.database, self.agent, self.validate = database, agent, validate
        self.faults = deque(faults)
        with closing(sqlite3.connect(self.database)) as con, con:
            con.execute("""CREATE TABLE IF NOT EXISTS ingress (
                agent TEXT NOT NULL, message_id TEXT NOT NULL, content TEXT NOT NULL,
                receipt_id TEXT NOT NULL, PRIMARY KEY(agent,message_id))""")

    def count(self):
        with closing(sqlite3.connect(self.database)) as con:
            return con.execute("SELECT COUNT(*) FROM ingress").fetchone()[0]

    def __call__(self, body, *, timeout_ms):
        if timeout_ms <= 0:
            raise ValueError("missing transport timeout")
        fault = self.faults.popleft() if self.faults else Fault()
        if fault.kind == "network":
            raise TimeoutError("synthetic timeout before receive")
        if fault.kind == "status":
            return Response(fault.status, retry_after=fault.retry_after)
        try:
            batch = json.loads(body.decode("utf-8"), object_pairs_hook=_unique_pairs)
        except (UnicodeError, ValueError, RecursionError):
            return Response(400)
        messages = batch.get("messages") if isinstance(batch, dict) else None
        if not isinstance(messages, list) or not messages:
            return Response(400)
        keys = [item.get("messageId") if isinstance(item, dict) else None for item in messages]
        if any(not isinstance(key, str) or not key or len(key) > 160 for key in keys):
            return Response(400)
        if len(set(keys)) != len(keys):
            return Response(400)
        result = []
        with closing(sqlite3.connect(self.database)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            for key, item in zip(keys, messages):
                verdict = {"messageId": key}
                try:
                    content = json.dumps(item, ensure_ascii=False, sort_keys=True,
                                         separators=(",", ":"), allow_nan=False)
                except (TypeError, ValueError, RecursionError):
                    verdict.update(status="rejected", code="invalid_envelope")
                else:
                    if item.get("agentCode") != self.agent:
                        verdict.update(status="rejected", code="agent_scope_mismatch")
                    else:
                        existing = con.execute(
                            "SELECT content, receipt_id FROM ingress WHERE agent=? AND message_id=?",
                            (self.agent, key),
                        ).fetchone()
                        if existing and existing[0] == content:
                            verdict.update(status="duplicate", receiptId=existing[1])
                        elif existing:
                            verdict.update(status="conflict", code="conflicting_payload")
                        elif key in fault.retry:
                            verdict.update(status="retry")
                        elif key in fault.reject:
                            verdict.update(status="rejected", code="unknown_device")
                        else:
                            try:
                                if self.validate:
                                    self.validate(item)
                                error = None
                            except (ValueError, TypeError, RecursionError):
                                error = "invalid_envelope"
                            if error:
                                verdict.update(status="rejected", code=error)
                            else:
                                receipt_id = str(uuid.uuid4())
                                con.execute("INSERT INTO ingress VALUES (?, ?, ?, ?)",
                                            (self.agent, key, content, receipt_id))
                                verdict.update(status="accepted", receiptId=receipt_id)
                if key not in fault.omit:
                    result.append(verdict)
        # Exiting the SQLite context commits before the client can see a success.
        if fault.kind == "lost":
            raise TimeoutError("synthetic timeout after commit")
        result.extend(fault.extra)
        return Response(200, json.dumps({"receipts": result}, separators=(",", ":")).encode())
