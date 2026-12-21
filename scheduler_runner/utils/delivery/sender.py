"""Bounded queue sender; the transport and store are injected."""
from __future__ import annotations

import json
import random
import re
from collections import Counter
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Callable

from .pause import DeliveryPaused


@dataclass(frozen=True)
class Response:
    status: int
    body: bytes = b""
    retry_after: str | None = None


@dataclass(frozen=True)
class Policy:
    limit: int = 20
    batch_bytes: int = 64 * 1024
    response_bytes: int = 32 * 1024
    timeout_ms: int = 10_000
    lease_ms: int = 30_000
    retry_base_ms: int = 1_000
    retry_max_ms: int = 5 * 60_000
    config_pause_ms: int = 5 * 60_000
    interval_ms: int = 5_000

    def __post_init__(self):
        if not (1 <= self.limit <= 32 and 15 + self.limit < self.batch_bytes <= 65_536
                and self.response_bytes > 0 and self.lease_ms > self.timeout_ms > 0
                and 0 < self.retry_base_ms <= self.retry_max_ms
                and self.config_pause_ms > 0 and self.interval_ms > 0):
            raise ValueError("invalid delivery policy")


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _delay_from_header(raw, now_ms):
    if not isinstance(raw, str) or len(raw) > 128:
        return 0
    try:
        if re.fullmatch(r"[0-9]{1,14}", raw.strip()):
            return int(raw) * 1_000
        parsed = parsedate_to_datetime(raw)
        return 0 if parsed.tzinfo is None else max(0, int(parsed.timestamp() * 1_000) - now_ms)
    except (ValueError, TypeError, OverflowError, OSError):
        return 0


_token = re.compile(r"[A-Za-z0-9_.:-]{1,128}\Z")


def _safe_token(value):
    return isinstance(value, str) and _token.fullmatch(value) is not None


class Sender:
    def __init__(self, store, transport, clock_ms: Callable[[], int], *, policy=Policy(),
                 jitter=random.random):
        self.store, self.transport, self.clock_ms = store, transport, clock_ms
        self.policy, self.jitter = policy, jitter
        self.pause_until_ms = 0

    def _retry_at(self, attempts, now_ms, minimum_ms=0):
        p = self.policy
        bound = min(p.retry_max_ms, p.retry_base_ms * (2 ** min(30, max(0, attempts - 1))))
        factor = 0.5 + 0.5 * min(1.0, max(0.0, self.jitter()))
        return now_ms + max(minimum_ms, int(bound * factor), 1)

    def cycle(self):
        """One short claim, one bounded transport call, then guarded settlements."""
        now = self.clock_ms()
        stats = Counter()
        if now < self.pause_until_ms:
            return {"paused": True, "claimed": 0}
        p = self.policy
        try:
            rows = self.store.claim(now, p.limit, p.lease_ms,
                                    max_bytes=p.batch_bytes - len(b'{"messages":[]}') - (p.limit - 1))
        except DeliveryPaused:
            return {"paused": True, "claimed": 0}
        stats["claimed"] = len(rows)
        if not rows:
            return dict(stats)
        body = b'{"messages":[' + b','.join(row["payload_json"].encode("utf-8") for row in rows) + b']}'
        if len(body) > p.batch_bytes:
            raise RuntimeError("store exceeded negotiated payload budget")
        try:
            response = self.transport(body, timeout_ms=p.timeout_ms)
        except (OSError, TimeoutError):
            response = None
        now = self.clock_ms()
        receipts = {}
        batch_error, minimum_ms = None, 0
        if response is None:
            batch_error = "transport_error"
        elif response.status in (401, 403):
            batch_error = "auth_configuration"
            minimum_ms = p.config_pause_ms
            self.pause_until_ms = now + minimum_ms
        elif response.status == 429:
            batch_error = "rate_limited"
            minimum_ms = _delay_from_header(response.retry_after, now) or p.retry_base_ms
            # Retry-After is a server-provided minimum, separate from the local backoff cap.
            self.pause_until_ms = now + minimum_ms
        elif 500 <= response.status <= 599:
            batch_error = "server_unavailable"
        elif response.status != 200:
            # Whole-request errors aren't evidence that an individual event is invalid.
            batch_error = "unexpected_http_status"
            minimum_ms = p.config_pause_ms
            self.pause_until_ms = now + minimum_ms
        else:
            try:
                if len(response.body) > p.response_bytes:
                    raise ValueError("response over limit")
                document = json.loads(response.body.decode("utf-8"), object_pairs_hook=_unique_pairs)
                items = document.get("receipts") if isinstance(document, dict) else None
                if not isinstance(items, list):
                    raise ValueError("missing receipt array")
                requested = {row["message_id"] for row in rows}
                repeated = set()
                for item in items:
                    if not isinstance(item, dict):
                        stats["invalid_receipts"] += 1
                        continue
                    key = item.get("messageId")
                    if not isinstance(key, str) or key not in requested:
                        stats["unknown_receipts"] += 1
                        continue
                    if key in receipts:
                        repeated.add(key)
                    receipts[key] = item
                for key in repeated:
                    receipts[key] = {"status": "invalid"}
                    stats["repeated_receipts"] += 1
            except (UnicodeError, ValueError, RecursionError):
                batch_error = "malformed_receipt"
                receipts.clear()
        if batch_error:
            stats["batch_error_" + batch_error] += 1
        if minimum_ms and hasattr(self.store, "defer_delivery"):
            self.store.defer_delivery(self.pause_until_ms)
        for row in rows:
            message_id = row["message_id"]
            item = receipts.get(message_id, {})
            status = item.get("status")
            receipt_id = item.get("receiptId")
            outcome, ack_id, retry_at, error = "pending", None, None, batch_error
            if not batch_error and status in ("accepted", "duplicate") and _safe_token(receipt_id):
                outcome, ack_id = "acked", receipt_id
            elif not batch_error and status in ("rejected", "conflict"):
                outcome = "quarantined"
                code = item.get("code")
                # Store only locally recognized diagnostics. Never persist free-form remote text.
                allowed_codes = ("invalid_envelope", "conflicting_payload", "unknown_device",
                                 "agent_scope_mismatch", "unsupported_schema", "value_out_of_range",
                                 "INVALID_CONTRACT", "AGENT_MISMATCH", "AGENT_INACTIVE",
                                 "SITE_MISMATCH", "ASSIGNMENT_MISSING", "OBSERVATION_TIME",
                                 "ID_PAYLOAD_CONFLICT")
                error = code if code in allowed_codes else ("remote_conflict" if status == "conflict" else "remote_rejected")
            else:
                if not error:
                    error = ("remote_retry" if status == "retry" else
                             ("invalid_receipt" if message_id in receipts else "missing_receipt"))
                retry_at = self._retry_at(row["attempts"], now, minimum_ms)
            if self.store.settle(message_id, row["lease_token"], outcome, now,
                                 receipt_id=ack_id, retry_at_ms=retry_at, error_code=error):
                stats[outcome] += 1
            else:
                stats["stale_settlement"] += 1
        return dict(stats)

    def run(self, wait_ms, stopped, observe=lambda _stats: None):
        """Run immediately, then independently on each interruptible timer/wake."""
        while not stopped():
            observe(self.cycle())
            if not stopped():
                wait_ms(self.policy.interval_ms)
