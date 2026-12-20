"""Explicit TZ-03 lab bridge from S1/S2 into the existing camera Store."""
from datetime import timedelta
from hashlib import sha256

from pipeline_contract import millis
from scheduler_runner.tasks.cameras import camera_contract as contract


def commit_scan(store, batch, *, agent_code, point_code, device_codes, validity_ms, refresh_ms):
    if batch.diagnostic is not None:
        return []
    # Validate the completed snapshot first, before any write.
    facts = [
        contract.normalize_check(check, agent_code=agent_code, pickup_point_code=point_code,
                                 expected_pvz=point_code, device_code=device_codes[check.camera_id],
                                 expected_camera_id=check.camera_id, source="local_archive",
                                 valid_until=check.observed + timedelta(milliseconds=validity_ms))
        for check in batch.checks
    ]
    outputs = []
    for fact in facts:
        # Store owns persisted message identity and revision. Only the V1
        # measurement from the verified S2 fact crosses this adapter.
        sample = dict(agentCode=fact.agent_code, pickupPointCode=fact.pickup_point_code,
                      deviceCode=fact.device_code, metricCode=contract.METRIC, source=fact.source,
                      value=fact.value, quality=fact.quality, reason=fact.reason,
                      observedAt=fact.observed_at, validUntil=fact.valid_until)
        if fact.evidence_at is not None:
            sample["evidenceAt"] = fact.evidence_at
        sample["sampleId"] = sha256((fact.entity_key + ":" + fact.observed_at).encode()).hexdigest()
        result = store.record(sample, now_ms=millis(fact.observed_at), refresh_ms=refresh_ms)
        msg = result.get("message")
        if msg is not None:
            expected = contract.canonical_bytes(contract.build_message(
                fact, message_id=msg["messageId"], revision=msg["revision"], profile=contract.V1))
            with store.connect() as db:
                row = db.execute("SELECT payload_json FROM outbox WHERE message_id=?",
                                 (msg["messageId"],)).fetchone()
            if row is None or row["payload_json"].encode("utf-8") != expected:
                raise RuntimeError("lab Store and S2 V1 bytes diverged")
        outputs.append(result)
    return outputs
