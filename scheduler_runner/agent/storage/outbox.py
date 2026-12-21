"""Transactional queue primitives over known SQLite layouts; this module owns no DDL."""
from enum import Enum
from uuid import uuid4

from ...utils.delivery.ack_marks import remember_ack
from ...utils.delivery.pause import check_pause


class Layout(Enum):
    # All identifiers and WHERE fragments are code constants; scope values
    # are always bound as SQL parameters, never accepted as SQL text.
    KPI_LEGACY = ("lease_token","lease_until_ms","receipt_id","last_error_code",
                  "retry_at_ms","queued_at_ms","message_id",(),True)
    KPI_STREAM = ("lease_token","lease_until_ms","receipt_id","last_error_code",
                  "retry_at_ms","queued_at_ms","message_id",("stream",),True)
    HEALTH = ("token","expires","receipt","error","retry","queued","revision",(),False)
    OPERATIONS = ("token","expires","receipt","error","retry","queued","revision",("stream","device"),False)


def _clause(columns, values):
    if len(columns) != len(values):
        raise ValueError("outbox scope mismatch")
    return "".join(f" AND {column}=?" for column in columns)


def claim(db, layout, values, now_ms, limit, lease_ms, max_bytes, *, pause_scope):
    """Claim after the caller has opened and verified its write transaction."""
    token, expiry, _, _, retry, queued, order, columns, _ = layout.value
    scope = _clause(columns,values)
    check_pause(db,pause_scope,now_ms)
    db.execute(f"""UPDATE outbox SET state='pending',{token}=NULL,{expiry}=NULL
                    WHERE state='leased' AND {expiry}<=?{scope}""",(now_ms,*values))
    rows=db.execute(f"""SELECT message_id,payload,attempts FROM outbox WHERE state='pending'
                    AND {retry}<=?{scope} ORDER BY {retry},{queued},{order} LIMIT ?""",
                    (now_ms,*values,limit)).fetchall()
    result=[]
    for mid,payload,attempts in rows:
        # Store writes always use BLOB; no parse/reserialization even during replay.
        if len(payload)>max_bytes:
            break
        max_bytes-=len(payload)
        lease_token=uuid4().hex
        db.execute(f"""UPDATE outbox SET state='leased', attempts=attempts+1,{token}=?,{expiry}=?
                    WHERE message_id=?{scope}""",(lease_token,now_ms+lease_ms,mid,*values))
        result.append(dict(message_id=mid,payload_json=payload.decode("utf-8"),
                           attempts=attempts+1,lease_token=lease_token))
    return result


def settle(db, layout, values, message_id, lease_token, outcome, now_ms, *,
           receipt_id=None,retry_at_ms=None,error_code=None, ack_scope=None):
    """Fence expired/stale leases; ACK status and timestamp commit together."""
    token, expiry, receipt, error, retry, _, _, columns, inline_ack = layout.value
    scope=_clause(columns,values)
    prefix=(outcome,receipt_id,error_code)
    if inline_ack:
        retry_sql=f"{retry}=?,acked_at_ms=?"
        state_args=(now_ms if retry_at_ms is None else retry_at_ms,now_ms if outcome=="acked" else None)
    else:
        retry_sql=f"{retry}=coalesce(?,{retry})"
        state_args=(retry_at_ms,)
    changed=db.execute(f"""UPDATE outbox SET state=?,{token}=NULL,{expiry}=NULL,
                   {receipt}=?,{error}=?,{retry_sql}
                   WHERE message_id=? AND state='leased' AND {token}=? AND {expiry}>?{scope}""",
                   (*prefix,*state_args,message_id,lease_token,now_ms,*values)).rowcount==1
    if changed and outcome=="acked" and ack_scope is not None:
        remember_ack(db,*ack_scope,now_ms)
    return changed
