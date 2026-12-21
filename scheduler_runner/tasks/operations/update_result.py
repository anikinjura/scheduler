"""Verifiable result of one updater attempt; no Git paths, branches or diagnostics."""
import re
from uuid import UUID

from . import contract as c

FIELDS=("runId","dryRun","headBefore","headAfter","remoteCommit")
SUCCESS={"unchanged","update_available","updated"}
FAILURE={"origin_failed","repository_missing","commit_unavailable","pull_failed","head_unverified",
         "head_moved_unexpectedly","head_not_at_target","operation_error"}
REASONS=SUCCESS|FAILURE
OID=re.compile(r"(?:[a-f0-9]{40}|[a-f0-9]{64})")


def oid(value):
    return value if type(value) is str and OID.fullmatch(value) and set(value)!={"0"} else None


def validate_reading(reason, reading):
    if (type(reason) is not str or reason not in REASONS or type(reading) is not dict
            or set(reading)!=set(FIELDS) or type(reading["runId"]) is not str
            or str(UUID(reading["runId"],version=4))!=reading["runId"] or type(reading["dryRun"]) is not bool):
        raise ValueError("invalid updater attempt")
    before,after,remote=(reading[key] for key in FIELDS[2:])
    if any(v is not None and oid(v) is None for v in (before,after,remote)):
        raise ValueError("invalid commit ID")
    dry=reading["dryRun"]
    valid=True
    if reason=="unchanged":
        valid=before is not None and before==after==remote
    elif reason=="update_available":
        valid=dry and before is not None and before==after and remote is not None and remote!=before
    elif reason=="updated":
        valid=not dry and before is not None and remote is not None and after==remote and before!=after
    elif reason=="pull_failed":
        valid=not dry
    elif reason=="head_unverified":
        valid=before is None or after is None
    if not valid:
        raise ValueError("inconsistent updater attempt")


def validate_envelope(doc, reading):
    if doc["messageId"]!=reading["runId"]:
        raise ValueError("update message ID must equal run ID")


UPDATE=c.Stream("update_result","/operations/update/ingest",FIELDS,validate_reading,validate_envelope)


def result(mid, dry, before, after, remote, phase):
    before,after,remote=map(oid,(before,after,remote))
    reason=phase
    if phase in ("no_updates","dry_check","pull_success"):
        if before is None or after is None:
            reason="head_unverified"
        elif remote is None:
            reason="commit_unavailable"
        elif phase=="pull_success" and before!=after and after==remote:
            reason="updated"
        elif before==after==remote:
            reason="unchanged"
        elif phase=="dry_check" and dry and before==after and remote!=before:
            reason="update_available"
        else:
            reason="head_not_at_target" if before==after else "head_moved_unexpectedly"
    reading=dict(runId=mid,dryRun=dry,headBefore=before,headAfter=after,remoteCommit=remote)
    validate_reading(reason,reading)
    return reading,reason
