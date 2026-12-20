"""Structured result of one copy attempt, never a business success guarantee."""
from dataclasses import dataclass
from uuid import UUID

from . import contract as c

FIELDS = ("runId", "encountered", "copied", "skipped", "errors", "countsComplete")
BLOCKED = {"source_unavailable", "destination_unavailable", "destination_timeout"}
OUTCOMES = BLOCKED | {"no_files", "copied", "skipped", "partial", "copy_error"}


def validate_reading(reason, reading):
    if (type(reason) is not str or reason not in OUTCOMES or
            type(reading) is not dict or set(reading) != set(FIELDS)):
        raise ValueError("invalid copy result")
    uid = reading["runId"]
    if type(uid) is not str or str(UUID(uid, version=4)) != uid:
        raise ValueError("invalid copy run ID")
    encountered, copied, skipped, errors, complete = (reading[k] for k in FIELDS[1:])
    for n in (copied, skipped, errors):
        if type(n) is not int or not 0 <= n <= 2**53-1:
            raise ValueError("invalid copy counter")
    if (encountered is not None and
            (type(encountered) is not int or not 0 <= encountered <= 2**53-1)):
        raise ValueError("invalid encountered count")
    if type(complete) is not bool:
        raise ValueError("invalid copy completeness")
    if reason in BLOCKED:
        valid = encountered is None and not (copied or skipped or errors) and complete
    elif reason == "no_files":
        valid = encountered == 0 and not (copied or skipped or errors) and complete
    elif reason == "copied":
        valid = bool(encountered and copied and not errors and complete)
    elif reason == "skipped":
        valid = bool(encountered and not copied and skipped and not errors and complete)
    elif reason == "partial":
        valid = bool(encountered and (copied or skipped) and (errors or not complete))
    else:
        valid = not (copied or skipped) and (
            encountered is None or bool(encountered)
        ) and (not errors or bool(encountered))
    if not valid:
        raise ValueError("inconsistent copy result")


def validate_envelope(doc, reading):
    if doc["messageId"] != reading["runId"]:
        raise ValueError("copy message ID must equal run ID")


COPY = c.Stream("copy_result", "/operations/copy/ingest", FIELDS, validate_reading, validate_envelope)


@dataclass(frozen=True)
class CopyAttempt:
    reason: str
    encountered: int | None
    copied: int
    skipped: int
    errors: int
    complete: bool

    def reading(self, run_id):
        return dict(runId=run_id, encountered=self.encountered, copied=self.copied,
                    skipped=self.skipped, errors=self.errors, countsComplete=self.complete)
