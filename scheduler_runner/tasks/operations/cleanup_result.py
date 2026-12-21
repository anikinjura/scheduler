"""One CleanupScript attempt; mixed units are never added together."""
from dataclasses import dataclass
from uuid import UUID

from . import contract as c

COUNTERS=("removedFiles","removedDirectories","skippedFiles","skippedDirectories","errors","remainingOldDirectories")
FIELDS=("runId","scenario","unit","countsComplete",*COUNTERS)
BLOCKED={"archive_missing","archive_inaccessible","archive_timeout"}
REASONS=BLOCKED|{"no_candidates","cleaned","partial","cleanup_error"}


def validate_reading(reason, reading):
    if type(reason) is not str or reason not in REASONS or type(reading) is not dict or set(reading)!=set(FIELDS):
        raise ValueError("invalid cleanup result")
    mid=reading["runId"]
    if type(mid) is not str or str(UUID(mid,version=4))!=mid:
        raise ValueError("invalid cleanup attempt ID")
    scenario,unit,complete=(reading[k] for k in ("scenario","unit","countsComplete"))
    if scenario not in ("local","network") or unit not in ("files_and_empty_directories","dated_directories") or type(complete) is not bool:
        raise ValueError("invalid cleanup shape")
    rf,rd,sf,sd,err,left=(reading[k] for k in COUNTERS)
    for n in (rf,rd,sf,sd,err,left):
        if n is not None and (type(n) is not int or not 0<=n<=2**53-1):
            raise ValueError("invalid cleanup counter")
    if unit=="dated_directories":
        if rf is not None or sf is not None or left is None:
            raise ValueError("no per-file cloud counts")
    elif rf is None or sf is None or left is not None:
        raise ValueError("no dated-folder remainder for local file scan")
    if rd is None or sd is None or err is None:
        raise ValueError("missing cleanup counters")
    removed=(rf or 0)+rd
    if reason in BLOCKED:
        valid=not complete and not any((rf,rd,sf,sd,err,left))
    elif reason=="no_candidates":
        valid=complete and not any((removed,err,left))
    elif reason=="cleaned":
        valid=complete and bool(removed) and not any((err,left))
    elif reason=="partial":
        valid=bool(removed or left) and (bool(err or left) or not complete)
    else:
        valid=not removed and not left and (bool(err) or not complete)
    if not valid:
        raise ValueError("inconsistent cleanup result")


def validate_envelope(doc, reading):
    if doc["messageId"]!=reading["runId"]:
        raise ValueError("cleanup message ID must equal run ID")


CLEANUP = c.Stream("cleanup_result","/operations/cleanup/ingest",FIELDS,validate_reading,validate_envelope)


@dataclass
class CleanupAttempt:
    scenario: str
    dated: bool
    removed_files: int = 0
    removed_dirs: int = 0
    skipped_files: int = 0
    skipped_dirs: int = 0
    errors: int = 0
    remaining: int = 0
    complete: bool = True
    blocked: str | None = None

    @property
    def reason(self):
        if self.blocked:
            return self.blocked
        if self.errors or self.remaining or not self.complete:
            return "partial" if self.removed_files or self.removed_dirs or self.remaining else "cleanup_error"
        return "cleaned" if self.removed_files or self.removed_dirs else "no_candidates"

    def reading(self, mid):
        return dict(runId=mid,scenario=self.scenario,countsComplete=self.complete,
            unit="dated_directories" if self.dated else "files_and_empty_directories",
            removedFiles=None if self.dated else self.removed_files,removedDirectories=self.removed_dirs,
            skippedFiles=None if self.dated else self.skipped_files,skippedDirectories=self.skipped_dirs,
            errors=self.errors,remainingOldDirectories=self.remaining if self.dated else None)
