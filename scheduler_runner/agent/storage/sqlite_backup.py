"""Neutral SQLite backup snapshot helpers shared by agent stores.

Callers keep everything domain-specific: location rules, source/binding
checks, version-specific table lists, DDL and transaction boundaries. This
module only owns the mechanical parts of "copy a quiesced database aside and
prove the copy is the same database".
"""
from contextlib import closing
import os
import sqlite3
from itertools import zip_longest

from .sqlite_checks import check_integrity, safe_path

_SIDECARS = ("", "-wal", "-shm", "-journal")


def existing_target(path):
    """True when the path or any SQLite sidecar of it already exists."""
    return any(safe_path(path.with_name(path.name + suffix), missing_ok=True)
               for suffix in _SIDECARS)


def create_private_file(path):
    """Exclusively create an empty 0600 file; never truncates an existing one."""
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)


def backup_and_verify(backup, db, *, reader, expected_version, read_version, tables,
                      error, exists_code="backup_exists",
                      version_code="backup_invalid_version",
                      data_code="backup_data_mismatch"):
    """Snapshot the committed database and verify the copy row by row.

    Must be called inside the caller's write lock. ``reader`` is a factory for
    a *separate read-only* connection to the same file: it snapshots the last
    commit while the caller still holds its RESERVED lock, so no write can
    slip in between the copy and the caller's commit. ``db`` is the caller's
    own transaction connection and the comparison reference.

    ``tables`` holds trusted, caller-owned table names; each is compared with
    ``ORDER BY rowid`` so row order and content must match exactly.
    ``expected_version`` is compared against ``read_version(restored)``, which
    lets the caller reuse its own binding/application verification. Every
    rejection is raised as ``error(code)`` so callers keep their own exception
    type and diagnostic codes.
    """
    if existing_target(backup):
        raise error(exists_code)
    create_private_file(backup)
    with closing(reader()) as source, closing(sqlite3.connect(backup)) as target:
        source.backup(target)
        with closing(sqlite3.connect(":memory:")) as restored:
            target.backup(restored)
            check_integrity(restored)
            if read_version(restored) != expected_version:
                raise error(version_code)
            for name in tables:
                sql = f"SELECT * FROM {name} ORDER BY rowid"
                pairs = zip_longest(db.execute(sql), restored.execute(sql), fillvalue=())
                if any(tuple(left) != tuple(right) for left, right in pairs):
                    raise error(data_code)
