"""Neutral SQLite path and integrity checks shared by agent stores."""
from pathlib import Path
import stat


class StoreError(ValueError):
    """Fixed diagnostic code."""


def safe_path(path, *, directory=False, missing_ok=False):
    try:
        info = path.lstat()
    except FileNotFoundError:
        if missing_ok:
            return False
        raise StoreError("missing_storage_path") from None
    if (getattr(info, "st_file_attributes", 0) & 0x400 or
            not (stat.S_ISDIR(info.st_mode) if directory else
                 stat.S_ISREG(info.st_mode) and info.st_nlink == 1)):
        raise StoreError("unsafe_storage_path")
    return True


def absolute_path(path):
    value = Path(path)
    if not value.is_absolute() or ".." in value.parts:
        raise StoreError("storage_path_not_explicit")
    return value


def check_integrity(db):
    if (db.execute("PRAGMA integrity_check").fetchone()[0] != "ok" or
            db.execute("PRAGMA foreign_key_check").fetchone() is not None):
        raise StoreError("sqlite_integrity_failure")
