"""Connection and write boundaries for the separate Health and Operations files."""
from contextlib import closing, contextmanager
import sqlite3


@contextmanager
def existing_connection(path, *, read_only):
    """Open an already checked path without creating a missing file."""
    mode = "ro" if read_only else "rw"
    with closing(sqlite3.connect(f"{path.as_uri()}?mode={mode}", uri=True, timeout=1)) as db:
        db.row_factory = sqlite3.Row
        if not read_only:
            db.execute("PRAGMA synchronous=FULL")
        yield db


@contextmanager
def verified_write(connection, verify):
    """Check the store binding under the write lock, then commit or roll back."""
    with connection as db, db:
        db.execute("BEGIN IMMEDIATE")
        verify(db)
        yield db
