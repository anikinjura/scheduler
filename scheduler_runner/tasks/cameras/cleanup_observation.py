"""Opt-in observation utilities; no application config or runner imports."""
from ...utils.filesystem import FileSystemUtils


def validate_reported(path):
    # This still uses the legacy writable gate. A failed gate is diagnosed in
    # the same timed worker rather than issuing another unbounded stat.
    writable=FileSystemUtils.validate_writable_path(path)
    if writable:
        return writable, None
    try:
        path.stat()
    except FileNotFoundError:
        return None, "archive_missing"
    except OSError:
        pass
    return None, "archive_inaccessible"
