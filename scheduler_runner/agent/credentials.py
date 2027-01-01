"""Bounded local credential readers."""
import os
from .storage.sqlite_checks import safe_path
from pathlib import Path

def read_lab_token(path):
    with Path(path).open("r", encoding="ascii") as stream:
        token = stream.read(1025).strip()
    if not 16 <= len(token) <= 1024 or any(not 33 <= ord(c) <= 126 for c in token):
        raise ValueError("invalid_lab_token")
    return token


def publisher_password(path):
    safe_path(path)
    if os.name == "posix" and path.stat().st_mode & 0o077:
        raise ValueError("private secret file required")
    with path.open(encoding="utf-8") as file:
        password = file.read(4097).rstrip("\r\n")
    if not 0 < len(password) <= 4096 or not password.isprintable():
        raise ValueError("invalid secret")
    return password
