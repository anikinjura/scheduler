"""Neutral bounded lab credential reader."""
from pathlib import Path

def read_lab_token(path):
    with Path(path).open("r", encoding="ascii") as stream:
        token = stream.read(1025).strip()
    if not 16 <= len(token) <= 1024 or any(not 33 <= ord(c) <= 126 for c in token):
        raise ValueError("invalid_lab_token")
    return token
