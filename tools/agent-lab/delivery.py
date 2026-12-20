"""Compatibility facade for existing standalone lab scripts."""
try:
    from scheduler_runner.utils.delivery.sender import Policy, Response, Sender, _unique_pairs
except ModuleNotFoundError as e:
    if e.name != "scheduler_runner":
        raise
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from scheduler_runner.utils.delivery.sender import Policy, Response, Sender, _unique_pairs
