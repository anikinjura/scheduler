#!/usr/bin/env python3
"""Read-only pinned Linux acceptance drive. No deployment or network mode."""
from argparse import ArgumentParser
from collections import Counter
import ctypes
import errno
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time

BASE = "f0fa3c08bbd969fddc37cae20be0b8d4a612c6d9"
HARNESS = {
    "run_lab.py": "767b5d1e06691cbd3668c99df53f9bd70d6a580c59ad31e4c404e03f7a5f5a25",
    "camera_lab.py": "b26236f696a840e66a8fde3469999c3534c010b60b10300d36572f36c394194a",
    "health_lab.py": "7720229391a41e36e3fe019af765852e11d71d7745909b13dcd30d3513badb4b",
    "reports_lab.py": "dcdbec5fc6dba3146adc82e1e0660ead370f2930b9237656c3c5f75acbed2c53",
}
DOMAINS = {"camera", "health", "reports", "scheduler"}
STOP_CONDITIONS = [
    "lost_local_committed_record", "duplicate_business_effect", "silent_registration_error",
    "unexpected_namespace_or_profile_write", "data_leak", "unverified_enabled_kpi_source",
]
PYTHON = str(Path(sys.executable).absolute())


class Blocked(RuntimeError):
    """Missing prerequisite."""


def must(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def json_write(path, data):
    with path.open("x", encoding="utf-8") as fp:
        json.dump(data, fp, indent=2, ensure_ascii=False, sort_keys=True, allow_nan=False)
        fp.write("\n")


def git(repo, *args):
    env = {"PATH": os.defpath, "LANG": "C.UTF-8", "GIT_OPTIONAL_LOCKS": "0",
           "GIT_TERMINAL_PROMPT": "0", "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}
    return subprocess.check_output(
        ["git", "-c", "core.fsmonitor=false", "-C", str(repo), *args],
        env=env, text=True, timeout=30,
    ).strip()


def attest(repo, commit):
    must(repo == Path(git(repo, "rev-parse", "--show-toplevel")).resolve(), "not the checkout root")
    must(git(repo, "rev-parse", "HEAD") == commit, "checkout SHA does not match pin")
    must(not git(repo, "status", "--porcelain", "--untracked-files=all"),
         "checkout is not clean")


def prove_harness(root):
    for name, sha in HARNESS.items():
        p = root / name
        must(p.is_file() and not p.is_symlink() and digest(p) == sha,
             "original harness digest mismatch: " + name)


def sandbox_env(case):
    env = {"PATH": os.defpath, "LANG": "C.UTF-8", "TZ": "UTC", "PYTHONDONTWRITEBYTECODE": "1",
           "GIT_OPTIONAL_LOCKS": "0", "GIT_TERMINAL_PROMPT": "0",
           "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null", "KPI_ENABLED": "0"}
    for key in ("HOME", "XDG_CONFIG_HOME", "TMPDIR", "TMP", "TEMP", "TZ08_CASE_ROOT"):
        env[key] = str(case)
    return env


def run_box(args, case, *, timeout=120):
    """All intended writes inside case; seccomp rules active during exec and subprocesses."""
    if platform.system() != "Linux":
        raise Blocked("Linux with bubblewrap is required")
    bwrap = shutil.which("bwrap")
    if not bwrap:
        raise Blocked("bubblewrap unavailable; no unguarded fallback")
    try:
        lib = ctypes.CDLL("libseccomp.so.2")
    except OSError as exc:
        raise Blocked("libseccomp unavailable; no unguarded fallback") from exc
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_release.argtypes = [ctypes.c_void_p]
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    lib.seccomp_rule_add.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint]
    lib.seccomp_export_bpf.argtypes = [ctypes.c_void_p, ctypes.c_int]
    sc = lib.seccomp_init(0x7FFF0000)  # SCMP_ACT_ALLOW
    if not sc:
        raise Blocked("could not initialize seccomp")
    try:
        for name in (b"connect", b"bind", b"sendto", b"sendmsg", b"sendmmsg", b"io_uring_setup"):
            number = lib.seccomp_syscall_resolve_name(name)
            if number < 0 or lib.seccomp_rule_add(sc, 0x00050000 | errno.EPERM, number, 0):
                raise Blocked("could not compile syscall restriction: " + name.decode())
        # Keep socket() available: the original harness must test its Python audit hook at connect().
        with tempfile.TemporaryFile(dir=case) as filt:
            if lib.seccomp_export_bpf(sc, filt.fileno()):
                raise Blocked("could not export seccomp rules")
            filt.seek(0)
            started = time.monotonic()
            result = subprocess.run(
                [bwrap, "--unshare-pid", "--die-with-parent", "--ro-bind", "/", "/",
                 "--dev", "/dev", "--proc", "/proc", "--bind", str(case), str(case),
                 "--chdir", str(case), "--seccomp", str(filt.fileno()), "--", *args],
                env=sandbox_env(case), text=True, encoding="utf-8", errors="replace",
                capture_output=True, pass_fds=(filt.fileno(),), timeout=timeout,
            )
            elapsed = time.monotonic() - started
    finally:
        lib.seccomp_release(sc)
    return result, elapsed


PROBE = """
import errno, json, socket, sqlite3, sys
from contextlib import closing
with closing(sqlite3.connect('inside.sqlite3')) as db:
    db.execute('create table proof(n integer)')
    db.execute('insert into proof values (1)')
    db.commit()
with closing(sqlite3.connect('inside.sqlite3')) as db:
    if db.execute('select n from proof').fetchall() != [(1,)]:
        raise RuntimeError('same-file SQLite readback failed')
codes = []
for pathname, sql in ((sys.argv[1], 'create table forbidden(n)'),
                      (sys.argv[2], 'insert into proof values (2)')):
    try:
        with closing(sqlite3.connect(pathname)) as db:
            db.execute(sql)
            db.commit()
    except sqlite3.OperationalError as exc:
        codes.append(exc.sqlite_errorname)
    else:
        raise RuntimeError('native SQLite outside write was allowed')
with socket.socket() as sock:
    try:
        sock.connect(('127.0.0.1', 1))
    except OSError as exc:
        if exc.errno != errno.EPERM:
            raise RuntimeError('network denial not proved') from exc
    else:
        raise RuntimeError('unexpected network connect')
print(json.dumps({'inside_same_file_readback': 1, 'outside_new': codes[0],
                  'outside_existing': codes[1], 'connect': 'EPERM', 'python_audit_hook': False}))
"""


def probe(out):
    case = out / "guard"
    case.mkdir()
    new, existing = out / "native-outside-new.sqlite3", out / "native-outside-existing.sqlite3"
    with sqlite3.connect(existing) as db:
        db.execute("create table proof(n integer)")
        db.execute("insert into proof values (1)")
    result, elapsed = run_box([PYTHON, "-B", "-c", PROBE, str(new), str(existing)], case)
    if result.returncode:
        # Distinguish prerequisites from scope or acceptance failure; fail closed either way.
        if result.stderr.startswith("bwrap:"):
            raise Blocked("bubblewrap could not start the protected native probes")
        raise ValueError("native guard probe failed")
    data = json.loads(result.stdout)
    must(data["outside_new"] == "SQLITE_CANTOPEN", "native new SQLite write not denied as expected")
    must(data["outside_existing"].startswith("SQLITE_READONLY"), "native existing SQLite write not denied")
    must(not new.exists(), "unexpected file outside protected case")
    with sqlite3.connect(existing) as db:
        must(db.execute("select n from proof").fetchall() == [(1,)], "outside database was changed")
    data["seconds"] = round(elapsed, 6)
    json_write(case / "result.json", data)
    return data


CANDIDATE_WRAPPER = """
import runpy,sys
from pathlib import Path
harness, repo, commit, out = sys.argv[1:]
sys.path.insert(0,str(Path(harness).parent))
loaded = runpy.run_path(harness)
main = loaded['main']
main.__globals__['REPO_COMMIT'] = commit
sys.argv = [harness, '--repo', repo, '--output', out]
raise SystemExit(main())
"""


def run_regression(name, out, harness, repo, sha, *, old):
    case = out / name
    case.mkdir()
    dest = case / "run"
    attest(repo, sha)
    command = [PYTHON, "-B"]
    adapters = harness if old else repo / "tools" / "agent-lab"
    main = adapters / "run_lab.py"
    must(main.is_file() and not main.is_symlink() and digest(main) == HARNESS["run_lab.py"],
         "candidate runner differs from the original; use the verified pin wrapper only")
    for adapter in HARNESS:
        must((adapters / adapter).is_file() and not (adapters / adapter).is_symlink(),
             "missing/nonregular lab adapter: " + adapter)
    if old:
        command += [str(main), "--repo", str(repo), "--output", str(dest)]
    else:
        command += ["-c", CANDIDATE_WRAPPER, str(main), str(repo), sha, str(dest)]
    result, elapsed = run_box(command, case)
    # Logs stay in the local run; publishing these files requires reviewing them first.
    (case / "stdout.txt").write_text(result.stdout, encoding="utf-8")
    (case / "stderr.txt").write_text(result.stderr, encoding="utf-8")
    attest(repo, sha)
    prove_harness(harness)
    must(result.returncode == 0, f"{name}: checked runner returned {result.returncode}")
    summary = json.loads((dest / "summary.json").read_text())
    must(summary["commit"] == sha and summary["environment"] == "test" and summary["ok"] is True,
         f"{name}: invalid pinned lab summary")
    runs = {(t["domain"], t["cycle"], t["status"]) for t in summary["scheduled_runs"]}
    must(runs == {(d, 1, "pass") for d in DOMAINS} and len(summary["scheduled_runs"]) == 4,
         f"{name}: did not run four suites")
    rows = [json.loads(x) for x in (dest / "journal.jsonl").read_text().splitlines()]
    guard = [r for r in rows if r["domain"] == "guard"]
    must(Counter((r["kind"], r["data"].get("operation") or r["data"].get("probe")) for r in guard)
         == Counter({("blocked", "open"): 1, ("blocked", "socket.connect"): 1,
                     ("blocked", "subprocess.Popen"): 1, ("selftest_pass", "file_outside"): 1,
                     ("selftest_pass", "tcp"): 1, ("selftest_pass", "process"): 1}),
         f"{name}: unexpected guard entries")
    updates = [(r["kind"], r["data"]) for r in rows
               if r["kind"] in {"updater_dry_run", "update_probe"}]
    expected_updates = {k: v for k, v in updates}
    must(len(updates) == 2 and expected_updates["updater_dry_run"]["applied"] is False
         and expected_updates["update_probe"]["git_pull_executed"] is False,
         f"{name}: update was not demonstrated to be dry-run")
    must((dest / "pvz_config.ini").read_text() == "[DEFAULT]\nPVZ_ID=LAB-001\nENV_MODE=test\n"
         and (dest / "lab.env").read_text() == "# Intentionally empty. Never copy real secrets.\n",
         f"{name}: lab config mismatch")
    return {"commit": sha, "domains": sorted(DOMAINS), "intended_guard_blocks": 3,
            "adapter_digests": {p: digest(adapters / p) for p in HARNESS},
            "seconds": round(elapsed, 6), "real_git_update": False, "result": "PASS"}


def candidate_test(out, repo, sha, specification, index):
    name, separator, selected = specification.partition(":")
    rel = Path(name)
    selectors = selected.split(",") if separator else []
    must(all(re.fullmatch(r"[A-Za-z_]\w*\.test_\w+", case) for case in selectors),
         "choose explicit unittest Class.test_case names")
    must(not rel.is_absolute() and ".." not in rel.parts and rel.suffix == ".py"
         and rel.parts[:2] == ("tools", "agent-lab"), "test must be a tracked lab Python script")
    target = repo / rel
    must(target.is_file() and target.resolve() == target,
         "test entrypoint must be a regular file in the pinned checkout")
    tracked_sha = git(repo, "ls-tree", sha, "--", rel.as_posix())
    must(re.match(r"100(?:644|755) blob [0-9a-f]{40,64}\t", tracked_sha), "untracked candidate test")
    attest(repo, sha)
    case = out / f"candidate-suite-{index:02}"
    case.mkdir()
    result, elapsed = run_box([PYTHON, "-B", str(target), *selectors], case)
    (case / "stdout.txt").write_text(result.stdout, encoding="utf-8")
    (case / "stderr.txt").write_text(result.stderr, encoding="utf-8")
    attest(repo, sha)
    must(result.returncode == 0, f"candidate test {rel.name} failed: exit {result.returncode}")
    # Prevent an empty unittest file or import-only module from being recorded as a verified suite.
    ran = re.search(r"^Ran ([1-9]\d*) tests? in ", result.stdout+"\n"+result.stderr, re.MULTILINE)
    must(ran, f"no observable non-empty unittest run: {rel.name}")
    return {"entrypoint": rel.as_posix(), "sha256": digest(target), "commit": sha,
            "tests": int(ran.group(1)), "selectors": selectors, "seconds": round(elapsed,6), "result": "PASS"}


def evidence_files(root):
    files = {}
    for p in sorted(root.rglob("*")):
        must(not p.is_symlink(), "evidence contains a symlink")
        if p.is_file() and p != root / "manifest.json":
            files[p.relative_to(root).as_posix()] = {"bytes": p.stat().st_size, "sha256": digest(p)}
        elif not p.is_dir() and p != root / "manifest.json":
            raise ValueError("evidence contains a non-file")
    return files


def verify(root):
    manifest = json.loads((root / "manifest.json").read_text())
    must(manifest["format"] == "tz08-sha256-v1" and manifest["files"] == evidence_files(root),
         "evidence hashes or file inventory do not match")
    summary = json.loads((root / "acceptance.json").read_text())
    print(json.dumps({"integrity": "PASS", "offline_result": summary["offline_result"],
                      "windows": summary["windows"]["result"], "corteza": summary["corteza"]["result"],
                      "verified_files": len(manifest["files"])}, ensure_ascii=False))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--verify", type=Path, help="verify path and SHA-256 inventory of an existing run")
    parser.add_argument("--harness", type=Path)
    parser.add_argument("--baseline-repo", type=Path)
    parser.add_argument("--candidate-repo", type=Path)
    parser.add_argument("--candidate-sha")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--test", action="append", default=[],
                        help="repeat: tracked tools/agent-lab/test.py[:Class.test_name,...]")
    args = parser.parse_args()
    if args.verify:
        if any((args.harness,args.baseline_repo,args.candidate_repo,args.candidate_sha,args.out,args.test)):
            parser.error("--verify cannot be combined with run arguments")
        try:
            verify(args.verify.resolve())
        except (ValueError, KeyError, OSError) as exc:
            print("Evidence integrity failed:", type(exc).__name__, file=sys.stderr)
            return 1
        return 0
    if not args.harness or not args.baseline_repo or not args.out:
        parser.error("--harness, --baseline-repo and --out are required")
    if bool(args.candidate_repo) != bool(args.candidate_sha) or (args.test and not args.candidate_repo):
        parser.error("provide both candidate pin fields; --test requires candidate")
    if args.candidate_sha and (not re.fullmatch(r"[a-f0-9]{40}",args.candidate_sha) or args.candidate_sha == BASE):
        parser.error("candidate requires a full different commit SHA")
    if len(args.test)!=len(set(args.test)):
        parser.error("duplicate test entrypoint")
    out, base, harness = (p.resolve() for p in (args.out,args.baseline_repo,args.harness))
    candidate = args.candidate_repo.resolve() if args.candidate_repo else None
    protected = [base, harness] + ([candidate] if candidate else [])
    if not out.parent.is_dir() or any(out.is_relative_to(path) or path.is_relative_to(out) for path in protected):
        parser.error("output parent must exist, output must not overlap any source")
    out.mkdir(mode=0o700, exist_ok=False)
    summary = {"format":"tz08-acceptance-v1", "offline_result":"BLOCKED", "stop_conditions":STOP_CONDITIONS,
               "windows": {"result": "NOT_RUN", "reason": "real isolated Windows environment required"},
               "corteza": {"result": "NOT_RUN", "reason": "approved isolated endpoint required"},
               "kpi": {"publication_enabled": False, "authority_validated": False},
               "runtime": {"python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
                           "system": platform.system()},
               "checks": {}, "candidate_suites": []}
    try:
        prove_harness(harness)
        summary["checks"]["native_protection"] = probe(out)
        summary["checks"]["original_baseline"] = run_regression("baseline", out, harness, base, BASE, old=True)
        if not candidate:
            raise Blocked("pinned candidate checkout not supplied")
        summary["checks"]["candidate_baseline"] = run_regression(
            "candidate", out, harness, candidate, args.candidate_sha, old=False)
        if not args.test:
            raise Blocked("candidate contract/integration test entrypoints not supplied")
        for idx, rel in enumerate(args.test, 1):
            summary["candidate_suites"].append(candidate_test(out, candidate, args.candidate_sha, rel, idx))
        # PASS is offline coverage of explicitly executed suites, not overall TZ-08 or deployment.
        summary["offline_result"] = "PASS"
    except Blocked as exc:
        summary["failure"] = str(exc)
    except (ValueError, OSError, KeyError, subprocess.SubprocessError) as exc:
        summary["offline_result"] = "FAIL"
        summary["failure"] = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
    print(json.dumps(summary, ensure_ascii=False))
    json_write(out / "acceptance.json", summary)
    json_write(out / "manifest.json", {"format": "tz08-sha256-v1", "files": evidence_files(out)})
    return {"PASS":0,"FAIL":1,"BLOCKED":2}[summary["offline_result"]]


if __name__ == "__main__":
    raise SystemExit(main())
