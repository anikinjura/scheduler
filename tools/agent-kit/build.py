"""Build the Windows x64 targeted runner from the current commit and pinned downloads."""
from hashlib import sha256
from pathlib import Path
import subprocess
import sys
import zipfile


def git(*args):
    return subprocess.check_output(["git", *args])


def runtime(path):
    p = Path(path)
    if "tests" in p.parts or p.name.startswith("test_") or p.name == "pilot115.py":
        return False
    if path == "scheduler_runner/tasks/system/health_probe.ps1":
        return True
    if p.suffix != ".py" or p.parts[0] not in ("config", "scheduler_runner"):
        return False
    if "config" in p.parts[1:]:
        return p.name in ("health_monitor_config.py", "system_schedule.py", "__init__.py") and "system" in p.parts
    if p.name == "__init__.py" or p.parts[0] == "config":
        return True
    if p.parts[1] == "utils":
        return len(p.parts) == 3 or p.parts[2] == "delivery"
    if p.parts[1] != "tasks":
        return True
    if p.parts[2] == "reports":
        return p.name == "kpi_contract.py" or "storage" in p.parts
    if p.parts[2] == "system":
        return p.name.startswith("health_") or p.name in ("HealthMonitorScript.py", "delivery_status.py")
    if p.parts[2] == "cameras":
        return p.name.startswith(("camera_", "copy_", "structured_scan", "registered_camera", "webdav_copy"))
    return p.parts[2] in ("operations", "edge_capture")


def build(cache, output):
    rev = git("rev-parse", "HEAD").decode().strip()
    files = {"COMMIT": (rev+"\n").encode()}
    for path in git("ls-tree", "-r", "--name-only", rev).decode().splitlines():
        if path.startswith("tools/agent-kit/") and path != "tools/agent-kit/build.py":
            key = Path(path).name
        elif runtime(path) or path in {"docs/edge-sqlite/native/host.cs",
                "docs/edge-sqlite/fixtures/profile-v1.json", "docs/kpi-agent/contracts/profile-v1.json",
                "docs/health-agent/contracts/profile-v1.json", "docs/camera-agent/contracts/profile-v1.json"}:
            key = "repo/" + path
        else:
            continue
        files[key] = git("show", rev+":"+path)
    wheels = {sha256(p.read_bytes()).hexdigest(): p for p in cache.glob("*.whl")}
    for line in files["requirements.lock"].decode().splitlines():
        wheel = wheels[line.split("sha256:")[1]]
        files["wheels/"+wheel.name] = wheel.read_bytes()
    archive = cache/"rclone-v1.76.1-windows-amd64.zip"
    if sha256(archive.read_bytes()).hexdigest() != "dd427474e0cdb8bf1461c742340c893f153ec7bede92e5c1c80659248ec1dfa8":
        raise ValueError("unexpected rclone distribution")
    with zipfile.ZipFile(archive) as z:
        for name in ("rclone.exe", "README.txt"):
            files["bin/"+name] = z.read(archive.stem+"/"+name)
    files["SHA256SUMS"] = "".join(f"{sha256(b).hexdigest()}  {p}\n" for p,b in sorted(files.items())).encode()
    with zipfile.ZipFile(output, "x") as z:
        for name, data in sorted(files.items()):
            z.writestr(zipfile.ZipInfo(name), data, compress_type=zipfile.ZIP_DEFLATED)
    print(rev, sha256(output.read_bytes()).hexdigest())


if __name__ == "__main__":
    build(*map(Path, sys.argv[1:]))
