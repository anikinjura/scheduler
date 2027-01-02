"""Local queue diagnostics (--all) or one offline wire preview."""
import argparse
import configparser
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sys
import time

from ...agent.enrollment import diagnostic_binding
from ...agent.registration import local_config_path, local_identity
from ...utils.delivery import status as s

LOCAL_LINUX = {"overlay","tmpfs","ext2","ext3","ext4","xfs","btrfs","f2fs","zfs","ntfs3",
               "vfat","exfat","ramfs"}
KPI_AGENT = re.compile(r"[^\W_][\w.-]{0,127}")


def _local(path):
    if not path.is_absolute() or ".." in path.parts or path.anchor.startswith(("//","\\")):
        raise ValueError("explicit local path required")
    if sys.platform=="win32":
        import ctypes
        drive_type=ctypes.windll.kernel32.GetDriveTypeW
        drive_type.argtypes,drive_type.restype=(ctypes.c_wchar_p,),ctypes.c_uint
        if drive_type(str(path.anchor))!=3:
            raise ValueError("local fixed drive required")
        return
    if not sys.platform.startswith("linux"):
        raise ValueError("local filesystem check unsupported")
    mount, kind=None,None
    with open("/proc/self/mountinfo", encoding="utf-8", errors="surrogateescape") as mounts:
        for line in mounts:
            fields, trailer = line.rstrip("\n").split(" - ",1)
            raw=fields.split()[4]
            dest=Path(re.sub(r"\\([0-7]{3})",lambda m:chr(int(m[1],8)),raw))
            if (path==dest or dest in path.parents) and (mount is None or len(dest.parts)>=len(mount.parts)):
                mount,kind=dest,trailer.split()[0]
    if kind not in LOCAL_LINUX:
        raise ValueError("local filesystem required")


def _check_file(path):
    _local(path)
    for directory in reversed(path.parents):
        s._entry(directory,directory=True)
    s._entry(path)


def _read(path):
    _check_file(path)
    with path.open("rb") as file:
        data=file.read(8193)
    if len(data)>8192:
        raise ValueError("oversized diagnostics settings")
    return data


def _scope(ini_path):
    ini=configparser.ConfigParser(interpolation=None)
    ini.read_string(_read(ini_path).decode("utf-8-sig"))
    section="DELIVERY_STATUS"
    if ini.sections()!=[section] or set(ini.defaults())!={"env_mode"}:
        raise ValueError("explicit diagnostic mode and section required")
    mode=ini.defaults()["env_mode"]
    if mode not in ("test","production"):
        raise ValueError("invalid diagnostics mode")
    return _validated_scope(ini._sections[section], mode)


def _validated_scope(raw, mode):
    family,stream,agent=(raw[key] for key in ("family","stream","agent"))
    base={"family","stream","agent"}
    if family=="common":
        if set(raw)!=base or stream not in s.COMMON or not KPI_AGENT.fullmatch(agent):
            raise ValueError("invalid common queue scope")
        return s.Scope(family,stream,mode,agent)
    if (set(raw)!=base|{"pvz","point","device"} or
        stream not in (s.OPERATIONS if family=="operations" else ("windows_health",) if family=="health" else ())):
        raise ValueError("invalid diagnostics scope")
    pvz,point,device=(raw[key] for key in ("pvz","point","device"))
    if not 1<=len(pvz)<=100 or any(ord(a)<32 for a in pvz) or not s.c.codes(agent,point,device):
        raise ValueError("invalid diagnostics binding")
    return s.Scope(family,stream,mode,agent,pvz,point,device)


def _configured_scope(section, identity):
    # Only explicit section keys may supply database paths or equipment.
    raw = dict(section)
    path = Path(raw.pop("db"))
    stream = raw["stream"]
    agent = raw.get("agent", identity.agent_code)
    if not agent or (identity.agent_code and identity.agent_code != agent):
        raise ValueError("agent mismatch")
    raw["agent"] = agent
    if "family" in raw or "pvz" in raw:
        raise ValueError("unexpected scope override")
    if stream in s.COMMON:
        raw["family"] = "common"
    else:
        raw["pvz"] = identity.pvz_id
        raw["family"] = "health" if stream == "windows_health" else "operations"
    return path, _validated_scope(raw, identity.mode)


def _row(label, stream, reading):
    reason = reading["reason"]
    state = {
        "queue_not_found": "нет БД",
        "binding_mismatch": "неверная привязка",
        "active_or_uncheckpointed": "недоступно (занято или незавершённый журнал)",
        "read_failed_or_busy": "недоступно (ошибка чтения или занято)",
        "source_changed": "недоступно (БД изменилась)",
        "queue_clock_ahead": "время очереди впереди",
        "snapshot": "OK",
    }.get(reason, f"недоступно ({reason})")
    counts = [reading[key] for key in ("pending", "leased", "quarantined")]
    age = reading["oldestWaitingMs"]
    if age is not None:
        hours, remainder = divmod(age // 1000, 3600)
        minutes, seconds = divmod(remainder, 60)
        age = f"{hours:02}:{minutes:02}:{seconds:02}"
    elif counts[:2] == [0, 0]:
        age = "-"
    ack = reading["lastAckAt"] if reading["ackStatus"] != "none" else "-"
    return [label, stream, *counts, age, ack, state]


def _registered_scopes(ini):
    cfg = ini._sections.get("AGENT", {})
    if cfg.get("enabled", "").lower() == "true":
        _check_file(Path(cfg["profile"]))
    info = diagnostic_binding(ini, datetime.now(timezone.utc))
    if info is None:
        return [], None
    b, pvz, root, camera_db, edge_profile, reason = info
    scopes = []
    if b.cameras:
        scopes.append(("camera", root / camera_db, s.Scope(
            "common", "technical_state", b.mode, b.agent_code, pvz)))
    if b.health_device:
        scopes.append(("health", root / "health.sqlite", s.Scope(
            "health", "windows_health", b.mode, b.agent_code, pvz,
            b.pickup_point_code, b.health_device)))
    if b.edge:
        scopes.append(("edge", root / "edge.sqlite", s.Scope(
            "common", "edge_capture_diagnostics", b.mode, b.agent_code, pvz,
            b.pickup_point_code, edge_profile=edge_profile)))
    return scopes, reason


def _all():
    path = local_config_path()
    _check_file(path)
    ini = configparser.ConfigParser(interpolation=None)
    with path.open(encoding="utf-8-sig") as file:
        ini.read_file(file)
    if ini._sections.get("AGENT", {}).get("enabled", "").lower() == "false":
        print("AGENT disabled — зарегистрированные очереди отключены")
        if not any(k.startswith("DELIVERY_STATUS:") for k in ini.sections()):
            return 0
    identity = local_identity(ini.defaults())
    rows = []
    failed = False
    now = time.time_ns() // 1_000_000
    try:
        scopes, reason = _registered_scopes(ini)
    except (ValueError, KeyError, OSError, s.StatusError):
        print("AGENT: ошибка регистрации")
        return 2
    derived = {(db, scope.stream, scope.agent, scope.point, scope.device) for _, db, scope in scopes}
    for name in ini.sections():
        if not name.startswith("DELIVERY_STATUS:"):
            continue
        label = name.split(":", 1)[1]
        if not KPI_AGENT.fullmatch(label):
            rows.append(["?", *([None] * 6), "ошибка имени секции"])
            failed = True
            continue
        try:
            db, scope = _configured_scope(ini._sections[name], identity)
            if any(bound.edge_profile and (db == path or scope.stream == bound.stream)
                   for _, path, bound in scopes):
                continue  # Manual common scopes cannot override a registered Edge binding.
            if (db, scope.stream, scope.agent, scope.point, scope.device) not in derived:
                scopes.append((label, db, scope))
        except (KeyError, ValueError, OSError):
            rows.append([label, *([None] * 6), "ошибка настройки"])
            failed = True
    for label, db, scope in scopes:
        try:
            _local(db)
            reading = s.inspect(db.parent, db, scope, now_ms=now)
        except (KeyError, ValueError, OSError):
            rows.append([label, *([None] * 6), "ошибка настройки"])
            failed = True
            continue
        row = _row(label, scope.stream, reading)
        if reason and (db, scope.stream, scope.agent, scope.point, scope.device) in derived:
            row[-1] += f" — отправка запрещена ({reason})"
            failed = True
        rows.append(row)
        if reading["status"] not in ("waiting", "empty"):
            failed = True
    if derived and "WEBDAV_COPY" in ini:
        from ..cameras.webdav_copy import last_result
        try:
            root = Path(ini._sections["AGENT"]["state_root"])
            _local(root)
            for parent in (*reversed(root.parents), root):
                s._entry(parent, directory=True)
            print("WebDAV", last_result(ini, root))
        except (ValueError, KeyError, OSError, s.StatusError):
            print("WebDAV — результат недоступен")
    if not rows:
        print("Нет секций [DELIVERY_STATUS:имя] в pvz_config.ini")
        return 2
    print("имя\tпоток\tpending\tleased\tquarantine\tвозраст_ч:м:с\tACK_UTC\tсостояние")
    for row in rows:
        print("\t".join("н/д" if value is None else str(value) for value in row))
    return 1 if failed else 0


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__,
        epilog="Настройка и примеры: docs/pvz-maintenance/TZ-03/RUNTIME.md")
    parser.add_argument("--all", action="store_true", help="камеры, Health, Edge, результат WebDAV и секции DELIVERY_STATUS:имя")
    for name in ("ini","state-root","db","profile"):
        parser.add_argument("--"+name,type=Path)
    args=parser.parse_args(argv)
    legacy = (args.ini, args.state_root, args.db, args.profile)
    if args.all:
        if any(legacy):
            parser.error("--all cannot be combined with preview options")
        try:
            return _all()
        except (ValueError, OSError, configparser.Error):
            print("Недоступно: проверьте pvz_config.ini и идентификаторы ПВЗ")
            return 2
    if not all(legacy):
        parser.error("provide --all or --ini, --state-root, --db and --profile")
    try:
        root=args.state_root
        for path in (root,args.ini,args.db,args.profile):
            _local(path)
        if args.ini.parent!=root:
            raise ValueError("diagnostics INI must be in the state root")
        s._check_path(root,args.db)
        forbidden={str(args.db)+suffix for suffix in ("","-wal","-shm","-journal")}
        if any(str(path).casefold() in {v.casefold() for v in forbidden} for path in (args.ini,args.profile)):
            raise ValueError("configuration aliases source")
        scope=_scope(args.ini)
        if scope.mode=="test":
            # Avoid tempfile.gettempdir(): it may create a write-test file.
            tmp=Path(os.environ.get("TEMP","")).resolve() if sys.platform=="win32" and os.environ.get("TEMP") else Path("/tmp")
            if root==tmp or not root.is_relative_to(tmp):
                raise ValueError("dedicated temporary diagnostics directory required")
        profile=s.c.profile(s.DRAFT,s.c.strict_json(_read(args.profile)))
        now=time.time_ns()//1_000_000
        reading=s.inspect(root,args.db,scope,now_ms=now)
        print(json.dumps(s.preview(profile,reading,now),sort_keys=True))
    except (ValueError,TypeError,KeyError,OSError,configparser.Error,OverflowError,RecursionError):
        print('{"status":"rejected_or_error","reason":"diagnostics_configuration"}')
        return 2
    return 0


if __name__=="__main__":
    raise SystemExit(main())
