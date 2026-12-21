"""Print one offline preview; never connects to a receiver or writes a queue."""
import argparse
import configparser
import json
import os
from pathlib import Path
import re
import sys
import time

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


def _read(path):
    _local(path)
    for directory in reversed(path.parents):
        s._entry(directory,directory=True)
    s._entry(path)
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
    raw=ini._sections[section]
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


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ("ini","state-root","db","profile"):
        parser.add_argument("--"+name,required=True,type=Path)
    args=parser.parse_args(argv)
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
