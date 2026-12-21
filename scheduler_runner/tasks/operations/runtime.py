"""Shared explicit operations configuration, local scope and one-shot sender."""
import configparser
from pathlib import Path
import tempfile
import time

from . import contract as c
from .store import OperationsStore
from scheduler_runner.agent.paths import local_path
from ...utils.delivery.https_transport import LoopbackTransport, validate_url
from ...utils.delivery.sender import Sender


def read_limited(path, size=8192):
    with Path(path).open("rb") as file:
        data = file.read(size+1)
    if len(data)>size:
        raise ValueError("oversized operations configuration")
    return data


def config(path, *, section, required):
    path = Path(path)
    if not path.is_absolute() or path.resolve()!=path:
        raise ValueError("absolute local INI required")
    ini = configparser.ConfigParser(interpolation=None)
    ini.read_string(read_limited(path).decode("utf-8-sig"))
    mode, pvz = (ini.defaults().get(key) for key in ("env_mode","pvz_id"))
    if mode not in ("test","production") or not pvz or pvz.upper() in ("UNKNOWN","НЕ_НАСТРОЕН"):
        raise ValueError("explicit operations identity required")
    if section not in ini or set(ini._sections[section]) != set(required) | {"agent","point","device"}:
        raise ValueError("invalid operations section")
    settings = ini[section]
    scope = {k: settings[k] for k in ("agent","point","device")}
    if not c.codes(*scope.values()):
        raise ValueError("invalid operations scope")
    return mode, pvz, scope, settings


def test_root(root):
    root, temp = Path(root), Path(tempfile.gettempdir()).resolve()
    if not root.is_absolute() or root==temp or not root.is_relative_to(temp) or root.resolve()!=root:
        raise ValueError("dedicated temporary test root required")


def preflight(args, mode, *inputs):
    db = local_path(args.state_root, args.db)
    protected = {str(db.with_name(db.name+suffix)).casefold() for suffix in ("","-wal","-shm","-journal")}
    if any(str(path.resolve()).casefold() in protected for path in (args.ini,*inputs)):
        raise ValueError("configuration aliases database")
    if mode=="test":
        test_root(args.state_root)
        local_path(args.state_root,args.ini)


def store(args, stream, mode, pvz, scope, *, create=False):
    preflight(args, mode)
    return OperationsStore(args.db, root=args.state_root, stream=stream,mode=mode,pvz=pvz,create=create,**scope)


def send(args, stream, mode, pvz, scope):
    if mode != "test":
        raise ValueError("operations sending is test-only")
    validate_url(args.url,route=stream.route)
    preflight(args,mode,args.token_file,args.trust_file)
    token=read_limited(local_path(args.state_root,args.token_file),512).decode("ascii").strip()
    if not 16<=len(token)<=256 or any(not 33<=ord(ch)<=126 for ch in token):
        raise ValueError("invalid test token")
    trust=local_path(args.state_root,args.trust_file)
    queue=store(args,stream,mode,pvz,scope)
    transport=LoopbackTransport(args.url,token,str(trust),route=stream.route)
    return {"status":"cycle",**Sender(queue,transport,lambda:time.time_ns()//1_000_000).cycle()}
