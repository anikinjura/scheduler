"""Common local queue path checks."""
from pathlib import Path
import stat

def local_path(root,path):
    root, path = Path(root),Path(path)
    if (not root.is_absolute() or not root.is_dir() or root.resolve()!=root
            or not path.is_absolute() or path.parent!=root or path.resolve()!=path):
        raise ValueError("use_an_existing_absolute_local_root")
    for suffix in ("","-wal","-shm","-journal"):
        candidate=path.with_name(path.name+suffix)
        try:
            info=candidate.lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or getattr(info,"st_file_attributes",0)&0x400:
            raise ValueError("unsafe_health_file")
    return path

