"""Pure shared path builders for the two archive layouts."""
from datetime import datetime
from pathlib import Path

def unv_path_builder(root_dir: Path, uid: str, check_time: datetime) -> Path:
    """
    Формирует путь к папке с записями UNV-камеры за указанный час.
    Пример: root_dir/unv_camera/uid/YYYYMMDD/HH
    """
    target_date = check_time.strftime("%Y%m%d")
    hour_str = check_time.strftime("%H")
    return root_dir / "unv_camera" / uid / target_date / hour_str

def xiaomi_path_builder(root_dir: Path, uid: str, check_time: datetime) -> Path:
    """
    Формирует путь к папке с записями Xiaomi-камеры за указанный час.
    Пример: root_dir/xiaomi_camera_videos/uid/YYYYMMDDHH
    """
    target_datetime = check_time.strftime("%Y%m%d%H")
    return root_dir / "xiaomi_camera_videos" / uid / target_datetime
