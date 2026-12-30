"""Fixed Edge pilot, no configurable production destinations or archive imports."""
from pathlib import Path
import hashlib
import json

from ...agent import registration
from .ingress import Scope, Rejected, require

ROOT = Path("C:/tools/PVZ115-Edge-801942e/state")
INI = Path(registration.DEFAULT_CONFIG_PATH)
SITE = Path("C:/tools/pvz115-vps-link/send-once-20261227/camera.json")
SITE_SHA = "5f3cbc2e66af256c441a90ba60e80979fc8c8afb20b124ee775548bd8c1f080d"
LOCAL = "НОВОЧЕБОКСАРСК_115"
SCOPE = Scope("pvz115-pilot-20261223", "PVZ-115", "pvz115-operator-default")
EXTENSION = "cplknhfjlnfgfhojenigbndhbehhijih"
ORIGIN = f"chrome-extension://{EXTENSION}/"
OPERATOR = Path("C:/Users/Оператор")


def _single_profile():
    # Native Messaging gives an extension origin, not a browser profile ID.
    home = Path.home()
    data = home / "AppData/Local/Microsoft/Edge/User Data"
    settings = data / "Default/Local Extension Settings" / EXTENSION
    return (home == OPERATOR and settings.resolve() == settings
            and set(json.loads((data / "Local State").read_bytes())["profile"]["info_cache"]) == {"Default"}
            and settings.is_dir())


def check(path, root, scope, origin):
    require(ROOT.is_absolute() and Path(root) == ROOT and Path(path) == ROOT / "edge.sqlite"
            and scope == SCOPE and origin == ORIGIN and registration.local_config_path() == INI,
            "edge_test_scope_required")
    try:
        require(INI.resolve() == INI and SITE.resolve() == SITE, "edge_site_redirected")
        local = registration.read_local_config()
        # The installed INI predates AGENT_CODE. Pin the already approved site assignment.
        raw = SITE.read_bytes()
        site = json.loads(raw)
        valid = (local.mode == "production" and local.pvz_id == LOCAL
                 and local.agent_code in (None, SCOPE.agent)
                 and hashlib.sha256(raw).hexdigest() == SITE_SHA
                 and (site["mode"], site["localPvz"], site["agentCode"], site["pickupPointCode"])
                 == ("production", LOCAL, SCOPE.agent, SCOPE.point) and _single_profile())
    except (OSError, ValueError, KeyError, TypeError, RuntimeError):
        raise Rejected("edge_site_unavailable") from None
    require(valid, "edge_site_mismatch")


def prepare(path, root, scope, origin):
    """First install only. Never adopt an existing file or retry a partial migration."""
    from ..reports.kpi_contract import load_profile
    from ..reports.storage.kpi_sqlite_store import KPIStore, migrate_camera_schema
    from .store import migrate

    check(path, root, scope, origin)
    profile = load_profile(Path(__file__).resolve().parents[3] / "docs/kpi-agent/contracts/profile-v1.json")
    ROOT.mkdir(exist_ok=False)
    writer = KPIStore(path, state_root=root, mode="production", agent_code=SCOPE.agent,
                      home_point=LOCAL, profile=profile)
    migrate_camera_schema(writer, ROOT / "before-v2.sqlite")
    for version in (3, 4, 5):
        migrate(writer, scope, ROOT / f"before-v{version}.sqlite", target_version=version, origin=origin)
