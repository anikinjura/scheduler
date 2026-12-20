"""Small versioned Windows health contract, not a Corteza/Compose API."""
from datetime import datetime, timezone
from math import isfinite
import json
import re
from uuid import UUID

STREAM = "windows_health"
KEYS = ("bootAt", "uptimeHours", "volumes", "smart", "tasks")
ROLES = ("operator", "camera", "system")
SMART_KEYS = ("smart_5_reallocated", "smart_197_pending", "smart_198_offline_uncorrectable",
              "smart_187_reported_uncorrectable", "smart_199_crc_errors")
CODE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
FIELD = re.compile(r"[A-Za-z][A-Za-z0-9]{0,47}")
MAX_INT = 2**53-1


def strict_json(data):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate_json_key")
            result[key] = value
        return result
    def constant(_):
        raise ValueError("nonfinite_json")
    return json.loads(data,object_pairs_hook=pairs,parse_constant=constant)


def canonical(obj):
    return json.dumps(obj,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode()


def profile(doc):
    if (type(doc) is not dict or set(doc)!={"schemaVersion","fields"}
            or type(doc["schemaVersion"]) is not int or not 1<=doc["schemaVersion"]<=MAX_INT
            or type(doc["fields"]) is not dict or set(doc["fields"])!=set(KEYS)):
        raise ValueError("invalid_health_profile")
    values = list(doc["fields"].values())
    if not all(type(v) is str and FIELD.fullmatch(v) for v in values) or len(set(values))!=len(KEYS):
        raise ValueError("invalid_health_field")
    return doc


def stamp(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError("explicit_utc_offset_required")
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z")


def numeric(value, hi=MAX_INT, *, integer=False):
    if type(value) is int or (not integer and type(value) is float and isfinite(value)):
        return value if 0<=value<=hi else None
    return None


def normalize(snapshot, *, observed, diagnostic=None):
    observed = stamp(observed)
    boot = snapshot.get("boot_at")
    boot = stamp(boot) if boot else None
    if boot and boot>observed:
        boot = None
    data = {"bootAt":boot,"uptimeHours":numeric(snapshot.get("uptime_hours"))}
    volumes = snapshot.get("volume_free",{})
    data["volumes"] = {drive:{"freeGb":numeric(volumes.get(drive,{}).get("gb")),
                              "freePct":numeric(volumes.get(drive,{}).get("pct"),100)}
                       for drive in ("c","d")}
    data["tasks"] = {r:numeric(snapshot.get("task_last_result",{}).get(f"task_{r}_result"),
                              0xFFFFFFFF,integer=True) for r in ROLES}
    disks = snapshot.get("disks",[])
    if not isinstance(disks,list) or len(disks)>64:
        raise ValueError("invalid_health_disks")
    data["smart"] = []
    for disk in disks:
        predict = disk.get("predict_failure")
        data["smart"].append({"predictFailure":predict if type(predict) is bool else None,
                              "attributes":{f:numeric(disk.get("smart",{}).get(f),integer=True)
                                            for f in SMART_KEYS}})
    measured = any((
        boot, data["uptimeHours"] is not None,
        any(v["freeGb"] is not None or v["freePct"] is not None for v in data["volumes"].values()),
        any(v is not None for v in data["tasks"].values()),
        any(d["predictFailure"] is not None or any(v is not None for v in d["attributes"].values())
            for d in data["smart"]),
    ))
    limited = snapshot.get("quality") == "degraded" or not measured
    return observed,data,diagnostic or ("limited" if limited else "sampled")


def _valid_data(data, observed):
    def nullable(v, hi=MAX_INT, integer=False):
        return v is None or numeric(v,hi,integer=integer) is not None
    boot = data["bootAt"]
    return (boot is None or (type(boot) is str and stamp(boot)==boot<=observed)) \
        and nullable(data["uptimeHours"]) \
        and type(data["volumes"]) is dict and set(data["volumes"])=={"c","d"} \
        and all(type(v) is dict and set(v)=={"freeGb","freePct"} and nullable(v["freeGb"])
                and nullable(v["freePct"],100) for v in data["volumes"].values()) \
        and type(data["tasks"]) is dict and set(data["tasks"])==set(ROLES) \
        and all(nullable(v,0xFFFFFFFF,True) for v in data["tasks"].values()) \
        and type(data["smart"]) is list and len(data["smart"])<=64 \
        and all(type(d) is dict and set(d)=={"predictFailure","attributes"}
                and (d["predictFailure"] is None or type(d["predictFailure"]) is bool)
                and type(d["attributes"]) is dict and set(d["attributes"])==set(SMART_KEYS)
                and all(nullable(x,integer=True) for x in d["attributes"].values()) for d in data["smart"])


def validate(message, profiles):
    try:
        version = message["schemaVersion"]
        cfg = profiles[version]
        if (type(version) is not int or version!=cfg["schemaVersion"]
                or set(message)!={"schemaVersion","stream","messageId","agentCode","pickupPointCode",
                                  "deviceCode","revision","observedAt","reason","payload"}
                or message["stream"]!=STREAM or str(UUID(message["messageId"]))!=message["messageId"]
                or not all(type(message[k]) is str and CODE.fullmatch(message[k])
                           for k in ("agentCode","pickupPointCode","deviceCode"))
                or type(message["revision"]) is not int or not 1<=message["revision"]<=MAX_INT
                or stamp(message["observedAt"])!=message["observedAt"]
                or message["reason"] not in ("sampled","limited","timeout","probe_error")
                or type(message["payload"]) is not dict or set(message["payload"])!=set(cfg["fields"].values())):
            raise ValueError("invalid_health_message")
        data = {k:message["payload"][v] for k,v in cfg["fields"].items()}
        if not _valid_data(data,message["observedAt"]):
            raise ValueError("invalid_health_data")
        if message["reason"] in ("timeout","probe_error") and data!=normalize({},observed=message["observedAt"])[1]:
            raise ValueError("unexpected_failed_probe_readings")
    except (AttributeError,KeyError,TypeError,OverflowError) as e:
        raise ValueError("invalid_health_message") from e
    return message


def signature(data, reason):
    def capacity(v):
        gb,pct=v["freeGb"],v["freePct"]
        if pct is not None and pct<=5: return "critical"
        if (pct is not None and pct<=15) or (gb is not None and gb<=10): return "low"
        return "observed" if gb is not None and pct is not None else "unknown"
    # Ordinals/order are not stable disk identity. Compare the multiset of
    # indications, not individual disk identities or constantly changing uptime.
    smart = []
    for disk in data["smart"]:
        attrs = disk["attributes"]
        smart.append((str(disk["predictFailure"]), *(
                      "unknown" if attrs[k] is None else "nonzero" if attrs[k] else "zero" for k in SMART_KEYS)))
    return canonical([data["bootAt"], data["uptimeHours"] is not None, reason,
                      {k:capacity(v) for k,v in data["volumes"].items()}, sorted(smart),data["tasks"]])
