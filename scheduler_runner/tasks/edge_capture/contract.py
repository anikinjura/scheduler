"""Diagnostic-only Edge summary draft; profile changes presentation, not fact identity."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re

from .ingress import CODE, COUNTS, SOURCES, UUID, Scope, Rejected, canonical, day_for, parse, require

STREAM="edge_capture_diagnostics"
METRICS=(*COUNTS,"partial")
FIELDS=("source","coverage",*(f"capture.{k}" for k in METRICS))
ENVELOPE=frozenset(("schemaVersion","stream","messageId","entityKey","revision","agentCode","pickupPointCode",
                    "windowStartUtc","windowEndUtc","payload"))
SEGMENT=re.compile(r"[A-Za-z][A-Za-z0-9_]{0,62}")
MAX_INT=2**53-1


@dataclass(frozen=True)
class Profile:
    version: int
    paths: tuple


def _profile(obj):
    require(type(obj) is dict and obj.keys()=={"schemaVersion","fields"},"profile_shape")
    version=obj["schemaVersion"]
    require(type(version) is int and 1<=version<=MAX_INT,"invalid_version")
    fields=obj["fields"]
    require(type(fields) is dict and fields.keys()==set(FIELDS),"profile_fields")
    paths=[]
    for field in FIELDS:
        value=fields[field]
        require(type(value) is str and len(value)<=127,"profile_path")
        path=tuple(value.split("."))
        require(1<=len(path)<=2 and all(SEGMENT.fullmatch(p) and p not in ENVELOPE|{"constructor","prototype"} for p in path),"profile_path")
        require(not any(p==path[:len(p)] or path==p[:len(path)] for p in paths),"profile_collision")
        paths.append(path)
    return Profile(version,tuple(paths))


def load_profile(path):
    with Path(path).open("rb") as file:
        return _profile(parse(file.read(8193),8192))


def profile_bytes(profile):
    require(type(profile) is Profile and type(profile.paths) is tuple,"profile_shape")
    obj={"schemaVersion":profile.version,"fields":dict(zip(FIELDS,map(".".join,profile.paths)))}
    require(_profile(obj)==profile,"profile_shape")
    return canonical(obj)


def window(day):
    require(type(day) is str and day_for(day+"T00:00:00.000Z")==day,"invalid_window")
    start=datetime.fromisoformat(day).replace(tzinfo=timezone.utc)-timedelta(hours=3)
    stamp=lambda x:x.isoformat(timespec="milliseconds").replace("+00:00","Z")
    return stamp(start),stamp(start+timedelta(days=1))


def entity(scope,source,day):
    return ":".join((scope.agent,scope.point,source,day))


def _payload(profile,values):
    doc={}
    for path,field in zip(profile.paths,FIELDS):
        if len(path)==1:
            doc[path[0]]=values[field]
        else:
            doc.setdefault(path[0],{})[path[1]]=values[field]
    return doc


def build(scope,source,day,totals,revision,mid,profile):
    start,end=window(day)
    values={"source":source,"coverage":"partial" if totals is not None else "unknown"}
    values.update((f"capture.{k}",None if totals is None else totals[k]) for k in METRICS)
    doc=dict(schemaVersion=profile.version,stream=STREAM,messageId=mid,entityKey=entity(scope,source,day),
             revision=revision,agentCode=scope.agent,pickupPointCode=scope.point,windowStartUtc=start,
             windowEndUtc=end,payload=_payload(profile,values))
    validate(doc,{profile.version:profile})
    return doc


def validate(doc,profiles):
    require(type(doc) is dict and doc.keys()==ENVELOPE and doc["stream"]==STREAM,"invalid_envelope")
    version=doc["schemaVersion"]
    require(type(version) is int and version in profiles,"unsupported_version")
    profile=profiles[version]
    profile_bytes(profile)
    require(profile.version==version,"profile_version_mismatch")
    require(type(doc["messageId"]) is str and UUID.fullmatch(doc["messageId"]) and type(doc["revision"]) is int and
            1<=doc["revision"]<=MAX_INT,"invalid_identity")
    scope=Scope(doc["agentCode"],doc["pickupPointCode"],"wire")
    day=day_for(doc["windowStartUtc"])
    require(window(day)==(doc["windowStartUtc"],doc["windowEndUtc"]),"invalid_window")
    values={}
    for field,path in zip(FIELDS,profile.paths):
        raw=doc["payload"]
        for p in path:
            require(type(raw) is dict and p in raw,"invalid_payload")
            raw=raw[p]
        values[field]=raw
    source=values["source"]
    require(type(source) is str and source in SOURCES and doc["entityKey"]==entity(scope,source,day),"invalid_entity")
    require(doc["payload"]==_payload(profile,values),"unexpected_payload")
    totals=[values[f"capture.{k}"] for k in METRICS]
    if values["coverage"]=="unknown":
        require(all(v is None for v in totals),"invalid_unknown")
    else:
        require(values["coverage"]=="partial" and all(type(v) is int and 0<=v<=MAX_INT for v in totals)
                and totals[0]==sum(totals[1:6]) and totals[-1]<=totals[0],"invalid_totals")
    return doc


def wire_bytes(doc,profiles):
    return canonical(validate(doc,profiles))
