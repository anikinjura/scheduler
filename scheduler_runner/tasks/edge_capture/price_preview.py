"""Pure local synthetic price draft preview. No SQLite or transport imports."""
import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import re

from .ingress import MAX_BATCH, Rejected, Scope, UUID, canonical, parse, require
from .price_model import PriceObservation, observe

STREAM="edge_price_observation"
FIELDS=("source","level","currency","amountMinor","quality","accounting")
RESERVED=frozenset(("schemaVersion","stream","messageId","entityKey","revision","agentCode",
                    "pickupPointCode","observedAtUtc","payload","constructor","prototype",
                    "postingId","orderId","itemId","exemplarId","observationId","batchId"))
SEGMENT=re.compile(r"[A-Za-z][A-Za-z0-9_]{0,62}")


@dataclass(frozen=True)
class PreviewProfile:
    version: int
    paths: tuple[tuple[str,...],...]


def load_map(path):
    with Path(path).open("rb") as f:
        doc=parse(f.read(8193),8192)
    require(type(doc) is dict and doc.keys()=={"schemaVersion","fields"},"preview_invalid_map")
    version=doc["schemaVersion"]
    require(type(version) is int and 1<=version<=2**53-1,"preview_invalid_version")
    fields=doc["fields"]
    require(type(fields) is dict and fields.keys()==set(FIELDS),"preview_invalid_fields")
    paths=[]
    for field in FIELDS:
        value=fields[field]
        require(type(value) is str and len(value)<=127,"preview_invalid_path")
        path=tuple(value.split("."))
        require(1<=len(path)<=2 and all(SEGMENT.fullmatch(key) and key not in RESERVED for key in path),
                "preview_invalid_path")
        require(not any(old==path[:len(old)] or path==old[:len(path)] for old in paths),"preview_map_collision")
        paths.append(path)
    return PreviewProfile(version,tuple(paths))


def allow_maps(paths):
    allowed={}
    for path in paths:
        profile=load_map(path)
        require(profile.version not in allowed or allowed[profile.version]==profile,"preview_version_conflict")
        allowed[profile.version]=profile
    return allowed


def render(observation, component, message_id, entity_id, revision, profile, allowed):
    require(type(observation) is PriceObservation and observation.accounting=="unconfirmed","preview_invalid_observation")
    require(type(component) is int and 0<=component<len(observation.components),"preview_invalid_component")
    require(type(message_id) is str and UUID.fullmatch(message_id) and
            type(entity_id) is str and UUID.fullmatch(entity_id) and
            type(revision) is int and 1<=revision<=2**53-1,"preview_invalid_identity")
    require(type(profile) is PreviewProfile and allowed.get(profile.version)==profile,"preview_profile_not_allowed")
    element=observation.components[component]
    values=(observation.source,element.level,element.currency,element.minor,element.quality,"unconfirmed")
    payload={}
    for path,value in zip(profile.paths,values):
        if len(path)==1:
            payload[path[0]]=value
        else:
            payload.setdefault(path[0],{})[path[1]]=value
    scope=observation.scope
    # Caller supplies synthetic IDs. No opaque browser observation key or
    # posting/order/item/exemplar identifier appears in the draft envelope.
    key=":".join(("price-preview",scope.agent,scope.point,observation.source,observation.day,
                  entity_id,element.level,str(component)))
    return dict(schemaVersion=profile.version,stream=STREAM,messageId=message_id,entityKey=key,revision=revision,
                agentCode=scope.agent,pickupPointCode=scope.point,observedAtUtc=observation.at,payload=payload)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--synthetic",required=True,action="store_true")
    for item in ("observation","agent","point","profile","message-id","entity-id","map"):
        parser.add_argument("--"+item,required=True)
    parser.add_argument("--allowed-map",action="append",required=True)
    parser.add_argument("--component",type=int,required=True)
    parser.add_argument("--revision",type=int,default=1)
    args=parser.parse_args()
    try:
        # Validate/allow selected map before loading the synthetic sample.
        allowed=allow_maps(args.allowed_map)
        profile=load_map(args.map)
        require(allowed.get(profile.version)==profile,"preview_profile_not_allowed")
        scope=Scope(args.agent,args.point,args.profile)
        with Path(args.observation).open("rb") as file:
            observation=observe(parse(file.read(MAX_BATCH+1),MAX_BATCH),scope,historical=True)
        result=render(observation,args.component,args.message_id,args.entity_id,args.revision,profile,allowed)
    except (OSError,Rejected) as exc:
        print(json.dumps({"status":"rejected","code":str(exc) if isinstance(exc,Rejected) else "preview_file_error"}))
        return 2
    print(canonical(dict(status="preview",message=result)).decode("ascii"))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
