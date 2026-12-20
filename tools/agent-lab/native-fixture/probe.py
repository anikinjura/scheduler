"""Private native acceptance probe. Outputs only aggregate synthetic evidence."""
import json
from pathlib import Path
import secrets
import time
import urllib.request

from receiver import Inbox, Receiver, canonical, delivery_key
from compose_rest import ComposeREST
from compose_delivery import ComposeWorker
from pipeline_contract import key_of, stamp

p=json.loads(Path("access.json").read_text())
flow=json.loads(Path("workflow.json").read_text())
assert p["namespace_slug"]=="pvz-dot-lab-tz05" and p["origin"].startswith("http://127.0.0.1:")
n="/compose/namespace/"+p["namespace_id"]+"/module/"
def req(path):
    r=urllib.request.Request(p["origin"]+"/api"+path, headers={"Authorization":"Bearer "+p["token"]})
    with urllib.request.urlopen(r,timeout=10) as f:
        a=json.load(f)
    if a.get("error"):
        raise ValueError("native readback unavailable")
    return a["response"]
def values(row):
    return {f["name"]:f.get("value") for f in row["values"]}
def get_rows(moduleid):
    return req(n+moduleid+"/record/?limit=100")["set"]

a=ComposeREST(p["origin"],p["namespace_slug"],p["token"],{"tenant":"Tenant","pickupPoint":"PickupPoint","sourceAgent":"MonitoringAgent","device":"Device","metricType":"MetricType"})
old_state=canonical(get_rows(p["modules"]["DeviceState"]))
inbox=Inbox("inbox.sqlite")
when=time.time_ns()//1_000_000; when=when-when%1000+321
token=secrets.token_urlsafe(24)
agent,site,metric="agent_lab_02","LAB-PVZ-02","cameraRecordingFresh"
devA,devB="lab_camera_02","lab_camera_02_b"
local,cloud="local_archive","cloud_archive"
allowed=[(agent,site,d,metric,s) for d in (devA,devB) for s in (local,cloud)]
r=Receiver(inbox,{token:agent},{agent:(site,True)},allowed,now=lambda:when)
w=ComposeWorker(inbox,a)
scenarios=[
 ("first",devA,local,-20,1,True,"yes",1),
 ("different_camera",devB,local,-17,1,True,"yes",1),
 ("independent_source",devA,cloud,-16,1,True,"yes",1),
 ("fresh_unavailable",devA,local,-15,2,False,"no",2),
 ("late_old",devA,local,-18,3,True,"no",2),
 ("equal_conflict",devA,local,-15,4,True,"no",2),
 ("expired",devA,local,-600,5,True,"no",2),
 ("unknown",devA,local,-10,6,None,"unknown",3),
 ("recovery",devA,local,-5,7,True,"yes",4),
 ("later_same_second",devA,local,-4.9,8,False,"no",5),
]
stable={}
for idx,(name,device,source,offset,rev,val,vantage,state_rev) in enumerate(scenarios,1):
    e={"schemaVersion":1,"messageId":"lab-tz05-"+str(idx),"stream":"technical_state","agentCode":agent,"pickupPointCode":site,"deviceCode":device,"metricCode":metric,"source":source,"value":val,"quality":"unknown" if val is None else "good","reason":"source_unavailable" if val is None else ("fresh" if val else "stale"),"observedAt":stamp(when+int(offset*1000)),"validUntil":stamp(when+int(offset*1000)+300000),"revision":rev}
    e["entityKey"]=key_of(e)
    status,b=r.handle("Bearer "+token,canonical({"messages":[e]}).encode())
    assert status==200 and b["receipts"][0]["status"]=="accepted",name
    stage=w.tick()
    assert stage=="confirmed",(name,stage)
    assert a.lookup(delivery_key(e))[1]==e
    dev,_=a._resolve("device",device)
    metricid,_=a._resolve("metricType",metric)
    pickup,_=a._resolve("pickupPoint",site)
    key=f"{pickup}:{dev}:{metricid}:{source}"
    states=[rec for rec in get_rows(flow["stateModuleID"]) if values(rec).get("subjectKey")==key]
    assert len(states)==1,(name,"one projected row")
    s=states[0]
    assert values(s)["valueCode"]==vantage and int(s["revision"])==state_rev,(name,"projection value/revision")
    assert s["recordID"]==stable.setdefault(key,s["recordID"]),(name,"card identity changed")
    if name=="unknown":
        assert values(s)["lastKnownValueCode"]=="no" and int(values(s)["lastKnownObservedMS"])==when-15000 and int(values(s)["lastKnownValidUntilMS"])==when-15000+300000
    if name not in ("late_old","equal_conflict","expired"):
        assert values(s)["edgeDeliveryKey"]==delivery_key(e),(name,"wrong correlation")
    sessions=sorted((x for x in req("/automation/sessions/?limit=100&completed=1")["set"] if x.get("workflowID")==flow["workflowID"]),key=lambda x:int(x["sessionID"]))
    assert len(sessions)==idx and all(x["eventType"]=="afterCreate" and x["status"]=="completed" for x in sessions),(name,"native workflow session")
    # These are strictly sequential isolated proof cases. Verification is local only:
    # exactly one new completed session and direct readback of that case's projection.
    assert w.verify(b["receipts"][0]["receiptId"],lambda rid,dk,doc: bool(rid and doc==e and dk==delivery_key(e))),name
    print(canonical(dict(scenario=name,compose_confirmed=True,completed_sessions=idx,state=vantage,record_revision=state_rev,ttl_policy_seconds=300)))
assert canonical(get_rows(p["modules"]["DeviceState"]))==old_state
assert len(get_rows(flow["stateModuleID"]))==3 and all(x["stage"]=="verified" for x in inbox.rows())
print(canonical(dict(result="PASS",platform="Corteza 2026.9.1",native_records=len(scenarios),native_sessions=len(scenarios),technical_states=3,original_device_state_unchanged=True,source="synthetic contract fixtures; no real camera")))
