"""Manual PVZ 115 integration smoke, a fresh isolated database and exactly one message."""
import argparse
import hashlib
from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
from scheduler_runner.tasks.cameras import camera_agent, camera_contract as contract
from scheduler_runner.tasks.cameras.camera_sqlite_store import CameraStore
from scheduler_runner.utils.delivery.sender import Sender, Policy
from scheduler_runner.utils.delivery.amqp_transport import open_loopback_amqp
from scheduler_runner.tasks.cameras.camera_amqp_transport import CameraAMQPTransport

POINT="PVZ-115"
AGENT="pvz115-pilot-20261223"
DEVICES={"pvz115-unv-001","pvz115-unv-002","pvz115-xiaomi-001"}
def now(): return time.time_ns()//1_000_000
def ms(stamp):
    delta=datetime.fromisoformat(stamp[:-1]+"+00:00")-datetime(1970,1,1,tzinfo=timezone.utc)
    return (delta.days*86400+delta.seconds)*1000+delta.microseconds//1000
def password_file(path):
    p=Path(path)
    if not p.is_absolute() or p.is_symlink() or not p.is_file():
        raise ValueError("invalid secret file")
    password=p.read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[a-f0-9]{48}",password):
        raise ValueError("invalid sender credential")
    return password
def scan(args, *, clock=now):
    root, db=CameraStore.validate_location(args.db,state_root=args.state_root)
    old=Path(args.old_db)
    if not old.is_absolute() or not old.is_file() or old.resolve().parent==root or db.samefile(old):
        raise ValueError("not a distinct smoke queue")
    if any(not Path(p).is_absolute() for p in (args.ini,args.manifest)):
        raise ValueError("absolute paths required")
    mode,local=camera_agent._identity(args.ini)
    spec,*_=camera_agent._manifest(args.manifest,mode,local,root)
    if (mode!="production" or spec["pickupPointCode"]!=POINT or spec["agentCode"]!=AGENT
        or spec["profileVersion"]!=1 or {x["deviceCode"] for x in spec["cameras"]}!=DEVICES):
        raise ValueError("not the approved 115 camera configuration")
    now_ms=clock()
    if not 0<args.not_before_ms<=now_ms or now_ms-args.not_before_ms>3600000:
        raise ValueError("fresh pilot window expired")
    store=CameraStore(db,state_root=root,mode=mode,agent_code=AGENT)
    with closing(store._connect(read_only=True)) as cx:
        store._verify(cx)
        rows=cx.execute("SELECT stream,message_id,state,attempts,payload,retry_at_ms FROM outbox ORDER BY retry_at_ms,queued_at_ms,message_id").fetchall()
    if not 1<=len(rows)<=3:
        raise ValueError("expected one fresh collection batch")
    eligible=[]
    summary=[]
    seen=set()
    for row in rows:
        wire=json.loads(row["payload"].decode("utf-8"))
        norm=contract.decode_message(wire)
        if (row["stream"]!="technical_state" or norm["messageId"]!=row["message_id"]
            or norm["pickupPointCode"]!=POINT or norm["agentCode"]!=AGENT
            or norm["deviceCode"] not in DEVICES or norm["deviceCode"] in seen or norm["source"]!="local_archive"
            or norm["revision"]!=1 or not args.not_before_ms<=ms(norm["observedAt"])<=now_ms+30000
            or ms(norm["validUntil"])<=now_ms or row["state"]!="pending"):
            raise ValueError("queue not an untouched fresh isolated batch")
        seen.add(norm["deviceCode"])
        summary.append({"messageId":norm["messageId"],"deviceCode":norm["deviceCode"],"observedAt":norm["observedAt"],
                        "quality":norm["quality"],"attempts":row["attempts"]})
        if row["retry_at_ms"]<=now_ms:
            eligible.append(wire)
    if not eligible: raise ValueError("no eligible message yet")
    return store, eligible[0], summary

def transport(password,wire):
    return CameraAMQPTransport(host="127.0.0.1",port=15683,vhost="pvz-test",
        exchange="pvz.telemetry",routing_key="camera.recording",user="pvz-test-sender",
        password=password,expected_message=wire)


def open_live_pilot(args):
    """Continue ONLY the queue that produced the first accepted VPS observation."""
    root, db=CameraStore.validate_location(args.db,state_root=args.state_root)
    for name in [args.old_db]+(args.exclude_db or []):
        old=Path(name)
        if not old.is_absolute() or not old.is_file() or old.resolve().parent==root or db.samefile(old):
            raise ValueError("archive must be separate")
    if any(not Path(p).is_absolute() for p in (args.ini,args.manifest)):
        raise ValueError("absolute paths required")
    mode,local=camera_agent._identity(args.ini)
    spec,*_=camera_agent._manifest(args.manifest,mode,local,root)
    if (mode!="production" or spec["pickupPointCode"]!=POINT or spec["agentCode"]!=AGENT
        or spec["profileVersion"]!=1 or {x["deviceCode"] for x in spec["cameras"]}!=DEVICES):
        raise ValueError("not the approved 115 camera configuration")
    if args.anchor_message_id!="a3a63cad-6863-4226-ab53-fcae671056eb":
        raise ValueError("first real VPS anchor required")
    store=CameraStore(db,state_root=root,mode=mode,agent_code=AGENT)
    with closing(store._connect(read_only=True)) as cx:
        store._verify(cx)
        anchor=cx.execute("SELECT state,payload,receipt_id FROM outbox WHERE stream='technical_state' AND message_id=?",
                          (args.anchor_message_id,)).fetchone()
        if not anchor or anchor["state"]!="acked" or not str(anchor["receipt_id"]).startswith("rabbit-"):
            raise ValueError("original live queue anchor not confirmed")
        wire=json.loads(anchor["payload"].decode("utf-8"))
        if anchor["receipt_id"]!="rabbit-"+hashlib.sha256(contract.canonical_bytes(wire)).hexdigest():
            raise ValueError("anchor receipt differs")
        doc=contract.decode_message(wire)
        if (doc["deviceCode"]!="pvz115-unv-001" or doc["agentCode"]!=AGENT or doc["pickupPointCode"]!=POINT
            or doc["metricCode"]!=contract.METRIC or doc["source"]!="local_archive"):
            raise ValueError("anchor scope differs")
        lower=ms(doc["observedAt"])
        rows=cx.execute("SELECT stream,message_id,state,payload FROM outbox").fetchall()
    assignments=frozenset((AGENT,POINT,d,contract.METRIC,"local_archive") for d in DEVICES)
    counts={}
    for row in rows:
        doc=contract.decode_message(json.loads(row["payload"].decode("utf-8")))
        if (row["stream"]!="technical_state" or row["message_id"]!=doc["messageId"]
            or tuple(doc[k] for k in contract.SCOPE) not in assignments or ms(doc["observedAt"])<lower):
            raise ValueError("foreign or historical packet in pilot queue")
        counts[row["state"]]=counts.get(row["state"],0)+1
    return store,assignments,lower,counts

def live_sender(args, *, clock=now, pika_module=None):
    store,assignments,lower,counts=open_live_pilot(args)
    if args.action=="live-check":
        print(json.dumps({"result":"LIVE_QUEUE_READY","counts":counts,"published":0}))
        return 0
    if not args.password_file:
        raise ValueError("password file required")
    timeout=now()
    if args.action=="run":
        if not args.until_ms or args.until_ms>timeout+72*3600000:
            raise ValueError("bounded 72-hour end time required")
        if args.until_ms<=timeout:
            print('{"result":"PILOT_EXPIRED","published":0}')
            return 0
    tr=CameraAMQPTransport(host="127.0.0.1",port=15683,vhost="pvz-test",
        exchange="pvz.telemetry",routing_key="camera.recording",user="pvz-test-sender",
        password=password_file(args.password_file),assignments=assignments,not_before_ms=lower,pika_module=pika_module)
    sender=Sender(store,tr,clock,policy=Policy(limit=1,timeout_ms=15000,lease_ms=120000,interval_ms=5000))
    def emit(stats):
        if stats.get("claimed"):
            print(json.dumps({"messageId":tr.last_message_id,"brokerConfirmation":stats.get("acked")==1,"stats":stats}),flush=True)
    if args.action=="drain":
        # Strictly bounded manual exercise. No retry loop if anything fails.
        if args.count not in (1,2,3): raise ValueError("count must be 1..3")
        total=0
        for _ in range(args.count):
            stats=sender.cycle();emit(stats)
            if not stats.get("claimed"):break
            if stats.get("acked")!=1:return 1
            total+=1
        print(json.dumps({"result":"DRAIN_COMPLETE","acked":total}))
        return 0
    sender.run(lambda delay:time.sleep(min(delay,max(0,args.until_ms-clock()))/1000),
               lambda:clock()>=args.until_ms,emit)
    print('{"result":"PILOT_EXPIRED"}',flush=True)
    return 0

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("check","inspect","send","live-check","drain","run"))
    for name in ("ini","manifest","state-root","db","old-db"):
        parser.add_argument("--"+name)
    parser.add_argument("--not-before-ms",type=int)
    parser.add_argument("--message-id")
    parser.add_argument("--password-file")
    parser.add_argument("--anchor-message-id")
    parser.add_argument("--exclude-db",action="append")
    parser.add_argument("--until-ms",type=int)
    parser.add_argument("--count",type=int,default=2)
    a=parser.parse_args()
    try:
        if a.action=="check":
            import pika
            with open_loopback_amqp(pika,host="127.0.0.1",port=15683,vhost="pvz-test",
                    user="pvz-test-sender",password=password_file(a.password_file),timeout_ms=10000):
                pass
            print('{"result":"BROKER_AUTH_OK","published":0}')
            return 0
        if a.action in ("live-check","drain","run"):
            if not all((a.ini,a.manifest,a.state_root,a.db,a.old_db,a.anchor_message_id)):
                raise ValueError("missing live pilot paths")
            return live_sender(a)
        if not all((a.ini,a.manifest,a.state_root,a.db,a.old_db,a.not_before_ms)):
            raise ValueError("missing fresh queue paths")
        store,wire,summary=scan(a)
        if a.action=="inspect":
            print(json.dumps({"result":"READY","nextMessageId":wire["messageId"],"messages":summary}))
            return 0
        if a.message_id!=wire["messageId"] or not a.password_file:
            raise ValueError("exact next approved message and secret file required")
        t=transport(password_file(a.password_file),wire)
        # One claim; the transport rechecks the exact packet as a second fence.
        result=Sender(store,t,now,policy=Policy(limit=1,timeout_ms=15000,lease_ms=120000)).cycle()
        print(json.dumps({"messageId":wire["messageId"],"brokerConfirmation":result.get("acked")==1,
                          "stats":result}))
        return 0 if result.get("acked")==1 else 1
    except Exception as exc:
        print(json.dumps({"result":"STOP","errorType":type(exc).__name__}))
        return 2
if __name__=="__main__": raise SystemExit(main())
