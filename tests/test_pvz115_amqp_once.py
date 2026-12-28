import hashlib,json,subprocess,sys,tempfile,unittest,uuid
from datetime import datetime,timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT),str(ROOT/"tools/agent-lab")]
from pvz115_amqp_once import scan,open_live_pilot,AGENT,POINT,DEVICES,ms
from scheduler_runner.tasks.cameras import camera_contract as cc
from scheduler_runner.tasks.cameras.camera_sqlite_store import CameraStore
from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore,migrate_camera_schema
from scheduler_runner.tasks.reports.kpi_contract import load_profile
from scheduler_runner.utils.delivery.sender import Sender,Policy
from scheduler_runner.utils.delivery.amqp_transport import AMQPTransport
from scheduler_runner.tasks.cameras.camera_amqp_transport import CameraAMQPTransport

ANCHOR="a3a63cad-6863-4226-ab53-fcae671056eb"
STAMP="2026-12-27T13:00:00.001Z"
UNTIL="2026-12-27T14:00:00.001Z"
NOW=ms("2026-12-27T13:02:00.001Z")
class BrokerError(Exception):pass
class AuthError(BrokerError):pass
class FakePika:
    exceptions=SimpleNamespace(AMQPError=BrokerError,ProbableAuthenticationError=AuthError,ProbableAccessDeniedError=AuthError)
    def __init__(self):
        self.publishes=[];self.confirms=0;self.failure=None;self.connections=0
    def ConnectionParameters(self,*a,**kw): return (a,kw)
    def PlainCredentials(self,*a): return a
    def BasicProperties(self,**kw):return kw
    def BlockingConnection(self,p):
        self.connections+=1
        if self.failure=="auth":raise AuthError()
        return self
    def __enter__(self):return self
    def __exit__(self,*a):return False
    def channel(self):return self
    def confirm_delivery(self):self.confirms+=1
    def basic_publish(self,**kw):
        self.publishes.append(kw)
        if self.failure=="nack":raise BrokerError()

class Tests(unittest.TestCase):
    def setUp(self):
        self.t=tempfile.TemporaryDirectory()
        r=Path(self.t.name).resolve()
        self.root=r/"new";self.root.mkdir()
        self.old=r/"old";self.old.mkdir()
        self.old_db=self.old/"camera.sqlite";self.old_db.write_bytes(b"untouched")
        self.db=self.root/"camera.sqlite"
        self.ini=r/"pvz.ini";self.ini.write_text("[DEFAULT]\nPVZ_ID=115\nENV_MODE=production\n")
        self.manifest=r/"manifest.json"
        m=dict(mode="production",localPvz="115",pickupPointCode=POINT,agentCode=AGENT,timezone="+03:00",
            roots={"local":str(r)},cameras=[dict(cameraId="unv"+str(i),uid="uid"+str(i),rootKey="local",deviceCode=d)
                for i,d in enumerate(sorted(DEVICES))],profileVersion=1,minFiles=1,validityMs=3600000,refreshMs=1800000)
        self.manifest.write_text(json.dumps(m))
        k=KPIStore(self.db,state_root=self.root,mode="production",agent_code=AGENT,
                   profile=load_profile(ROOT/"docs/kpi-agent/contracts/profile-v1.json"))
        migrate_camera_schema(k,self.root/"v1.sqlite")
        self.store=CameraStore(self.db,state_root=self.root,mode="production",agent_code=AGENT,
                               profile=cc.V1,refresh_ms=1800000)
        for i,d in enumerate(sorted(DEVICES)):
            with patch("scheduler_runner.tasks.cameras.camera_sqlite_store.uuid4",
                       return_value=uuid.UUID(ANCHOR) if i==0 else uuid.uuid4()):
                self.store.record(cc.CameraFact(AGENT,POINT,d,"local_archive",True,"good","fresh",STAMP,UNTIL),now_ms=NOW-3000+i*1000)
        self.args=SimpleNamespace(db=str(self.db),state_root=str(self.root),old_db=str(self.old_db),
                                  ini=str(self.ini),manifest=str(self.manifest),not_before_ms=ms(STAMP)-1000)
        self.fake=FakePika()
    def tearDown(self):
        self.assertEqual(self.old_db.read_bytes(),b"untouched")
        self.t.cleanup()
    def ready(self):
        return scan(self.args,clock=lambda:NOW)
    def transport(self,w):
        return CameraAMQPTransport(host="127.0.0.1",port=15683,vhost="pvz-test",
            exchange="pvz.telemetry",routing_key="camera.recording",user="pvz-test-sender",
            password="secret",expected_message=w,pika_module=self.fake)
    def test_exactly_one_real_sender(self):
        store,w,msgs=self.ready()
        self.assertEqual(len(msgs),3)
        out=Sender(store,self.transport(w),lambda:NOW,policy=Policy(limit=1,timeout_ms=15000,lease_ms=120000)).cycle()
        self.assertEqual(out["acked"],1)
        self.assertEqual(self.fake.confirms,1)
        self.assertEqual(len(self.fake.publishes),1)
        msg=self.fake.publishes[0]
        self.assertEqual(msg["body"],cc.canonical_bytes(w))
        self.assertEqual(msg["properties"]["user_id"],"pvz-test-sender")
        self.assertEqual(msg["properties"]["delivery_mode"],2)
        self.assertTrue(msg["mandatory"])
        with store._connect(read_only=True) as db:
            self.assertEqual(dict(db.execute("SELECT state,count(*) FROM outbox GROUP BY state")),{"acked":1,"pending":2})
        with self.assertRaises(ValueError):self.ready()
    def test_broker_nack_keeps_pending(self):
        store,w,_=self.ready();self.fake.failure="nack"
        out=Sender(store,self.transport(w),lambda:NOW,policy=Policy(limit=1,timeout_ms=15000,lease_ms=120000)).cycle()
        self.assertEqual(out["pending"],1)
        with store._connect(read_only=True) as db:
            self.assertEqual(dict(db.execute("SELECT state,count(*) FROM outbox GROUP BY state")),{"pending":3})
    def test_auth_failure_no_publish(self):
        _,w,_=self.ready();self.fake.failure="auth"
        out=self.transport(w)(json.dumps({"messages":[w]}).encode(),timeout_ms=10000)
        self.assertEqual(out.status,401);self.assertEqual(self.fake.publishes,[])
    def test_wrong_message_no_connection(self):
        _,w,_=self.ready();tr=self.transport(w)
        bad=dict(w,messageId="another")
        self.assertEqual(tr(json.dumps({"messages":[bad]}).encode(),timeout_ms=10000).status,400)
        self.assertEqual(self.fake.connections,0)
    def test_old_db_guard(self):
        self.args.old_db=str(self.db)
        with self.assertRaises(ValueError):self.ready()
    def test_timestamp_guard(self):
        self.args.not_before_ms=ms(STAMP)+1
        with self.assertRaises(ValueError):self.ready()
    def test_multi_message_no_publish(self):
        _,w,_=self.ready()
        self.assertEqual(self.transport(w)(json.dumps({"messages":[w,w]}).encode(),timeout_ms=10000).status,400)
        self.assertEqual(self.fake.connections,0)

    def anchor(self):
        store,w,_=self.ready()
        self.assertEqual(w["messageId"],ANCHOR)
        self.assertEqual(Sender(store,self.transport(w),lambda:NOW,policy=Policy(limit=1,timeout_ms=15000,lease_ms=120000)).cycle()["acked"],1)
        self.args.anchor_message_id=ANCHOR
        self.args.exclude_db=[]
        return open_live_pilot(self.args)
    def live_transport(self,scope,lower):
        return CameraAMQPTransport(host="127.0.0.1",port=15683,vhost="pvz-test",
            exchange="pvz.telemetry",routing_key="camera.recording",user="pvz-test-sender",
            password="secret",assignments=scope,not_before_ms=lower,pika_module=self.fake)
    def test_live_anchor_and_drain(self):
        store,scope,lower,counts=self.anchor()
        self.assertEqual(counts,{"acked":1,"pending":2})
        tr=self.live_transport(scope,lower)
        for _ in range(2):
            self.assertEqual(Sender(store,tr,lambda:NOW,policy=Policy(limit=1,timeout_ms=15000,lease_ms=120000)).cycle()["acked"],1)
        self.assertEqual(open_live_pilot(self.args)[3],{"acked":3})
        self.assertEqual(len(self.fake.publishes),3)
    def test_live_transport_outage_and_recovery(self):
        store,scope,lower,_=self.anchor()
        tr=self.live_transport(scope,lower);self.fake.failure="nack"
        sender=Sender(store,tr,lambda:NOW,policy=Policy(limit=1,timeout_ms=15000,lease_ms=120000),jitter=lambda:1)
        self.assertEqual(sender.cycle()["pending"],1)
        self.fake.failure=None
        later=NOW+5000
        sender=Sender(store,tr,lambda:later,policy=Policy(limit=1,timeout_ms=15000,lease_ms=120000))
        self.assertEqual(sender.cycle()["acked"],1)
        self.assertEqual(sender.cycle()["acked"],1)
        self.assertEqual(open_live_pilot(self.args)[3],{"acked":3})
    def test_wrong_anchor_rejected(self):
        self.anchor()
        self.args.anchor_message_id="not-the-live-anchor"
        with self.assertRaises(ValueError):open_live_pilot(self.args)
    def test_live_scope_guard(self):
        _,scope,lower,_=self.anchor()
        tr=self.live_transport(scope,lower)
        w=cc.build_message(cc.CameraFact(AGENT,POINT,"foreign-device","local_archive",True,"good","fresh",STAMP,UNTIL),
                           message_id="bad",revision=1,profile=cc.V1)
        self.assertEqual(tr(json.dumps({"messages":[w]}).encode(),timeout_ms=10000).status,400)
        self.assertEqual(len(self.fake.publishes),1)

    SYNTHETIC={"schemaVersion":1,"stream":"cold_chain_state","messageId":"synthetic-1",
               "entityKey":"pvz115","revision":1,"observedAt":STAMP,"temperatureC":4,"quality":"good"}
    @staticmethod
    def synthetic_bytes(w):
        return json.dumps(w,sort_keys=True,separators=(",",":")).encode()
    def generic(self,validate):
        return AMQPTransport(host="127.0.0.1",port=15683,vhost="pvz-test",
            exchange="pvz.telemetry",routing_key="camera.recording",user="pvz-test-sender",
            password="secret",validator=validate,pika_module=self.fake)
    def synthetic_validator(self,w):
        if (set(w)!={"schemaVersion","stream","messageId","entityKey","revision","observedAt","temperatureC","quality"}
                or w["stream"]!="cold_chain_state" or w["schemaVersion"]!=1):
            raise ValueError("invalid synthetic envelope")
        return self.synthetic_bytes(w),w["messageId"]
    def test_generic_synthetic_stream_own_validator(self):
        # Another synthetic observation type is published after its own explicit validation.
        out=self.generic(self.synthetic_validator)(json.dumps({"messages":[self.SYNTHETIC]}).encode(),timeout_ms=10000)
        self.assertEqual(out.status,200)
        self.assertEqual(json.loads(out.body),{"receipts":[{"messageId":"synthetic-1","status":"accepted",
            "receiptId":"rabbit-"+hashlib.sha256(self.synthetic_bytes(self.SYNTHETIC)).hexdigest()}]})
        self.assertEqual(self.fake.connections,1);self.assertEqual(self.fake.confirms,1)
        self.assertEqual(len(self.fake.publishes),1)
        msg=self.fake.publishes[0]
        self.assertEqual(msg["exchange"],"pvz.telemetry")
        self.assertEqual(msg["routing_key"],"camera.recording")
        self.assertTrue(msg["mandatory"])
        self.assertEqual(msg["body"],self.synthetic_bytes(self.SYNTHETIC))
        self.assertEqual(msg["properties"],{"user_id":"pvz-test-sender","content_type":"application/json",
            "delivery_mode":2,"message_id":"synthetic-1"})
    def test_generic_rejected_message_no_connection(self):
        def reject(w): raise ValueError("rejected")
        out=self.generic(reject)(json.dumps({"messages":[self.SYNTHETIC]}).encode(),timeout_ms=10000)
        self.assertEqual(out.status,400)
        self.assertEqual(self.fake.connections,0);self.assertEqual(self.fake.publishes,[]);self.assertEqual(self.fake.confirms,0)
    def assert_invalid_prepared(self, observation, payload, mid):
        transport = self.generic(lambda _: (payload, mid))
        response = transport(json.dumps({"messages": [observation]}).encode(), timeout_ms=10000)
        self.assertEqual(response.status, 400)
        self.assertIsNone(transport.last_message_id)
        self.assertEqual(self.fake.connections, 0)
        self.assertEqual(self.fake.confirms, 0)
        self.assertEqual(self.fake.publishes, [])

    def test_generic_invalid_prepared_json_no_connection(self):
        for payload in (b'{', b'\xff', b'{"messageId":"synthetic-1","value":NaN}',
                        b'{"messageId":"synthetic-1","messageId":"synthetic-1"}',
                        b'{"messageId":"synthetic-1","value":{"x":1,"x":2}}'):
            with self.subTest(payload=payload):
                self.assert_invalid_prepared(self.SYNTHETIC, payload, "synthetic-1")

    def test_generic_payload_id_mismatch_no_connection(self):
        payload = self.synthetic_bytes(dict(self.SYNTHETIC, messageId="other-id"))
        self.assert_invalid_prepared(self.SYNTHETIC, payload, "synthetic-1")

    def test_generic_validator_id_mismatch_no_connection(self):
        self.assert_invalid_prepared(self.SYNTHETIC, self.synthetic_bytes(self.SYNTHETIC), "other-id")

    def test_generic_non_object_observation_or_payload_no_connection(self):
        for observation in (None, [], "value", 1):
            with self.subTest(observation=observation):
                self.assert_invalid_prepared(observation, self.synthetic_bytes(self.SYNTHETIC), "synthetic-1")
        for payload in (b'null', b'[]', b'"value"', b'1'):
            with self.subTest(payload=payload):
                self.assert_invalid_prepared(self.SYNTHETIC, payload, "synthetic-1")

    def test_generic_missing_or_empty_ids_no_connection(self):
        for field in ("observation", "payload", "validator"):
            for value in (None, "", 1):
                with self.subTest(field=field, value=value):
                    observation = dict(self.SYNTHETIC)
                    prepared = dict(self.SYNTHETIC)
                    mid = "synthetic-1"
                    if field == "observation":
                        observation["messageId"] = value
                    elif field == "payload":
                        prepared["messageId"] = value
                    else:
                        mid = value
                    self.assert_invalid_prepared(observation, self.synthetic_bytes(prepared), mid)
        for field in ("observation", "payload"):
            with self.subTest(missing=field):
                observation = dict(self.SYNTHETIC)
                prepared = dict(self.SYNTHETIC)
                del (observation if field == "observation" else prepared)["messageId"]
                self.assert_invalid_prepared(observation, self.synthetic_bytes(prepared), "synthetic-1")

    def test_generic_malformed_batch_no_connection(self):
        calls=[]
        tr=self.generic(lambda w:calls.append(w))
        self.assertEqual(tr(b'{"messages":[],"extra":1}',timeout_ms=10000).status,400)
        self.assertEqual(tr(b'{"messages":['+self.synthetic_bytes(self.SYNTHETIC)+b',{}]}',timeout_ms=10000).status,400)
        self.assertEqual(tr(b'{"messages":['+self.synthetic_bytes(self.SYNTHETIC)+b'}',timeout_ms=10000).status,400)
        self.assertEqual(calls,[]);self.assertEqual(self.fake.connections,0)
    def test_generic_requires_explicit_validator(self):
        with self.assertRaises(ValueError):
            AMQPTransport(host="127.0.0.1",port=15683,vhost="pvz-test",exchange="pvz.telemetry",
                routing_key="camera.recording",user="pvz-test-sender",password="secret",validator=None,pika_module=self.fake)
    def test_legacy_camera_import_is_lazy_compat(self):
        # The historical import path must keep working and yield the same camera adapter.
        import scheduler_runner.utils.delivery.amqp_transport as broker
        self.assertNotIn("CameraAMQPTransport",vars(broker))
        with self.assertRaises(AttributeError):getattr(broker,"MissingExport")
        from scheduler_runner.utils.delivery.amqp_transport import CameraAMQPTransport as legacy
        self.assertIs(legacy,CameraAMQPTransport)
        store,w,_=self.ready()
        tr=legacy(host="127.0.0.1",port=15683,vhost="pvz-test",exchange="pvz.telemetry",
            routing_key="camera.recording",user="pvz-test-sender",password="secret",
            expected_message=w,pika_module=self.fake)
        out=Sender(store,tr,lambda:NOW,policy=Policy(limit=1,timeout_ms=15000,lease_ms=120000)).cycle()
        self.assertEqual(out["acked"],1)
        self.assertEqual(self.fake.publishes[0]["body"],cc.canonical_bytes(w))
        self.assertEqual(self.fake.publishes[0]["properties"]["message_id"],w["messageId"])
    def test_generic_import_has_no_eager_camera_dependency(self):
        # Importing the broker module alone must not import camera modules or the adapter.
        probe=("import sys;sys.path.insert(0,%r);"
               "import scheduler_runner.utils.delivery.amqp_transport as m;"
               "assert 'CameraAMQPTransport' not in vars(m);"
               "assert not [k for k in sys.modules if '.cameras' in k];"
               "print('generic-import-without-camera')") % str(ROOT)
        done=subprocess.run([sys.executable,"-c",probe],cwd=str(ROOT),capture_output=True,text=True,timeout=120)
        self.assertEqual((done.returncode,done.stdout.strip()),(0,"generic-import-without-camera"),done.stderr)
    def test_camera_transport_rejects_foreign_stream_no_connection(self):
        _,w,_=self.ready();tr=self.transport(w)
        self.assertEqual(tr(json.dumps({"messages":[self.SYNTHETIC]}).encode(),timeout_ms=10000).status,400)
        self.assertEqual(self.fake.connections,0);self.assertEqual(tr.last_message_id,None)

if __name__=="__main__":unittest.main()
