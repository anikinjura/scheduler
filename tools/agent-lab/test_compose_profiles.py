"""Contract profile changes cannot alter the inbox envelope or the REST readback."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

import delivery  # initialize standalone lab source path
from compose_delivery import ComposeWorker
from compose_rest import ComposeREST, ReadbackMismatch
from pipeline_contract import canonical, millis
from receiver import Inbox, Receiver, delivery_key
from scheduler_runner.tasks.cameras import camera_contract as contract
from test_receiver import AUTH, KEY, NOW, doc, payload


PROFILE_DIR = Path(__file__).resolve().parents[2] / "docs/camera-agent/contracts"


class LocalCompose(ComposeREST):
    """Exercise the actual create/lookup methods against synthetic REST responses."""

    def __init__(self, profiles, *, foreign=False, grant=(), home_tenant="301"):
        self.namespace_id = "123"
        self.camera_profiles = profiles
        self.delegated_sites = frozenset(grant)
        self.telemetry_fields = {"edgeRevision", "edgeObservedMS", "edgeValidUntilMS", "edgeReceivedMS"}
        self.modules = {"telemetry": {"moduleID": "234"}, "tenant": {"moduleID":"235"}, "pickupPoint":{"moduleID":"236"}}
        self.foreign, self.home_tenant = foreign, home_tenant
        self.posts = 0
        self.records = {}
        self.raise_after_post = False
        self.corrupt_post = None

    def _path(self, module):
        return f"/{module}/"

    def _resolve(self, module, code):
        return {
            "pickupPoint": ("400", {"tenant":"301"}),
            "sourceAgent": ("500", {"status":"active","pickupPoint":"401" if self.foreign else "400"}),
            "device": ("600", {"pickupPoint":"400"}),
            "metricType": ("700", {"status":"active"}),
        }[module]

    def _search(self, module, field, value):
        return [r for r in self.records.values() if any(isinstance(v,dict) and v.get("name")==field and v.get("value")==value for v in r["values"])]

    def _request(self, method, path, query=None, body=None):
        if method == "POST":
            self.posts += 1
            rid = str(800 + self.posts)
            values = copy.deepcopy(body["values"])
            self.records[rid] = {"recordID":rid,"namespaceID":"123","moduleID":"234","values":values}
            if self.corrupt_post:
                self.corrupt_post(self.records[rid])
            if self.raise_after_post:
                raise TimeoutError("synthetic response lost")
            return self.records[rid]
        if path == "/tenant/301":
            return {"recordID":"301","namespaceID":"123","moduleID":"235"}
        if path == "/pickupPoint/401":
            return {"recordID":"401","namespaceID":"123","moduleID":"236","values":[
                {"name":"tenant","value":self.home_tenant},{"name":"code","value":"home"}]}
        return self.records[path.split("/")[-1]]


def envelope(profile, message_id, value=True):
    reference = doc(message_id, value=value)
    fact = contract.CameraFact("agent-a", "site-a", "cam-a", "local_archive",
                               reference["value"], reference["quality"], reference["reason"],
                               reference["observedAt"], reference["validUntil"])
    return contract.build_message(fact,message_id=message_id, revision=1, profile=profile)


class Profiles(unittest.TestCase):
    def setUp(self):
        self.profiles = contract.profiles_from_files([PROFILE_DIR / "profile-v1.json", PROFILE_DIR / "profile-v17.json"])

    def test_v1_and_v17_use_same_business_fields_but_keep_their_own_envelopes(self):
        compose = LocalCompose(self.profiles)
        for version in (1,17):
            original = envelope(self.profiles[version], f"m{version}", value=None)
            snapshot = canonical(original)
            key = delivery_key(original)
            compose.create(key, original, NOW)
            record, = compose._search("telemetry","edgeDeliveryKey",key)
            values = compose._values(record)
            self.assertEqual(values["edgePayload"],snapshot)
            self.assertEqual(values["quality"],"unknown")
            self.assertNotIn("valueBoolean", values)
            self.assertEqual(values["edgeObservedMS"],str(NOW))
            self.assertEqual(compose.lookup(key),(record["recordID"],original))
            self.assertEqual(canonical(original),snapshot)

    def test_lost_post_response_for_v17_is_read_back_without_reposting(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)/"inbox.sqlite"
            inbox = Inbox(path)
            receive = Receiver(inbox,{KEY:"agent-a"},{"agent-a":("site-a",True)},
                               [("agent-a","site-a","cam-a","cameraRecordingFresh","local_archive")],
                               now=lambda:NOW,
                               decode=lambda d: millis(contract.decode_message(d,self.profiles)["observedAt"]))
            d = envelope(self.profiles[17],"nested")
            accepted, = receive.handle(AUTH,payload(d))[1]["receipts"]
            self.assertEqual(accepted["status"],"accepted")
            compose = LocalCompose(self.profiles)
            compose.raise_after_post = True
            self.assertEqual(ComposeWorker(inbox, compose).tick(),"uncertain")
            w = ComposeWorker(Inbox(path),compose)
            self.assertEqual(w.reconcile(),[accepted["receiptId"]])
            self.assertIsNone(w.tick())
            self.assertEqual(compose.posts,1)
            self.assertEqual(json.loads(inbox.rows()[0]["canonical"]),d)

    def _exercise_worker(self, version, lost, mutate=None):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/"inbox.sqlite"
            inbox=Inbox(path)
            receive=Receiver(inbox,{KEY:"agent-a"},{"agent-a":("site-a",True)},
                             [("agent-a","site-a","cam-a","cameraRecordingFresh","local_archive")],
                             now=lambda:NOW,
                             decode=lambda d: millis(contract.decode_message(d,self.profiles)["observedAt"]))
            d=envelope(self.profiles[version],"case")
            receipt,=receive.handle(AUTH,payload(d))[1]["receipts"]
            self.assertEqual(receipt["status"],"accepted")
            compose=LocalCompose(self.profiles)
            compose.raise_after_post=lost
            compose.corrupt_post=mutate
            worker=ComposeWorker(inbox,compose)
            worker.tick()
            restarted=ComposeWorker(Inbox(path),compose)
            if mutate is None:
                if lost:
                    self.assertEqual(restarted.reconcile(),[receipt["receiptId"]])
                self.assertEqual(inbox.rows()[0]["stage"],"confirmed")
            else:
                self.assertEqual(restarted.reconcile(),[])
                self.assertNotEqual(inbox.rows()[0]["stage"],"confirmed")
                with self.assertRaises(ReadbackMismatch):
                    compose.lookup(delivery_key(d))
            restarted.tick()
            self.assertEqual(compose.posts,1)

    def test_both_versions_confirm_after_tick_and_lost_post_reconcile(self):
        for version in (1,17):
            for lost in (False,True):
                with self.subTest(version=version,lost=lost):
                    self._exercise_worker(version,lost)

    def test_all_five_references_reject_wrong_missing_duplicate_or_malformed(self):
        for version in (1,17):
            for lost in (False,True):
                for field in ("tenant","pickupPoint","sourceAgent","device","metricType"):
                    for failure in ("wrong","missing","duplicate","malformed"):
                        with self.subTest(version=version,lost=lost,field=field,failure=failure):
                            def mutate(record):
                                values=record["values"]
                                current=next(v for v in values if v["name"]==field)
                                if failure=="missing":
                                    values.remove(current)
                                elif failure=="duplicate":
                                    values.append(dict(current))
                                else:
                                    current["value"]="999" if failure=="wrong" else [current["value"]]
                            self._exercise_worker(version,lost,mutate)

    def test_invalid_missing_profile_wrong_identity_and_mismatched_readback(self):
        d = envelope(self.profiles[17],"nested")
        key = delivery_key(d)
        compose = LocalCompose({1:contract.V1})
        with self.assertRaisesRegex(ReadbackMismatch,"observation"):
            compose.create(key,d,NOW)
        self.assertEqual(compose.posts,0)
        compose = LocalCompose(self.profiles)
        with self.assertRaisesRegex(ReadbackMismatch,"delivery key"):
            compose.create("0"*64,d,NOW)
        self.assertEqual(compose.posts,0)
        compose.create(key,d,NOW)
        record, = compose.records.values()
        next(v for v in record["values"] if v["name"]=="quality")["value"]="degraded"
        with self.assertRaisesRegex(ReadbackMismatch,"stored observation"):
            compose.lookup(key)

    def test_foreign_site_requires_trusted_grant_and_same_tenant(self):
        d = envelope(self.profiles[17],"delegated")
        key = delivery_key(d)
        none = LocalCompose(self.profiles, foreign=True)
        other_tenant = LocalCompose(self.profiles,foreign=True,grant={("agent-a","site-a")},home_tenant="302")
        for denied in (none,other_tenant):
            with self.assertRaisesRegex(ReadbackMismatch,"foreign site"):
                denied.create(key,d,NOW)
            self.assertEqual(denied.posts,0)
        allowed = LocalCompose(self.profiles,foreign=True,grant={("agent-a","site-a")})
        allowed.create(key,d,NOW)
        self.assertEqual(allowed.lookup(key)[1],d)
        allowed.delegated_sites=frozenset()
        with self.assertRaisesRegex(ReadbackMismatch,"foreign site"):
            allowed.lookup(key)


if __name__ == "__main__":
    unittest.main()
