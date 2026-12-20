from dataclasses import replace
from datetime import datetime, timedelta
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

from scheduler_runner.tasks.cameras.camera_collector import CameraCheck
from scheduler_runner.tasks.cameras.camera_contract import (
    ContractError, V1, build_message, canonical_bytes, canonical_profile_bytes,
    load_profile, normalize_check, validate_message,
)
from scheduler_runner.tasks.cameras.structured_scan import SourceDiagnostic

REPO = Path(__file__).resolve().parents[4]
PROFILE = REPO / "docs/camera-agent/contracts"
FIXTURE = Path(__file__).parent / "fixtures/camera_contract"
AT = datetime.fromisoformat("2026-12-20T12:00:00.123+03:00")
EVIDENCE = datetime.fromisoformat("2026-12-20T08:54:43.001+00:00")
CHECK = CameraCheck("HIK-LAB", "local_archive", AT, "good", "fresh", True, EVIDENCE, 2)


def normalize(check=CHECK, **changes):
    args = dict(agent_code="LAB-agent", pickup_point_code="LAB-001", expected_pvz="LAB-001",
                device_code="HIK-LAB", source="local_archive", valid_until=AT+timedelta(minutes=30))
    return normalize_check(check, **(args | changes))


def old_decoder():
    spec = importlib.util.spec_from_file_location("legacy_camera_contract", REPO/"tools/agent-lab/pipeline_contract.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class CameraContractTests(unittest.TestCase):
    def setUp(self):
        self.v17 = load_profile(PROFILE/"profile-v17.json")
        self.profiles = {1:V1,17:self.v17}

    def wire(self, fact=None, **changes):
        return build_message(fact or normalize(), **(dict(message_id="lab-1",revision=4) | changes))

    def test_independent_wire_fixtures_and_strict_legacy_decoder(self):
        self.assertEqual(load_profile(PROFILE/"profile-v1.json"), V1)
        fact = normalize()
        old = old_decoder()
        for version,profile in self.profiles.items():
            body = self.wire(fact,profile=profile)
            self.assertEqual(body["entityKey"], fact.entity_key)
            self.assertEqual(body["revision"], 4)
            expected = (FIXTURE/f"message-v{version}.json").read_bytes().rstrip(b"\n")
            self.assertEqual(canonical_bytes(dict(reversed(list(body.items()))), self.profiles), expected)
            if version == 1:
                self.assertEqual(old.canonical(old.validate_message(body)).encode(),expected)
            else:
                with self.assertRaises(ValueError):
                    old.validate_message(body)
                with self.assertRaises(ContractError):
                    validate_message(body)
        self.assertEqual(canonical_profile_bytes(self.v17),canonical_profile_bytes(load_profile(PROFILE/"profile-v17.json")))

    def test_reasons_and_evidence_omission(self):
        variants = [("good","missing",False),("good","stale",False),("degraded","lag_tolerated",True),
                    *(("unknown",code,None) for code in ("timeout","source_unavailable","unsupported","clock_invalid"))]
        for quality,reason,value in variants:
            with self.subTest(reason=reason):
                fact = normalize(replace(CHECK,quality=quality,reason=reason,value=value,evidence=None))
                v1 = self.wire(fact)
                self.assertNotIn("evidenceAt",v1)
                self.assertIs(v1["value"],value)
                old_decoder().validate_message(v1)
                payload = self.wire(fact,profile=self.v17)["payload"]
                self.assertNotIn("fileModified",payload["time"])
                self.assertIs(payload["reading"]["usable"],value)
        with self.assertRaises(ContractError):
            normalize(replace(CHECK,quality="unknown",reason="timeout",value=False))
        with self.assertRaises(ContractError):
            normalize(replace(CHECK,quality="good",reason="lag_tolerated"))

    def test_diagnostic_and_wrong_scope_are_not_facts(self):
        for other in (SourceDiagnostic("local_archive", AT, "timeout"), replace(CHECK,camera_id=None)):
            with self.assertRaises(ContractError):
                normalize(other)
        for override in ({"agent_code":"secret/or/path"}, {"expected_pvz":"LAB-002"},
                         {"device_code":"HIK-other"},{"source":"cloud_archive"},
                         {"valid_until":AT+timedelta(hours=49)}):
            with self.subTest(override=override), self.assertRaises(ContractError):
                normalize(**override)
        for invalid in (replace(CHECK,observed=AT.replace(tzinfo=None)),replace(CHECK,evidence=AT+timedelta(microseconds=1)),
                        replace(CHECK,reason="/do/not/leak"),replace(CHECK,value=1)):
            with self.assertRaises(ContractError) as error:
                normalize(invalid)
            self.assertNotIn("/do/not/leak",str(error.exception))

    def test_message_rejects_unspecified_attributes_or_types(self):
        for patch in ({"path":"/secret"},{"evidenceAt":None},{"value":1},{"revision":True},
                      {"schemaVersion":True},{"entityKey":"wrong"},{"observedAt":"2026-12-20T09:00:00Z"}):
            with self.subTest(patch=patch), self.assertRaises(ContractError):
                validate_message(self.wire() | patch)
        message = self.wire(profile=self.v17)
        message["payload"]["reading"]["secret"] = "discard"
        with self.assertRaises(ContractError):
            validate_message(message,self.profiles)

    def test_invalid_profiles_rejected(self):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work)/"profile.json"
            def reject(data):
                path.write_text(json.dumps(data))
                with self.assertRaises(ContractError):
                    load_profile(path)
            for value in ("reading","reading.grade","pickupPointCode.x","payload.entry","a/b","a.b.c",2):
                profile = json.loads((PROFILE/"profile-v17.json").read_text())
                profile["fields"]["value"] = value
                reject(profile)
            for version in (1,True,0,2**53):
                profile = json.loads((PROFILE/"profile-v17.json").read_text())
                profile["schemaVersion"] = version
                reject(profile)
            profile = json.loads((PROFILE/"profile-v17.json").read_text())
            del profile["fields"]["evidenceAt"]
            reject(profile)
            path.write_text('{"schemaVersion":17,"schemaVersion":18,"fields":{}}')
            with self.assertRaisesRegex(ContractError,"duplicate_profile_key"):
                load_profile(path)

    def test_irrelevant_local_file_count_is_never_serialized(self):
        ordinary = self.wire()
        changed = self.wire(normalize(replace(CHECK,file_count=999)))
        self.assertEqual(ordinary,changed)
        self.assertNotIn("file_count",canonical_bytes(changed).decode())


    def test_trusted_local_camera_mapping_does_not_leak_local_identifier(self):
        check = replace(CHECK, camera_id="unv_local_2")
        fact = normalize(check, expected_camera_id="unv_local_2", device_code="ASSET-01")
        body = self.wire(fact)
        self.assertEqual(body["deviceCode"], "ASSET-01")
        self.assertNotIn("unv_local_2",canonical_bytes(body).decode())
        with self.assertRaises(ContractError):
            normalize(check,expected_camera_id="unv_local_1",device_code="ASSET-01")
