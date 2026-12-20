from datetime import datetime
import json
from pathlib import Path
import tempfile
import unittest

from scheduler_runner.tasks.reports.kpi_contract import (
    ContractError, canonical_bytes, load_profile, make_message, normalize_result, validate_message,
)

FIXTURES = Path(__file__).parent / "fixtures" / "kpi"
V1 = Path(__file__).resolve().parents[4] / "docs" / "kpi-agent" / "contracts" / "profile-v1.json"
PVZ, DAY = "ПВЗ_01", "2026-12-20"
MID = "00000000-0000-4000-8000-000000000001"
AT = datetime.fromisoformat("2026-12-21T00:00:00.123456+03:00")


def fixture(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def normalize(data, **options):
    return normalize_result(data, **(dict(expected_pvz=PVZ, expected_date=DAY, observed_at=AT,
                                          extraction_source="synthetic_fixture") | options))


class ContractTest(unittest.TestCase):
    def setUp(self):
        self.v1 = load_profile(V1)
        self.v2 = load_profile(FIXTURES / "profile-v2.json")
        self.profiles = {1:self.v1, 2:self.v2}

    def test_both_parser_interfaces_and_independent_wire_fixtures(self):
        old = normalize(fixture("legacy-single.json"))
        job = normalize(fixture("job-single-data.json"), extraction_source="api_only")
        self.assertEqual(old, job)
        self.assertEqual(old.issued_packages, 0)
        self.assertEqual(old.report_date, DAY)  # Moscow midnight, previous report day.
        self.assertEqual(old.observed_at, "2026-12-20T21:00:00.123Z")
        for version, profile in self.profiles.items():
            body = make_message(old, "LAB-agent", 1, MID, profile)
            golden = (FIXTURES / f"message-v{version}.json").read_bytes().rstrip(b"\n")
            self.assertEqual(canonical_bytes(body, self.profiles), golden)
            self.assertEqual(canonical_bytes(dict(reversed(list(body.items()))), self.profiles), golden)

    def test_dom_zero_and_ambiguous_provenance(self):
        same_zero = fixture("legacy-single.json")
        for marker in (None, "dom", "auto", "fallback", "new", "legacy", "api"):
            with self.subTest(marker=marker), self.assertRaisesRegex(ContractError,"unverified_extraction"):
                normalize(same_zero, extraction_source=marker)

    def test_each_counter_strict_and_missing(self):
        for group,key in (("giveout","value"),("direct_flow_total","total_carriages"),
                          ("return_flow_total","total_carriages")):
            for bad in (None, True, -1, 1.0, "0", 2**53):
                data = fixture("legacy-single.json")
                data["summary"][group][key] = bad
                with self.subTest(group=group,bad=bad), self.assertRaises(ContractError):
                    normalize(data)
            data = fixture("legacy-single.json")
            del data["summary"][group][key]
            with self.assertRaises(ContractError):
                normalize(data)
            data = fixture("legacy-single.json")
            data["summary"][group]["error"] = "not exported"
            with self.assertRaises(ContractError):
                normalize(data)

    def test_identity_calendar_and_failures(self):
        for options in ({"expected_pvz":"ЧУЖОЙ"}, {"expected_date":"2026-12-21"},
                        {"expected_date":"2026-02-29"}, {"observed_at":AT.replace(tzinfo=None)}):
            with self.assertRaises(ContractError):
                normalize(fixture("legacy-single.json"), **options)
        for data in (None, {"success":False}, {"success": True, "data":fixture("job-single-data.json")},
                     fixture("legacy-single.json") | {"error":"secret text"}):
            with self.assertRaises(ContractError) as error:
                normalize(data)
            self.assertNotIn("secret", str(error.exception))

    def test_strict_envelope_and_payload(self):
        for patch in ({"extra":1},{"revision":True},{"revision":2**53},{"schemaVersion":8},{"schemaVersion":True},
                      {"messageId":"not-uuid"},{"agentCode":"x/y"},{"stream":"technical_state"}):
            with self.assertRaises(ContractError):
                validate_message(fixture("message-v1.json") | patch, self.profiles)
        for key,value in (("extra",1),("observedAt","2026-12-20T21:00:00Z"),
                          ("reportDate","2026-02-29"),("counts",{"issuedPackages":0})):
            msg = fixture("message-v1.json")
            msg["payload"][key] = value
            with self.assertRaises(ContractError):
                validate_message(msg,self.profiles)

    def test_invalid_profiles_are_not_loadable(self):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "p.json"
            for change in (None,"reportDate","counts","payload.extra","counts/x","counts.child.extra",
                           "constructor",1,"../target"):
                payload = json.loads(V1.read_text())
                if change is None:
                    del payload["fields"]["issued_packages"]
                else:
                    payload["fields"]["issued_packages"] = change
                path.write_text(json.dumps(payload))
                with self.assertRaises(ContractError):
                    load_profile(path)
            for raw in ('{"schemaVersion":true,"fields":{}}',
                        '{"schemaVersion":1,"schemaVersion":2,"fields":{}}'):
                path.write_text(raw)
                with self.assertRaises(ContractError):
                    load_profile(path)


if __name__ == "__main__":
    unittest.main()
