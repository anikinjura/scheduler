"""Read-only v1 registration preflight: canonical bytes, binding and grants."""
from dataclasses import FrozenInstanceError, replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from scheduler_runner.agent import profile_contract, registration

REFERENCE_SHA = "e175a7c3417cc05c0a74d073ae8ec45de1ef3167328e192f9d1b7d919bf83cdd"
NOW = datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)
STREAMS = ("technical_state", "windows_health", "edge_capture_diagnostics")
BAD_PROFILE = "invalid_agent_profile"
BAD_BINDING = "invalid_local_binding"
BAD_REFS = "invalid_profile_reference"
BAD_REVISION = "profile_revision_conflict"
BAD_TIME = "profile_outside_validity"


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixture = Path(__file__).with_name("fixtures") / "agent-profile-v1.json"
        cls.raw = cls.fixture.read_bytes()
        cls.base = json.loads(cls.raw)

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.ini = self.root / "pvz_config.ini"
        self.write_ini()
        self.env = {"PVZ_CONFIG_PATH": str(self.ini)}

    def write_ini(self, pvz="Точка-001", mode="test", agent="lab-agent-a",
                  text=None):
        if text is None:
            lines = ["[DEFAULT]", f"PVZ_ID={pvz}", f"ENV_MODE={mode}"]
            if agent is not None:
                lines.append(f"AGENT_CODE={agent}")
            text = "\n".join(lines) + "\n"
        self.ini.write_text(text, encoding="utf-8")
        return self.ini

    def profile_path(self, profile=None, raw=None, name="profile.json"):
        path = self.root / name
        if raw is None:
            raw = json.dumps(self.base if profile is None else profile, ensure_ascii=False, sort_keys=True,
                             separators=(",", ":")).encode("utf-8")
        path.write_bytes(raw)
        return path

    def variant(self):
        return json.loads(self.raw)

    def binding(self, profile=None, **overrides):
        profile = self.base if profile is None else profile
        cameras = frozenset(
            (grant["scope"]["deviceCode"], grant["scope"]["source"])
            for grant in profile["grants"]
            if grant["stream"] == "technical_state")
        health = next((grant["scope"]["deviceCode"]
                       for grant in profile["grants"]
                       if grant["stream"] == "windows_health"), None)
        edge = any(grant["stream"] == "edge_capture_diagnostics"
                   for grant in profile["grants"])
        values = dict(
            installation_id=profile["installationId"],
            registration_id=profile["registrationId"],
            mode=profile["mode"],
            agent_code=profile["agentCode"],
            pickup_point_code=profile["pickupPointCode"],
            vhost=profile["vhost"],
            exchange=profile["exchange"],
            cameras=cameras,
            health_device=health,
            edge=edge)
        values.update(overrides)
        return registration.LocalBinding(**values)

    def refs(self, profile=None):
        profile = self.base if profile is None else profile
        return frozenset((grant["stream"], grant["publisher"], grant["secretVersion"])
                         for grant in profile["grants"])

    def load(self, profile=None, raw=None, *, binding=None, refs=None, now=NOW,
             first_install=True, environ=None, **kwargs):
        path = self.profile_path(profile, raw)
        return registration.load_profile(
            path,
            self.binding() if binding is None else binding,
            self.refs() if refs is None else refs,
            now,
            first_install=first_install,
            environ=self.env if environ is None else environ,
            **kwargs)

    def reject(self, code, profile=None, raw=None, **kwargs):
        with self.assertRaises(registration.ProfileError) as caught:
            self.load(profile, raw, **kwargs)
        self.assertEqual(str(caught.exception), code)
        return caught.exception


class ReferenceTests(Base):
    def test_reference_is_exact_canonical_bytes_and_sha(self):
        result = self.load()
        self.assertEqual(result.canonical, self.raw)
        self.assertEqual(hashlib.sha256(self.raw).hexdigest(), REFERENCE_SHA)
        self.assertEqual(result.sha256, REFERENCE_SHA)
        self.assertEqual(result.revision, 1)
        self.assertEqual(result.streams, STREAMS)
        self.assertIn("Точка-001".encode("utf-8"), result.canonical)
        self.assertNotIn(b"\\u", result.canonical)

    def test_escaped_pretty_json_matches_reference(self):
        raw = json.dumps(dict(reversed(self.base.items())), ensure_ascii=True, indent=2).encode()
        self.assertEqual(self.load(raw=raw).canonical, self.raw)

    def test_result_is_immutable(self):
        result = self.load()
        with self.assertRaises(FrozenInstanceError):
            result.revision = 2
        self.assertIs(type(result.canonical), bytes)

    def test_second_point_is_not_hardcoded(self):
        profile = self.variant()
        profile.update(agentCode="lab-agent-b",
                       installationId="inst-lab-b-0002",
                       registrationId="reg-lab-b-0002",
                       localPvzId="Точка-002",
                       pickupPointCode="LAB-002",
                       vhost="pvz-test-b",
                       exchange="pvz.telemetry.b")
        for grant, publisher in zip(
                profile["grants"],
                ("lab-agent-b.camera.recording", "lab-agent-b.windows_health",
                 "lab-agent-b.edge_capture_diagnostics")):
            grant["publisher"] = publisher
            grant["scope"]["agentCode"] = "lab-agent-b"
            grant["scope"]["pickupPointCode"] = "LAB-002"
        profile["grants"][0]["scope"]["deviceCode"] = "lab002-unv-001"
        profile["grants"][1]["scope"]["deviceCode"] = "lab002-pc"
        self.write_ini(pvz="Точка-002", agent="lab-agent-b")
        result = self.load(profile, binding=self.binding(profile), refs=self.refs(profile))
        self.assertEqual(json.loads(result.canonical)["localPvzId"], "Точка-002")
        self.assertEqual(result.streams, STREAMS)


class ValidityTests(Base):
    def test_issued_is_inclusive_and_expiry_is_exclusive(self):
        first = datetime(2026, 12, 29, 0, 0, tzinfo=timezone.utc)
        self.assertEqual(self.load(now=first).revision, 1)
        self.reject(BAD_TIME, now=datetime(2026, 12, 30, tzinfo=timezone.utc))
        self.reject(BAD_TIME,
                    now=datetime(2026, 12, 28, 23, 59, 59, tzinfo=timezone.utc))

    def test_test_profile_window_is_exactly_24h(self):
        profile = self.variant()
        profile["expiresAt"] = "2026-12-30T00:00:01Z"
        self.reject(BAD_TIME, profile)
        profile["expiresAt"] = "2026-12-29T23:59:59Z"
        self.reject(BAD_TIME, profile)

    def test_production_does_not_inherit_lab_duration(self):
        profile = self.variant()
        profile.update(mode="production", vhost="pvz-prod", expiresAt="2027-01-02T00:00:00Z")
        self.write_ini(mode="production")
        self.assertEqual(self.load(profile, binding=self.binding(profile)).revision, 1)

    def test_now_must_be_aware_utc(self):
        self.reject(BAD_TIME, now=datetime(2026, 12, 29, 12, 0))
        self.reject(BAD_TIME, now=datetime(2026, 12, 29, 12, 0,
                                           tzinfo=timezone(timedelta(hours=3))))

    def test_only_active_pilot_profiles(self):
        profile = self.variant()
        profile["state"] = "revoked"
        self.reject(BAD_PROFILE, profile)
        profile = self.variant()
        profile["timezone"] = "UTC"
        self.reject(BAD_PROFILE, profile)

    def test_timestamps_are_strict_utc_z(self):
        profile = self.variant()
        profile["issuedAt"] = "2026-12-29T00:00:00+00:00"
        self.reject(BAD_PROFILE, profile)
        profile = self.variant()
        profile["expiresAt"] = "2026-12-29T00:00:00.000Z"
        self.reject(BAD_PROFILE, profile)
        profile = self.variant()
        profile["expiresAt"] = profile["issuedAt"]
        self.reject(BAD_TIME, profile)


class RevisionTests(Base):
    def test_revision_and_secret_version_limits(self):
        profile = self.variant()
        profile["configRevision"] = 2**53 - 1
        self.assertEqual(self.load(profile).revision, 2**53 - 1)
        profile["grants"][0]["secretVersion"] = 2**53
        self.reject(BAD_PROFILE, profile)

    def test_first_install_is_explicit(self):
        self.reject(BAD_REVISION, first_install=True, previous_revision=1,
                    previous_sha256=REFERENCE_SHA)
        self.reject(BAD_REVISION, first_install=False)
        self.reject(BAD_REVISION, first_install=1)

    def test_rollback_and_equal_change_are_blocked(self):
        self.reject(BAD_REVISION, first_install=False, previous_revision=2,
                    previous_sha256=REFERENCE_SHA)
        self.reject(BAD_REVISION, first_install=False, previous_revision=1,
                    previous_sha256="0" * 64)

    def test_changed_equal_revision_preserves_old_files(self):
        original = self.profile_path(raw=self.raw, name="active.json")
        pending = self.root / "pending.bin"
        pending.write_bytes(b"untouched")
        profile = self.variant()
        profile["grants"][0]["send"] = False
        before = self.ini.read_bytes()
        self.reject(BAD_REVISION, profile, first_install=False,
                    previous_revision=1, previous_sha256=REFERENCE_SHA)
        self.assertEqual(self.ini.read_bytes(), before)
        self.assertEqual(original.read_bytes(), self.raw)
        self.assertEqual(pending.read_bytes(), b"untouched")

    def test_equal_unchanged_is_idempotent(self):
        result = self.load(first_install=False, previous_revision=1,
                           previous_sha256=REFERENCE_SHA)
        self.assertEqual(result.sha256, REFERENCE_SHA)

    def test_higher_revision_is_accepted(self):
        profile = self.variant()
        profile["configRevision"] = 2
        result = self.load(profile, first_install=False, previous_revision=1,
                           previous_sha256=REFERENCE_SHA)
        self.assertEqual(result.revision, 2)

    def test_previous_digest_and_revision_types(self):
        for previous_revision, previous_sha256 in (
                (True, REFERENCE_SHA), (0, REFERENCE_SHA),
                (1, REFERENCE_SHA.upper()), (1, "x" * 64)):
            with self.subTest(previous_revision=previous_revision,
                              previous_sha256=previous_sha256):
                self.reject(BAD_REVISION, first_install=False,
                            previous_revision=previous_revision,
                            previous_sha256=previous_sha256)


class SecretTests(Base):
    def test_publisher_swap_across_streams_is_rejected(self):
        profile = self.variant()
        a, b = profile["grants"][:2]
        a["publisher"], b["publisher"] = b["publisher"], a["publisher"]
        self.reject(BAD_PROFILE, profile)

    def test_every_grant_needs_its_issued_reference(self):
        profile = self.variant()
        camera = profile["grants"][0]
        refs = self.refs(profile) - {("technical_state", camera["publisher"],
                                      camera["secretVersion"])}
        self.reject(BAD_PROFILE, profile, refs=refs)
        refs = (self.refs(profile) - {("technical_state", camera["publisher"], 1)}
                | {("technical_state", camera["publisher"], 2)})
        self.reject(BAD_PROFILE, profile, refs=refs)

    def test_reference_set_is_validated_without_bools(self):
        self.reject(BAD_REFS, refs=[("publisher", 1)])
        for refs in (frozenset({("publisher",)}),
                     frozenset({("technical_state", "publisher", True)}),
                     frozenset({("technical_state", 1, 1)})):
            with self.subTest(refs=refs):
                self.reject(BAD_REFS, refs=refs)

    def test_grant_versions_are_exact_integers(self):
        for version in (True, 0):
            with self.subTest(version=version):
                profile = self.variant()
                profile["grants"][0]["secretVersion"] = version
                self.reject(BAD_PROFILE, profile, refs=self.refs())

    def test_one_publisher_and_version_per_stream(self):
        profile = self.variant()
        second = json.loads(json.dumps(profile["grants"][0]))
        second["publisher"] = "other.publisher"
        second["scope"]["deviceCode"] = "lab001-unv-002"
        profile["grants"].append(second)
        self.reject(BAD_PROFILE, profile, binding=self.binding(profile), refs=self.refs(profile))

        profile = self.variant()
        second = json.loads(json.dumps(profile["grants"][0]))
        second["scope"]["deviceCode"] = "lab001-unv-002"
        second["secretVersion"] = 2
        profile["grants"].append(second)
        self.reject(BAD_PROFILE, profile, binding=self.binding(profile), refs=self.refs(profile))

    def test_publishers_are_distinct_across_streams(self):
        profile = self.variant()
        profile["grants"][1]["publisher"] = profile["grants"][0]["publisher"]
        self.reject(BAD_PROFILE, profile, binding=self.binding(profile), refs=self.refs(profile))

    def test_two_camera_sources_share_one_publisher(self):
        profile = self.variant()
        second = json.loads(json.dumps(profile["grants"][0]))
        second["scope"]["source"] = "cloud_archive"
        profile["grants"].append(second)
        self.assertEqual(self.load(profile, binding=self.binding(profile)).streams, STREAMS)


class GrantTests(Base):
    def test_exact_routes_and_v1(self):
        for index, route in ((0, "health.snapshot"), (1, "camera.recording"),
                             (2, "camera.recording")):
            with self.subTest(index=index, route=route):
                profile = self.variant()
                profile["grants"][index]["routingKey"] = route
                self.reject(BAD_PROFILE, profile)
        profile = self.variant()
        profile["grants"][2]["schemaVersion"] = 2
        self.reject(BAD_PROFILE, profile)

    def test_booleans_are_independent(self):
        for collect in (False, True):
            for send in (False, True):
                with self.subTest(collect=collect, send=send):
                    profile = self.variant()
                    profile["grants"][0]["collect"] = collect
                    profile["grants"][0]["send"] = send
                    result = self.load(profile)
                    self.assertEqual(result.streams,
                                     STREAMS if collect or send else STREAMS[1:])
                    grant = json.loads(result.canonical)["grants"][0]
                    self.assertIs(grant["collect"], collect)
                    self.assertIs(grant["send"], send)

    def test_camera_scope_and_local_pairs(self):
        profile = self.variant()
        profile["grants"][0]["scope"]["metricCode"] = "cameraRecordingOld"
        self.reject(BAD_PROFILE, profile)
        profile = self.variant()
        profile["grants"][0]["scope"]["source"] = "live"
        self.reject(BAD_PROFILE, profile, binding=self.binding())
        self.reject(BAD_PROFILE, binding=replace(self.binding(),
                                                 cameras=frozenset()))
        profile = self.variant()
        profile["grants"][0]["scope"]["source"] = "cloud_archive"
        self.assertEqual(self.load(profile, binding=self.binding(profile)).streams, STREAMS)

    def test_health_scope_and_device(self):
        self.reject(BAD_PROFILE, binding=replace(self.binding(),
                                                 health_device="lab001-pc2"))
        profile = self.variant()
        profile["grants"][1]["scope"]["deviceCode"] = "lab001-pc2"
        self.reject(BAD_PROFILE, profile, binding=self.binding())

    def test_edge_scope_and_permission(self):
        self.reject(BAD_PROFILE, binding=replace(self.binding(), edge=False))
        for sources in (["orders", "orders"], ["orders"],
                        ["orders", "full-info", "returns"], "orders"):
            with self.subTest(sources=sources):
                profile = self.variant()
                profile["grants"][2]["scope"]["sources"] = sources
                self.reject(BAD_PROFILE, profile)

    def test_edge_source_order_is_preserved_in_fingerprint(self):
        profile = self.variant()
        profile["grants"][2]["scope"]["sources"].reverse()
        self.assertNotEqual(self.load(profile).sha256, REFERENCE_SHA)
        self.reject(BAD_REVISION, profile, first_install=False,
                    previous_revision=1, previous_sha256=REFERENCE_SHA)

    def test_root_codes_are_exact(self):
        for field, value in (("agentCode", "lab-agent-z"),
                             ("pickupPointCode", "LAB-999")):
            with self.subTest(field=field):
                profile = self.variant()
                profile["grants"][0]["scope"][field] = value
                self.reject(BAD_PROFILE, profile)

    def test_scopes_are_exact_and_unique(self):
        profile = self.variant()
        profile["grants"][0]["scope"]["extra"] = 1
        self.reject(BAD_PROFILE, profile)
        profile = self.variant()
        del profile["grants"][0]["scope"]["deviceCode"]
        self.reject(BAD_PROFILE, profile)
        for index in range(3):
            with self.subTest(index=index):
                profile = self.variant()
                profile["grants"].append(
                    json.loads(json.dumps(profile["grants"][index])))
                self.reject(BAD_PROFILE, profile)

    def test_unknown_stream_is_rejected(self):
        profile = self.variant()
        profile["grants"][0]["stream"] = "other_stream"
        self.reject(BAD_PROFILE, profile)

    def test_no_grants_enables_nothing(self):
        profile = self.variant()
        profile["grants"] = []
        result = self.load(profile)
        self.assertEqual(result.streams, ())
        self.assertEqual(json.loads(result.canonical)["grants"], [])


class MalformedTests(Base):
    def test_local_pvz_id_rejects_outer_spaces_before_ini_comparison(self):
        for name in (" Точка-001", "Точка-001 ", " Точка-001 "):
            with self.subTest(name=name):
                profile = self.variant()
                profile["localPvzId"] = name
                with self.assertRaisesRegex(registration.ProfileError, BAD_PROFILE):
                    profile_contract.encode_profile(profile)

    def test_bom_utf8_and_trailing_data(self):
        self.reject(BAD_PROFILE, raw=b"\xef\xbb\xbf" + self.raw)
        self.reject(BAD_PROFILE, raw=self.raw + b"{}")
        self.reject(BAD_PROFILE, raw=b"")
        self.reject(BAD_PROFILE, raw=self.raw.replace(b'"lab-agent-a"',
                                                     b'"lab-\xff"', 1))

    def test_unpaired_surrogate_and_null_are_rejected(self):
        self.reject(BAD_PROFILE, raw=self.raw.replace(b'"lab-agent-a"', b'"\\ud800"', 1))
        self.reject(BAD_PROFILE, raw=self.raw.replace(b'"collect":true', b'"collect":null', 1))

    def test_duplicate_keys_at_every_level(self):
        self.reject(BAD_PROFILE, raw=self.raw.replace(
            b'"vhost":"pvz-test"', b'"vhost":"pvz-test","vhost":"pvz-test"'))
        self.reject(BAD_PROFILE, raw=self.raw.replace(
            b'"schemaVersion":1',
            b'"schemaVersion":1,"schemaVersion":1', 1))
        self.reject(BAD_PROFILE, raw=self.raw.replace(
            b'"source":"local_archive"',
            b'"source":"local_archive","source":"local_archive"'))

    def test_non_finite_and_float_numbers(self):
        for value in (b"NaN", b"Infinity", b"-Infinity", b"1.0", b"1e0", b"9007199254740992"):
            with self.subTest(value=value):
                self.reject(BAD_PROFILE, raw=self.raw.replace(
                    b'"configRevision":1', b'"configRevision":' + value))

    def test_bool_is_not_an_integer(self):
        self.reject(BAD_PROFILE, raw=self.raw.replace(
            b'"configRevision":1', b'"configRevision":true'))
        self.reject(BAD_PROFILE, raw=self.raw.replace(
            b'"registrationId":"reg-lab-a-0001","schemaVersion":1',
            b'"registrationId":"reg-lab-a-0001","schemaVersion":true'))

    def test_unknown_and_missing_fields(self):
        self.reject(BAD_PROFILE, raw=self.raw[:-1] + b',"extra":1}')
        self.reject(BAD_PROFILE, raw=self.raw.replace(
            b'"collect":true', b'"collect":true,"extra":1', 1))
        self.reject(BAD_PROFILE, raw=self.raw.replace(
            b'"metricCode":"cameraRecordingFresh"',
            b'"metricCode":"cameraRecordingFresh","extra":1'))
        self.reject(BAD_PROFILE, raw=self.raw.replace(
            b'"state":"active",', b"", 1))
        self.reject(BAD_PROFILE, raw=self.raw.replace(
            b',"source":"local_archive"', b"", 1))

    def test_structure_and_version(self):
        for profile in ({"grants": {}}, []):
            with self.subTest(profile=profile):
                self.reject(BAD_PROFILE, profile=profile,
                            binding=self.binding(), refs=self.refs())
        profile = self.variant()
        profile["schemaVersion"] = 2
        self.reject(BAD_PROFILE, profile)
        profile = self.variant()
        profile["grants"] = {}
        self.reject(BAD_PROFILE, profile, binding=self.binding(),
                    refs=self.refs())

    def test_codes_are_ascii_and_bounded(self):
        profile = self.variant()
        profile["grants"][0]["publisher"] = "p" * 65
        self.reject(BAD_PROFILE, profile, refs=self.refs())
        profile = self.variant()
        profile["grants"][0]["publisher"] = "издатель"
        self.reject(BAD_PROFILE, profile, refs=self.refs())
        profile = self.variant()
        profile["agentCode"] = "a" * 65
        self.reject(BAD_PROFILE, profile, binding=self.binding(),
                    refs=self.refs())


class BindingTests(Base):
    def test_profile_must_match_trusted_binding(self):
        for field, value in (
                ("installation_id", "inst-other"),
                ("registration_id", "reg-other"),
                ("mode", "production"),
                ("agent_code", "agent-other"),
                ("pickup_point_code", "LAB-999"),
                ("vhost", "vhost-other"),
                ("exchange", "exchange-other")):
            with self.subTest(field=field):
                self.reject(BAD_PROFILE, binding=replace(self.binding(),
                                                         **{field: value}))

    def test_binding_types_are_strict(self):
        for binding in (
                replace(self.binding(), edge=1),
                replace(self.binding(), cameras=["pair"]),
                replace(self.binding(),
                        cameras=frozenset({("lab001-unv-001", "live")})),
                replace(self.binding(),
                        cameras=frozenset({("lab001-unv-001",)})),
                replace(self.binding(), health_device=True),
                replace(self.binding(), mode="prod"),
                replace(self.binding(), agent_code="a" * 65),
                object()):
            with self.subTest(binding=binding):
                self.reject(BAD_BINDING, binding=binding)


class IniTests(Base):
    def test_path_priority_and_default(self):
        self.assertEqual(registration.local_config_path(
            {"PVZ_CONFIG_PATH": "/tmp/pvz.ini"}), Path("/tmp/pvz.ini"))
        self.assertEqual(registration.local_config_path({}),
                         Path(r"C:\tools\pvz_config.ini"))
        self.reject(BAD_BINDING, environ={"PVZ_CONFIG_PATH": ""})

    def test_missing_ini_is_rejected(self):
        environ = {"PVZ_CONFIG_PATH": str(self.root / "absent.ini")}
        self.reject(BAD_BINDING, environ=environ)

    def test_old_ini_is_read_in_place(self):
        text = ("[DEFAULT]\nPVZ_ID=Точка-001\nENV_MODE=test\n\n"
                "[camera]\nroot=C:\\cam\nold=1\n")
        self.write_ini(text=text)
        before = self.ini.read_bytes()
        result = self.load()
        self.assertEqual(result.streams, STREAMS)
        self.assertEqual(self.ini.read_bytes(), before)

    def test_environment_is_not_modified(self):
        environ = dict(self.env)
        registration.read_local_config(environ)
        self.assertEqual(environ, self.env)

    def test_explicit_mode_and_point_are_required(self):
        for text in (
                "[DEFAULT]\nPVZ_ID=Точка-001\n",
                "[DEFAULT]\nENV_MODE=test\n",
                "[DEFAULT]\nPVZ_ID=UNKNOWN\nENV_MODE=test\n",
                "[DEFAULT]\nPVZ_ID=НЕ_НАСТРОЕН\nENV_MODE=test\n",
                "[DEFAULT]\nPVZ_ID=Точка-001\nENV_MODE=prod\n",
                "[DEFAULT]\nPVZ_ID=Точка-001\nENV_MODE=TEST\n",
                "PVZ_ID=Точка-001\nENV_MODE=test\n",
                ""):
            with self.subTest(text=text):
                self.write_ini(text=text)
                self.reject(BAD_BINDING)

    def test_agent_code_is_optional_but_exact(self):
        self.write_ini(agent=None)
        self.assertEqual(self.load().streams, STREAMS)
        self.write_ini(agent="LAB-AGENT-A")
        self.reject(BAD_PROFILE)
        self.write_ini(agent="UNKNOWN")
        self.reject(BAD_BINDING)

    def test_ini_must_match_profile(self):
        self.write_ini(mode="production")
        self.reject(BAD_PROFILE)
        self.write_ini(pvz="Точка-002")
        self.reject(BAD_PROFILE)

    def test_percent_is_literal(self):
        profile = self.variant()
        profile["localPvzId"] = "Точка-001%"
        self.write_ini(pvz="Точка-001%")
        self.assertEqual(self.load(profile, binding=self.binding(profile)).streams, STREAMS)

    def test_unicode_is_not_normalized(self):
        composed, decomposed = "ПВЗ-Й", "ПВЗ-И\u0306"
        self.write_ini(pvz=decomposed)
        profile = self.variant()
        profile["localPvzId"] = decomposed
        result = self.load(profile)
        self.assertIn(decomposed.encode("utf-8"), result.canonical)
        self.assertNotIn(composed.encode("utf-8"), result.canonical)
        profile = self.variant()
        profile["localPvzId"] = composed
        self.reject(BAD_PROFILE, profile)


class PrivacyTests(Base):
    def test_error_codes_do_not_echo_profile_values(self):
        profile = self.variant()
        profile["grants"][0]["routingKey"] = "camera.sentinel-9f3a"
        error = self.reject(BAD_PROFILE, profile)
        self.assertNotIn("sentinel-9f3a", str(error))
        profile = self.variant()
        profile["grants"][0]["publisher"] = "publisher-sentinel-9f3a"
        error = self.reject(BAD_PROFILE, profile, refs=self.refs())
        self.assertNotIn("publisher-sentinel-9f3a", str(error))
        self.assertIsInstance(error, ValueError)


if __name__ == "__main__":
    unittest.main()
