"""One trusted INI per synthetic installation, no secret files or runtime."""
from datetime import timedelta
import hashlib
from unittest.mock import patch

from scheduler_runner.agent.enrollment import load_enrollment
from scheduler_runner.agent.profile_contract import ProfileError
from scheduler_runner.agent.tests.test_registration import Base, NOW, STREAMS

ORIGIN = "chrome-extension://" + "a"*32 + "/"


class EnrollmentTests(Base):
    def install(self, second=False, **changes):
        p = self.variant()
        if second:
            p.update(localPvzId="Точка-002", pickupPointCode="LAB-002", agentCode="lab-agent-b",
                     installationId="inst-b", registrationId="reg-b")
            for g in p["grants"]:
                g["scope"].update(agentCode=p["agentCode"], pickupPointCode=p["pickupPointCode"])
                g["publisher"] = g["publisher"].replace("agent-a", "agent-b")
            extra = self.variant()["grants"][0]
            extra.update(publisher=p["grants"][0]["publisher"], collect=False,
                         scope=dict(p["grants"][0]["scope"], deviceCode="second"))
            p["grants"].append(extra)
        p.update(changes)
        p["grants"][0]["send"] = False
        path = self.profile_path(p)
        lines = ["[DEFAULT]", "ENV_MODE=test", "PVZ_ID="+p["localPvzId"], "AGENT_CODE="+p["agentCode"],
                 "[AGENT]", "enabled=true", f"profile={path}", f"state_root={self.root}/state",
                 "installation_id="+p["installationId"], "registration_id="+p["registrationId"],
                 "point="+p["pickupPointCode"], "vhost=pvz-test", "timezone="+p["timezone"],
                 "revision=1", "sha256="+hashlib.sha256(path.read_bytes()).hexdigest(),
                 "[HEALTH]", "device=lab001-pc", "[EDGE]", "profile=lab-default", "origin="+ORIGIN,
                 "[CAMERA_ROOTS]", f"a={self.root}/a", f"b={self.root}/b",
                 "[CAMERA:unv1]", "device=lab001-unv-001", "source=local_archive", "uid=first", "root=a"]
        if second:
            lines += ["[CAMERA:xiaomi2]", "device=second", "source=local_archive", "uid=other", "root=b"]
        for grant in p["grants"][:3]:
            lines += ["[CREDENTIAL:"+grant["stream"]+"]", "publisher="+grant["publisher"], "secret_version=1"]
        self.write_ini(text="\n".join(lines))
        return self.ini.read_text(encoding="utf-8")

    def test_explicit_opt_in_only(self):
        for suffix in ("", "[AGENT]\n", "[AGENT]\nenabled=false"):
            self.write_ini(text="[DEFAULT]\nenabled=true\n"+suffix)
            with patch("pathlib.Path.read_bytes", side_effect=AssertionError):
                self.assertIsNone(load_enrollment(NOW, environ=self.env))

    def test_two_sites(self):
        for second in (False, True):
            self.install(second)
            site = load_enrollment(NOW, environ=self.env, origin=ORIGIN)
            self.assertEqual(len(site.cameras), 1+second)
            for i, cam in enumerate(site.cameras):
                self.assertEqual(cam.root, self.root / "ab"[i])
                for op in ("collect", "send"):
                    self.assertEqual(site.permits(op, STREAMS[0], device=cam.device, source=cam.source),
                                     op == ("send" if i else "collect"))
                self.assertFalse(site.permits("send", STREAMS[0], device=cam.device, source="cloud_archive"))
            self.assertTrue(site.permits("collect", STREAMS[1], device="lab001-pc"))
            self.assertTrue(site.permits("send", STREAMS[2]))
            self.assertFalse(site.state_root.exists())

    def test_refuse_local_mismatches(self):
        for second in (False, True):
            text = self.install(second)
            for old, new in (("PVZ_ID=Точка", "PVZ_ID=Чужая"), ("ENV_MODE=test", "ENV_MODE=production"),
                             ("revision=1", "revision=2"), ("sha256=", "sha256=f"),
                             ("pvz-test", "wrong"), ("secret_version=1", "secret_version=2"),
                             ("publisher=lab", "publisher=wrong"), ("lab001-pc", "wrong"),
                             ("source=local_archive", "source=cloud_archive"), ("root=a", "root=absent"),
                             ("device=lab001-unv-001", "device=second"), (ORIGIN, "https://example.org")):
                with self.subTest(second=second, field=old), self.assertRaises(ProfileError):
                    self.write_ini(text=text.replace(old, new))
                    load_enrollment(NOW, environ=self.env)

    def test_refuse_even_with_valid_hash(self):
        for changes in ({"state":"revoked"}, {"timezone":"Asia/Tokyo"}, {"configRevision":2}):
            self.install(**changes)
            with self.assertRaises(ProfileError):
                load_enrollment(NOW, environ=self.env)
        self.install()
        with self.assertRaises(ProfileError):
            load_enrollment(NOW + timedelta(days=1), environ=self.env)
        with self.assertRaises(ProfileError):
            load_enrollment(NOW, environ=self.env, origin=ORIGIN.replace("aaa", "bbb"))

    def test_same_revision_cannot_expand_permissions(self):
        for second in (False, True):
            self.install(second)
            path = self.root / "profile.json"
            raw = path.read_bytes()
            self.assertIn(b'"send":false', raw)
            path.write_bytes(raw.replace(b'"send":false', b'"send":true'))
            with self.assertRaisesRegex(ProfileError, "profile_revision_conflict"):
                load_enrollment(NOW, environ=self.env)
