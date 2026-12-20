import sqlite3
import unittest
from datetime import datetime

from kpi_lab import (SOURCE, ProjectionFixture, Rejected, fixture_page_coverage, prepare, project_shift,
                     publication_gate, record_fact)


def m(t):
    return datetime.fromisoformat(f"2026-12-20T{t}:00+03:00")


class KPITests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        prepare(self.db)

    def tearDown(self):
        self.db.close()

    def fact(self,id="lab-a",at="09:10",rev=1,profile="lab-1",**kw):
        return record_fact(self.db,**(dict(source=SOURCE,point="lab-pvz",profile=profile,
            fact_id=id,revision=rev,at=m(at)) | kw))

    def calc(self,a="complete",b="complete"):
        c={m(k):v for k,v in (("09:00",a),("09:30",b)) if v is not None}
        return project_shift(self.db, point="lab-pvz",start=m("09:00"),end=m("10:00"),coverage=c)

    def test_two_profiles_repeat_conflict_and_no_outbox(self):
        self.assertTrue(self.fact())
        self.assertFalse(self.fact(profile="lab-2"))
        with self.assertRaises(Rejected):
            self.fact(at="09:15",profile="lab-2")
        result = self.calc()
        self.assertEqual(result["shift"]["finalCount"],1)
        self.assertEqual(result,self.calc())
        self.assertEqual(len(self.db.execute("SELECT name FROM sqlite_master WHERE name='outbox'").fetchall()),0)

    def test_unknown_partial_and_complete_zero(self):
        empty=self.calc(None,None)
        self.assertIsNone(empty["shift"]["observedCount"])
        self.assertIsNone(empty["shift"]["finalCount"])
        self.fact()
        partial=self.calc("partial",None)
        self.assertEqual(partial["shift"]["observedCount"],1)
        self.assertIsNone(partial["shift"]["finalCount"])
        final=self.calc()
        self.assertEqual(final["windows"][1]["finalCount"],0)
        self.assertEqual(final["shift"]["finalCount"],1)
        self.assertEqual(final["shift"]["revision"],3)

    def test_boundary_and_correction_move_between_windows(self):
        self.fact(at="09:30")
        result=self.calc()
        self.assertEqual([x["finalCount"] for x in result["windows"]],[0,1])
        self.assertEqual(result["windows"][0]["startUtc"],"2026-12-20T06:00:00.000000+00:00")
        self.fact(at="09:10",rev=2)
        new=self.calc()
        self.assertEqual([x["finalCount"] for x in new["windows"]],[1,0])
        self.assertEqual([x["revision"] for x in new["windows"]],[2,2])
        self.assertEqual(new["shift"]["revision"],1)

    def test_late_old_and_cancellation(self):
        self.fact(rev=2)
        earlier=self.calc()
        self.fact(rev=1,at="09:45")
        self.assertEqual(self.calc(),earlier)
        self.fact(rev=3,cancelled=True)
        self.assertEqual(self.calc()["shift"]["finalCount"],0)
        self.fact("lab-b",at="09:59")
        self.assertEqual(self.calc()["shift"]["revision"],3)
        self.assertEqual(self.calc()["shift"]["finalCount"],1)

    def test_missing_page_does_not_close_window(self):
        self.assertEqual(fixture_page_coverage(expected_pages=3,seen_pages=[0,0,2],
                                               attested_complete=True),"partial")
        self.assertEqual(fixture_page_coverage(expected_pages=2,seen_pages=[],
                                               attested_complete=True),"unknown")
        self.assertEqual(fixture_page_coverage(expected_pages=2,seen_pages=[0,1],
                                               attested_complete=False),"partial")
        self.assertEqual(fixture_page_coverage(expected_pages=2,seen_pages=[1,0],
                                               attested_complete=True),"complete")

    def test_projection_replay_does_not_double_shift(self):
        self.fact()
        older = self.calc()["shift"]
        self.fact("lab-b",at="09:30")
        newer = self.calc()["shift"]
        replay = ProjectionFixture()
        self.assertEqual(replay.apply(newer),"applied")
        self.assertEqual(replay.apply(older),"stale")
        self.assertEqual(replay.apply(newer),"duplicate")
        with self.assertRaises(Rejected):
            replay.apply(newer | {"finalCount":9})
        self.assertEqual(sum(x["finalCount"] for x in replay.rows.values()),2)

    def test_unverified_source_and_rollout_gate(self):
        self.assertEqual(publication_gate(),
                         {"enabled":False,"source_verified":False,
                          "reason":"authoritative source not verified"})
        for source in ("edge", "give_out/logV2", "unknown"):
            with self.assertRaises(Rejected):
                self.fact(source=source)
        with self.assertRaises(Rejected):
            self.fact(point="not-fixture")
        self.assertEqual(self.calc()["shift"]["finalCount"],0)


if __name__ == "__main__":
    unittest.main()
