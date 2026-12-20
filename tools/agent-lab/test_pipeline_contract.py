import json
import unittest
from pathlib import Path
from pipeline_contract import validate_message, millis, stamp

class Contract(unittest.TestCase):
    def setUp(self):
        self.items=json.loads(Path(__file__).with_name("contracts").joinpath("camera_examples.json").read_text())

    def test_examples(self):
        for name,value in self.items.items():
            with self.subTest(name=name):
                if name.startswith("invalid"):
                    with self.assertRaises(ValueError):
                        validate_message(value)
                else:
                    self.assertIs(validate_message(value),value)

    def test_rejects_malformed(self):
        for extra in ({"schemaVersion":True},{"revision":True},{"source":[]},{"reason":[]},{"value":1},
                      {"entityKey":"wrong"},{"observedAt":"2026-03-07T05:59:00+00:00"},
                      {"deviceCode":"a:b"},{"evidenceAt":"2026-03-07T06:01:00.000Z"}):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                validate_message(self.items["fresh"] | extra)

    def test_identical_conflicting_and_old_are_distinct(self):
        f=self.items
        self.assertEqual(f["fresh"],f["duplicate"])
        self.assertEqual(f["fresh"]["messageId"],f["conflict"]["messageId"])
        self.assertNotEqual(f["fresh"],f["conflict"])
        self.assertLess(millis(f["old"]["observedAt"]),millis(f["fresh"]["observedAt"]))
        self.assertEqual(stamp(millis(f["fresh"]["validUntil"])),f["fresh"]["validUntil"])

if __name__ == "__main__":
    unittest.main()
