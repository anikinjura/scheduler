import copy
import json
from pathlib import Path
import unittest

from .ingress import Rejected, Scope, canonical, from_export, from_live
from .price_import import price_file

SCOPE = Scope('agent', 'point', 'profile')
FIXTURE = Path(__file__).resolve().parents[3] / 'docs/edge-sqlite/fixtures/v11-daily.json'
RECOVERY = {'recover_mixed_v11': True}


class MixedV11Tests(unittest.TestCase):
    def setUp(self):
        self.clean = json.loads(FIXTURE.read_bytes())
        self.mixed = copy.deepcopy(self.clean)
        self.mixed['events'][0]['_captureBuild'] = '0.11.0'

    def test_strict_default_and_identity_preservation(self):
        for parse in (from_export, price_file):
            with self.subTest(parse=parse.__name__):
                clean = parse(canonical(self.clean), SCOPE)
                raw = canonical(self.mixed)
                with self.assertRaisesRegex(Rejected, 'unsupported_fields'):
                    parse(raw, SCOPE)
                recovered = parse(raw, SCOPE, **RECOVERY)
                self.assertEqual(recovered, parse(raw, SCOPE, **RECOVERY))
                field = 'rows' if parse is from_export else 'observations'
                self.assertEqual(getattr(clean, field), getattr(recovered, field))
                self.assertEqual(clean.duplicates, recovered.duplicates)
                digest = 'batch_id' if parse is from_export else 'digest'
                self.assertNotEqual(getattr(clean, digest), getattr(recovered, digest))
                self.assertIn(b'_captureBuild', raw)

    def test_recovery_rejects_bad_metadata_and_preserves_strict_field_checks(self):
        for parse in (from_export, price_file):
            for bad in (None, {}, [], True, 110, '0.10.1', '0.11.1', '0.11.0 '):
                doc = copy.deepcopy(self.mixed)
                doc['events'][0]['_captureBuild'] = bad
                with self.subTest(parse=parse.__name__, bad=bad), self.assertRaisesRegex(Rejected, 'invalid_recovery_build'):
                    parse(canonical(doc), SCOPE, **RECOVERY)
            for index in (1, 2):
                doc = copy.deepcopy(self.mixed)
                doc['events'][index]['_captureBuild'] = '0.11.0'
                with self.assertRaisesRegex(Rejected, 'invalid_recovery_build'):
                    parse(canonical(doc), SCOPE, **RECOVERY)
            doc = copy.deepcopy(self.mixed)
            doc['events'][0]['unapproved'] = True
            with self.assertRaisesRegex(Rejected, 'unsupported_fields'):
                parse(canonical(doc), SCOPE, **RECOVERY)
            doc = copy.deepcopy(self.mixed)
            doc['events'][0]['sequence'] = True
            with self.assertRaisesRegex(Rejected, 'invalid_integer'):
                parse(canonical(doc), SCOPE, **RECOVERY)
            for doc in (self.clean, dict(self.mixed, version=10), dict(self.mixed, exporterBuild='0.11.0', eventBuilds=[None]*3)):
                with self.assertRaisesRegex(Rejected, 'not_mixed_v11_export'):
                    parse(canonical(doc), SCOPE, **RECOVERY)

    def test_live_ingress_is_not_recovery(self):
        doc = dict(ingressVersion=1, batchId='00000000-0000-4000-8000-000000000001', events=self.mixed['events'][:1])
        with self.assertRaisesRegex(Rejected, 'unsupported_fields'):
            from_live(canonical(doc), SCOPE)
