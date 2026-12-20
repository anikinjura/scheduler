import json
import unittest
from uuid import uuid4

from . import test_native
from . import test_price_store
from .ingress import Rejected, canonical, from_priced_live
from .native_host import HEADER
from .store import migrate
from .test_price_model import fixture

SCOPE=test_price_store.SCOPE


class PriceLiveTests(unittest.TestCase):
    setUp=test_price_store.PriceStoreTests.setUp
    sql=test_price_store.PriceStoreTests.sql
    seed=test_price_store.PriceStoreTests.seed
    v4=test_price_store.PriceStoreTests.v4
    send=test_native.NativeTests.send

    def wire(self,rows,version=2,identity=None):
        batch=dict(ingressVersion=version,batchId=identity or str(uuid4()),events=rows)
        data=json.dumps(dict(protocolVersion=1,kind="sendBatch",batch=batch),ensure_ascii=False,separators=(",",":")).encode()
        return HEADER.pack(len(data))+data

    def test_both_versions_v4_retry_then_price_replay(self):
        agent=self.v4()
        raw=fixture()
        diag=dict(raw,issues=raw["snapshot"]["issues"])
        del diag["snapshot"]
        old=self.wire([diag],version=1)
        self.assertEqual(self.send(old)["status"],"accepted")
        live=self.wire([raw])
        blocked=self.send(live)
        self.assertEqual((blocked["status"],blocked["code"]),("retry","edge_price_requires_v5"))
        migrate(agent,SCOPE,self.root/"v4.sqlite",target_version=5)
        self.assertEqual(self.send(old)["status"],"duplicate")
        self.sql("CREATE TRIGGER priced BEFORE INSERT ON edge_price_observation BEGIN SELECT RAISE(ABORT,'quota'); END",write=True)
        self.assertEqual(self.send(live)["status"],"retry")
        self.assertEqual(self.sql("SELECT count(*) FROM edge_ingress_receipt"),[(1,)])
        self.sql("DROP TRIGGER priced",write=True)
        accepted=self.send(live)
        self.assertEqual(accepted["priceInserted"],1)
        duplicate=self.send(live)
        self.assertEqual((duplicate["status"],duplicate["receiptId"]),("duplicate",accepted["receiptId"]))
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_observation"),[(1,)])
        self.assertEqual(self.sql("SELECT count(*) FROM edge_observation"),[(1,)])
        self.assertEqual(self.sql("SELECT count(*) FROM outbox"),[(0,)])
        self.assertEqual(self.sql("SELECT count(*) FROM edge_ingress_receipt"),[(2,)])

    def test_limit_100_plus_receipt_and_nesting(self):
        agent=self.v4()
        migrate(agent,SCOPE,self.root/"v4.sqlite",target_version=5)
        raw=fixture("full-info")
        rows=[dict(raw,observationId=f"{i:064x}") for i in range(100)]
        audit=dict(kind="snapshot-batch",at=raw["at"],day=raw["day"],area=raw["area"],source=raw["source"],
                   batchId=str(uuid4()),detected=100,saved=100,duplicates=0,rejected=0,failed=0,skipped=0,
                   partial=0,reasons={},partialReasons={},attempts=1)
        self.assertEqual(self.send(self.wire([*rows,audit]))["priceInserted"],100)
        self.assertEqual(self.send(self.wire([*rows,audit,dict(audit,batchId=str(uuid4()))]))["code"],"row_limit")
        malformed=fixture()
        malformed["snapshot"]["items"][0]["exemplars"][0]["secret"]="unsafe"
        with self.assertRaisesRegex(Rejected,"price_unsupported_fields"):
            from_priced_live(canonical(dict(ingressVersion=2,batchId=str(uuid4()),events=[malformed])),SCOPE)


if __name__=="__main__":
    unittest.main()
