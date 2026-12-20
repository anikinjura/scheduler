import copy
from decimal import localcontext
import json
from pathlib import Path
import unittest

from .ingress import Rejected, Scope
from .price_model import observe

FIX=Path(__file__).resolve().parents[3]/"docs"/"edge-price"/"fixtures"
SCOPE=Scope("lab","pvz","profile")

def fixture(name="orders"):
    return json.loads((FIX/(name+".json")).read_bytes())


class ModelTests(unittest.TestCase):
    def test_orders_full_info_and_amount_decimal(self):
        with localcontext() as ctx:
            ctx.prec=2
            orders=observe(fixture(),SCOPE)
        self.assertEqual([(x.level,x.observed,x.minor,x.quality) for x in orders.components],
            [("posting","0",0,"exact"),("item","15.01",1501,"exact"),
             ("exemplar","0.001",None,"fractional"),("exemplar",None,None,"unknown")])
        self.assertEqual(orders.day,"2026-12-20")
        full=observe(fixture("full-info"),SCOPE)
        self.assertEqual(full.components[0].minor,24011)
        self.assertNotEqual(full.key,orders.key)
        self.assertEqual(full.accounting,"unconfirmed")
        blank=fixture("full-info")
        blank["snapshot"].pop("price")
        blank["snapshot"].pop("currencyCode")
        self.assertIsNone(observe(blank,SCOPE).components[0].currency)

    def test_repeat_price_identity_and_changed_values(self):
        raw=fixture()
        first=observe(raw,SCOPE)
        second=observe(dict(raw,at="2026-12-20T00:00:00.000Z"),SCOPE)
        self.assertEqual((first.key,first.semantics()),(second.key,second.semantics()))
        raw["snapshot"]["price"]=1
        self.assertNotEqual(first.semantics(),observe(raw,SCOPE).semantics())
        self.assertEqual(first.key,observe(raw,SCOPE).key)
        legacy=fixture()
        del legacy["completeness"]
        self.assertEqual(observe(legacy,SCOPE,historical=True).completeness,"unknown")
        self.assertEqual(observe(legacy,SCOPE,historical=True).semantics(),first.semantics())

    def test_reject_currency_duplicates_limits_and_sensitive_fields(self):
        cases=[]
        for change in (
                lambda s:s.update(currencyCode="USD"),
                lambda s:s.update(price=True),
                lambda s:s.update(customer="synthetic-denied"),
                lambda s:s["items"].append(copy.deepcopy(s["items"][0])),
                lambda s:s.update(items=[{}]*101)):
            raw=fixture()
            change(raw["snapshot"])
            cases.append(raw)
        for raw in cases:
            with self.subTest(), self.assertRaises(Rejected):
                observe(raw,SCOPE)


if __name__=="__main__":
    unittest.main()
