"""Local observations of prices, never a business transaction or an aggregate."""
from dataclasses import dataclass
from decimal import Decimal
import re

from .ingress import ID, REASONS, SOURCES, Scope, canonical, day_for, require

TECH_ID=re.compile(r"[1-9][0-9]{0,15}")
MAX_COMPONENTS=1001  # root + at most 1000 nested elements
MAX_ID=2**53-1


@dataclass(frozen=True)
class Price:
    level: str
    item_id: str | None
    exemplar_id: str | None
    observed: str | None
    currency: str | None
    minor: int | None
    quality: str


@dataclass(frozen=True)
class PriceObservation:
    scope: Scope
    key: str
    day: str
    at: str
    source: str
    posting_id: str
    order_id: str | None
    completeness: str
    issues: tuple[str,...]
    components: tuple[Price,...]
    accounting: str = "unconfirmed"

    def semantics(self):
        # Exclude receive time and provenance; v10 unknown coverage does not
        # replace known v11 coverage for the same exactly equal prices.
        return canonical(dict(posting=self.posting_id,order=self.order_id,
             prices=[dict(level=x.level,item=x.item_id,exemplar=x.exemplar_id,
                          observed=x.observed,currency=x.currency,minor=x.minor,quality=x.quality)
                     for x in self.components]))

    def quality_view(self):
        return canonical(dict(completeness=self.completeness,issues=self.issues))


def _identifier(value):
    require(type(value) is str and TECH_ID.fullmatch(value) and int(value)<=MAX_ID,"price_invalid_id")
    return value


def _object(row, required, optional):
    require(type(row) is dict and required <= row.keys() <= required|optional,"price_unsupported_fields")


def _amount(raw):
    if raw is None:
        return None,None,"unknown"
    require(type(raw) in (int,float,Decimal),"price_invalid_amount")
    val=Decimal(str(raw))
    require(val.is_finite() and 0<=val<=Decimal("1000000000000"),"price_invalid_amount")
    require(val.as_tuple().exponent>=-330 and len(val.as_tuple().digits)<=40,"price_invalid_precision")
    if val==0:
        return "0",0,"exact"
    # Decimal multiplication under a caller's context can round; use integer
    # coefficient/exponent instead, and never round the observed representation.
    digits=val.as_tuple().digits
    coefficient=int("".join(map(str,digits)))
    power=val.as_tuple().exponent+2
    if power>=0:
        minor=coefficient*10**power
    else:
        quotient,remainder=divmod(coefficient,10**(-power))
        minor=None if remainder else quotient
    text=format(val,"f")
    if "." in text:
        text=text.rstrip("0").rstrip(".")
    return text,minor,"fractional" if minor is None else "exact"


def observe(row, scope, *, historical=False):
    """Price model from a bounded local v10/v11 snapshot or local ingress v2."""
    require(type(scope) is Scope,"price_invalid_scope")
    _object(row,{"kind","at","area","source","observationId","snapshot","accounting"},
            {"day","page","tab","signal","completeness"})
    require(row["kind"]=="snapshot" and row["accounting"]=="unconfirmed","price_unconfirmed_only")
    require(type(row["source"]) is str and row["source"] in SOURCES,"price_invalid_source")
    require(type(row["observationId"]) is str and ID.fullmatch(row["observationId"]),"price_invalid_identity")
    day=day_for(row["at"])
    require("day" not in row or row["day"]==day,"price_day_mismatch")
    snap=row["snapshot"]
    _object(snap,{"postingId"},{"price","currencyCode","orderId","items","statusGroup","issues"})
    posting=_identifier(snap["postingId"])
    order=_identifier(snap["orderId"]) if "orderId" in snap else None
    if "statusGroup" in snap:
        require(snap["statusGroup"] in ("Success","Neutral","Warning","Error"),"price_invalid_status")
    issues=snap.get("issues",[])
    require(type(issues) is list and len(issues)<=len(REASONS) and
            all(type(issue) is str and issue in REASONS for issue in issues) and len(issues)==len(set(issues)),
            "price_invalid_issues")
    completeness=row.get("completeness","unknown")
    require(completeness in ("unknown","partial","complete") and
            (completeness=="unknown" and historical or completeness==("partial" if issues else "complete")),
            "price_invalid_completeness")
    seen=set()
    result=[]
    def add(data,level,item=None,exemplar=None):
        require((level,item,exemplar) not in seen and len(result)<MAX_COMPONENTS,"price_duplicate_or_limit")
        seen.add((level,item,exemplar))
        currency=data.get("currencyCode")
        require(currency=="RUB" or (currency is None and data.get("price") is None),"price_invalid_currency")
        observed,minor,quality=_amount(data.get("price"))
        result.append(Price(level,item,exemplar,observed,currency,minor,quality))
    def nested(data,field):
        rows=data.get(field,[])
        require(type(rows) is list and len(rows)<=100,"price_nested_limit")
        return rows
    add(snap,"posting")
    require(row["source"]=="orders" or "items" not in snap,"price_invalid_source_shape")
    for item in nested(snap,"items"):
        _object(item,{"id"},{"price","currencyCode","exemplars"})
        item_id=_identifier(item["id"])
        add(item,"item",item_id)
        for exemplar in nested(item,"exemplars"):
            _object(exemplar,{"id"},{"price","currencyCode"})
            add(exemplar,"exemplar",item_id,_identifier(exemplar["id"]))
    order_key={"posting":0,"item":1,"exemplar":2}
    result.sort(key=lambda i:(order_key[i.level],i.item_id or "",i.exemplar_id or ""))
    key=":".join((scope.agent,scope.point,scope.profile,day,row["source"],row["observationId"]))
    return PriceObservation(scope,key,day,row["at"],row["source"],posting,order,
                            completeness,tuple(sorted(issues)),tuple(result))
