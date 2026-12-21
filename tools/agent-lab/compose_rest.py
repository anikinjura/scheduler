"""Loopback-only Compose adapter for a dedicated synthetic namespace and mapped fields."""
import json
import re
import urllib.parse
import urllib.request

import delivery  # initialize standalone lab source path
from receiver import delivery_key
from scheduler_runner.tasks.cameras import camera_contract
from pipeline_contract import CODE, canonical, millis, stamp

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*_args):
        return None

class ReadbackMismatch(RuntimeError):
    pass

def numeric(value):
    if not isinstance(value,str) or not re.fullmatch(r"[1-9][0-9]{0,19}",value):
        raise ReadbackMismatch("expected exact Corteza decimal ID string")
    return value

class ComposeREST:
    def __init__(self,origin,slug,token,directory_modules,telemetry_handle="Telemetry",ssl_context=None,
                 *, camera_profiles=None, delegated_sites=()):
        host=urllib.parse.urlsplit(origin)
        if (host.scheme not in ("http","https") or host.hostname!="127.0.0.1" or not host.port or
                host.path not in ("","/") or host.query or host.fragment or host.username or host.password or
                not re.fullmatch(r"pvz-(?:dot|camera)-lab-[a-z0-9-]+",slug)):
            raise ValueError("refusing non-isolated Corteza target")
        if not isinstance(token,str) or not token or any(x.isspace() for x in token):
            raise ValueError("separate lab token required")
        self.base=origin.rstrip("/")+"/api/compose"
        self.token,self.slug=token,slug
        self.camera_profiles = None if camera_profiles is None else dict(camera_profiles)
        self.delegated_sites = frozenset(delegated_sites)
        self.opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect(),
                                                urllib.request.HTTPSHandler(context=ssl_context))
        options=dict(directory_modules,telemetry=telemetry_handle)
        if set(options)!={"tenant","pickupPoint","sourceAgent","device","metricType","telemetry"} or any(
                 not CODE.fullmatch(h) for h in options.values()):
            raise ValueError("complete module handles required")
        n=self._request("GET","/namespace/",query={"slug":slug,"limit":2})["set"]
        self.namespace_id=numeric(self._unique(n,"slug",slug)["namespaceID"])
        self.namespace="/namespace/"+self.namespace_id
        response=self._request("GET",self.namespace+"/module/",query={"limit":100})
        members=response["set"]
        if response.get("filter",{}).get("nextPage"):
            raise ReadbackMismatch("module directory incomplete")
        self.modules={k:self._unique(members,"handle",h) for k,h in options.items()}
        for entry in self.modules.values():
            if entry.get("namespaceID")!=self.namespace_id:
                raise ReadbackMismatch("cross-namespace module")
            numeric(entry["moduleID"])
        fields={f["name"] for f in self.modules["telemetry"]["fields"]}
        self.telemetry_fields=fields
        if not {"tenant","pickupPoint","sourceAgent","device","metricType","edgeDeliveryKey","edgePayload",
                "quality","reason","validUntil","observedAt","receivedAt","source","messageId","valueBoolean"}<=fields:
            raise ReadbackMismatch("dedicated lab Telemetry mapping not provisioned")

    @staticmethod
    def _unique(rows,field,value):
        matched=[r for r in rows if r.get(field)==value]
        if len(matched)!=1:
            raise ReadbackMismatch("expected one directory entry")
        return matched[0]

    def _request(self,method,path,query=None,body=None):
        if query:
            path+="?"+urllib.parse.urlencode(query)
        req=urllib.request.Request(self.base+path,method=method,
        headers={"Authorization":"Bearer "+self.token,"Content-Type":"application/json","Accept":"application/json"},
        data=canonical(body).encode("ascii") if body is not None else None)
        with self.opener.open(req,timeout=10) as res:
            wire=json.load(res)
        result=wire.get("response")
        if wire.get("error") or not isinstance(result,dict) or (result.get("valueErrors") or {}).get("set"):
            raise ReadbackMismatch("Corteza could not confirm the requested operation")
        return result

    def _path(self,module):
        return self.namespace+"/module/"+self.modules[module]["moduleID"]+"/record/"

    def _search(self,module,field,value):
        assert re.fullmatch(r"[A-Za-z][A-Za-z0-9]*",field)
        if not CODE.fullmatch(value):
            raise ReadbackMismatch("bad directory/delivery component")
        result=self._request("GET",self._path(module),query={"query":field+" = '"+value+"'","limit":2})
        rows=result.get("set")
        if (type(rows) is not list or any(type(row) is not dict for row in rows) or
                (result.get("filter") or {}).get("nextPage")):
            raise ReadbackMismatch("record directory incomplete or malformed")
        return rows

    @staticmethod
    def _values(row, strict=None):
        items = row.get("values")
        if type(items) is not list:
            raise ReadbackMismatch("malformed record values")
        values = {}
        for item in items:
            if type(item) is not dict or type(item.get("name")) is not str:
                raise ReadbackMismatch("malformed record field")
            name = item["name"]
            if name in values and (strict is None or name in strict):
                raise ReadbackMismatch("duplicate single-value record field")
            values[name] = item.get("value")
        return values

    def _resolve(self,module,code):
        rows=self._search(module,"code",code)
        if (len(rows)!=1 or rows[0].get("namespaceID")!=self.namespace_id or
                rows[0].get("moduleID")!=self.modules[module]["moduleID"]):
            raise ReadbackMismatch("missing or ambiguous directory code")
        required={"code","tenant","status","pickupPoint"}
        values=self._values(rows[0], strict=required)
        if values.get("code")!=code:
            raise ReadbackMismatch("directory code differs")
        return numeric(rows[0]["recordID"]),values

    def lookup(self,key):
        try:
            return self._lookup(key)
        except (ValueError,TypeError,KeyError,AttributeError,OverflowError,RecursionError) as exc:
            raise ReadbackMismatch("malformed confirmed readback") from exc

    def _lookup(self,key):
        if not re.fullmatch(r"[0-9a-f]{64}",key):
            raise ReadbackMismatch("bad delivery key")
        rows=self._search("telemetry","edgeDeliveryKey",key)
        if not rows:
            return None
        if len(rows)!=1:
            raise ReadbackMismatch("duplicate downstream delivery key")
        r=rows[0]
        if r["namespaceID"]!=self.namespace_id or r["moduleID"]!=self.modules["telemetry"]["moduleID"]:
            raise ReadbackMismatch("readback scope changed")
        rid=numeric(r["recordID"])
        current=self._request("GET",self._path("telemetry")+rid)
        if current["recordID"]!=rid or current["namespaceID"]!=self.namespace_id or current["moduleID"]!=self.modules["telemetry"]["moduleID"]:
            raise ReadbackMismatch("unexpected direct readback")
        singleton={"tenant","pickupPoint","sourceAgent","device","metricType","edgeDeliveryKey","edgePayload",
                   "messageId","quality","reason","source","observedAt","validUntil","valueBoolean",
                   "edgeRevision","edgeObservedMS","edgeValidUntilMS"}
        values=self._values(current, strict=singleton)
        if values.get("edgeDeliveryKey")!=key:
            raise ReadbackMismatch("wrong delivery key")
        wire = json.loads(values["edgePayload"])
        doc = self._normalize(key, wire)
        # A matching payload does not prove that the linked Compose records are correct.
        for field, expected_id in self._expected_links(doc).items():
            if numeric(values.get(field)) != expected_id:
                raise ReadbackMismatch("stored reference differs")
        # Check the business fields, not just a copy of the input payload.
        for f in ("messageId","quality","reason","source"):
            if values.get(f)!=doc[f]:
                raise ReadbackMismatch("stored observation differs")
        from datetime import datetime
        for f,ordering in (("observedAt","edgeObservedMS"),("validUntil","edgeValidUntilMS")):
            actual=datetime.fromisoformat(values[f].replace("Z","+00:00"))
            expected=datetime.fromisoformat(doc[f].replace("Z","+00:00"))
            # Native Compose DateTime may round to seconds. Exact elapsed-time
            # metadata is still read back and checked separately.
            if actual!=expected and (ordering not in self.telemetry_fields or actual!=expected.replace(microsecond=0)):
                raise ReadbackMismatch("stored timestamp differs")
        for field,want in (("edgeRevision",str(doc["revision"])),("edgeObservedMS",str(millis(doc["observedAt"]))),("edgeValidUntilMS",str(millis(doc["validUntil"])))):
            if field in self.telemetry_fields and values.get(field)!=want:
                raise ReadbackMismatch("stored observation ordering metadata differs")
        val=values.get("valueBoolean")
        if (doc["value"] is True and val not in ("1","true")) or (doc["value"] is not True and val not in (None,"","0","false")):
            raise ReadbackMismatch("stored boolean differs")
        return rid,wire

    def _normalize(self, key, wire):
        try:
            observation = camera_contract.decode_message(wire, self.camera_profiles)
        except ValueError as exc:
            raise ReadbackMismatch("unsupported or invalid camera observation") from exc
        if key != delivery_key(wire):
            raise ReadbackMismatch("delivery key does not identify this envelope")
        return observation

    def _expected_links(self, doc):
        pp,point=self._resolve("pickupPoint",doc["pickupPointCode"])
        ag,agent=self._resolve("sourceAgent",doc["agentCode"])
        dev,device=self._resolve("device",doc["deviceCode"])
        metric,descriptor=self._resolve("metricType",doc["metricCode"])
        if agent.get("status")!="active" or device.get("pickupPoint")!=pp or descriptor.get("status")!="active":
            raise ReadbackMismatch("current directory scope not permitted")
        tenant=numeric(point.get("tenant"))
        self._verify_site(doc, agent, pp, tenant)
        tenant_record=self._request("GET",self._path("tenant")+tenant)
        if (tenant_record.get("recordID")!=tenant or tenant_record.get("namespaceID")!=self.namespace_id or
                tenant_record.get("moduleID")!=self.modules["tenant"]["moduleID"]):
            raise ReadbackMismatch("tenant scope changed")
        return {"tenant":tenant,"pickupPoint":pp,"sourceAgent":ag,"device":dev,"metricType":metric}

    def prepare_create(self,key,wire,received_ms):
        """Resolve links and prepare the POST path and body without writing."""
        doc = self._normalize(key, wire)
        fields={**self._expected_links(doc),
                "edgeDeliveryKey":key,"edgePayload":canonical(wire),"quality":doc["quality"],"reason":doc["reason"],
                "validUntil":doc["validUntil"],"observedAt":doc["observedAt"],"receivedAt":stamp(received_ms),
                "source":doc["source"],"messageId":doc["messageId"]}
        if "edgeRevision" in self.telemetry_fields:
            fields["edgeRevision"]=str(doc["revision"])
        if "edgeObservedMS" in self.telemetry_fields:
            fields["edgeObservedMS"]=str(millis(doc["observedAt"]))
        if "edgeValidUntilMS" in self.telemetry_fields:
            fields["edgeValidUntilMS"]=str(millis(doc["validUntil"]))
        if "edgeReceivedMS" in self.telemetry_fields:
            fields["edgeReceivedMS"]=str(received_ms)
        if doc["value"] is not None:
            fields["valueBoolean"]="1" if doc["value"] else "0"
        return self._path("telemetry"), {"values":[{"name":k,"value":v} for k,v in fields.items()]}

    def post_prepared(self, prepared):
        """Issue the single prepared POST; no directory reads here."""
        path,body = prepared
        self._request("POST",path,body=body)

    def create(self,key,wire,received_ms):
        self.post_prepared(self.prepare_create(key,wire,received_ms))

    def _verify_site(self, doc, agent, point_id, tenant):
        home_id = numeric(agent.get("pickupPoint"))
        if home_id == point_id:
            return
        from scheduler_runner.agent.identity import site_allowed

        home = self._request("GET", self._path("pickupPoint") + home_id)
        if (home.get("recordID") != home_id or home.get("namespaceID") != self.namespace_id or
                home.get("moduleID") != self.modules["pickupPoint"]["moduleID"]):
            raise ReadbackMismatch("agent home site readback scope changed")
        values = self._values(home, strict={"code","tenant"})
        if (values.get("tenant") != tenant or
                not site_allowed(doc["agentCode"], values.get("code"), doc["pickupPointCode"], self.delegated_sites)):
            raise ReadbackMismatch("foreign site is not delegated within the tenant")
