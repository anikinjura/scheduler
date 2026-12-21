"""Synthetic stand-in for Compose persistence + the separate technical-state workflow."""
from copy import deepcopy
from pipeline_contract import millis

class MockCompose:
    def __init__(self):
        self.rows={}
        self.projections={}
        self.sessions={}
        self.last_known={}
        self.camera_available={}
        self.fail=None
        self.posts=0

    @staticmethod
    def subject(d):
        return tuple(d[k] for k in ("pickupPointCode","deviceCode","metricCode","source"))

    def lookup(self,key):
        if self.fail=="offline":
            raise ConnectionError
        return deepcopy(self.rows.get(key))

    def prepare_create(self,key,doc,received_ms):
        return key,deepcopy(doc),received_ms

    def create(self,key,doc,received_ms):
        self.post_prepared(self.prepare_create(key,doc,received_ms))

    def post_prepared(self, prepared):
        key,doc,received_ms = prepared
        self.posts+=1
        if self.fail=="before":
            raise TimeoutError
        if key in self.rows:
            raise ValueError("unique synthetic delivery key")
        rid=str(self.posts)
        self.rows[key]=(rid,deepcopy(doc))
        subject=self.subject(doc)
        incoming=millis(doc["observedAt"])
        prior=self.projections.get(subject)
        expired=millis(doc["validUntil"])<=received_ms
        if expired:
            outcome="expired"
        elif not prior:
            outcome="applied"
        else:
            pd=prior[1]
            stored=millis(pd["observedAt"])
            outcome="old_or_equal"
            if incoming==stored and pd["value"]!=doc["value"]:
                outcome="equal_time_conflict"
            if incoming>stored and (pd["agentCode"]!=doc["agentCode"] or doc["revision"]>pd["revision"]):
                outcome="applied"
        if outcome=="applied":
            self.projections[subject]=(key,deepcopy(doc))
            if doc["value"] is not None:
                self.last_known[subject]=(key,deepcopy(doc))
        self.sessions[key]=(rid,"completed",outcome)
        if self.fail=="after":
            raise TimeoutError

    def observed(self,record_id,key,doc):
        s=self.sessions.get(key)
        return bool(s and s[0]==record_id and s[1]=="completed" and self.rows.get(key)==(record_id,doc))

    def state(self,subject,now_ms):
        p=self.projections.get(subject)
        if p is None or millis(p[1]["validUntil"])<=now_ms:
            return ("unknown",None)
        doc=p[1]
        return doc["quality"],doc["value"]

    def last_reliable(self,subject,now_ms):
        chosen=self.last_known.get(subject)
        if chosen is None or millis(chosen[1]["validUntil"])<=now_ms:
            return ("unknown",None)
        doc=chosen[1]
        return doc["quality"],doc["value"]
