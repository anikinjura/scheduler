"""Single-writer reconciliation and explicit downstream validation."""
import json
from receiver import delivery_key

class Ambiguous(ValueError):
    pass

class ComposeWorker:
    def __init__(self,inbox,compose):
        self.inbox,self.compose=inbox,compose

    def tick(self):
        row=self.inbox.claim()
        if row is None:
            return None
        receipt=row["receipt_id"]
        doc=json.loads(row["canonical"])
        key=delivery_key(doc)
        try:
            # Only a lookup at this phase: safe to retry if the call fails.
            existing=self.compose.lookup(key)
        except Exception:
            self.inbox.advance(receipt,"posting","pending",note="READ_UNAVAILABLE")
            return "pending"
        try:
            if existing is None:
                self.compose.create(key,doc,row["received_ms"])
            return self._confirm(row,doc,key,"posting")
        except Exception:
            self.inbox.advance(receipt,"posting","uncertain",note="POST_OR_READBACK_UNCERTAIN")
            return "uncertain"

    def _confirm(self,row,doc,key,stage):
        found=self.compose.lookup(key)
        if found is None:
            raise Ambiguous("delivery not proven")
        record_id,received=found
        if not record_id or received!=doc:
            raise Ambiguous("delivery key exists with unexpected payload")
        self.inbox.advance(row["receipt_id"],stage,"confirmed",str(record_id))
        return "confirmed"

    def reconcile(self):
        """Reconcile uncertainty by read only; never issue a second POST."""
        found=[]
        for row in self.inbox.rows():
            if row["stage"] not in ("uncertain","posting"):
                continue
            doc=json.loads(row["canonical"])
            try:
                self._confirm(row,doc,delivery_key(doc),row["stage"])
                found.append(row["receipt_id"])
            except Exception:
                pass
        return found

    def verify(self, receipt_id, observed):
        """Mark verified only if a trusted observer confirms the correlated effect."""
        row=next((x for x in self.inbox.rows() if x["receipt_id"]==receipt_id),None)
        if not row or row["stage"]!="confirmed":
            return False
        doc=json.loads(row["canonical"])
        if not observed(row["record_id"],delivery_key(doc),doc):
            return False
        return self.inbox.advance(receipt_id,"confirmed","verified",note="WORKFLOW_OBSERVED")
