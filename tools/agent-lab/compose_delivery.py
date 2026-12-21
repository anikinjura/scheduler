"""Single-writer reconciliation and explicit downstream validation."""
import json
from http.client import IncompleteRead
from compose_rest import ReadbackMismatch
from receiver import delivery_key

class Ambiguous(ValueError):
    pass

class ComposeWorker:
    def __init__(self,inbox,compose,*,lookup_retry_ms=5_000):
        if type(lookup_retry_ms) is not int or not 1 <= lookup_retry_ms <= 86_400_000:
            raise ValueError("invalid lookup retry interval")
        self.inbox,self.compose=inbox,compose
        self.lookup_retry_ms = lookup_retry_ms

    def tick(self):
        row=self.inbox.claim()
        if row is None:
            return None
        receipt, token = row["receipt_id"], row["attempt_token"]
        doc=json.loads(row["canonical"])
        key=delivery_key(doc)
        try:
            # Both operations are read-only and can fail before any POST.
            existing=self.compose.lookup(key)
            if existing is None:
                prepared = self.compose.prepare_create(key,doc,row["received_ms"])
        except ReadbackMismatch:
            return self._uncertain(receipt, token, "READBACK_MISMATCH")
        except (OSError, IncompleteRead):
            # A response body truncated on read is a transport failure, not a conflict.
            changed = self.inbox.defer_lookup(receipt, token, self.lookup_retry_ms)
            return "pending" if changed else None
        except Exception:
            return self._uncertain(receipt, token, "LOOKUP_UNEXPECTED")
        try:
            if existing is None:
                if not self.inbox.begin_post(receipt, token):
                    return None
                self.compose.post_prepared(prepared)
                existing = self.compose.lookup(key)
            return "confirmed" if self._confirm(row, doc, existing, token) else None
        except Exception:
            return self._uncertain(receipt, token, "POST_OR_READBACK_UNCERTAIN")

    def _uncertain(self, receipt, token, note):
        changed = self.inbox.advance(receipt,"posting","uncertain",note=note,attempt_token=token)
        return "uncertain" if changed else None

    def _confirm(self, row, doc, found, token=None):
        if found is None:
            raise Ambiguous("delivery not proven")
        record_id,received=found
        if not record_id or received!=doc:
            raise Ambiguous("delivery key exists with unexpected payload")
        return self.inbox.advance(row["receipt_id"],row["stage"],"confirmed",
                                  str(record_id),attempt_token=token)

    def reconcile(self):
        """Reconcile uncertainty by read only; never issue a second POST."""
        self.inbox.expire()
        found=[]
        for row in self.inbox.rows():
            if row["stage"] != "uncertain":
                continue
            doc=json.loads(row["canonical"])
            try:
                existing = self.compose.lookup(delivery_key(doc))
                if self._confirm(row, doc, existing):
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
