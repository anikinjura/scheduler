"""One Linux synthetic run across Node storage spool, stdio and actual loopback TLS."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import test_edge_delivery as tls


class LocalChain(unittest.TestCase):
    def test_worker_host_v4_and_tls(self):
        with tempfile.TemporaryDirectory() as work:
            root=Path(work).resolve()
            self.round_trip(root)

    # Reuse the same actual CLI/TLS acceptance with one alternate ingress seam.
    round_trip=tls.EdgeDeliveryTests.round_trip

    def push_live(self,root,config,path,doc):
        n=len(list(root.glob("batch*.json")))
        native=root/"native.json"
        native.write_text(json.dumps(dict(mode="test",origin="chrome-extension://"+"a"*32+"/",
                           db=str(path),stateRoot=str(root),agent=tls.SCOPE.agent,
                           point=tls.SCOPE.point,profile=tls.SCOPE.profile)))
        incoming=root/f"batch{n}.json"
        incoming.write_text(json.dumps(doc,ensure_ascii=False),encoding="utf-8")
        state=root/f"synthetic-browser-state{n}.json"
        done=subprocess.run(["node",str(tls.REPO/"tools/edge-turnover/test-native-spool-process.mjs"),
                             sys.executable,str(native),str(incoming),str(state)],
                            cwd=tls.REPO,capture_output=True,text=True,timeout=20)
        self.assertEqual(done.returncode,0,done.stdout+done.stderr)
        self.assertEqual(json.loads(done.stdout),dict(spoolPersisted=True,ackLostAfterCommit=True,
                         hostProcessRestart=True,identicalReceipt=True,spoolSettled=True))
        self.assertEqual(tls.rows(path,"SELECT count(*) FROM edge_ingress_receipt"),[(n+1,)])


if __name__=="__main__":
    unittest.main()
