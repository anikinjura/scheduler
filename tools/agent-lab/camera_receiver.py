"""Camera-specific synthetic receiver; isolated HTTPS and durable inbox only."""
import argparse
import json
import os
from pathlib import Path
import sqlite3
import ssl
import tempfile
from threading import Lock

import delivery  # initialize standalone lab source path
from receiver import Inbox, Receiver, serve
from pipeline_contract import millis
from scheduler_runner.tasks.cameras import camera_contract as contract
from scheduler_runner.tasks.cameras.camera_agent import CAMERA_ROUTE, _token_file
from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore

_APP = 0x4341494E


def private_inbox(path, state_root):
    root, path = KPIStore.validate_location(path, state_root=state_root)
    if root == Path(tempfile.gettempdir()).resolve() or not root.is_relative_to(Path(tempfile.gettempdir()).resolve()):
        raise ValueError("use a dedicated temporary receiver root")
    if path.exists():
        with path.open("rb") as file:
            header = file.read(72)
        if not header.startswith(b"SQLite format 3\x00") or int.from_bytes(header[68:72], "big") != _APP:
            raise ValueError("not a camera inbox")
    else:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
        db = sqlite3.connect(path)
        try:
            db.execute(f"PRAGMA application_id={_APP}")
        finally:
            db.close()
    return Inbox(path)


class LostACK:
    def __init__(self, receiver, enabled):
        self.receiver, self.enabled, self.lock = receiver, enabled, Lock()

    def handle(self, auth, body):
        status, response = self.receiver.handle(auth, body)
        if status == 200 and any(receipt["status"] == "accepted" for receipt in response["receipts"]):
            with self.lock:
                if self.enabled:
                    self.enabled = False
                    return None, None
        return status, response


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("state-root", "inbox", "agent-code", "point-code", "token-file", "cert", "key"):
        parser.add_argument("--"+name, required=True)
    parser.add_argument("--device", required=True, action="append")
    parser.add_argument("--profile", required=True, action="append")
    parser.add_argument("--lose-ack-once", action="store_true")
    args = parser.parse_args()
    try:
        scopes = (args.agent_code, args.point_code, *args.device)
        if not all(contract.CODE.fullmatch(code) for code in scopes):
            raise ValueError
        profiles = {}
        for file in args.profile:
            profile = contract.load_profile(file)
            if profile.schema_version in profiles:
                raise ValueError
            profiles[profile.schema_version] = profile

        def decode(doc):
            contract.validate_message(doc, profiles)
            profile = profiles[doc["schemaVersion"]]
            source = doc if profile == contract.V1 else doc["payload"]
            for field in profile.paths[contract.MEASUREMENTS.index("observedAt")]:
                source = source[field]
            return millis(source)

        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(args.cert, args.key)
        token = _token_file(args.token_file)
        assignments = [(args.agent_code, args.point_code, device, contract.METRIC, "local_archive")
                       for device in args.device]
        receiver = Receiver(private_inbox(args.inbox, args.state_root), {token:args.agent_code},
                            {args.agent_code:(args.point_code, True)}, assignments, decode=decode)
        server = serve(LostACK(receiver, args.lose_ack_once), tls_context=ctx, route=CAMERA_ROUTE)
    except (ValueError, OSError, sqlite3.Error):
        parser.exit(2, "invalid local camera receiver configuration\n")
    with server:
        print(json.dumps({"url": f"https://127.0.0.1:{server.server_port}{CAMERA_ROUTE}"}), flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
