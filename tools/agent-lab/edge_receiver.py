"""Isolated test Edge diagnostics receiver; uses the established TLS/inbox behavior."""
import argparse
import hmac
import json
import sqlite3
import ssl

from kpi_receiver import KPIInbox, read_lab_token, serve
from scheduler_runner.tasks.edge_capture.contract import load_profile, wire_bytes


class EdgeInbox(KPIInbox):
    application_id=0x45444749
    table="edge_wire_inbox"
    validate_payload=staticmethod(wire_bytes)

    def entity(self,doc):
        return doc["entityKey"]

    def handle(self,authorization,body):
        if hmac.compare_digest(authorization.encode("utf-8"),self.authorization) and self.take_fault("429"):
            return 429,{"code":"LAB_RETRY"}
        status,response=super().handle(authorization,body)
        if status==200 and response.get("receipts") and self.take_fault("partial"):
            response["receipts"]=response["receipts"][:1]
        return status,response


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode",required=True,choices=("test",))
    for arg in ("state-root","inbox","agent","point","token-file","cert","key"):
        parser.add_argument("--"+arg,required=True)
    parser.add_argument("--profile",required=True,action="append")
    parser.add_argument("--fault",choices=("429","partial","after-commit","before-commit"))
    args=parser.parse_args()
    try:
        profiles={}
        for path in args.profile:
            profile=load_profile(path)
            if profile.version in profiles:
                raise ValueError("duplicate_profile")
            profiles[profile.version]=profile
        tls=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(args.cert,args.key)
        rx=EdgeInbox(args.inbox,state_root=args.state_root,agent=args.agent,point=args.point,
                     profiles=profiles,token=read_lab_token(args.token_file),fault=args.fault)
        server=serve(rx,tls_context=tls,route="/edge/ingest")
    except (ValueError,OSError,sqlite3.Error):
        parser.exit(2,"invalid local Edge receiver configuration\n")
    with server:
        print(json.dumps({"url":f"https://127.0.0.1:{server.server_port}/edge/ingest"}),flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__=="__main__":
    main()
