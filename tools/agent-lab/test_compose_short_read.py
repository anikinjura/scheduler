"""Loopback HTTP regression: a truncated response is not a content conflict."""
from contextlib import contextmanager
from http.client import IncompleteRead
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import tempfile
from threading import Thread
import unittest
from urllib.request import ProxyHandler, build_opener

from compose_delivery import ComposeWorker
from compose_rest import ComposeREST, NoRedirect
from receiver import Inbox, delivery_key
from test_compose_profiles import LocalCompose
from test_receiver import NOW, doc


class LoopbackCompose(LocalCompose):
    def __init__(self):
        super().__init__(None)
        self.token = "synthetic-loopback-only"
        self.opener = build_opener(ProxyHandler({}), NoRedirect())
        self.short_reads = []
        self.failure = None

    def _request(self, method, path, query=None, body=None):
        if (method, path) in (("GET", "/tenant/301"), ("POST", "/telemetry/")):
            try:
                return ComposeREST._request(self, method, path, query, body)
            except IncompleteRead:
                self.short_reads.append(method)
                raise
        return super()._request(method, path, query, body)


@contextmanager
def local_server(compose):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            value = LocalCompose._request(compose, "GET", self.path)
            self.reply("GET", value)

        def do_POST(self):
            length = int(self.headers["Content-Length"])
            body = json.loads(self.rfile.read(length))
            # The synthetic server saves the data before producing its response.
            value = LocalCompose._request(compose, "POST", self.path, body=body)
            self.reply("POST", value)

        def reply(self, method, value):
            data = json.dumps({"response": value}).encode()
            length = len(data)
            if compose.failure == ("short", method):
                data = data[:10]
            elif compose.failure == ("invalid", method):
                data = b"not-json"
                length = len(data)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(length))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        compose.base = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            yield
        finally:
            server.shutdown()
            thread.join()


class ShortRead(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "inbox.sqlite"
        self.ticks = NOW
        self.inbox = self.open_inbox()
        self.compose = LoopbackCompose()
        self.first = doc("first")
        self.second = doc("second", device="cam-b")
        self.inbox.insert("agent-a", self.first, NOW)
        self.inbox.insert("agent-a", self.second, NOW + 1)

    def open_inbox(self):
        return Inbox(self.path, now=lambda: self.ticks)

    def stages(self):
        return {r["message_id"]: (r["stage"], r["note"]) for r in self.inbox.rows()}

    def assert_one_post_per_item(self):
        keys = [self.compose._values(r)["edgeDeliveryKey"] for r in self.compose.records.values()]
        self.assertCountEqual(keys, [delivery_key(self.first), delivery_key(self.second)])
        self.assertEqual(self.compose.posts, 2)

    def test_short_get_defers_and_delivers_both_after_restart(self):
        with local_server(self.compose):
            self.compose.failure = ("short", "GET")
            self.assertEqual(ComposeWorker(self.inbox, self.compose).tick(), "pending")
            self.assertEqual(self.compose.short_reads, ["GET"])
            self.assertEqual(self.compose.posts, 0)
            self.assertEqual(self.stages()["first"], ("pending", "READ_UNAVAILABLE"))
            self.compose.failure = None
            self.ticks += 6000
            restarted = ComposeWorker(self.open_inbox(), self.compose)
            self.assertEqual(restarted.tick(), "confirmed")
            self.assertEqual(self.stages()["second"], ("confirmed", None))
            self.assertEqual(restarted.tick(), "confirmed")
            self.assertIsNone(restarted.tick())
            self.assert_one_post_per_item()

    def test_short_post_response_does_not_repeat_write(self):
        with local_server(self.compose):
            self.compose.failure = ("short", "POST")
            self.assertEqual(ComposeWorker(self.inbox, self.compose).tick(), "uncertain")
            self.assertEqual(self.compose.short_reads, ["POST"])
            self.assertEqual(self.compose.posts, 1)
            self.assertEqual(self.stages()["first"], ("uncertain", "POST_OR_READBACK_UNCERTAIN"))
            self.compose.failure = None
            restarted = ComposeWorker(self.open_inbox(), self.compose)
            self.assertEqual(len(restarted.reconcile()), 1)
            self.assertEqual(self.compose.posts, 1)
            self.assertEqual(restarted.tick(), "confirmed")
            self.assertIsNone(restarted.tick())
            self.assert_one_post_per_item()

    def test_complete_invalid_get_response_is_not_a_short_read(self):
        with local_server(self.compose):
            self.compose.failure = ("invalid", "GET")
            self.assertEqual(ComposeWorker(self.inbox, self.compose).tick(), "uncertain")
            self.assertEqual(self.compose.short_reads, [])
            self.assertEqual(self.compose.posts, 0)
            self.compose.failure = None
            self.ticks += 6000
            restarted = ComposeWorker(self.open_inbox(), self.compose)
            self.assertEqual(restarted.tick(), "confirmed")
            self.assertIsNone(restarted.tick())
            self.assertEqual(self.stages()["first"][0], "uncertain")
            self.assertEqual(self.compose.posts, 1)


if __name__ == "__main__":
    unittest.main()
