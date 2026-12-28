"""One-message AMQP transport for the existing Sender; broker confirmation only."""
from __future__ import annotations
import hashlib
import json
from .sender import Response


def _pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


def _invalid_constant(value):
    raise ValueError("invalid JSON constant")


def open_loopback_amqp(pika, *, host, port, vhost, user, password, timeout_ms):
    if host != "127.0.0.1" or not 1 <= port <= 65535:
        raise ValueError("AMQP through authenticated loopback tunnel required")
    if not isinstance(timeout_ms, int) or timeout_ms < 1000:
        raise ValueError("invalid delivery timeout")
    timeout = min(timeout_ms / 1000, 10)
    return pika.BlockingConnection(pika.ConnectionParameters(
        host, port, vhost, pika.PlainCredentials(user, password),
        heartbeat=10, socket_timeout=min(5, timeout/2),
        stack_timeout=timeout, blocked_connection_timeout=timeout,
        connection_attempts=1))


class AMQPTransport:
    """Generic broker transport: the caller supplies the validator for its own message type."""

    def __init__(self, *, host, port, vhost, exchange, routing_key, user, password,
                 validator, pika_module=None):
        if host != "127.0.0.1" or not 1 <= port <= 65535:
            raise ValueError("AMQP through authenticated loopback tunnel required")
        if not all(isinstance(v, str) and v for v in (vhost, exchange, routing_key, user, password)):
            raise ValueError("missing AMQP configuration")
        if not callable(validator):
            raise ValueError("explicit message validator required")
        if pika_module is None:
            import pika as pika_module
        self.pika = pika_module
        self.host, self.port, self.vhost = host, port, vhost
        self.exchange, self.routing_key = exchange, routing_key
        self.user, self.password = user, password
        self.validator = validator
        self.last_message_id = None

    def _connection(self, timeout_ms):
        return open_loopback_amqp(self.pika, host=self.host, port=self.port, vhost=self.vhost,
            user=self.user, password=self.password, timeout_ms=timeout_ms)

    def check_connection(self):
        with self._connection(10000):
            pass

    def __call__(self, body, *, timeout_ms):
        self.last_message_id = None
        try:
            batch = json.loads(body.decode("utf-8"), object_pairs_hook=_pairs)
            if type(batch) is not dict or set(batch) != {"messages"} or type(batch["messages"]) is not list or len(batch["messages"]) != 1:
                return Response(400)
            observation = batch["messages"][0]
            if type(observation) is not dict:
                return Response(400)
            # Domain validation always completes before any broker connection is opened.
            payload, mid = self.validator(observation)
            if type(payload) is not bytes or not isinstance(mid, str) or not mid:
                return Response(400)
            prepared = json.loads(payload.decode("utf-8"), object_pairs_hook=_pairs,
                                  parse_constant=_invalid_constant)
            if type(prepared) is not dict or observation.get("messageId") != mid or prepared.get("messageId") != mid:
                return Response(400)
            self.last_message_id = mid
        except (ValueError, TypeError, KeyError, UnicodeError, RecursionError):
            return Response(400)
        try:
            with self._connection(timeout_ms) as conn:
                ch = conn.channel()
                ch.confirm_delivery()
                ch.basic_publish(exchange=self.exchange, routing_key=self.routing_key, body=payload,
                    mandatory=True, properties=self.pika.BasicProperties(
                        user_id=self.user, content_type="application/json", delivery_mode=2,
                        message_id=mid))
        except (self.pika.exceptions.ProbableAuthenticationError,
                self.pika.exceptions.ProbableAccessDeniedError):
            return Response(401)
        except (self.pika.exceptions.AMQPError, OSError):
            # Nack/unroutable/connection loss are not a success or a record rejection.
            raise OSError("broker confirmation unavailable") from None
        receipt = "rabbit-" + hashlib.sha256(payload).hexdigest()
        return Response(200, json.dumps({"receipts":[{"messageId":mid,
            "status":"accepted","receiptId":receipt}]},separators=(",",":")).encode("ascii"))


_LEGACY_EXPORTS = {"CameraAMQPTransport": "...tasks.cameras.camera_amqp_transport"}


def __getattr__(name):
    """Lazy compatibility import for the historical camera adapter path; no eager camera dependency."""
    module = _LEGACY_EXPORTS.get(name)
    if module is None:
        raise AttributeError(name)
    from importlib import import_module
    return getattr(import_module(module, __package__), name)
