"""Camera-scoped AMQP transport; camera validation stays in the camera area."""
from __future__ import annotations
from datetime import datetime, timezone
from ...utils.delivery.amqp_transport import AMQPTransport
from . import camera_contract


def _observed_ms(stamp):
    delta = datetime.fromisoformat(stamp[:-1] + "+00:00") - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000


class CameraAMQPTransport:
    """Pilot API unchanged; the camera validator runs before the broker connects."""

    def __init__(self, *, host, port, vhost, exchange, routing_key, user, password,
                 expected_message=None, assignments=(), not_before_ms=None, pika_module=None):
        if host != "127.0.0.1" or not 1 <= port <= 65535:
            raise ValueError("AMQP through authenticated loopback tunnel required")
        if not all(isinstance(v, str) and v for v in (vhost, exchange, routing_key, user, password)):
            raise ValueError("missing AMQP configuration")
        self.expected = camera_contract.canonical_bytes(expected_message) if expected_message is not None else None
        self.assignments = frozenset(tuple(x) for x in assignments)
        if self.expected is None and (not self.assignments or type(not_before_ms) is not int or not_before_ms <= 0):
            raise ValueError("pilot scope and lower time bound required")
        self.not_before_ms = not_before_ms
        self.last_message_id = None
        self.host, self.port, self.vhost = host, port, vhost
        self.exchange, self.routing_key = exchange, routing_key
        self.user, self.password = user, password
        self.broker = AMQPTransport(host=host, port=port, vhost=vhost, exchange=exchange,
            routing_key=routing_key, user=user, password=password,
            validator=self._validate, pika_module=pika_module)
        self.pika = self.broker.pika

    def _validate(self, wire):
        payload = camera_contract.canonical_bytes(wire)
        if self.expected is not None and payload != self.expected:
            raise ValueError("unexpected message")
        if self.assignments:
            doc = camera_contract.decode_message(wire)
            if tuple(doc[k] for k in camera_contract.SCOPE) not in self.assignments:
                raise ValueError("out-of-scope observation")
            if self.not_before_ms is not None and _observed_ms(doc["observedAt"]) < self.not_before_ms:
                raise ValueError("observation before window")
        mid = wire["messageId"]
        self.last_message_id = mid
        return payload, mid

    def check_connection(self):
        self.broker.check_connection()

    def __call__(self, body, *, timeout_ms):
        self.last_message_id = None
        return self.broker(body, timeout_ms=timeout_ms)
