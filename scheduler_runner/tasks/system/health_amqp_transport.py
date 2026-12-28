"""Thin Windows health adapter over the generic AMQP transport.

Health contract validation and the local agent/point/device scope check run
inside the transport validator, so both complete before any broker connection
is opened. The outbox bytes produced by HealthStore are canonical, so
re-canonicalizing the validated observation yields the same wire bytes and
messageId unchanged; no field mapping or Corteza conversion happens here.
"""
from __future__ import annotations

from ...utils.delivery.amqp_transport import AMQPTransport
from . import health_contract as c


class HealthAMQPTransport:
    """Usable Sender transport for windows_health; owns no queue or retry logic."""

    def __init__(self, *, host, port, vhost, exchange, routing_key, user, password,
                 profile, agent, point, device, pika_module=None):
        scope = (agent, point, device)
        if not all(type(v) is str and c.CODE.fullmatch(v) for v in scope):
            raise ValueError("invalid_health_scope")
        self.profile = c.profile(profile)
        self.scope = scope
        self.last_message_id = None
        self.broker = AMQPTransport(host=host, port=port, vhost=vhost, exchange=exchange,
            routing_key=routing_key, user=user, password=password,
            validator=self._validate, pika_module=pika_module)
        self.pika = self.broker.pika

    def _validate(self, observation):
        """Contract then scope, before AMQPTransport opens any connection."""
        message = c.validate(observation, {self.profile["schemaVersion"]: self.profile})
        if (message["agentCode"], message["pickupPointCode"], message["deviceCode"]) != self.scope:
            raise ValueError("out_of_scope_health_message")
        mid = message["messageId"]
        self.last_message_id = mid
        return c.canonical(message), mid

    def check_connection(self):
        self.broker.check_connection()

    def __call__(self, body, *, timeout_ms):
        self.last_message_id = None
        return self.broker(body, timeout_ms=timeout_ms)
