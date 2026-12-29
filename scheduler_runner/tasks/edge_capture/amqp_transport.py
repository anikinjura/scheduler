"""Thin Edge diagnostics adapter over the generic AMQP transport.

Contract validation and the local agent/point scope check run inside the
transport validator, so both complete before any broker connection is opened.
The outbox bytes produced by SummaryStore are canonical, so re-canonicalizing
the validated observation yields the same wire bytes and messageId unchanged;
no field mapping or Corteza conversion happens here.

Only the exact flat v1 profile is trusted: every fixture field maps to one
single payload key (``capture.detected`` -> ``detected``). Nested or rebound
profiles are rejected at construction. The routing key is fixed because the
Edge diagnostic stream has one broker route.
"""
from __future__ import annotations

from . import contract as c
from .outgoing import SummaryStore
from ...utils.delivery.amqp_transport import AMQPTransport
from ...utils.delivery.sender import Policy, Sender

ROUTING_KEY = "edge.capture.daily"
V1_FIELDS = {field: field.removeprefix("capture.") for field in c.FIELDS}


def _trusted_profile(profile):
    """Accept only the exact flat v1 mapping used by the fixture and store."""
    try:
        mapping = c.profile_bytes(profile)
    except (TypeError, ValueError):
        raise ValueError("invalid_edge_profile") from None
    if mapping != c.canonical({"schemaVersion": 1, "fields": V1_FIELDS}):
        raise ValueError("invalid_edge_profile")
    return profile


class EdgeAMQPTransport:
    """Usable Sender transport for edge_capture_diagnostics; no queue or retry logic."""

    def __init__(self, *, host, port, vhost, exchange, user, password,
                 profile, scope: c.Scope, pika_module=None):
        if not isinstance(scope, c.Scope):
            raise ValueError("invalid_edge_scope")
        self.profile = _trusted_profile(profile)
        self.scope = scope
        self.broker = AMQPTransport(host=host, port=port, vhost=vhost, exchange=exchange,
            routing_key=ROUTING_KEY, user=user, password=password,
            validator=self._validate, pika_module=pika_module)

    @property
    def last_message_id(self):
        return self.broker.last_message_id

    def _validate(self, observation):
        """Contract then scope, before AMQPTransport opens any connection."""
        message = c.validate(observation, {self.profile.version: self.profile})
        if (message["agentCode"], message["pickupPointCode"]) != (self.scope.agent, self.scope.point):
            raise ValueError("out_of_scope_edge_message")
        return c.canonical(message), message["messageId"]

    def check_connection(self):
        self.broker.check_connection()

    def __call__(self, body, *, timeout_ms):
        return self.broker(body, timeout_ms=timeout_ms)


def send_due(store, transport, *, now, wait_seconds=300):
    """Explicit test-only catch-up: build due summaries, then one Sender cycle.

    The store scope is checked before ``build_due`` writes anything, and the
    transport's single trusted v1 profile is the only profile used to build.
    Nothing schedules itself; callers drive this one step at a time.
    """
    if not isinstance(store, SummaryStore):
        raise TypeError("summary_store_required")
    if store.agent.mode != "test":
        raise ValueError("edge_test_scope_required")
    if store.scope != transport.scope:
        raise ValueError("out_of_scope_edge_store")
    store.build_due(transport.profile, wait_seconds=wait_seconds, now=now)
    clock_ms = int(now.timestamp() * 1000)
    return Sender(store.queue, transport, lambda: clock_ms,
                  policy=Policy(limit=1)).cycle()
