"""Reuse a verified route within a single native output-boundary invocation."""
import unittest
from unittest.mock import patch
from test_acceptance import Acceptance as Fixture, n
from gateway.stream_consumer import GatewayStreamConsumer


class Routing(unittest.IsolatedAsyncioTestCase):
    fixture = Fixture.fixture

    async def test_final_boundary_resolves_route_once_and_keeps_authoritative_text(self):
        state, adapter, event, _, _ = self.fixture()
        async def send(self, text, *, finalize=False, is_turn_final=False):
            return n.purpose.get()
        cls = type('GatewayStreamConsumer', (), {'_send_or_edit': send})
        consumer = cls()
        consumer.adapter, consumer.chat_id = adapter, event.source.chat_id
        consumer._initial_reply_to_id = event.message_id
        state.final_sources[id(consumer)] = 'authoritative final'
        n._wrap_async(cls, '_send_or_edit', 'stream')
        token = n.turn.set(state)
        try:
            with patch.object(n, '_state_for', wraps=n._state_for) as route:
                scope = await consumer._send_or_edit('tail', finalize=True, is_turn_final=True)
                self.assertEqual(scope.lane, 'final')
                self.assertEqual(scope.final_text, 'authoritative final')
                self.assertEqual(route.call_count, 1)
        finally:
            n.turn.reset(token)

    async def test_native_finish_resolves_route_once(self):
        n.install()
        state, adapter, event, _, _ = self.fixture()
        consumer = GatewayStreamConsumer(adapter, event.source.chat_id, initial_reply_to_id=event.message_id)
        token = n.turn.set(state)
        try:
            with patch.object(n, '_state_for', wraps=n._state_for) as route:
                consumer.finish('final text')
                self.assertEqual(route.call_count, 1)
            self.assertEqual(state.final_sources[id(consumer)], consumer._display_payload('final text'))
        finally:
            n.turn.reset(token)

    async def test_native_drain_resolves_route_once_and_keeps_process_lane(self):
        n.install()
        state, adapter, event, _, _ = self.fixture()
        consumer = GatewayStreamConsumer(adapter, event.source.chat_id, initial_reply_to_id=event.message_id)
        consumer.on_segment_break()
        token = n.turn.set(state)
        parent = n.purpose.set(n.Purpose('stream', id(consumer)))
        try:
            with patch.object(n, '_state_for', wraps=n._state_for) as route:
                tick = consumer._drain_queue()
                self.assertTrue(tick.got_segment_break)
                self.assertEqual(n.purpose.get().lane, 'process')
                self.assertEqual(route.call_count, 1)
        finally:
            n.purpose.reset(parent)
            n.turn.reset(token)


del Fixture
