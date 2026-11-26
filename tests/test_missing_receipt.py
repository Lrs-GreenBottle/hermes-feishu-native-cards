"""A successful send without its ID is uncertain, not safe to republish."""
import unittest
from unittest.mock import patch
from test_acceptance import Acceptance as Fixture, a


class MissingReceipt(unittest.IsolatedAsyncioTestCase):
    fixture = Fixture.fixture
    with_state = Fixture.with_state

    async def test_success_without_message_id_cannot_republish(self):
        state, adapter, event, _, req = self.fixture()
        adapter._finalize_send_result = lambda *_: a.SendResult(success=True)
        with patch.object(a, 'card_request', req):
            first = await self.with_state(state, adapter.send, event.source.chat_id, 'first')
            second = await self.with_state(state, adapter.send, event.source.chat_id, 'next')
        self.assertFalse(first.success)
        self.assertFalse(second.success)
        self.assertTrue(state.uncertain_send)
        self.assertEqual(adapter._send_raw_message.await_count, 1)


del Fixture
