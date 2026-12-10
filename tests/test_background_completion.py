from contextlib import nullcontext
from importlib.util import find_spec
import json
from types import SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock, patch

import test_acceptance as fixtures
from test_acceptance import a, n
from gateway.platforms.base import SendResult


class BackgroundCompletion(unittest.IsolatedAsyncioTestCase):
    @unittest.skipUnless(find_spec('gateway.session_producer_lifecycle'),
                         'requires durable producer turns')
    async def test_tools_enter_card_and_answer_is_delivered_separately(self):
        from gateway import session_ingress, session_producer_lifecycle
        from gateway.session_envelope import restore_native

        n.install()
        _, adapter, opener, _, request = fixtures.Acceptance.fixture(self)
        route = 'agent:main:feishu:dm:oc_fixture'
        identity = json.dumps(['completion', 'proc_fixture', 1.0])
        payload = {'text': 'Background process finished', 'native_text_v1': {
            'source': {**opener.source.to_dict(), 'is_bot': False}, 'route': route,
            'timestamp': opener.timestamp.isoformat(), 'event': {'message_id': identity},
            'automation': {'identity': identity, 'owner': 'fixture_owner'}}}
        row = {'admission_id': 'fixture_admission', 'payload': payload}
        event = restore_native(payload)
        authority = NS(runner=NS(_adapter_for_source=lambda source: adapter))
        adapter.gateway_runner = NS(_session_key_for_source=lambda source: route)
        adapter._media_delivery_scope = lambda source: nullcontext()
        adapter._start_typing_refresh = lambda *args: None
        answer = SendResult(success=True, message_id='om_native_answer')

        with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0), \
             patch.object(a, 'process_display_enabled', return_value=True), \
             patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock) as plain, \
             patch.object(a.bundled.FeishuAdapter, 'send_final_ledgered',
                          new=AsyncMock(return_value=(answer, adapter))) as final:
            async with session_ingress.producer_turn(authority, row, event, {}):
                state = n.turn.get()
                self.assertIsNotNone(state)
                controller, transport = fixtures.Acceptance.progress_runner(self, adapter)
                tools = ['📝 skill_manage...', '🔎 Searching files', '📝 skill_manage...', '⚙️ fact_store...']
                for text in tools:
                    await controller._send_progress_text(transport, text)
                self.assertEqual([block['text'] for block in state.blocks.values()], tools)
                plain.assert_not_awaited()
            self.assertIsNone(n.turn.get())
            result, _ = await adapter.send_final_ledgered(event, route, 'Done', None, reply_to=None)
            self.assertEqual(result, answer)
            final.assert_awaited_once_with(event, route, 'Done', None, reply_to=None, is_ephemeral_response=False)
            await session_producer_lifecycle.close_settled_turn(authority, row['admission_id'])
            self.assertEqual(state.phase, 'completed')
            self.assertTrue(state.stream_closed)
            adapter._send_raw_message.assert_awaited_once()
