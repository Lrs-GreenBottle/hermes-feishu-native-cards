"""Processing-state card precedes model progress; existing native controls remain authoritative."""
from contextlib import nullcontext
import unittest
from unittest.mock import AsyncMock, patch
from test_acceptance import Acceptance as Fixture, a, c, d
from gateway.platforms.event import ProcessingOutcome


class InitialStatus(unittest.IsolatedAsyncioTestCase):
    fixture = Fixture.fixture
    with_state = Fixture.with_state

    async def asyncSetUp(self):
        self.resolve_status = a.process_display_enabled
        self.state, self.adapter, self.event, self.ops, req = self.fixture()
        self.adapter._media_delivery_scope = lambda source: nullcontext()
        self.adapter.delete_message = AsyncMock(return_value=True)
        for context in (patch.object(a, 'process_display_enabled', return_value=True),
                        patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0),
                        patch.object(a.bundled.FeishuAdapter, 'on_processing_start', new_callable=AsyncMock),
                        patch.object(a.bundled.FeishuAdapter, 'on_processing_complete', new_callable=AsyncMock)):
            context.start()
            self.addCleanup(context.stop)

    async def start(self):
        await self.with_state(self.state, self.adapter.on_processing_start, self.event)

    async def test_status_respects_native_display_resolver(self):
        for thinking in (False, True):
            for interim in (False, True):
                for tool in ('off', 'log', 'all'):
                    cfg = {'display': {'platforms': {'feishu': {
                        'thinking_progress': thinking, 'interim_assistant_messages': interim,
                        'tool_progress': tool}}}}
                    with patch('hermes_cli.config.load_config_readonly', return_value=cfg), patch(
                            'agent.secret_scope.get_secret', return_value=None):
                        self.assertEqual(self.resolve_status(), thinking or interim or tool == 'all')

    async def test_closed_request_does_not_reopen_status_card(self):
        await self.state.finish()
        await self.start()
        self.adapter._send_raw_message.assert_not_awaited()

    async def test_status_is_published_before_any_model_progress(self):
        await self.start()
        self.assertFalse(self.state.blocks)
        self.assertEqual(self.adapter._send_raw_message.await_count, 1)
        card = c.build_card(self.state)
        self.assertEqual(card['config']['summary']['content'], '思考中')
        self.assertTrue(card['body']['elements'][0]['expanded'])
        self.assertTrue(card['config']['streaming_mode'])

    async def test_first_progress_updates_initial_card_without_second_publish(self):
        await self.start()
        first_id = self.state.message_id
        result = await self.with_state(self.state, self.adapter.send, self.event.source.chat_id, 'first actual progress')
        self.assertTrue(result.success)
        self.assertEqual(self.state.message_id, first_id)
        self.assertEqual(self.adapter._send_raw_message.await_count, 1)
        self.assertIn('first actual progress', self.state.last_payload)

    async def test_duplicate_start_does_not_publish_twice(self):
        await self.start()
        await self.start()
        self.assertEqual(self.adapter._send_raw_message.await_count, 1)

    async def test_all_process_surfaces_off_does_not_create_card(self):
        with patch.object(a, 'process_display_enabled', return_value=False):
            await self.start()
        self.adapter._send_raw_message.assert_not_awaited()

    async def test_initial_transport_failure_does_not_break_processing(self):
        with patch.object(a, 'card_request', side_effect=TimeoutError()):
            await self.start()
        self.assertIsNone(self.state.message_id)
        self.assertTrue((await self.with_state(self.state, self.adapter.send,
            self.event.source.chat_id, 'later native content')).success)

    async def test_unknown_initial_publish_is_not_repeated(self):
        self.adapter._send_raw_message.side_effect = TimeoutError()
        await self.start()
        await self.start()
        self.assertTrue(self.state.uncertain_send)
        self.assertEqual(self.adapter._send_raw_message.await_count, 1)

    async def test_no_progress_final_removes_placeholder_and_quotes_separately(self):
        await self.start()
        mid = self.state.message_id
        result = await d.send_quoted_answer(self.state, self.adapter, self.event, 'direct final', None)
        self.assertTrue(result.success)
        self.adapter.delete_message.assert_awaited_once_with(self.event.source.chat_id, mid)
        self.assertIsNone(self.state.message_id)
        self.assertEqual(self.adapter._send_with_retry.await_args.kwargs['reply_to'], self.event.message_id)

    async def test_cancel_without_content_cleans_placeholder(self):
        await self.start()
        await self.with_state(self.state, self.adapter.on_processing_complete, self.event, ProcessingOutcome.CANCELLED)
        self.adapter.delete_message.assert_awaited_once()
        self.assertIsNone(self.state.message_id)
        self.assertEqual(self.state.phase, 'cancelled')


del Fixture
