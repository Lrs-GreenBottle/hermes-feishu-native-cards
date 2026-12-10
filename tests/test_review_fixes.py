"""Positive regressions for the five final-review findings; no network/model calls."""
import json
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from test_acceptance import Acceptance as Fixture, a, d, n
from gateway.platforms.base import SendResult, _reply_anchor_for_event
from gateway.stream_consumer import GatewayStreamConsumer


class ReviewFixes(unittest.IsolatedAsyncioTestCase):
    fixture = Fixture.fixture
    with_state = Fixture.with_state

    def real_ledger(self, adapter):
        adapter.platform = a.bundled.Platform('feishu')
        adapter._final_delivery_adapter = lambda source: adapter
        adapter._record_delivery_obligation = AsyncMock(return_value=None)
        adapter._release_turn_marker = AsyncMock()

    async def test_redirect_final_does_not_reenter_and_quotes_current_request(self):
        state, adapter, event, _, _ = self.fixture()
        self.real_ledger(adapter)
        event.ledger_message_id = 'om_redirect_target'
        event.reply_anchor_override = 'om_redirect_target'
        async def retry(**kw):
            return await adapter.send(**kw)
        adapter._send_with_retry.side_effect = retry
        with patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock,
                          return_value=SendResult(True, 'om_final')) as wire:
            result = await self.with_state(state, adapter.send, event.source.chat_id, 'redirect final', lane='final')
        self.assertTrue(result.success)
        self.assertEqual(adapter._send_with_retry.await_count, 1)
        self.assertEqual(wire.await_args.kwargs['reply_to'], 'om_redirect_target')

    async def test_unowned_native_fallback_also_bypasses_container(self):
        state, adapter, event, _, _ = self.fixture()
        self.real_ledger(adapter)
        event.ledger_message_id = 'om_other'  # no confirmed redirect
        async def retry(**kw):
            return await adapter.send(**kw)
        adapter._send_with_retry.side_effect = retry
        with patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock,
                          return_value=SendResult(True, 'om_fallback')) as wire:
            result = await self.with_state(state, adapter.send, event.source.chat_id, 'other final', lane='final')
        self.assertTrue(result.success)
        self.assertEqual(adapter._send_with_retry.await_count, 1)
        wire.assert_awaited_once()
        self.assertIsNone(state.final_result)

    async def test_thread_parent_routes_process_but_request_selects_final_quote(self):
        n.install()
        state, adapter, event, _, req = self.fixture()
        self.real_ledger(adapter)
        event.source.thread_id = 'omt_topic'
        event.reply_to_message_id = 'om_parent'
        consumer = GatewayStreamConsumer(adapter, event.source.chat_id,
            initial_reply_to_id=_reply_anchor_for_event(event), metadata={'thread_id': 'omt_topic'})
        token = n.turn.set(state)
        try:
            self.assertIs(n._state_for(consumer), state)
            with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
                self.assertTrue(await consumer._send_commentary('native thread progress'))
                result, _ = await adapter.send_final_ledgered(event, '', 'thread answer',
                    {'thread_id': 'omt_topic'}, reply_to='om_parent')
        finally:
            n.turn.reset(token)
        self.assertTrue(result.success)
        self.assertEqual(adapter._send_with_retry.await_args.kwargs['reply_to'], event.message_id)
        self.assertEqual(adapter._send_with_retry.await_args.kwargs['metadata']['thread_id'], 'omt_topic')

    async def test_foreign_thread_is_not_claimed(self):
        state, adapter, event, _, _ = self.fixture()
        event.source.thread_id = 'omt_own'
        consumer = GatewayStreamConsumer(adapter, event.source.chat_id,
            initial_reply_to_id=event.message_id, metadata={'thread_id': 'omt_other'})
        token = n.turn.set(state)
        try:
            self.assertIsNone(n._state_for(consumer))
        finally:
            n.turn.reset(token)

    async def test_thread_consumer_survives_confirmed_redirect(self):
        state, adapter, event, _, _ = self.fixture()
        event.source.thread_id = 'omt_topic'
        event.reply_to_message_id = 'om_parent'
        consumer = GatewayStreamConsumer(adapter, event.source.chat_id,
            initial_reply_to_id='om_parent', metadata={'thread_id': 'omt_topic'})
        event.ledger_message_id = 'om_redirected_request'
        event.reply_anchor_override = 'om_redirected_request'
        token = n.turn.set(state)
        try:
            self.assertIs(n._state_for(consumer), state)
            self.assertEqual(state.request_id, 'om_redirected_request')
        finally:
            n.turn.reset(token)

    async def test_publish_recovery_updates_current_body_before_publish(self):
        state, adapter, event, ops, req = self.fixture()
        seen = []
        async def publish(**kw):
            seen.append(str(ops[-1]))
            return NS(code=0)
        adapter._send_raw_message.side_effect = publish
        adapter._finalize_send_result = lambda *_: SendResult(
            len(seen) > 1, 'om_recovered' if len(seen) > 1 else None)
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            self.assertFalse((await self.with_state(state, adapter.send, event.source.chat_id, 'OLD_A')).success)
            self.assertTrue((await self.with_state(state, adapter.send, event.source.chat_id, 'NEW_B')).success)
        self.assertIn('NEW_B', seen[1])
        self.assertNotIn('OLD_A', seen[1])
        self.assertEqual(sum(m == 'POST' for m, _, _ in ops), 1)

    async def test_empty_delete_false_remains_retryable_without_rewriting_card(self):
        state, adapter, event, ops, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0), \
             patch.object(a.bundled.FeishuAdapter, 'delete_message', new_callable=AsyncMock,
                          side_effect=[False, True]) as delete:
            await self.with_state(state, adapter.send, event.source.chat_id, 'exact final')
            self.assertTrue((await d.send_quoted_answer(state, adapter, event, 'exact final', None)).success)
            self.assertIsNone(state.process_result)
            before = len(ops)
            state.clock = lambda: state.started_at + 100  # a later retry must not change the closed card timer
            self.assertTrue((await state.finish()).success)
            self.assertEqual(len(ops), before)
        self.assertEqual(delete.await_count, 2)

    async def test_unchanged_native_edit_skips_api_and_throttle(self):
        state, adapter, event, ops, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            handle = await self.with_state(state, adapter.send, event.source.chat_id, 'same body')
            count = len(ops)
            with patch.object(a.asyncio, 'sleep', new_callable=AsyncMock) as sleep:
                for _ in range(20):
                    result = await self.with_state(state, adapter.edit_message, event.source.chat_id,
                                                   handle.message_id, 'same body')
                    self.assertTrue(result.success)
                sleep.assert_not_awaited()
        self.assertEqual(len(ops), count)

    async def test_changed_native_edit_still_updates(self):
        state, adapter, event, ops, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            handle = await self.with_state(state, adapter.send, event.source.chat_id, 'before')
            await self.with_state(state, adapter.edit_message, event.source.chat_id, handle.message_id, 'after')
        self.assertIn('after', str(ops[-1]))

    def native_chunk_transport(self, adapter):
        """Exercise the real bundled splitter and per-chunk SDK receipt finalizer."""
        messages = {}
        adapter._client = object()
        del adapter._finalize_send_result  # remove the fixture's single-ID stub
        async def raw(**kw):
            mid = 'om_chunk_' + str(len(messages) + 1)
            messages[mid] = json.loads(kw['payload'])['text']
            return NS(code=0, success=lambda: True, data=NS(message_id=mid))
        adapter._feishu_send_with_retry = AsyncMock(side_effect=raw)
        async def retry(**kw):
            return await adapter.send(**kw)
        adapter._send_with_retry.side_effect = retry
        return messages

    async def test_long_correction_shrinks_all_chunks_and_removes_old_head(self):
        state, adapter, event, _, _ = self.fixture()
        messages = self.native_chunk_transport(adapter)
        self.assertTrue((await d.send_quoted_answer(state, adapter, event, 'A' * 18000, None)).success)
        self.assertEqual(len(state.final_chunks), 3)
        async def edit(_self, chat, mid, text, *, finalize=False):
            messages[mid] = text
            return SendResult(True, mid)
        async def delete(_self, chat, mid):
            del messages[mid]
            return True
        with patch.object(a.bundled.FeishuAdapter, 'edit_message', edit), \
             patch.object(a.bundled.FeishuAdapter, 'delete_message', delete):
            result = await d.send_quoted_answer(state, adapter, event, 'corrected short answer', None)
        self.assertTrue(result.success)
        self.assertEqual(messages, {'om_chunk_1': 'corrected short answer'})
        self.assertEqual(state.final_content, 'corrected short answer')

    async def test_long_correction_grows_and_keeps_all_chunk_receipts(self):
        state, adapter, event, _, _ = self.fixture()
        messages = self.native_chunk_transport(adapter)
        await d.send_quoted_answer(state, adapter, event, 'first', None)
        async def edit(_self, chat, mid, text, *, finalize=False):
            messages[mid] = text
            return SendResult(True, mid)
        content = 'B' * 26000
        with patch.object(a.bundled.FeishuAdapter, 'edit_message', edit):
            result = await d.send_quoted_answer(state, adapter, event, content, None)
        self.assertTrue(result.success)
        self.assertEqual(list(messages.values()), d._chunks(adapter, content))
        self.assertEqual(state.final_chunks, list(messages))
        self.assertEqual(result.continuation_message_ids, tuple(state.final_chunks[:-1]))

    async def test_unknown_split_receipts_never_claim_corrected_success(self):
        state, adapter, event, _, _ = self.fixture()
        await d.send_quoted_answer(state, adapter, event, 'A' * 18000, None)
        self.assertIsNone(state.final_chunks)
        result = await d.send_quoted_answer(state, adapter, event, 'correction', None)
        self.assertFalse(result.success)
        self.assertEqual(state.final_content, 'A' * 18000)
        self.assertFalse((await d.send_quoted_answer(state, adapter, event, 'correction', None)).success)
        self.assertEqual(adapter._send_with_retry.await_count, 1)

    async def test_failed_trailing_chunk_delete_does_not_cache_whole_correction(self):
        state, adapter, event, _, _ = self.fixture()
        messages = self.native_chunk_transport(adapter)
        original = 'A' * 18000
        await d.send_quoted_answer(state, adapter, event, original, None)
        async def edit(_self, chat, mid, text, *, finalize=False):
            messages[mid] = text
            return SendResult(True, mid)
        with patch.object(a.bundled.FeishuAdapter, 'edit_message', edit), \
             patch.object(a.bundled.FeishuAdapter, 'delete_message', new_callable=AsyncMock,
                          side_effect=[False, True, True]):
            result = await d.send_quoted_answer(state, adapter, event, 'short', None)
            self.assertFalse(result.success)
            self.assertEqual(state.final_content, original)
            self.assertTrue((await d.send_quoted_answer(state, adapter, event, 'short', None)).success)
        self.assertEqual(state.final_chunks, ['om_chunk_1'])

    async def test_redirect_does_not_edit_previous_requests_quoted_answer(self):
        state, adapter, event, _, _ = self.fixture()
        await d.send_quoted_answer(state, adapter, event, 'same answer', None)
        event.ledger_message_id = 'om_new_request'
        event.reply_anchor_override = 'om_new_request'
        result = await d.send_quoted_answer(state, adapter, event, 'same answer', None)
        self.assertTrue(result.success)
        self.assertEqual(adapter._send_with_retry.await_count, 2)
        self.assertEqual(adapter._send_with_retry.await_args.kwargs['reply_to'], 'om_new_request')

    async def test_partial_initial_delivery_resumes_without_duplicate_head(self):
        state, adapter, event, _, _ = self.fixture()
        messages = self.native_chunk_transport(adapter)
        original_raw = adapter._feishu_send_with_retry.side_effect
        attempts = 0
        async def fail_second(**kw):
            nonlocal attempts
            attempts += 1
            if attempts == 2:
                return NS(code=230000, success=lambda: False, msg='fixture rejection')
            return await original_raw(**kw)
        adapter._feishu_send_with_retry.side_effect = fail_second
        content = 'A' * 18000
        first = await d.send_quoted_answer(state, adapter, event, content, None)
        self.assertFalse(first.success)
        self.assertEqual(state.final_chunks, ['om_chunk_1'])
        async def edit(_self, chat, mid, text, *, finalize=False):
            messages[mid] = text
            return SendResult(True, mid)
        with patch.object(a.bundled.FeishuAdapter, 'edit_message', edit):
            result = await d.send_quoted_answer(state, adapter, event, content, None)
        self.assertTrue(result.success)
        self.assertEqual(len(messages), 3)
        self.assertEqual(list(messages.values()), d._chunks(adapter, content))

    async def test_partial_correction_failure_invalidates_old_whole_receipt(self):
        state, adapter, event, _, _ = self.fixture()
        messages = self.native_chunk_transport(adapter)
        await d.send_quoted_answer(state, adapter, event, 'A' * 18000, None)
        calls = 0
        async def edit(_self, chat, mid, text, *, finalize=False):
            nonlocal calls
            calls += 1
            if calls == 2:
                return SendResult(False, error='fixture edit rejected')
            messages[mid] = text
            return SendResult(True, mid)
        content = 'B' * 18000
        with patch.object(a.bundled.FeishuAdapter, 'edit_message', edit):
            self.assertFalse((await d.send_quoted_answer(state, adapter, event, content, None)).success)
            self.assertIsNone(state.final_result)
            self.assertTrue((await d.send_quoted_answer(state, adapter, event, content, None)).success)
        self.assertEqual(list(messages.values()), d._chunks(adapter, content))


del Fixture
