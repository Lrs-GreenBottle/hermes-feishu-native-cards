"""Final delivery matrix: rejection, uncertainty, correction, redirect and concurrency."""
import asyncio
import unittest
from unittest.mock import AsyncMock, patch
from test_acceptance import Acceptance as Fixture, a, d
from test_review_fixes import ReviewFixes as NativeFixture


class FinalMatrix(unittest.IsolatedAsyncioTestCase):
    fixture = Fixture.fixture
    native_chunk_transport = NativeFixture.native_chunk_transport

    async def test_uncertain_initial_final_is_not_republished_by_live_turn(self):
        state, adapter, event, _, _ = self.fixture()
        adapter._send_with_retry.side_effect = TimeoutError('accepted remotely, response lost')
        first = await d.send_quoted_answer(state, adapter, event, 'answer', None)
        second = await d.send_quoted_answer(state, adapter, event, 'answer', None)
        self.assertFalse(first.success or second.success)
        self.assertEqual(adapter._send_with_retry.await_count, 1)

    async def test_success_missing_final_receipt_does_not_complete_or_republish(self):
        state, adapter, event, _, _ = self.fixture()
        adapter._send_with_retry.return_value = a.SendResult(True)
        self.assertFalse((await d.send_quoted_answer(state, adapter, event, 'answer', None)).success)
        self.assertFalse((await d.send_quoted_answer(state, adapter, event, 'answer', None)).success)
        self.assertEqual(adapter._send_with_retry.await_count, 1)

    async def test_missing_last_receipt_after_confirmed_heads_remains_uncertain(self):
        state, adapter, event, _, _ = self.fixture()
        self.native_chunk_transport(adapter)
        raw = adapter._feishu_send_with_retry.side_effect
        calls = 0
        async def missing_last(**kw):
            nonlocal calls
            calls += 1
            response = await raw(**kw)
            if calls == 3:
                response.data.message_id = None
            return response
        adapter._feishu_send_with_retry.side_effect = missing_last
        first = await d.send_quoted_answer(state, adapter, event, 'A' * 18000, None)
        self.assertFalse(first.success)
        self.assertFalse((await d.send_quoted_answer(state, adapter, event, 'A' * 18000, None)).success)
        self.assertEqual(calls, 3)

    async def test_cancelled_publish_retains_uncertainty(self):
        state, adapter, event, _, _ = self.fixture()
        adapter._send_with_retry.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await d.send_quoted_answer(state, adapter, event, 'answer', None)
        self.assertFalse((await d.send_quoted_answer(state, adapter, event, 'answer', None)).success)
        self.assertEqual(adapter._send_with_retry.await_count, 1)

    async def test_redirect_releases_old_uncertainty_for_new_obligation(self):
        state, adapter, event, _, _ = self.fixture()
        adapter._send_with_retry.side_effect = [TimeoutError(), a.SendResult(True, 'om_new')]
        self.assertFalse((await d.send_quoted_answer(state, adapter, event, 'old', None)).success)
        event.ledger_message_id = event.reply_anchor_override = 'om_new_request'
        result = await d.send_quoted_answer(state, adapter, event, 'new', None)
        self.assertTrue(result.success)
        self.assertEqual(adapter._send_with_retry.await_args.kwargs['reply_to'], 'om_new_request')

    async def test_correction_skips_confirmed_unchanged_prefix(self):
        state, adapter, event, _, _ = self.fixture()
        messages = self.native_chunk_transport(adapter)
        original = 'A' * 18000
        await d.send_quoted_answer(state, adapter, event, original, None)
        replacement = original[:-1] + 'B'
        async def edit(_self, chat, mid, text, *, finalize=False):
            messages[mid] = text
            return a.SendResult(True, mid)
        with patch.object(a.bundled.FeishuAdapter, 'edit_message', autospec=True, side_effect=edit) as wire:
            self.assertTrue((await d.send_quoted_answer(state, adapter, event, replacement, None)).success)
            self.assertEqual(wire.await_count, 1)
        self.assertEqual(list(messages.values()), d._chunks(adapter, replacement))

    async def test_uncertain_growth_cannot_append_unknown_tail_twice(self):
        state, adapter, event, _, _ = self.fixture()
        self.native_chunk_transport(adapter)
        await d.send_quoted_answer(state, adapter, event, 'short', None)
        adapter._send_with_retry.side_effect = TimeoutError('new tail accepted, reply lost')
        with patch.object(a.bundled.FeishuAdapter, 'edit_message', new_callable=AsyncMock,
                          return_value=a.SendResult(True, 'om_chunk_1')):
            self.assertFalse((await d.send_quoted_answer(state, adapter, event, 'B' * 18000, None)).success)
            calls = adapter._send_with_retry.await_count
            self.assertFalse((await d.send_quoted_answer(state, adapter, event, 'B' * 18000, None)).success)
            self.assertEqual(adapter._send_with_retry.await_count, calls)

    async def test_concurrent_uncertain_final_only_attempts_once(self):
        state, adapter, event, _, _ = self.fixture()
        adapter._send_with_retry.side_effect = TimeoutError()
        results = await asyncio.gather(*(d.send_quoted_answer(state, adapter, event, 'answer', None) for _ in range(5)))
        self.assertTrue(all(not result.success for result in results))
        self.assertEqual(adapter._send_with_retry.await_count, 1)


del Fixture, NativeFixture
