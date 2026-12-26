"""Native post-answer notices must not enter a closed process card."""
import asyncio
import unittest
from unittest.mock import AsyncMock, patch
from test_acceptance import Acceptance as Fixture, a, n


class PostTurnNotice(unittest.IsolatedAsyncioTestCase):
    fixture = Fixture.fixture
    progress_runner = Fixture.progress_runner

    async def deliver(self, state, adapter, *, allowed=True):
        runner, _ = self.progress_runner(adapter)
        runner._ctx._status_adapter = adapter
        runner._ctx._status_chat_id = state.event.source.chat_id
        scheduled = []
        runner._schedule = lambda coro, _log: scheduled.append(asyncio.create_task(coro))
        token = n.turn.set(state)
        try:
            with patch('gateway.bot_peer_notices.automatic_notices_allowed', return_value=allowed):
                runner._send_status_text('💾 Self-improvement review: fixture memory updated',
                    {'_interim_send': True}, 'background_review_callback scheduling error')
                result = await asyncio.gather(*scheduled)
            self.assertFalse(n.bypass.get())
            return result
        finally:
            n.turn.reset(token)

    async def test_post_turn_notice_uses_native_send_after_all_terminal_outcomes(self):
        n.install()
        for phase in ('completed', 'cancelled', 'error'):
            with self.subTest(phase=phase):
                state, adapter, event, _, _ = self.fixture()
                state.phase = phase
                with patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock,
                                  return_value=a.SendResult(True, 'om_notice')) as wire:
                    result = await self.deliver(state, adapter)
                self.assertTrue(result[0].success)
                wire.assert_awaited_once_with(event.source.chat_id,
                    '💾 Self-improvement review: fixture memory updated', reply_to=None,
                    metadata={'_interim_send': True})
                self.assertFalse(state.blocks)
                self.assertIsNone(state.final_result)
                self.assertIsNone(state.card_id)

    async def test_native_notice_policy_is_not_bypassed(self):
        n.install()
        state, adapter, _, _, _ = self.fixture()
        state.phase = 'completed'
        with patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock) as wire:
            self.assertEqual(await self.deliver(state, adapter, allowed=False), [])
        wire.assert_not_awaited()


del Fixture
