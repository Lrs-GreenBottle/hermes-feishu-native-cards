"""Native outgoing classification, late commentary and real background-review release."""
import asyncio
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch
from test_acceptance import Acceptance as Fixture, a, n
from gateway.run_turn_runner import TurnRunner


class MessageRoutes(unittest.IsolatedAsyncioTestCase):
    fixture = Fixture.fixture
    with_state = Fixture.with_state
    progress_runner = Fixture.progress_runner

    async def status(self, state, adapter, metadata):
        runner, _ = self.progress_runner(adapter)
        runner._ctx._status_adapter = adapter
        runner._ctx._status_chat_id = state.event.source.chat_id
        tasks = []
        runner._schedule = lambda coro, _: tasks.append(asyncio.create_task(coro))
        token = n.turn.set(state)
        try:
            with patch('gateway.bot_peer_notices.automatic_notices_allowed', return_value=True):
                runner._send_status_text('fixture text', metadata, 'fixture call site')
                return await asyncio.gather(*tasks)
        finally:
            n.turn.reset(token)

    async def test_recall_lifecycle_status_uses_process_card(self):
        n.install()
        from gateway import run
        state, adapter, event, _, req = self.fixture()
        recall = '🧠 Holographic — recalled 2 memories'
        with patch.object(a, 'card_request', req), patch.object(
                adapter, 'send_or_update_status', create=True, new_callable=AsyncMock) as native:
            result = await self.with_state(state, run._send_or_update_status_coro,
                adapter, event.source.chat_id, 'session:run:1:lifecycle', recall, None)
            self.assertTrue(result.success)
            self.assertEqual([b['text'] for b in state.blocks.values()], [recall])
            native.assert_not_awaited()
            await self.with_state(state, run._send_or_update_status_coro,
                adapter, event.source.chat_id, 'session:run:1:lifecycle', 'Provider warning', None)
            native.assert_awaited_once()

    async def test_independent_notice_is_native_even_before_card_closes(self):
        n.install()
        state, adapter, _, _, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a.bundled.FeishuAdapter, 'send',
                new_callable=AsyncMock, return_value=a.SendResult(True, 'om_notice')) as native:
            result = await self.status(state, adapter, {'_interim_send': True})
        self.assertTrue(result[0].success)
        native.assert_awaited_once()
        self.assertFalse(state.blocks)

    async def test_late_interim_commentary_is_not_promoted_to_independent_notice(self):
        n.install()
        for phase in ('completed', 'cancelled', 'error'):
            state, adapter, _, _, _ = self.fixture()
            state.phase = phase
            with patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock) as native:
                result = await self.status(state, adapter, {'thread_id': 'omt_fixture'})
            self.assertFalse(result[0].success)
            native.assert_not_awaited()

    async def test_native_review_callback_is_held_then_delivered_after_final(self):
        n.install()
        state, adapter, event, _, _ = self.fixture()
        runner = TurnRunner.__new__(TurnRunner)
        runner._ctx = NS(source=event.source, _status_adapter=adapter,
            _status_chat_id=event.source.chat_id, _status_thread_metadata=None,
            _run_still_current=lambda: True)
        tasks = []
        runner._schedule = lambda coro, _: tasks.append(asyncio.create_task(coro))
        token = n.turn.set(state)
        try:
            with patch('gateway.bot_peer_notices.automatic_notices_allowed', return_value=True), patch.object(
                    a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock,
                    return_value=a.SendResult(True, 'om_review')) as native:
                send, release = runner._make_bg_review_callbacks()
                send('💾 Self-improvement review: synthetic skill updated')
                self.assertFalse(tasks)
                state.phase = 'completed'
                release()
                results = await asyncio.gather(*tasks)
                self.assertTrue(results[0].success)
                native.assert_awaited_once()
        finally:
            n.turn.reset(token)

    async def test_unknown_purpose_is_not_treated_as_process(self):
        state, adapter, event, _, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a.bundled.FeishuAdapter, 'send',
                new_callable=AsyncMock, return_value=a.SendResult(True, 'om_other')) as native:
            result = await self.with_state(state, adapter.send, event.source.chat_id, 'other', lane='unclassified')
        self.assertTrue(result.success)
        native.assert_awaited_once()
        self.assertFalse(state.blocks)

    async def test_unknown_edit_purpose_cannot_modify_or_leak_virtual_handle(self):
        state, adapter, event, _, req = self.fixture()
        with patch.object(a, 'card_request', req):
            original = await self.with_state(state, adapter.send, event.source.chat_id, 'original')
            with patch.object(a.bundled.FeishuAdapter, 'edit_message', new_callable=AsyncMock) as native:
                result = await self.with_state(state, adapter.edit_message, event.source.chat_id,
                    original.message_id, 'wrong content', lane='unclassified')
        self.assertFalse(result.success)
        native.assert_not_awaited()
        self.assertEqual(state.blocks[original.message_id]['text'], 'original')

    async def test_native_review_generation_guard_is_preserved(self):
        n.install()
        state, adapter, event, _, _ = self.fixture()
        runner = TurnRunner.__new__(TurnRunner)
        runner._ctx = NS(source=event.source, _status_adapter=adapter,
            _status_chat_id=event.source.chat_id, _status_thread_metadata=None,
            _run_still_current=lambda: False)
        runner._schedule = AsyncMock()
        token = n.turn.set(state)
        try:
            send, release = runner._make_bg_review_callbacks()
            send('outdated review')
            release()
            runner._schedule.assert_not_called()
        finally:
            n.turn.reset(token)

    async def test_unclassified_native_send_is_not_blocked_by_process_phase(self):
        for phase in ('running', 'completed', 'cancelled', 'error'):
            state, adapter, event, _, _ = self.fixture()
            state.phase = phase
            token = n.turn.set(state)
            try:
                with patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock,
                        return_value=a.SendResult(True, 'om_native')) as native:
                    result = await adapter.send(event.source.chat_id, 'native independent message')
                self.assertTrue(result.success)
                native.assert_awaited_once()
            finally:
                n.turn.reset(token)


del Fixture
