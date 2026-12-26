"""Audit regressions use the REAL ledger bracket, never a fake result shape."""
import asyncio
import unittest
from unittest.mock import AsyncMock, patch
from test_acceptance import Acceptance as _Fixture, a, c, d, n
from gateway.platforms.base import SendResult
from gateway.platforms.event import ProcessingOutcome
from gateway.stream_consumer import GatewayStreamConsumer


class Audit(unittest.IsolatedAsyncioTestCase):
    fixture = _Fixture.fixture
    with_state = _Fixture.with_state

    def real_ledger(self, adapter):
        adapter._final_delivery_adapter = lambda source: adapter
        adapter._record_delivery_obligation = AsyncMock(return_value='obligation_fixture')
        adapter._finalize_delivery_obligation = AsyncMock()
        adapter._release_turn_marker = AsyncMock()

    async def test_native_send_unpacks_real_ledger_pair(self):
        state, adapter, event, _, _ = self.fixture()
        self.real_ledger(adapter)
        result = await self.with_state(state, adapter.send, event.source.chat_id, 'native final', lane='final')
        self.assertIsInstance(result, SendResult)
        self.assertTrue(result.success)
        self.assertEqual(result.message_id, 'om_answer_fixture')
        adapter._record_delivery_obligation.assert_awaited_once()
        adapter._finalize_delivery_obligation.assert_awaited_once()

    async def test_native_consumer_final_uses_real_ledger_contract(self):
        n.install()
        state, adapter, event, _, req = self.fixture()
        self.real_ledger(adapter)
        consumer = GatewayStreamConsumer(adapter, event.source.chat_id)
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
                consumer.on_commentary('actual native public fixture')
                consumer.on_delta('native final tokens')
                consumer.finish('completed native final')
                await asyncio.wait_for(consumer.run(), timeout=3)
                self.assertTrue(consumer.final_content_delivered)
                self.assertTrue(consumer.delivered_final_matches('completed native final'))
        finally:
            n.turn.reset(token)
        self.assertEqual(adapter._send_with_retry.await_count, 1)

    async def test_replacement_final_adapter_does_not_rebind_process_owner(self):
        state, origin, event, _, _ = self.fixture()
        _, replacement, _, _, _ = self.fixture()
        sent = await d.send_quoted_answer(state, replacement, event, 'final on replacement', None)
        self.assertTrue(sent.success)
        self.assertIs(state.adapter, origin)
        replacement._send_with_retry.assert_awaited_once()
        with patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock) as native:
            late = await self.with_state(state, origin.send, event.source.chat_id, 'late progress')
            self.assertFalse(late.success)
            native.assert_not_awaited()

    async def test_actual_terminal_outcome_corrects_completed_card(self):
        for outcome, phase in ((ProcessingOutcome.CANCELLED, 'cancelled'), (ProcessingOutcome.FAILURE, 'error')):
            with self.subTest(outcome=outcome):
                state, adapter, event, _, req = self.fixture()
                with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0), \
                     patch.object(a.bundled.FeishuAdapter, 'on_processing_complete', new_callable=AsyncMock):
                    await self.with_state(state, adapter.send, event.source.chat_id, 'native progress')
                    await d.send_quoted_answer(state, adapter, event, 'native termination notice', None)
                    await self.with_state(state, adapter.on_processing_complete, event, outcome)
                self.assertEqual(state.phase, phase)
                self.assertIn('已停止' if phase == 'cancelled' else '执行出错', c.build_card(state)['config']['summary']['content'])
                self.assertEqual(adapter._send_with_retry.await_count, 1)

    async def test_invalid_anchor_does_not_release_marker(self):
        state, adapter, event, _, _ = self.fixture()
        event.message_id = ''
        release = AsyncMock()
        result = await d.send_quoted_answer(state, adapter, event, 'no target', None, release_turn_marker=release)
        self.assertFalse(result.success)
        release.assert_not_awaited()

    async def test_closed_native_delete_updates_same_card(self):
        state, adapter, event, ops, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            first = await self.with_state(state, adapter.send, event.source.chat_id, 'remove this native message')
            await self.with_state(state, adapter.send, event.source.chat_id, 'keep this native message')
            await state.finish()
            previous = len(ops)
            result = await self.with_state(state, adapter.delete_message, event.source.chat_id, first.message_id)
        self.assertTrue(result)
        self.assertGreater(len(ops), previous)
        self.assertNotIn('remove this native message', str(ops[-1]))
        self.assertIn('keep this native message', str(ops[-1]))

    async def test_dead_state_fields_are_absent(self):
        state, adapter, event, _, req = self.fixture()
        self.assertNotIn('final_attempted', state.__dataclass_fields__)
        with patch.object(a, 'card_request', req):
            await self.with_state(state, adapter.send, event.source.chat_id, 'native body')
        block = next(iter(state.blocks.values()))
        self.assertNotIn('owner', block)
        self.assertNotIn('lane', block)


    async def test_commentary_boundary_preserves_previous_text_and_commentary(self):
        for size in (30, 9000):
            with self.subTest(size=size):
                n.install()
                state, adapter, event, _, req = self.fixture()
                adapter.MAX_MESSAGE_LENGTH = 8000
                self.real_ledger(adapter)
                consumer = GatewayStreamConsumer(adapter, event.source.chat_id)
                token = n.turn.set(state)
                try:
                    with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
                        consumer.on_delta('A' * size)
                        consumer.on_commentary('COMPLETE_PUBLIC_B')
                        consumer.finish('COMPLETE_FINAL_C')
                        await asyncio.wait_for(consumer.run(), timeout=3)
                finally:
                    n.turn.reset(token)
                texts = [b['text'] for b in state.blocks.values() if b['active']]
                self.assertEqual(sum(text.count('A') for text in texts), size)
                self.assertTrue(any('COMPLETE_PUBLIC_B' in text for text in texts))
                self.assertFalse(any('COMPLETE_FINAL_C' in text for text in texts))

    async def test_bare_finish_defers_final_chunks_to_gateway(self):
        n.install()
        state, adapter, event, _, req = self.fixture()
        adapter.MAX_MESSAGE_LENGTH = 8000
        self.real_ledger(adapter)
        consumer = GatewayStreamConsumer(adapter, event.source.chat_id)
        text = 'ONLY_COMPLETE_GATEWAY_FINAL ' * 700
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
                consumer.on_delta(text)
                consumer.finish()
                await asyncio.wait_for(consumer.run(), timeout=3)
                self.assertIsNone(state.final_result)
                self.assertFalse(consumer.final_content_delivered)
                self.assertFalse(consumer.final_response_sent)
                adapter._send_with_retry.assert_not_awaited()
                result, _ = await adapter.send_final_ledgered(event, '', text, None, reply_to=None)
        finally:
            n.turn.reset(token)
        self.assertTrue(result.success)
        adapter._send_with_retry.assert_awaited_once()
        self.assertEqual(adapter._send_with_retry.call_args.kwargs['content'], text)

    async def test_process_visibility_and_final_receipt_are_not_conflated(self):
        n.install()
        state, adapter, event, _, req = self.fixture()
        consumer = GatewayStreamConsumer(adapter, event.source.chat_id)
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req):
                self.assertTrue(await consumer._send_commentary('real process fixture'))
            self.assertTrue(consumer.has_delivered_text('real process fixture'))
            self.assertFalse(consumer.has_durably_delivered_text('real process fixture'))
            self.assertFalse(consumer.delivered_final_matches('real process fixture'))
        finally:
            n.turn.reset(token)

    async def test_recursive_followup_has_own_card_final_and_quote(self):
        from contextlib import nullcontext
        from types import SimpleNamespace as NS
        from gateway.platforms.event import MessageEvent
        from gateway.run_turn_followup_ack import _run_followup_processing_hook
        root, adapter, first, _, req = self.fixture()
        first._feishu_claim_card = root
        adapter.platform = first.source.platform
        second = MessageEvent(text='second queued request', source=first.source, message_id='om_followup_second')
        adapter.gateway_runner = NS(_session_key_for_source=lambda source: 'followup_session')
        adapter._media_delivery_scope = lambda source: nullcontext()

        self.real_ledger(adapter)
        adapter._send_with_retry.side_effect = [SendResult(success=True, message_id='om_first_answer'),
                                               SendResult(success=True, message_id='om_second_answer')]
        responses = iter(('om_first_card', 'om_second_card'))
        adapter._finalize_send_result = lambda *_: SendResult(success=True, message_id=next(responses))
        token = n.turn.set(root)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0), \
                 patch('gateway.platforms.base.sender_may_see_activity', return_value=True), \
                 patch.object(a, 'diagnostic_wake_muted', return_value=False), \
                 patch.object(a.bundled.FeishuAdapter, 'on_processing_start', new_callable=AsyncMock), \
                 patch.object(a.bundled.FeishuAdapter, 'on_processing_complete', new_callable=AsyncMock):
                await self.with_state(root, adapter.send, first.source.chat_id, 'first native progress')
                # The actual native queued-first path synthesizes a different event
                # whose ledger id (not Python object identity) identifies the request.
                synthetic_first = MessageEvent(text='', source=first.source, ledger_message_id=first.message_id)
                result, _ = await adapter.send_final_ledgered(synthetic_first, 'first_session',
                    'first answer', None, reply_to=first.message_id)
                self.assertTrue(result.success)
                self.assertEqual(root.final_content, 'first answer')
                await _run_followup_processing_hook(adapter, second, 'on_processing_start')
                followup = n.turn.get()
                self.assertIsNot(followup, root)
                self.assertIs(followup.event, second)
                self.assertEqual(followup.session_key, 'followup_session')
                await self.with_state(followup, adapter.send, second.source.chat_id, 'second native progress')
                self.assertNotEqual(followup.message_id, root.message_id)
                await _run_followup_processing_hook(adapter, second, 'on_processing_complete', ProcessingOutcome.SUCCESS)
                # Core hands the terminal chain reply back through the opener event.
                first.ledger_message_id = second.message_id
                result, _ = await adapter.send_final_ledgered(first, 'first_session', 'second answer', None,
                                                            reply_to=first.message_id)
                self.assertTrue(result.success)
                self.assertEqual(root.final_content, 'first answer')
                self.assertEqual(followup.final_content, 'second answer')
                self.assertEqual(adapter._send_with_retry.call_args.kwargs['reply_to'], second.message_id)
                self.assertEqual(adapter._send_with_retry.await_count, 2)
        finally:
            n.turn.reset(token)

    async def test_recursive_followup_closes_interrupted_parent(self):
        from contextlib import nullcontext
        from types import SimpleNamespace as NS
        from gateway.platforms.event import MessageEvent
        root, adapter, first, _, req = self.fixture()
        second = MessageEvent(text='queued followup', source=first.source, message_id='om_next')
        adapter.gateway_runner = NS(_session_key_for_source=lambda source: 'next_session')
        adapter._media_delivery_scope = lambda source: nullcontext()
        token = n.turn.set(root)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'diagnostic_wake_muted', return_value=False), \
                 patch.object(a.bundled.FeishuAdapter, 'on_processing_start', new_callable=AsyncMock):
                await adapter.on_processing_start(second)
                self.assertEqual(root.phase, 'cancelled')
                self.assertIs(n.turn.get().event, second)
        finally:
            n.turn.reset(token)

    async def test_native_waiter_does_not_edit_the_openers_reply_for_a_followup(self):
        from types import SimpleNamespace
        from gateway import session_ingress
        from gateway.platforms.base import _reply_anchor_for_event
        from gateway.platforms.event import MessageEvent
        from gateway.run_turn import GatewayTurnMixin

        root, adapter, opener, _, _ = self.fixture()
        opener._feishu_claim_card = root
        self.real_ledger(adapter)
        adapter._send_with_retry.side_effect = [
            SendResult(success=True, message_id='om_first_answer'),
            SendResult(success=True, message_id='om_followup_answer'),
        ]
        await d.send_quoted_answer(root, adapter, opener, 'first answer', None)
        executed = MessageEvent(text=opener.text, source=opener.source, message_id=opener.message_id)
        pending = MessageEvent(text='followup', source=opener.source, message_id='om_followup')
        followup = a.NativeTurnCard(adapter, pending, footer={'status': False})

        async def native_handler(self, event, source, _quick_key, run_generation):
            event.ledger_message_id = pending.message_id
            n.turn.set(followup)
            return 'followup answer'

        with patch.object(GatewayTurnMixin, '_handle_message_with_agent', native_handler):
            n.install()
            token = n.turn.set(root)
            try:
                answer = await GatewayTurnMixin()._handle_message_with_agent(executed, opener.source, 'session', 1)
                await session_ingress._hand_over_turn_marker(
                    SimpleNamespace(marker_adopters={'row': opener}), 'row', executed)
            finally:
                n.turn.reset(token)
        with patch.object(adapter, 'edit_message', new_callable=AsyncMock) as edit:
            result, _ = await adapter.send_final_ledgered(opener, 'session', answer, None,
                                                          reply_to=_reply_anchor_for_event(opener))
            edit.assert_not_awaited()
        self.assertEqual(root.final_content, 'first answer')
        self.assertEqual(followup.final_content, 'followup answer')
        self.assertEqual(opener.ledger_message_id, pending.message_id)
        self.assertEqual(result.message_id, 'om_followup_answer')
        self.assertEqual(adapter._send_with_retry.call_args.kwargs['reply_to'], pending.message_id)

    async def test_native_empty_card_delete_failure_can_retry(self):
        state, adapter, event, _, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0), \
             patch.object(a.bundled.FeishuAdapter, 'delete_message', new_callable=AsyncMock, side_effect=[False, True]) as delete:
            first = await self.with_state(state, adapter.send, event.source.chat_id, 'native removable')
            await state.finish()
            self.assertFalse(await self.with_state(state, adapter.delete_message, event.source.chat_id, first.message_id))
            self.assertTrue(state.blocks[first.message_id]['active'])
            self.assertTrue(await self.with_state(state, adapter.delete_message, event.source.chat_id, first.message_id))
            self.assertFalse(state.blocks[first.message_id]['active'])
        self.assertEqual(delete.await_count, 2)


    async def test_duplicate_start_identity_reuses_current_state(self):
        from gateway.platforms.event import MessageEvent
        root, adapter, first, _, _ = self.fixture()
        duplicate = MessageEvent(text=first.text, source=first.source, message_id=first.message_id)
        token = n.turn.set(root)
        try:
            with patch.object(a.bundled.FeishuAdapter, 'on_processing_start', new_callable=AsyncMock), \
                 patch.object(a.bundled.FeishuAdapter, 'on_processing_complete', new_callable=AsyncMock):
                await adapter.on_processing_start(duplicate)
                self.assertIs(n.turn.get(), root)
                self.assertEqual(root.phase, 'running')
                await adapter.on_processing_complete(duplicate, ProcessingOutcome.FAILURE)
                self.assertEqual(root.phase, 'error')
        finally:
            n.turn.reset(token)

    async def test_unowned_terminal_ledger_does_not_edit_original_answer(self):
        state, adapter, event, _, _ = self.fixture()
        await d.send_quoted_answer(state, adapter, event, 'first final', None)
        event.ledger_message_id = 'om_different_request'
        token = n.turn.set(state)
        try:
            expected = (SendResult(success=True, message_id='om_native_fallback'), adapter)
            with patch.object(a.bundled.FeishuAdapter, 'send_final_ledgered', new_callable=AsyncMock,
                              return_value=expected) as native:
                result = await adapter.send_final_ledgered(event, '', 'other final', None, reply_to=None)
            self.assertIs(result, expected)
            native.assert_awaited_once()
            self.assertEqual(state.final_content, 'first final')
        finally:
            n.turn.reset(token)

    async def test_unresolved_followup_does_not_reuse_old_owner(self):
        from types import SimpleNamespace as NS
        from gateway.platforms.event import MessageEvent
        root, adapter, first, _, _ = self.fixture()
        second = MessageEvent(text='followup', source=first.source, message_id='om_unresolved_followup')
        def fail(_source):
            raise RuntimeError('fixture missing route')
        adapter.gateway_runner = NS(_session_key_for_source=fail)
        token = n.turn.set(root)
        try:
            with patch.object(a.bundled.FeishuAdapter, 'on_processing_start', new_callable=AsyncMock):
                await adapter.on_processing_start(second)
            self.assertIsNone(n.turn.get())
            self.assertEqual(root.phase, 'cancelled')
        finally:
            n.turn.reset(token)

    async def test_redundant_private_wrappers_and_dummy_argument_removed(self):
        import inspect
        n.install()
        for name in ('has_delivered_text', '_send_empty_fallback_final', '_finalize_boundary_stream'):
            self.assertNotEqual(getattr(getattr(GatewayStreamConsumer, name), '_native_container_package', None),
                                n.__package__)
        self.assertNotIn('_unused', inspect.signature(a.NativeTurnCard.finish).parameters)


del _Fixture
