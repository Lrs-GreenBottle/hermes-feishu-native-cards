"""Native-output acceptance: real native methods, mocked network; zero model calls."""
import asyncio
import copy
import importlib.util
import json
from pathlib import Path
import sys
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
NAME = 'outbound_container_tests'
if NAME not in sys.modules:
    spec = importlib.util.spec_from_file_location(NAME, ROOT / '__init__.py', submodule_search_locations=[str(ROOT)])
    pkg = importlib.util.module_from_spec(spec)
    sys.modules[NAME] = pkg
    spec.loader.exec_module(pkg)
a = sys.modules[NAME + '.adapter']
c = sys.modules[NAME + '.cards']
n = sys.modules[NAME + '.native_transport']
d = sys.modules[NAME + '.delivery']
from gateway.platforms.base import SendResult
from gateway.platforms.event import MessageEvent
from gateway.session import SessionSource
from gateway.config import Platform
from gateway.platform_registry import PlatformEntry, platform_registry

from_fixtures = NS(profile_name='default',
    register_platform=lambda **kwargs: platform_registry.register(PlatformEntry(**kwargs)),
    register_hook=lambda *_: None)
pkg.register(from_fixtures)
from gateway.run_turn_progress import GatewayTurnProgressMixin
from gateway.stream_consumer import GatewayStreamConsumer


class Acceptance(unittest.IsolatedAsyncioTestCase):
    def fixture(self):
        event = MessageEvent(text='fixture request', message_id='om_fixture_request',
            source=SessionSource(platform=Platform('feishu'), chat_id='oc_fixture', chat_type='dm'))
        adapter = object.__new__(a.CardFeishuAdapter)
        adapter._send_raw_message = AsyncMock(return_value=NS(code=0))
        adapter._finalize_send_result = lambda *_: SendResult(success=True, message_id='om_process_fixture')
        adapter._send_with_retry = AsyncMock(return_value=SendResult(success=True, message_id='om_answer_fixture'))
        state = a.NativeTurnCard(adapter, event, footer={'status': False})
        ops = []
        async def request(_adapter, method, path, body):
            ops.append((method, path, copy.deepcopy(body)))
            return {'card_id': 'card_fixture'}
        return state, adapter, event, ops, request

    async def with_state(self, state, method, *args, lane='process', owner=1, **kwargs):
        t = n.turn.set(state)
        p = n.purpose.set(n.Purpose(lane, owner))
        try:
            return await method(*args, **kwargs)
        finally:
            n.purpose.reset(p)
            n.turn.reset(t)

    def progress_runner(self, adapter):
        runner = GatewayTurnProgressMixin()
        runner._ctx = NS(source=NS(chat_id='oc_fixture'), _progress_reply_to=None,
                         _progress_metadata={'fixture': 'native metadata'})
        runner._track_progress_result = lambda result: None
        return runner, NS(adapter=adapter)

    async def test_native_send_body_unchanged_and_ordered(self):
        state, adapter, _, ops, req = self.fixture()
        source = ['💭 Native summary\n\nSecond paragraph.', '⚡ Running command\n```sh\nprintf fixture\n```', '公开中间进度原文']
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            for body in source:
                result = await self.with_state(state, adapter.send, 'oc_fixture', body)
                self.assertTrue(result.success)
        self.assertEqual([b['text'] for b in state.blocks.values()], source)
        self.assertEqual(adapter._send_raw_message.await_count, 1)
        self.assertEqual(sum(method == 'POST' and path == 'cards' for method, path, _ in ops), 1)
        self.assertEqual([e.get('content', e.get('text', {}).get('content'))
                          for e in c.build_card(state)['body']['elements'][0]['elements']], source)

    async def test_native_edit_updates_its_original_position(self):
        state, adapter, _, ops, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            first = await self.with_state(state, adapter.send, 'oc_fixture', 'first native message')
            await self.with_state(state, adapter.send, 'oc_fixture', 'second native message')
            result = await self.with_state(state, adapter.edit_message, 'oc_fixture', first.message_id, 'first native updated')
        self.assertTrue(result.success)
        self.assertEqual(result.message_id, first.message_id)
        self.assertEqual([b['text'] for b in state.blocks.values()], ['first native updated', 'second native message'])
        self.assertEqual(adapter._send_raw_message.await_count, 1)

    async def test_legitimate_identical_new_messages_are_not_fuzzily_removed(self):
        state, adapter, _, _, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            for _ in range(2):
                await self.with_state(state, adapter.send, 'oc_fixture', 'repeat native text')
        self.assertEqual(len(state.blocks), 2)

    async def test_running_expanded_streaming_then_measured_collapsed(self):
        state, adapter, _, _, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            await self.with_state(state, adapter.send, 'oc_fixture', 'native body')
            live = c.build_card(state)
            self.assertTrue(live['body']['elements'][0]['expanded'])
            self.assertTrue(live['config']['streaming_mode'])
            self.assertEqual(live['body']['elements'][-1]['element_id'], 'loading_icon')
            await state.finish()
        final = c.build_card(state)
        self.assertFalse(final['body']['elements'][0]['expanded'])
        self.assertFalse(final['config']['streaming_mode'])
        self.assertGreater(state.elapsed_ms, 0)
        self.assertIn('用时 ', final['config']['summary']['content'])
        self.assertNotIn('loading_icon', json.dumps(final))
        self.assertNotIn('已完成', json.dumps(final, ensure_ascii=False))

    async def test_all_off_creates_no_empty_card(self):
        state, adapter, _, ops, req = self.fixture()
        with patch.object(a, 'card_request', req):
            await state.finish()
        self.assertEqual(ops, [])
        adapter._send_raw_message.assert_not_awaited()
        self.assertEqual(state.blocks, {})

    async def test_no_extra_spaces_and_internal_blank_lines_preserved(self):
        state, adapter, _, _, req = self.fixture()
        body = 'native paragraph\n\n```python\nprint(1)\n\nprint(2)\n```'
        with patch.object(a, 'card_request', req):
            await self.with_state(state, adapter.send, 'oc_fixture', body)
        panel = c.build_card(state)['body']['elements'][0]
        self.assertEqual(panel['vertical_spacing'], '0px')
        self.assertEqual(panel['elements'][0]['margin'], '0px')
        self.assertEqual(panel['elements'][0]['content'], body)

    async def test_separate_final_quotes_original_not_card_and_is_idempotent(self):
        state, adapter, event, _, req = self.fixture()
        with patch.object(a, 'card_request', req):
            await self.with_state(state, adapter.send, 'oc_fixture', 'native process')
            result = await d.send_quoted_answer(state, adapter, event, 'FINAL ANSWER', {'native': True})
            repeated = await d.send_quoted_answer(state, adapter, event, 'FINAL ANSWER', {'native': True})
        self.assertTrue(result.success)
        self.assertIs(result, repeated)
        adapter._send_with_retry.assert_awaited_once_with(chat_id='oc_fixture', content='FINAL ANSWER',
            reply_to='om_fixture_request', metadata={'native': True})
        self.assertNotIn('FINAL ANSWER', json.dumps(c.build_card(state)))

    async def test_group_final_quotes_and_mentions_sender_in_the_same_message(self):
        state, adapter, event, _, _ = self.fixture()
        event.source.chat_type = 'group'
        event.source.user_id = 'ou_original'
        event.user_id = 'ou_requester'
        body = '**完成**'
        result = await d.send_quoted_answer(state, adapter, event, body, None)
        self.assertTrue(result.success)
        adapter._send_with_retry.assert_awaited_once_with(chat_id='oc_fixture',
            content='<at user_id="ou_requester"></at> **完成**',
            reply_to='om_fixture_request', metadata=None)
        self.assertEqual(state.final_content, body)
        msg_type, payload = adapter._build_outbound_payload(
            adapter._send_with_retry.await_args.kwargs['content'])
        self.assertEqual(msg_type, 'post')
        self.assertIn('<at user_id="ou_requester"></at>', json.loads(payload)['zh_cn']['content'][0][0]['text'])

    async def test_group_redirect_mentions_the_new_quoted_sender(self):
        state, adapter, event, _, _ = self.fixture()
        event.source.chat_type = 'group'
        event.source.user_id = 'ou_opener'
        event.reply_anchor_override = event.ledger_message_id = 'om_redirect'
        adapter._build_get_message_request = lambda message_id: message_id
        adapter._client = NS(im=NS(v1=NS(message=NS(get=object()))))
        adapter._run_blocking = AsyncMock(return_value=NS(data=NS(items=[
            NS(message_id='om_redirect', chat_id='oc_fixture', sender=NS(sender_type='user', id='ou_redirect'))
        ])))
        result = await d.send_quoted_answer(state, adapter, event, '完成', None)
        self.assertTrue(result.success)
        adapter._send_with_retry.assert_awaited_once_with(chat_id='oc_fixture',
            content='<at user_id="ou_redirect"></at> 完成', reply_to='om_redirect', metadata=None)

    async def test_final_lock_prevents_concurrent_duplicate_answers(self):
        state, adapter, event, _, _ = self.fixture()
        await asyncio.gather(*(d.send_quoted_answer(state, adapter, event, 'final', None) for _ in range(4)))
        self.assertEqual(adapter._send_with_retry.await_count, 1)

    async def test_process_failure_does_not_block_final(self):
        state, adapter, event, _, _ = self.fixture()
        state.finish = AsyncMock(side_effect=RuntimeError('fixture API outage'))
        result = await d.send_quoted_answer(state, adapter, event, 'final still delivered', None)
        self.assertTrue(result.success)
        adapter._send_with_retry.assert_awaited_once()

    async def test_invalid_anchor_cannot_be_guessed(self):
        state, adapter, event, _, _ = self.fixture()
        event.message_id = ''
        result = await d.send_quoted_answer(state, adapter, event, 'final', None)
        self.assertFalse(result.success)
        adapter._send_with_retry.assert_not_awaited()

    async def test_final_failure_is_not_cached(self):
        state, adapter, event, _, _ = self.fixture()
        adapter._send_with_retry.side_effect = [SendResult(success=False, error='fixture'),
            SendResult(success=True, message_id='om_retry_success')]
        self.assertFalse((await d.send_quoted_answer(state, adapter, event, 'final', None)).success)
        self.assertIsNone(state.final_result)
        self.assertTrue((await d.send_quoted_answer(state, adapter, event, 'final', None)).success)

    async def test_unclassified_token_stream_is_never_acknowledged_or_put_in_card(self):
        state, adapter, event, _, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            result = await self.with_state(state, adapter.send, 'oc_fixture', 'final stream draft', lane='stream', owner=2)
            self.assertFalse(result.success)
            self.assertIsNone(result.message_id)
            self.assertEqual(state.blocks, {})
            adapter._send_raw_message.assert_not_awaited()
            await d.send_quoted_answer(state, adapter, event, 'final stream draft', None)
        body = json.dumps(c.build_card(state))
        self.assertNotIn('final stream draft', body)

    async def test_strict_full_final_copy_removed_from_completed_process(self):
        state, adapter, event, _, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            await self.with_state(state, adapter.send, 'oc_fixture', 'other native progress')
            await self.with_state(state, adapter.send, 'oc_fixture', 'exact full final')
            await d.send_quoted_answer(state, adapter, event, 'exact full final', None)
        body = json.dumps(c.build_card(state))
        self.assertIn('other native progress', body)
        self.assertNotIn('exact full final', body)

    async def test_native_progress_sender_executes_unchanged(self):
        n.install()
        state, adapter, _, _, req = self.fixture()
        runner, st = self.progress_runner(adapter)
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req):
                result = await runner._send_progress_text(st, 'ACTUAL NATIVE OUTBOUND')
        finally:
            n.turn.reset(token)
        self.assertTrue(result.success)
        self.assertEqual(next(iter(state.blocks.values()))['text'], 'ACTUAL NATIVE OUTBOUND')
        self.assertIsNone(n.purpose.get())

    async def test_native_progress_editor_executes_unchanged(self):
        n.install()
        state, adapter, _, _, req = self.fixture()
        runner, st = self.progress_runner(adapter)
        st._edit_accepts_metadata = True
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
                result = await runner._send_progress_text(st, 'native initial')
                edited = await runner._edit_progress_message(st, result.message_id, 'native revised')
        finally:
            n.turn.reset(token)
        self.assertTrue(edited.success)
        self.assertEqual(len(state.blocks), 1)
        self.assertEqual(next(iter(state.blocks.values()))['text'], 'native revised')

    async def test_native_status_scheduler_keeps_source_and_context(self):
        n.install()
        state, adapter, _, _, req = self.fixture()
        runner, _ = self.progress_runner(adapter)
        runner._ctx._status_adapter = adapter
        runner._ctx._status_chat_id = 'oc_fixture'
        scheduled = []
        runner._schedule = lambda coro, _log: scheduled.append(asyncio.create_task(coro))
        token = n.turn.set(state)
        try:
            with patch('gateway.bot_peer_notices.automatic_notices_allowed', return_value=True), patch.object(a, 'card_request', req):
                runner._send_status_text('native public progress', {'source': 'native'}, 'interim_assistant_callback scheduling error')
                await asyncio.gather(*scheduled)
        finally:
            n.turn.reset(token)
        self.assertEqual(next(iter(state.blocks.values()))['text'], 'native public progress')

    async def test_unclassified_interaction_is_not_swallowed(self):
        state, adapter, _, _, _ = self.fixture()
        token = n.turn.set(state)
        try:
            with patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock,
                              return_value=SendResult(success=True, message_id='om_interaction')) as native:
                result = await adapter.send('oc_fixture', 'clarify or approval', metadata={'_interim_send': True})
                native.assert_awaited_once()
        finally:
            n.turn.reset(token)
        self.assertEqual(result.message_id, 'om_interaction')
        self.assertEqual(state.blocks, {})

    async def test_other_chat_is_passthrough_even_inside_native_progress(self):
        state, adapter, _, _, _ = self.fixture()
        with patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock,
                          return_value=SendResult(success=True, message_id='om_other')) as native:
            result = await self.with_state(state, adapter.send, 'oc_other', 'other chat')
        native.assert_awaited_once()
        self.assertEqual(result.message_id, 'om_other')
        self.assertFalse(state.blocks)

    async def test_no_active_turn_is_passthrough(self):
        _, adapter, _, _, _ = self.fixture()
        with patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock,
                          return_value=SendResult(success=True, message_id='om_native')) as native:
            result = await adapter.send('oc_fixture', 'native standalone')
        native.assert_awaited_once()
        self.assertTrue(result.success)

    async def test_native_delete_only_deactivates_its_own_block(self):
        state, adapter, _, _, req = self.fixture()
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            result = await self.with_state(state, adapter.send, 'oc_fixture', 'native deleted later')
            await self.with_state(state, adapter.delete_message, 'oc_fixture', result.message_id)
        self.assertFalse(next(iter(state.blocks.values()))['active'])
        self.assertEqual(adapter._send_raw_message.await_count, 1)

    async def test_known_process_receipt_is_not_a_final_answer_receipt(self):
        n.install()
        state, adapter, _, _, req = self.fixture()
        consumer = GatewayStreamConsumer.__new__(GatewayStreamConsumer)
        consumer.adapter = adapter
        consumer.chat_id = 'oc_fixture'
        consumer._clean_for_display = lambda value: value
        with patch.object(a, 'card_request', req):
            await self.with_state(state, adapter.send, 'oc_fixture', 'native process', owner=id(consumer))
        token = n.turn.set(state)
        try:
            for method in ('has_durably_delivered_text', 'delivered_final_matches'):
                self.assertFalse(getattr(consumer, method)('native process'))
            state.final_result = SendResult(success=True, message_id='om_real_final')
            state.final_content = 'REAL FINAL'
            self.assertTrue(consumer.delivered_final_matches('REAL FINAL'))
            self.assertFalse(consumer.delivered_final_matches('different final'))
        finally:
            n.turn.reset(token)

    async def test_late_process_cannot_overwrite_finished_card(self):
        state, adapter, _, _, req = self.fixture()
        with patch.object(a, 'card_request', req):
            await state.finish()
            result = await self.with_state(state, adapter.send, 'oc_fixture', 'late progress')
        self.assertFalse(result.success)
        self.assertEqual(state.blocks, {})

    async def test_redaction_failure_is_closed_without_mutating_source(self):
        state, adapter, _, _, req = self.fixture()
        source = 'native text'
        with patch.object(a, 'card_request', req), patch('agent.redact_phone_policy.redact_for_chat_egress', side_effect=RuntimeError('fixture')):
            await self.with_state(state, adapter.send, 'oc_fixture', source)
        body = json.dumps(c.build_card(state), ensure_ascii=False)
        self.assertNotIn(source, body)
        self.assertIn('无法安全脱敏', body)
        self.assertEqual(source, 'native text')

    async def test_capacity_continues_without_eviction_and_preserves_canonical_messages(self):
        state, _, _, _, _ = self.fixture()
        for i in range(150):
            state.blocks[str(i)] = {'text': str(i) + 'x' * 300, 'active': True,
                                   'lane': 'process', 'owner': 1, 'element_id': f'native_{i}'}
        original = copy.deepcopy(state.blocks)
        cards = c.build_cards(state)
        self.assertGreater(len(cards), 1)
        for card in cards:
            self.assertLessEqual(len(json.dumps(card, ensure_ascii=False).encode()), 28000)
        rendered = [item['content'] for card in cards for item in card['body']['elements'][0]['elements']]
        self.assertEqual(rendered, [b['text'] for b in original.values()])
        self.assertEqual(state.blocks, original)

    async def test_130_small_native_messages_not_arbitrarily_cropped_to_128(self):
        state, _, _, _, _ = self.fixture()
        for i in range(130):
            state.blocks[str(i)] = {'text': 'x', 'active': True, 'lane': 'process', 'owner': 1, 'element_id': f'native_{i}'}
        self.assertEqual(len(c.build_card(state)['body']['elements'][0]['elements']), 130)

    async def test_utf8_continuation_keeps_all_content_and_closes_fences(self):
        state, _, _, _, _ = self.fixture()
        state.blocks['long'] = {'text': '```text\n' + '测' * 20000 + '\n```',
                                'active': True, 'element_id': 'native_1'}
        rendered = [item['content'] for card in c.build_cards(state)
                    for item in card['body']['elements'][0]['elements']]
        self.assertEqual(sum(s.count('测') for s in rendered), 20000)
        self.assertTrue(all(sum(line.startswith('```') for line in s.splitlines()) == 2 for s in rendered))

    async def test_registration_has_only_a_read_only_usage_hook(self):
        hooks = []
        ctx = NS(profile_name='default', register_platform=lambda **kw: None,
                 register_hook=lambda name, callback: hooks.append((name, callback)))
        pkg.register(ctx)
        self.assertEqual(hooks, [('post_api_request', pkg.turn_usage.record_response)])

    async def test_other_profile_registers_nothing(self):
        pkg.register(NS(profile_name='laicai'))

    async def test_install_is_idempotent_and_keeps_original_signatures(self):
        import inspect
        n.install()
        first = GatewayStreamConsumer._send_or_edit
        n.install()
        self.assertIs(first, GatewayStreamConsumer._send_or_edit)
        self.assertIn('is_turn_final', inspect.signature(first).parameters)
        self.assertTrue(hasattr(first, '__wrapped__'))

    async def test_real_native_consumer_commentary_and_final_use_distinct_routes(self):
        n.install()
        state, adapter, event, _, req = self.fixture()
        consumer = GatewayStreamConsumer(adapter, 'oc_fixture', initial_reply_to_id=event.message_id)
        async def ledger(_adapter, _event, _key, _text, send, **_kwargs):
            return await send(_adapter, None), _adapter
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'ledger_bracket', ledger), patch.object(a, 'UPDATE_INTERVAL', 0):
                consumer.on_commentary('NATIVE PUBLIC COMMENTARY')
                consumer.on_delta('native provisional final draft')
                consumer.finish('AUTHORITATIVE FINAL RESPONSE')
                await consumer.run()
                self.assertTrue(consumer.final_content_delivered)
                self.assertTrue(consumer.delivered_final_matches('AUTHORITATIVE FINAL RESPONSE'))
        finally:
            n.turn.reset(token)
        body = json.dumps(c.build_card(state))
        self.assertIn('NATIVE PUBLIC COMMENTARY', body)
        self.assertNotIn('AUTHORITATIVE FINAL RESPONSE', body)
        self.assertNotIn('native provisional final draft', body)
        adapter._send_with_retry.assert_awaited_once()
        self.assertEqual(adapter._send_with_retry.call_args.kwargs['reply_to'], event.message_id)
        self.assertEqual(adapter._send_with_retry.call_args.kwargs['content'], 'AUTHORITATIVE FINAL RESPONSE')
        self.assertEqual(adapter._send_raw_message.await_count, 1)

    async def test_real_native_consumer_commits_preamble_then_quotes_final(self):
        n.install()
        state, adapter, event, _, req = self.fixture()
        consumer = GatewayStreamConsumer(adapter, 'oc_fixture', initial_reply_to_id=event.message_id)
        async def ledger(_adapter, _event, _key, _text, send, **_kwargs):
            return await send(_adapter, None), _adapter
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'ledger_bracket', ledger), patch.object(a, 'UPDATE_INTERVAL', 0):
                consumer.on_delta('NATIVE STREAMED PREAMBLE')
                consumer.on_segment_break()
                consumer.on_delta('native final tokens')
                consumer.finish('SEPARATE FINAL')
                await consumer.run()
        finally:
            n.turn.reset(token)
        body = json.dumps(c.build_card(state))
        self.assertIn('NATIVE STREAMED PREAMBLE', body)
        self.assertNotIn('SEPARATE FINAL', body)
        self.assertTrue(state.final_result.success)
        adapter._send_with_retry.assert_awaited_once()
        self.assertEqual(adapter._send_raw_message.await_count, 1)

    async def test_real_native_resolver_and_constructor_are_not_overridden(self):
        from gateway.run import GatewayRunner
        n.install()
        state, adapter, event, _, _ = self.fixture()
        original_constructor = GatewayRunner._run_agent_build_turn_context
        runner = GatewayRunner.__new__(GatewayRunner)
        runner._resolve_turn_toolsets = lambda *args: ([], [])
        runner._delivery_adapter_for = lambda source: adapter
        runner._voice_ack_guild_for = lambda source: None
        runner._run_still_current_fn = lambda *args: lambda: True
        for thinking in (False, True):
            for interim in (False, True):
                for mode in ('off', 'log', 'new', 'all', 'verbose'):
                    for streaming in (False, True):
                        cfg = {'display': {'platforms': {'feishu': {'thinking_progress': thinking,
                            'interim_assistant_messages': interim, 'tool_progress': mode, 'streaming': streaming}}}}
                        frozen = copy.deepcopy(cfg)
                        observations = []
                        for active in (None, state):
                            token = n.turn.set(active)
                            try:
                                with patch('gateway.session_policy.policy_for_source', return_value=None), \
                                     patch('gateway.session_authorities.active_authority', return_value=None), \
                                     patch('gateway.run._load_gateway_config', return_value=cfg), \
                                     patch('agent.secret_scope.get_secret', return_value=None), \
                                     patch('gateway.run_config_loaders.streaming_config_for_source', return_value=NS(enabled_for=lambda value: value is not False)):
                                    disp = runner._run_agent_display_settings(event.source)
                                    ctx, turn_runner, _cleanup = runner._run_agent_build_turn_context(
                                        disp, NS, message='fixture', source=event.source,
                                        session_key='fixture', run_generation=None)
                                    observations.append((ctx._thinking_enabled,
                                        ctx.interim_assistant_messages_enabled, ctx.tool_progress_enabled,
                                        ctx.progress_mode, ctx.progress_queue is not None,
                                        ctx.needs_progress_queue, ctx.user_config))
                                    self.assertIs(turn_runner._ctx, ctx)
                            finally:
                                n.turn.reset(token)
                        self.assertEqual(observations[0], observations[1])
                        self.assertEqual(cfg, frozen)
        self.assertIs(GatewayRunner._run_agent_build_turn_context, original_constructor)

    async def test_one_rate_limit_automatically_retries(self):
        state, adapter, _, _, _ = self.fixture()
        request = AsyncMock(side_effect=[a.CardRejected(230020), {'card_id': 'card_retry'}])
        with patch.object(a, 'card_request', request), patch.object(a, 'RATE_LIMIT_DELAYS', (0, 0, 0)):
            result = await self.with_state(state, adapter.send, 'oc_fixture', 'native retry')
        self.assertTrue(result.success)
        self.assertEqual(request.await_count, 2)
        self.assertEqual(adapter._send_raw_message.await_count, 1)

    async def test_persistent_rate_limit_bounded_and_recoverable(self):
        state, adapter, _, _, _ = self.fixture()
        with patch.object(a, 'card_request', new_callable=AsyncMock, side_effect=a.CardRejected(230020)) as request, \
             patch.object(a, 'RATE_LIMIT_DELAYS', (0, 0, 0)):
            result = await self.with_state(state, adapter.send, 'oc_fixture', 'native retry')
        self.assertFalse(result.success)
        self.assertEqual(request.await_count, 4)
        adapter._send_raw_message.assert_not_awaited()

    async def test_unknown_im_send_never_creates_a_duplicate_card_message(self):
        state, adapter, _, ops, req = self.fixture()
        adapter._send_raw_message.side_effect = TimeoutError('fixture unknown outcome')
        with patch.object(a, 'card_request', req):
            first = await self.with_state(state, adapter.send, 'oc_fixture', 'native first')
            second = await self.with_state(state, adapter.send, 'oc_fixture', 'native next')
        self.assertFalse(first.success)
        self.assertFalse(second.success)
        self.assertTrue(state.uncertain_send)
        self.assertEqual(adapter._send_raw_message.await_count, 1)
        self.assertEqual(sum(method == 'POST' and path == 'cards' for method, path, _ in ops), 1)

    async def test_plain_native_messages_keep_plain_text_format(self):
        state, adapter, _, _, req = self.fixture()
        body = 'Error\n1. exit 2'
        native_type, _payload = adapter._build_outbound_payload(body)
        with patch.object(a, 'card_request', req):
            await self.with_state(state, adapter.send, 'oc_fixture', body)
        block = c.build_card(state)['body']['elements'][0]['elements'][0]
        self.assertEqual(block['tag'] == 'markdown', native_type == 'post')
        rendered = block.get('content', block.get('text', {}).get('content'))
        self.assertEqual(rendered, body)

    async def test_unknown_publish_can_close_card_without_resending_im(self):
        state, adapter, event, ops, req = self.fixture()
        adapter._send_raw_message.side_effect = TimeoutError('fixture uncertain publish')
        with patch.object(a, 'card_request', req):
            await self.with_state(state, adapter.send, 'oc_fixture', 'native process')
            result = await d.send_quoted_answer(state, adapter, event, 'quoted final despite uncertainty', None)
        self.assertTrue(result.success)
        self.assertFalse(state.process_result.success)
        self.assertIsNone(state.process_result.message_id)
        self.assertEqual(adapter._send_raw_message.await_count, 1)
        self.assertTrue(any(method == 'PATCH' and path.endswith('/settings') for method, path, _ in ops))

    async def test_native_completed_final_never_appears_in_any_process_api_write(self):
        n.install()
        state, adapter, event, ops, req = self.fixture()
        consumer = GatewayStreamConsumer(adapter, 'oc_fixture', initial_reply_to_id=event.message_id)
        async def ledger(_adapter, _event, _key, _text, send, **_kwargs):
            return await send(_adapter, None), _adapter
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'ledger_bracket', ledger), patch.object(a, 'UPDATE_INTERVAL', 0):
                consumer.on_commentary('genuine public fixture')
                consumer.on_delta('FINAL DRAFT MUST NOT BE IN PROCESS')
                consumer.finish('AUTHORITATIVE FINAL MUST NOT BE IN PROCESS')
                await consumer.run()
        finally:
            n.turn.reset(token)
        serialized = json.dumps(ops)
        self.assertNotIn('FINAL DRAFT MUST NOT BE IN PROCESS', serialized)
        self.assertNotIn('AUTHORITATIVE FINAL MUST NOT BE IN PROCESS', serialized)
        self.assertTrue(state.final_result.success)

    async def test_long_native_final_is_not_reduced_to_its_last_chunk(self):
        n.install()
        state, adapter, event, ops, req = self.fixture()
        adapter.MAX_MESSAGE_LENGTH = 8000
        consumer = GatewayStreamConsumer(adapter, 'oc_fixture', initial_reply_to_id=event.message_id)
        body = 'ONLY IN THE SEPARATE FINAL. ' * 700
        async def ledger(_adapter, _event, _key, _text, send, **_kwargs):
            return await send(_adapter, None), _adapter
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'ledger_bracket', ledger), patch.object(a, 'UPDATE_INTERVAL', 0):
                consumer.on_delta(body)
                consumer.finish(body)
                await consumer.run()
        finally:
            n.turn.reset(token)
        self.assertTrue(state.final_result.success)
        self.assertEqual(adapter._send_with_retry.call_args.kwargs['content'], body.strip())
        self.assertEqual(adapter._send_with_retry.await_count, 1)
        self.assertEqual(ops, [])
        adapter._send_raw_message.assert_not_awaited()

    async def test_native_final_correction_updates_same_quoted_message(self):
        state, adapter, event, _, _ = self.fixture()
        await d.send_quoted_answer(state, adapter, event, 'first final', None)
        with patch.object(a.bundled.FeishuAdapter, 'edit_message', new_callable=AsyncMock,
                          return_value=SendResult(success=True, message_id='om_answer_fixture')) as edit:
            result = await d.send_quoted_answer(state, adapter, event, 'corrected native final', None)
        self.assertTrue(result.success)
        edit.assert_awaited_once_with('oc_fixture', 'om_answer_fixture', 'corrected native final', finalize=True)
        self.assertEqual(adapter._send_with_retry.await_count, 1)
        self.assertEqual(state.final_content, 'corrected native final')

    async def test_interim_only_native_consumer_uses_gateway_final_fallback(self):
        n.install()
        state, adapter, event, _, req = self.fixture()
        consumer = GatewayStreamConsumer(adapter, 'oc_fixture', initial_reply_to_id=event.message_id)
        async def ledger(_adapter, _event, _key, _text, send, **_kwargs):
            return await send(_adapter, None), _adapter
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'ledger_bracket', ledger), patch.object(a, 'UPDATE_INTERVAL', 0):
                self.assertTrue(await consumer._send_commentary('native interim-only message'))
                consumer.finish('NATIVE FINAL WITHOUT TEXT DELTAS')
                await consumer.run()
                self.assertIsNone(state.final_result)
                self.assertFalse(consumer.has_durably_delivered_text('NATIVE FINAL WITHOUT TEXT DELTAS'))
                result, delivery_adapter = await adapter.send_final_ledgered(event, '', 'NATIVE FINAL WITHOUT TEXT DELTAS', None, reply_to=None)
                self.assertIs(delivery_adapter, adapter)
        finally:
            n.turn.reset(token)
        self.assertTrue(result.success)
        self.assertEqual(adapter._send_with_retry.await_count, 1)
        self.assertNotIn('NATIVE FINAL WITHOUT TEXT DELTAS', json.dumps(c.build_card(state)))

    async def test_no_new_content_generator_or_native_control_copy(self):
        combined = '\n'.join((ROOT / name).read_text() for name in ('adapter.py','native_transport.py','delivery.py','__init__.py'))
        combined = combined.replace("ctx.register_hook('post_api_request', record_response)", '')
        for forbidden in ('extract_reasoning(', 'register_hook(', '_progress_build_message(',
                          '_run_agent_build_turn_context', 'context.progress_queue =',
                          'tool_mode'):
            self.assertNotIn(forbidden, combined)


if __name__ == '__main__':
    unittest.main()
