"""Async lifecycle regressions: real native helpers, mocked network, no model or external sends."""
import asyncio
import copy
import json
from pathlib import Path
from queue import Queue
from types import SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock, patch
from test_acceptance import a, c, d, n
import test_acceptance as fixtures
from gateway.platforms.base import SendResult
from gateway.platforms.event import MessageEvent, ProcessingOutcome
from gateway.run_turn_progress import GatewayTurnProgressMixin
import importlib
x = importlib.import_module(a.__package__ + '.delegation')
bridge = importlib.import_module(a.__package__ + '.subagents_bridge')
progress = bridge.progress
_ChildProgressRelay = progress._ChildProgressRelay
child_task_message = progress.child_task_message


class Delegation(unittest.IsolatedAsyncioTestCase):
    fixture = fixtures.Acceptance.fixture
    with_state = fixtures.Acceptance.with_state

    def controller(self, state, mode='all', tools=True, thinking=False):
        ctl = GatewayTurnProgressMixin()
        ctl._ctx = NS(_status_adapter=state.adapter, source=state.event.source,
            tool_progress_enabled=tools, _thinking_enabled=thinking, progress_mode=mode,
            _run_still_current=lambda: True, agent_holder=[NS(is_interrupted=False)],
            progress_queue=Queue(), log_queue=None, long_tool_hint_fired=[False],
            _native_slack_task_cards=False, last_was_terminal_block=[False])
        ctl._runner = NS(_delivery_adapter_for=lambda source: state.adapter)
        ctl._progress_live_status = lambda *args: None
        return ctl

    def bind(self, state, ident='deleg_fixture', label='CTO'):
        state.session_key = 'agent:main:feishu:dm:oc_fixture'
        state.pending[ident] = {0: label}
        state.child_targets[ident] = state.pending[ident]
        x._cards(state.adapter)[ident] = state

    def continuation(self, state, ids=None, **changes):
        return MessageEvent(text='native completion', source=state.event.source, internal=True,
            metadata={'notification_origin': 'process_registry_synthetic',
                      'gateway_completion_ids': ids or ['deleg_fixture'], **changes})

    def ledger(self, adapter):
        adapter._final_delivery_adapter = lambda source: adapter
        adapter._record_delivery_obligation = AsyncMock(return_value='obligation_fixture')
        adapter._finalize_delivery_obligation = AsyncMock()
        adapter._release_turn_marker = AsyncMock()

    async def test_pending_ack_keeps_card_open_then_resume_final_is_separate(self):
        state, adapter, event, _, req = self.fixture()
        self.bind(state)
        self.ledger(adapter)
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            await self.with_state(state, adapter.send, 'oc_fixture', 'parent dispatch progress')
            first = await d.send_quoted_answer(state, adapter, event, 'dispatched', None)
            self.assertTrue(first.success)
            self.assertEqual(state.phase, 'running')
            self.assertFalse(state.stream_closed)
            continuation = self.continuation(state)
            self.assertIs(x.resume(adapter, continuation, state.session_key), state)
            self.assertIsNone(state.final_result)
            self.assertEqual(state.request_id, event.message_id)
            await self.with_state(state, adapter.send, 'oc_fixture', 'parent validation terminal')
            result, _ = await self.with_state(state, adapter.send_final_ledgered, continuation,
                state.session_key, 'verified final', None, reply_to=None, lane='final')
            self.assertTrue(result.success)
        self.assertEqual(adapter._send_raw_message.await_count, 1)
        self.assertEqual(adapter._send_with_retry.await_count, 1)  # only the completed task sends a quoted final
        self.assertEqual(adapter._send_with_retry.await_args.kwargs['reply_to'], event.message_id)
        self.assertEqual(state.phase, 'completed')
        self.assertTrue(state.stream_closed)
        self.assertEqual(len(state.blocks), 3)

    async def test_native_synthetic_hook_gate_and_on_start_claim_existing_card(self):
        n.install()
        state, adapter, _, _, req = self.fixture()
        self.bind(state)
        event = self.continuation(state)
        adapter.delete_message = AsyncMock(return_value=True)
        from gateway import run_turn_followup_ack
        self.assertTrue(run_turn_followup_ack._followup_processing_hooks_apply(adapter, event))
        diagnostic = self.continuation(state, notification_category='diagnostic')
        self.assertFalse(run_turn_followup_ack._followup_processing_hooks_apply(adapter, diagnostic))
        adapter.gateway_runner = NS(_session_key_for_source=lambda source: state.session_key)
        token = n.turn.set(None)
        try:
            with patch.object(a, 'process_display_enabled', return_value=True), patch.object(a, 'card_request', req), \
                 patch.object(a.bundled.FeishuAdapter, 'on_processing_start', new_callable=AsyncMock):
                await adapter.on_processing_start(event)
                self.assertIs(n.turn.get(), state)
                await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
        finally:
            n.turn.reset(token)
        self.assertEqual(state.phase, 'completed')
        self.assertTrue(state.process_result.success)

    async def test_cross_chat_thread_session_and_human_cannot_claim_pending(self):
        state, adapter, _, _, _ = self.fixture()
        self.bind(state)
        human = self.continuation(state);human.internal = False
        self.assertIsNone(x.resume(adapter, human, state.session_key))
        self.assertIsNone(x.resume(adapter, self.continuation(state), 'other session'))
        for attr, value in [('chat_id', 'oc_other'), ('thread_id', 'om_other')]:
            event = self.continuation(state);event.source = copy.copy(event.source)
            setattr(event.source, attr, value)
            self.assertIsNone(x.resume(adapter, event, state.session_key))
        self.assertIn('deleg_fixture', state.pending)

    async def test_multiple_async_units_keep_task_open_until_all_return(self):
        state, adapter, _, _, _ = self.fixture()
        self.bind(state, 'a');self.bind(state, 'b')
        self.assertIs(x.resume(adapter, self.continuation(state, ['a']), state.session_key), state)
        await state.finish()
        self.assertEqual(state.phase, 'running')
        self.assertIs(x.resume(adapter, self.continuation(state, ['b']), state.session_key), state)
        await state.finish()
        self.assertEqual(state.phase, 'completed')

    async def test_actual_child_brief_context_continue_and_exact_route_title(self):
        state, adapter, _, _, req = self.fixture()
        ctl = self.controller(state)
        child = NS(_delegate_profile_home=Path('/profiles/cto'), _delegate_context='real context\nsecond line',
                   _delegate_images=[], session_id='child', _progress_identity_ref={'delegation_id': 'deleg_fixture'})
        parent = NS(tool_progress_callback=ctl.progress_callback, _delegate_depth=0)
        bound = {'child': child, 'parent_agent': parent, 'goal': 'open WPS, do not edit documents', 'task_index': 0}
        original = copy.deepcopy(bound['goal'])
        with patch.object(a, 'card_request', req):
            x._brief(state, bound)
            await x.drain(state)
            block = next(iter(state.blocks.values()))
            self.assertEqual(block['text'], child_task_message(bound['goal'], child._delegate_context))
            self.assertEqual(block['title'], '委派提示词')
            self.assertFalse(block['markdown'])
            x._brief(state, bound);await x.drain(state)
            self.assertEqual(len(state.blocks), 1)
            child._delegate_continue_history = []
            bound['task_index'] = 1
            x._brief(state, bound);await x.drain(state)
            self.assertEqual(list(state.blocks.values())[-1]['text'], bound['goal'])
        self.assertEqual(bound['goal'], original)
        panel = c.build_card(state)['body']['elements'][0]['elements'][0]
        self.assertEqual(panel['tag'], 'collapsible_panel')
        self.assertFalse(panel['expanded'])
        self.assertEqual(panel['header']['title']['text_size'], 'notation')
        self.assertEqual(panel['border'], c.build_card(state)['body']['elements'][0]['border'])
        self.assertEqual(panel['header']['icon_position'], 'right')

    async def test_real_native_child_relay_tool_appears_once_under_native_gate(self):
        n.install()
        state, adapter, _, _, req = self.fixture()
        self.bind(state)
        ctl = self.controller(state, mode='verbose')
        relay = _ChildProgressRelay(0, 'fixture', None, ctl.progress_callback, 1, 'child', None, 1,
            'model', None, {'delegation_id': 'deleg_fixture'})
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req), patch('gateway.run_turn_progress.local_viewer_turn', return_value=False):
                relay('tool.started', 'terminal', 'native preview', {'command': 'echo real-native'})
                await x.drain(state)
        finally:
            n.turn.reset(token)
        self.assertEqual(len(state.blocks), 1)
        block = next(iter(state.blocks.values()))
        self.assertIn('echo real-native', block['text'])
        self.assertEqual(block['title'], '委派进展')
        self.assertIn('CTO · ', block['text'])
        self.assertTrue(block['markdown'])
        self.assertTrue(ctl._ctx.progress_queue.empty())

    async def test_child_final_previews_hidden_and_tools_thinking_obey_native_switches(self):
        state, adapter, _, _, req = self.fixture();self.bind(state)
        ctl = self.controller(state, tools=False, thinking=False)
        kwargs = {'delegation_id': 'deleg_fixture', 'task_index': 0}
        with patch.object(a, 'card_request', req):
            for kind in ['subagent.text', 'subagent.thinking', 'subagent.tool']:
                x._child_progress(ctl, state, kind, 'terminal', 'must stay hidden', {}, kwargs)
            await x.drain(state)
        self.assertFalse(state.blocks)
        parent = NS(tool_progress_callback=ctl.progress_callback, _delegate_depth=0)
        child = NS(session_id='c', _delegate_context='context')
        x._brief(state, {'parent_agent': parent, 'child': child, 'task_index': 0, 'goal': 'hidden prompt'})
        await x.drain(state)
        self.assertFalse(state.blocks)

    async def test_long_prompt_fold_preserves_every_character_across_continuations(self):
        state, adapter, _, _, req = self.fixture();state.page_budget = 3500
        text = 'CONTEXT:\n' + '测试原文 \n' * 2000
        with patch.object(a, 'card_request', req):
            await state.put(text, n.Purpose('process', 1), title='CTO · 委派提示词', plain=True)
        cards = c.build_cards(state)
        self.assertGreater(len(cards), 1)
        rendered = ''.join(panel['elements'][0]['text']['content'] for card in cards
                         for panel in card['body']['elements'][0]['elements'])
        self.assertEqual(rendered, text)
        self.assertTrue(all(not panel['expanded'] for card in cards for panel in card['body']['elements'][0]['elements']))

    async def test_pending_failure_releases_identity_and_finishes_error(self):
        state, adapter, event, _, _ = self.fixture();self.bind(state)
        with patch.object(a.bundled.FeishuAdapter, 'on_processing_complete', new_callable=AsyncMock):
            await self.with_state(state, adapter.on_processing_complete, event, ProcessingOutcome.FAILURE)
        self.assertEqual(state.phase, 'error');self.assertFalse(state.pending)
        self.assertFalse(x._cards(adapter))

    async def test_pending_delegation_is_not_closed_by_parent_finish(self):
        state, adapter, _, _, _ = self.fixture();self.bind(state)
        result = await state.finish()
        self.assertTrue(result.raw_response['waiting'])
        self.assertEqual(state.phase, 'running')
        self.assertTrue(x._cards(adapter))
        x.release(state)

    async def test_native_delegate_preview_displays_requested_receiver(self):
        n.install()
        state, adapter, _, _, _ = self.fixture();ctl = self.controller(state)
        token = n.turn.set(state)
        try:
            text = ctl._progress_build_message('delegate_task', 'Delegating 2 tasks',
                {'tasks': [{'profile': 'cto'}, {'profile': 'cfo'}]})
        finally:n.turn.reset(token)
        self.assertIn('委派目标：CTO、CFO', text)
        self.assertTrue(text.startswith('🔀 委派目标：CTO、CFO\n'))

    async def test_unknown_internal_completion_uses_native_final_without_inventing_quote(self):
        state, adapter, _, _, req = self.fixture()
        event = self.continuation(state)
        fresh = a.NativeTurnCard(adapter, event, session_key=state.session_key, footer={'status': False})
        native_result = SendResult(success=True, message_id='om_native_notice')
        async def fallback(*args, **kwargs):
            self.assertTrue(n.bypass.get())
            return native_result, adapter
        with patch.object(a.bundled.FeishuAdapter, 'send_final_ledgered', side_effect=fallback):
            result, _ = await self.with_state(fresh, adapter.send_final_ledgered, event,
                state.session_key, 'native recovery answer', None, reply_to=None, lane='final')
        self.assertTrue(result.success)
        adapter._send_with_retry.assert_not_awaited()
        self.assertIsNone(fresh.request_id)

    async def test_final_waits_for_already_scheduled_child_publication(self):
        state, adapter, event, _, req = self.fixture()
        gate = asyncio.Event()
        async def delayed():
            await gate.wait()
            return await state.put('last child tool', n.Purpose('process', 2))
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            x._schedule(state, delayed())
            task = asyncio.create_task(d.send_quoted_answer(state, adapter, event, 'final answer', None))
            await asyncio.sleep(0)
            adapter._send_with_retry.assert_not_awaited()
            gate.set()
            await asyncio.wait_for(task, 3)
        self.assertEqual(next(iter(state.blocks.values()))['text'], 'last child tool')
        self.assertTrue(next(iter(state.blocks.values()))['active'])

    async def test_prompt_redaction_uses_native_policy_without_mutating_source(self):
        state, adapter, _, _, req = self.fixture()
        source = 'CONTEXT: credential=fixture-sensitive-value\nTASK: read WPS'
        with patch.object(a, 'card_request', req), patch('agent.redact_phone_policy.redact_for_chat_egress',
                side_effect=lambda text: text.replace('fixture-sensitive-value', '[REDACTED]')):
            await state.put(source, n.Purpose('process', 3), title='CTO · 委派提示词', plain=True)
        self.assertNotIn('fixture-sensitive-value', json.dumps(c.build_card(state)))
        self.assertIn('fixture-sensitive-value', source)

    async def test_native_dispatch_rejection_releases_pending_owner(self):
        batch = bridge.batch
        state, adapter, _, _, _ = self.fixture()
        ctl = self.controller(state)
        unit = NS(unit_id='deleg_fixture',
                  parent_agent=NS(_delegate_depth=0, tool_progress_callback=ctl.progress_callback),
                  children=[(0, {'goal': 'fixture'}, NS(_delegate_profile_home=Path('/profiles/cto')))])
        routing = {'session_key': state.session_key}
        hook, _ = x._dispatch_hook(batch)

        def rejected_legacy(unit, unit_id, slot_key, routing):
            self.assertIn(unit_id, state.pending)
            return {'status': 'rejected'}

        def rejected_current(call, fields, registration, unit):
            self.assertIn(unit.unit_id, state.pending)
            return {'status': 'rejected'}

        token = n.turn.set(state)
        try:
            if hook == '_hand_off':
                rejected, args = rejected_current, (routing, {}, None, unit)
            else:
                rejected, args = rejected_legacy, (unit, unit.unit_id, None, routing)
            with patch.object(batch, hook, rejected):
                x.install()
                self.assertEqual(getattr(batch, hook)(*args), {'status': 'rejected'})
        finally:
            n.turn.reset(token)
        self.assertFalse(state.pending)
        self.assertFalse(x._cards(adapter))

    async def test_native_child_interim_is_sealed_by_tool_but_final_prose_is_not_process(self):
        from tools import delegate_tool
        from agent.stream_delivery import StreamDeliveryMixin
        state, adapter, _, _, req = self.fixture()
        ctl = self.controller(state)
        ctl._ctx.interim_assistant_messages_enabled = True
        child = NS(_delegate_profile_home=Path('/profiles/cto'), _delegate_context='context',
                   _delegate_images=[], session_id='child', _progress_identity_ref={'delegation_id': 'deleg_wire'},
                   _delegation_unit_id='deleg_wire-1', interim_assistant_callback=None,
                   _record_delivered_interim_text=lambda text: None)
        parent = NS(tool_progress_callback=ctl.progress_callback, _delegate_depth=0)
        def run(task_index, goal, child=None, parent_agent=None):
            StreamDeliveryMixin._deliver_interim(child, 'real public progress', already_streamed=True,
                                                record=['real public progress'])
            x._child_progress(ctl, state, 'subagent.tool', 'terminal', 'native', {'command': 'echo native'},
                              {'delegation_id': 'deleg_wire', 'task_index': task_index})
            StreamDeliveryMixin._deliver_interim(child, 'child final summary', already_streamed=True,
                                                record=['child final summary'])
            return {'summary': 'child final summary'}
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', req), patch.object(delegate_tool, '_run_single_child', run):
                x.install()
                result = delegate_tool._run_single_child(0, 'open WPS', child, parent)
                await x.drain(state)
        finally:n.turn.reset(token)
        self.assertEqual(result['summary'], 'child final summary')
        texts=[b['text'] for b in state.blocks.values()]
        self.assertTrue(any('CTO · real public progress' in text for text in texts))
        self.assertTrue(all('child final summary' not in text for text in texts))
        self.assertIsNone(child.interim_assistant_callback)
        self.assertEqual(state.child_targets['deleg_wire'][0], 'CTO')

    async def test_owned_async_child_survives_parent_turn_change_but_honors_child_stop(self):
        state, adapter, _, _, req = self.fixture()
        state.pending['unit'] = None
        ctl = self.controller(state)
        ctl._ctx._run_still_current = lambda: False
        class Child:
            pass
        child = Child()
        child._delegate_profile_home = Path('/profiles/cto')
        child._delegation_unit_id = 'unit'
        child._progress_identity_ref = {'delegation_id': 'wire'}
        child._delegate_context = None
        child.is_interrupted = False
        parent = NS(tool_progress_callback=ctl.progress_callback, _delegate_depth=0)
        with patch.object(a, 'card_request', req):
            x._brief(state, {'child': child, 'parent_agent': parent, 'task_index': 0, 'goal': 'fixture goal'})
            x._child_progress(ctl, state, 'subagent.tool', 'terminal', 'native', {'command': 'echo alive'},
                              {'delegation_id': 'wire', 'task_index': 0})
            await x.drain(state)
            count = len(state.blocks)
            self.assertEqual(count, 2)
            child.is_interrupted = True
            x._child_progress(ctl, state, 'subagent.tool', 'terminal', 'native', {'command': 'must not run'},
                              {'delegation_id': 'wire', 'task_index': 0})
            await x.drain(state)
            self.assertEqual(len(state.blocks), count)
        x.release(state)

    async def test_prompt_uses_real_forced_egress_secret_redaction(self):
        from agent.secret_scope import set_secret_scope, reset_secret_scope
        state, adapter, _, _, req = self.fixture()
        secret = "sk-" + "fixture" * 6
        token = set_secret_scope({'OPENAI_API_KEY': secret})
        try:
            with patch.object(a, 'card_request', req):
                await state.put('TASK: use API key ' + secret, n.Purpose('process', 8),
                                title='CTO · 委派提示词', plain=True)
            self.assertNotIn(secret, json.dumps(c.build_card(state)))
        finally:
            reset_secret_scope(token)

    def stored_completion(self, state, ids=('deleg_fixture',), category=None):
        from gateway.session_envelope import restore_native
        identity = json.dumps(['async_delegation', ids[0], ''], separators=(',', ':'))
        descriptor = {'identity': identity, 'owner': 'fixture_owner',
                      'identities': [json.dumps(['async_delegation', ident, '']) for ident in ids]}
        if category:
            descriptor['notification_category'] = category
        source = state.event.source.to_dict()
        source['is_bot'] = False
        payload = {'text': 'native queued completion', 'native_text_v1': {
            'source': source, 'route': state.session_key, 'event': {'message_id': identity},
            'timestamp': state.event.timestamp.isoformat(), 'automation': descriptor}}
        return {'admission_id': 'fixture_admission', 'payload': payload}, restore_native(payload)

    async def test_background_process_completion_collects_tools_and_delivers_final_separately(self):
        from contextlib import nullcontext
        from gateway import session_ingress, session_producer_lifecycle as lifecycle
        from gateway.session_envelope import restore_native

        n.install()
        original, adapter, _, _, req = self.fixture()
        original.session_key = 'agent:main:feishu:dm:oc_fixture'
        row, _ = self.stored_completion(original)
        native = row['payload']['native_text_v1']
        identity = json.dumps(['completion', 'proc_fixture', 1796906453.0])
        native['automation'].update(identity=identity)
        native['automation'].pop('identities')
        native['event']['message_id'] = identity
        event = restore_native(row['payload'])
        authority = NS(runner=NS(_adapter_for_source=lambda source: adapter))
        adapter.gateway_runner = NS(_session_key_for_source=lambda source: original.session_key)
        adapter._media_delivery_scope = lambda source: nullcontext()
        adapter._start_typing_refresh = lambda *args: None
        native_result = SendResult(success=True, message_id='om_native_answer')
        token = n.turn.set(None)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0), \
                 patch.object(a, 'process_display_enabled', return_value=True), \
                 patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock) as plain, \
                 patch.object(a.bundled.FeishuAdapter, 'send_final_ledgered',
                              new=AsyncMock(return_value=(native_result, adapter))) as final:
                async with session_ingress.producer_turn(authority, row, event, {}):
                    state = n.turn.get()
                    self.assertIsNotNone(state)
                    self.assertIs(state.event, event)
                    ctl, transport = fixtures.Acceptance.progress_runner(self, adapter)
                    tools = ['📝 skill_manage...', '🔎 Searching files for 豆包|标准执行链',
                             '📝 skill_manage...', '⚙️ fact_store...']
                    for text in tools:
                        await ctl._send_progress_text(transport, text)
                    self.assertEqual([block['text'] for block in state.blocks.values()], tools)
                    plain.assert_not_awaited()
                self.assertIsNone(n.turn.get())
                result, _ = await adapter.send_final_ledgered(
                    event, original.session_key, '处理完成', None, reply_to=None)
                self.assertEqual(result, native_result)
                final.assert_awaited_once()
                await lifecycle.close_settled_turn(authority, row['admission_id'])
                self.assertEqual(state.phase, 'completed')
                self.assertTrue(state.stream_closed)
                adapter._send_raw_message.assert_awaited_once()
        finally:
            n.turn.reset(token)

    async def test_real_stored_completion_opens_reuses_and_closes_card_after_final(self):
        n.install()
        from gateway import session_producer_lifecycle as lifecycle
        state, adapter, original, _, req = self.fixture()
        self.bind(state)
        self.ledger(adapter)
        row, event = self.stored_completion(state)
        self.assertNotIn('notification_origin', event.metadata)
        self.assertNotIn('gateway_completion_ids', event.metadata)
        authority = NS(runner=NS(_adapter_for_source=lambda source: adapter), producer_turns={})
        adapter.gateway_runner = NS(_session_key_for_source=lambda source: state.session_key)
        adapter._start_typing_refresh = lambda *args: None
        adapter._stop_typing_refresh = AsyncMock()
        native_open = lifecycle._open
        while hasattr(native_open, '__wrapped__'):
            native_open = native_open.__wrapped__
        self.assertIsNone(await native_open(authority, row, event))  # admitted automation has no native bracket
        token = n.turn.set(None)
        try:
            with patch.object(a, 'card_request', req), patch.object(a, 'process_display_enabled', return_value=True), \
                 patch.object(a, 'UPDATE_INTERVAL', 0), \
                 patch.object(a.bundled.FeishuAdapter, 'on_processing_start', new_callable=AsyncMock), \
                 patch.object(a.bundled.FeishuAdapter, 'on_processing_complete', new_callable=AsyncMock):
                bracket = await lifecycle._open(authority, row, event)
                self.assertIsNotNone(bracket)
                self.assertIs(n.turn.get(), state)
                self.assertEqual(state.pending, {})
                ctl, transport = fixtures.Acceptance.progress_runner(self, adapter)
                await ctl._send_progress_text(transport, 'fixture resumed terminal')
                self.assertIn('fixture resumed terminal', [b['text'] for b in state.blocks.values()])
                self.assertEqual(adapter._send_with_retry.await_count, 0)
                result, _ = await adapter.send_final_ledgered(event, state.session_key, 'verified final', None, reply_to=None)
                self.assertTrue(result.success, result.error)
                await lifecycle.close_producer_turn(authority, row['admission_id'], ProcessingOutcome.SUCCESS)
                self.assertEqual(adapter._send_with_retry.await_count, 1)
                self.assertEqual(adapter._send_with_retry.await_args.kwargs['reply_to'], original.message_id)
                card = c.build_card(state)
                self.assertEqual(state.phase, 'completed')
                self.assertTrue(state.stream_closed)
                self.assertFalse(card['config']['streaming_mode'])
                self.assertFalse(card['body']['elements'][0]['expanded'])
                self.assertNotIn('loading_icon', json.dumps(card))
        finally:
            n.turn.reset(token)
            x.release(state)

    async def test_restored_folded_completion_preserves_all_ids_without_matching_human_text(self):
        n.install()
        from gateway import session_producer_lifecycle as lifecycle
        state, adapter, _, _, _ = self.fixture()
        self.bind(state)
        row, event = self.stored_completion(state, ('deleg_fixture', 'deleg_second'))
        authority = NS(runner=NS(_adapter_for_source=lambda source: adapter))
        with patch.object(a.CardFeishuAdapter, 'on_processing_start', new_callable=AsyncMock), \
             patch.object(a.CardFeishuAdapter, '_start_typing_refresh', return_value=None):
            bracket = await lifecycle._open(authority, row, event)
        self.assertEqual(event.metadata['gateway_completion_ids'], ['deleg_fixture', 'deleg_second'])
        self.assertIsNotNone(bracket)
        # The same JSON written by a human is never a completion admission.
        event.internal = False
        event.metadata.clear()
        authority.producer_turns = {}
        await lifecycle._open(authority, row, event)
        self.assertNotIn('gateway_completion_ids', event.metadata)
        self.assertEqual(authority.producer_turns, {})
        # Diagnostic notices retain the core's independent delivery policy.
        row, event = self.stored_completion(state, category='diagnostic')
        await lifecycle._open(authority, row, event)
        self.assertNotIn('gateway_completion_ids', event.metadata)
        self.assertEqual(authority.producer_turns, {})
        x.release(state)

    async def test_unified_progress_order_and_expansion_follows_card_lifecycle(self):
        state, adapter, _, _, req = self.fixture()
        ctl = self.controller(state)
        self.bind(state)
        state.child_targets['deleg_fixture'][0] = 'CTO'
        with patch.object(a, 'card_request', req), patch.object(a, 'UPDATE_INTERVAL', 0):
            await state.put('parent progress', n.Purpose('process', 1))
            state.child_comments[('deleg_fixture', 0)] = ['child progress']
            x._child_progress(ctl, state, 'subagent.tool', 'terminal', 'native', {'command': 'pwd'},
                              {'delegation_id': 'deleg_fixture', 'task_index': 0})
            await x.drain(state)
            await state.put('parent validation', n.Purpose('process', 1))
            panel = c.build_card(state)['body']['elements'][0]
            self.assertTrue(panel['expanded'])
            self.assertEqual(panel['header']['title']['content'], '思考中')
            groups = [item for item in panel['elements'] if item['tag'] == 'collapsible_panel']
            self.assertEqual(len(groups), 1)
            self.assertEqual(groups[0]['header']['title']['content'], '委派进展')
            self.assertEqual(groups[0]['header']['title']['text_size'], 'notation')
            self.assertEqual(groups[0]['border'], panel['border'])
            self.assertTrue(groups[0]['expanded'])
            texts = [b['text'] for b in state.blocks.values()]
            self.assertEqual(texts[0], 'parent progress')
            self.assertTrue(texts[1].startswith('CTO · child progress\nCTO · '))
            self.assertIn('pwd', texts[1])
            self.assertEqual(texts[2], 'parent validation')
            x.release(state)
            await state.finish()
        closed = c.build_card(state)['body']['elements'][0]
        self.assertFalse(closed['expanded'])
        self.assertTrue(all(not item['expanded'] for item in closed['elements'] if item['tag'] == 'collapsible_panel'))

    async def test_one_progress_fold_per_task_even_when_parent_and_other_child_interleave(self):
        state, adapter, _, _, req = self.fixture()
        key=('batch',0);other=('batch',1)
        with patch.object(a,'card_request',req), patch.object(a,'UPDATE_INTERVAL',0):
            await state.put('CTO · first\n\n原生正文段落',n.Purpose('process',1),title='委派进展',group=key)
            await state.put('parent validation',n.Purpose('process',1))
            await state.put('CFO · first',n.Purpose('process',2),title='委派进展',group=other)
            await state.put('CTO · tool',n.Purpose('process',1),title='委派进展',group=key)
        blocks=list(state.blocks.values())
        self.assertEqual(len(blocks),3)
        self.assertEqual(blocks[0]['text'],'CTO · first\n\n原生正文段落\nCTO · tool')
        self.assertEqual(blocks[1]['text'],'parent validation')
        self.assertEqual(blocks[2]['text'],'CFO · first')
        panel=c.build_card(state)['body']['elements'][0]
        folds=[e for e in panel['elements'] if e['tag']=='collapsible_panel']
        self.assertEqual(len(folds),2)
        self.assertTrue(all(e['expanded'] for e in folds))

    async def test_long_progress_group_pages_losslessly_and_closes_all_continuations(self):
        state, adapter, _, _, req = self.fixture();state.page_budget=3500
        text='CTO · native progress line \n'*500
        with patch.object(a,'card_request',req), patch.object(a,'UPDATE_INTERVAL',0):
            await state.put(text,n.Purpose('process',1),title='委派进展',plain=True,group=('long',0))
            cards=c.build_cards(state)
            self.assertGreater(len(cards),1)
            parts=[fold['elements'][0]['text']['content'] for card in cards
                   for fold in card['body']['elements'][0]['elements']]
            self.assertEqual(''.join(parts),text)
            self.assertTrue(all(fold['expanded'] for card in cards for fold in card['body']['elements'][0]['elements']))
            await state.finish()
        cards=c.build_cards(state)
        self.assertTrue(all(not card['config']['streaming_mode'] for card in cards))
        self.assertTrue(all(not fold['expanded'] for card in cards for fold in card['body']['elements'][0]['elements']))

    async def test_pending_round_delivery_is_idempotent_ledgered_card_receipt_not_quoted_final(self):
        state, adapter, event, _, req = self.fixture();self.bind(state);self.ledger(adapter)
        text='已交 CTO 核实保存位置，等待结果。'
        with patch.object(a,'card_request',req), patch.object(a,'UPDATE_INTERVAL',0):
            replies=await asyncio.gather(*(self.with_state(state,adapter.send_final_ledgered,event,
                state.session_key,text,None,reply_to=None) for _ in range(3)))
        self.assertTrue(all(result.success for result,_ in replies))
        self.assertTrue(all(result.raw_response['card_message_id']=='om_process_fixture' for result,_ in replies))
        self.assertTrue(all(result.message_id in state.blocks for result,_ in replies))
        self.assertEqual(adapter._send_with_retry.await_count,0)
        self.assertEqual([b['text'] for b in state.blocks.values() if b['active']],[text])
        self.assertIsNone(state.final_result)
        self.assertEqual(state.phase,'running')
        self.assertTrue(state.pending)
        self.assertFalse(state.stream_closed)
        self.assertTrue(all(call.args[1].success for call in adapter._finalize_delivery_obligation.await_args_list))
        x.release(state)

    async def test_native_consumer_pending_receipt_cannot_satisfy_later_final_even_with_same_text(self):
        from gateway.stream_consumer import GatewayStreamConsumer
        n.install()
        state,adapter,event,_,req=self.fixture();self.bind(state);self.ledger(adapter)
        consumer=GatewayStreamConsumer(adapter,'oc_fixture',initial_reply_to_id=event.message_id)
        text='已接续检查。'
        with patch.object(a,'card_request',req),patch.object(a,'UPDATE_INTERVAL',0):
            # The native completed agentMessage may already have passed through interim delivery.
            await state.put(text,n.Purpose('process',id(consumer)))
            result=await self.with_state(state,adapter.send,'oc_fixture',text,lane='final',owner=id(consumer))
            self.assertTrue(result.success)
            self.assertEqual(adapter._send_with_retry.await_count,0)
            self.assertEqual([b['text'] for b in state.blocks.values() if b['active']],[text])
            text += ' 已补充本轮说明。'
            updated=await self.with_state(state,adapter.edit_message,'oc_fixture',result.message_id,text,
                                          lane='final',owner=id(consumer))
            self.assertTrue(updated.success)
            self.assertEqual(updated.message_id,result.message_id)
            self.assertEqual([b['text'] for b in state.blocks.values() if b['active']],[text])
            self.assertEqual(adapter._send_with_retry.await_count,0)
            token=n.turn.set(state)
            try:
                self.assertTrue(consumer.delivered_final_matches(text))
                self.assertTrue(consumer.has_durably_delivered_text(text))
                resumed=self.continuation(state)
                self.assertIs(x.resume(adapter,resumed,state.session_key),state)
                self.assertIsNone(state.pending_response)
                self.assertFalse(consumer.delivered_final_matches(text))
                result,_=await adapter.send_final_ledgered(resumed,state.session_key,text,None,reply_to=None)
            finally:n.turn.reset(token)
        self.assertTrue(result.success)
        self.assertEqual(adapter._send_with_retry.await_count,1)
        self.assertFalse(c.build_card(state)['config']['streaming_mode'])

    async def test_partial_completion_remains_process_until_last_delegation_finishes(self):
        state,adapter,event,_,req=self.fixture();self.bind(state,'first');self.bind(state,'second');self.ledger(adapter)
        with patch.object(a,'card_request',req),patch.object(a,'UPDATE_INTERVAL',0):
            await d.send_quoted_answer(state,adapter,event,'已交 CTO',None)
            event=self.continuation(state,['first']);x.resume(adapter,event,state.session_key)
            reply=await d.send_quoted_answer(state,adapter,event,'第一项返回，第二项仍在检查',None)
            self.assertTrue(reply.success)
            self.assertEqual(adapter._send_with_retry.await_count,0)
            self.assertEqual(list(state.pending),['second'])
            event=self.continuation(state,['second']);x.resume(adapter,event,state.session_key)
            reply=await d.send_quoted_answer(state,adapter,event,'已核验完毕',None)
        self.assertTrue(reply.success)
        self.assertEqual(adapter._send_with_retry.await_count,1)
        self.assertEqual(state.phase,'completed')

    async def test_failed_pending_publication_has_no_success_receipt_and_cancel_still_settles(self):
        state,adapter,event,_,_=self.fixture();self.bind(state);self.ledger(adapter)
        adapter.delete_message=AsyncMock(return_value=True)
        with patch.object(a,'card_request',side_effect=RuntimeError('fixture refusal')):
            result,_=await self.with_state(state,adapter.send_final_ledgered,event,state.session_key,
                                          '已交 CTO',None,reply_to=None)
        self.assertFalse(result.success)
        self.assertIsNone(state.pending_response)
        self.assertIsNone(state.final_result)
        self.assertEqual(adapter._send_with_retry.await_count,0)
        self.assertFalse(adapter._finalize_delivery_obligation.await_args.args[1].success)
        with patch.object(a.bundled.FeishuAdapter,'on_processing_complete',new_callable=AsyncMock):
            await self.with_state(state,adapter.on_processing_complete,event,ProcessingOutcome.CANCELLED)
        self.assertFalse(state.pending)
        self.assertEqual(state.phase,'cancelled')
