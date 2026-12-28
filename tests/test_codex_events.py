"""Replay Codex's two live transport entry points against the actual Feishu adapter."""
import asyncio
import json
import time
import unittest
from threading import Event
from importlib import import_module
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

import test_public_summary as base
from test_acceptance import a, d, n, pkg

u = base.u


def message(ident, text='', phase=None):
    return dict(type='message', role='assistant', id=ident, phase=phase,
                content=[dict(type='output_text', text=text)])


def item_frame(item, *, done=True, index=None):
    return dict(type='response.output_item.' + ('done' if done else 'added'), item=item, output_index=index)


def text_frame(ident, delta, index=0):
    return dict(type='response.output_text.delta', item_id=ident, delta=delta, content_index=index)


def summary_frame(ident, delta, sequence=None, index=0):
    return dict(type='response.reasoning_summary_text.delta', item_id=ident, delta=delta,
                sequence_number=sequence, summary_index=index)


class CodexEvents(unittest.IsolatedAsyncioTestCase):
    fixture = base.PublicSummaryTests.fixture

    async def asyncSetUp(self):
        n.install()
        self.events = import_module(pkg.__name__ + '.codex_events')

    async def exercise(self, mode, body, *, thinking=True, interim=True, show=True, final='ANSWER'):
        state, runner, _, adapter, event, ops, request = self.fixture(thinking=thinking)
        adapter.delete_message = AsyncMock(return_value=True)
        echo = Mock() if interim else None
        agent = NS(api_mode=mode, provider='openai-codex', reasoning_callback=None,
                   interim_assistant_callback=echo, show_commentary=show,
                   _stream_writer_superseded=lambda: False, session_api_calls=0,
                   _emit_interim_assistant_message=(lambda msg: echo(msg) if echo else None))
        native_method = agent._emit_interim_assistant_message

        async def after_live():
            while state.public_items or state.public_task:
                await asyncio.sleep(.001)
            return [b['text'] for b in state.blocks.values() if b['active']]

        def live():
            return asyncio.run_coroutine_threadsafe(after_live(), state.loop).result(timeout=3)

        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
                await state.flush_live()
                await asyncio.to_thread(u._observe(lambda runner, agent: body(runner, agent, live)), runner, agent)
                self.assertTrue((await d.send_quoted_answer(state, adapter, event, final, {})).success)
                self.assertEqual(adapter._send_with_retry.await_args.kwargs['reply_to'], event.message_id)
                self.assertIn(final, adapter._send_with_retry.await_args.kwargs['content'])
                self.assertIs(agent._emit_interim_assistant_message, native_method)
                self.assertIs(agent.interim_assistant_callback, echo)
                if echo is not None:
                    echo.assert_not_called()
                self.assertTrue(runner._ctx.progress_queue.empty())
                self.assertEqual(adapter._send_raw_message.await_count, 1)
                return [b['text'] for b in state.blocks.values() if b['active']], json.dumps(
                    [body for _, _, body in ops], ensure_ascii=False)
        finally:
            n.turn.reset(token)

    def responses(self, agent, frames, **kwargs):
        from agent import codex_runtime as runtime
        # Use the installed real assembler and the same on_event / commentary callback order.
        return self.events._run(lambda _agent: runtime._consume_codex_event_stream(
            frames, model='fixture', on_event=lambda _: None, interrupt_check=lambda: False, **kwargs))(agent)

    async def test_responses_streams_public_parts_on_one_card_before_tools(self):
        def native(runner, agent, live):
            summary = dict(type='reasoning', id='r1', summary=[dict(type='summary_text', text='FIRST SECOND')])
            comment = message('m1', '已核对，再检查。', 'commentary')

            def frames():
                first = summary_frame('r1', 'FIRST ', 1)
                yield first
                yield first  # Replayed frame identity, not a second chunk.
                self.assertEqual(live(), ['FIRST'])
                yield summary_frame('r1', 'SECOND', 2)
                yield item_frame(message('m1', phase='commentary'), done=False)
                yield text_frame('m1', '已核对，')
                self.assertEqual(live(), ['FIRST SECOND', '💬 已核对，'])
                yield item_frame(summary)
                yield text_frame('m1', '再检查。', 1)
                yield item_frame(comment)
                yield item_frame(dict(type='function_call', id='tool1', call_id='call1', name='fixture'), done=False)
                yield item_frame(message('final', 'ANSWER', 'final_answer'))
                yield dict(type='response.completed', response=dict(output=[summary, comment]))
                # The assembler stops at the terminal; never depend on another frame after it.
            self.responses(agent, frames(), on_commentary_message=lambda text: agent.interim_assistant_callback(text))
            agent._emit_interim_assistant_message({'codex_message_items': [comment]})
            agent._native_reasoning_streamed = True
            u.record_response(task_id='fixture-session', turn_id='t', api_request_id='req',
                              api_mode=agent.api_mode, provider=agent.provider,
                              assistant_message=NS(codex_reasoning_items=[summary]))
            runner.progress_callback('reasoning.available', '_thinking', 'LEGACY_ECHO', None)
            self.assertEqual(live(), ['FIRST SECOND', '💬 已核对，再检查。'])
            return {}

        texts, wire = await self.exercise('codex_responses', native)
        self.assertEqual(texts, ['FIRST SECOND', '💬 已核对，再检查。'])
        self.assertNotIn('ANSWER', wire)
        self.assertNotIn('LEGACY_ECHO', wire)

    async def test_replayed_commentary_done_keeps_original_native_callback_ownership(self):
        def native(runner, agent, live):
            comment = message('m1', '公开进度。', 'commentary')
            frame = dict(item_frame(comment), sequence_number=42)
            def frames():
                yield frame
                self.assertEqual(live(), ['💬 公开进度。'])
                yield frame  # same wire sequence, real assembler still invokes commentary
                yield dict(item_frame(message('m2', '公开进度。', 'commentary')), sequence_number=43)
                yield dict(type='response.completed')
            self.responses(agent, frames(), on_commentary_message=agent.interim_assistant_callback)
            self.assertEqual(live(), ['💬 公开进度。', '💬 公开进度。'])
            return {}

        texts, _ = await self.exercise('codex_responses', native)
        self.assertEqual(texts, ['💬 公开进度。', '💬 公开进度。'])

    async def test_public_styles_preserve_model_supplied_prefixes(self):
        def native(runner, agent, live):
            summary = dict(type='reasoning', id='r1', summary=[
                dict(type='summary_text', text='思考摘要：模型原文。')])
            def frames():
                yield item_frame(summary)
                yield item_frame(message('m1', phase='commentary'), done=False)
                yield text_frame('m1', '💬 已检查。')
                self.assertEqual(live(), ['思考摘要：模型原文。', '💬 已检查。'])
                yield text_frame('m1', '继续。')
                yield item_frame(message('m1', '💬 已检查。继续。', 'commentary'))
                yield item_frame(message('m2', '下一步。', 'commentary'))
                yield dict(type='response.completed')
            self.responses(agent, frames(), on_commentary_message=agent.interim_assistant_callback)
            self.assertEqual(live(), ['思考摘要：模型原文。', '💬 已检查。继续。', '💬 下一步。'])
            return {}
        texts, wire = await self.exercise('codex_responses', native)
        self.assertEqual(texts, ['思考摘要：模型原文。', '💬 已检查。继续。', '💬 下一步。'])
        self.assertNotIn('💬 💬', wire)
        self.assertNotIn('ANSWER', wire)

    async def test_unphased_public_text_waits_for_tool_proof_and_never_owns_final(self):
        def native(runner, agent, live):
            before = message('old', 'PUBLIC')
            after = message('new', 'ANSWER')
            tool = dict(type='function_call', id='call', name='fixture')

            def frames():
                yield item_frame(message('old'), done=False, index=0)
                yield text_frame('old', 'PUB')
                self.assertEqual(live(), [])
                yield text_frame('old', 'LIC')
                yield item_frame(tool, done=False, index=1)
                self.assertEqual(live(), ['💬 PUBLIC'])
                yield item_frame(before, index=0)
                yield item_frame(message('new'), done=False, index=2)
                yield text_frame('new', 'ANSWER')
                yield item_frame(after, index=2)
                yield item_frame(tool, index=1)  # The same tool finishing is not a new boundary.
                yield dict(type='response.completed', response=dict(output=[before, tool, after]))
            self.responses(agent, frames())
            agent._emit_interim_assistant_message({'codex_message_items': [before, after], 'tool_calls': [{}]})
            self.assertEqual(live(), ['💬 PUBLIC'])
            return {}
        texts, wire = await self.exercise('codex_responses', native)
        self.assertEqual(texts, ['💬 PUBLIC'])
        self.assertNotIn('ANSWER', wire)

    async def test_display_switches_and_distinct_ids_with_same_words(self):
        def native(runner, agent, live):
            self.responses(agent, iter([
                summary_frame('r1', 'SUMMARY'),  # No completed summary event.
                item_frame(message('m1', 'REPEAT', 'commentary')),
                item_frame(message('m2', 'REPEAT', 'commentary')),
                item_frame(message('m3', 'PRIVATE_LANE', 'analysis')),
                dict(type='response.reasoning_text.delta', delta='PRIVATE_CHANNEL'),
            ]))
            live()
            return {}

        for thinking, interim, show in [(True, True, True), (True, True, False), (True, False, True),
                                         (False, True, True), (False, False, True)]:
            texts, wire = await self.exercise('codex_responses', native, thinking=thinking, interim=interim,
                                              show=show, final='REPEAT')
            expected = (['SUMMARY'] if thinking else []) + (['💬 REPEAT', '💬 REPEAT'] if interim and show else [])
            self.assertEqual(texts, expected)
            self.assertNotIn('PRIVATE_', wire)

    async def test_app_server_real_bridge_separates_summary_commentary_tools_and_final(self):
        def native(runner, agent, live):
            from agent import codex_runtime as runtime
            agent._fire_stream_delta, agent._fire_reasoning_delta = Mock(), Mock()
            agent._touch_activity = Mock()
            agent.tool_progress_callback = Mock()
            receive = runtime.make_codex_app_server_event_bridge(agent)
            def send(method, **params):
                receive(dict(method='item/' + method, params=dict(turnId='t', **params)))
            send('reasoning/summaryTextDelta', itemId='r', summaryIndex=0, delta='公开摘要。')
            self.assertEqual(live(), ['公开摘要。'])
            send('reasoning/textDelta', itemId='r', delta='PRIVATE_CHANNEL')
            send('completed', item=dict(type='reasoning', id='r', summary=['公开摘要。'], content=['PRIVATE_ITEM']))
            mid = dict(type='agentMessage', phase='commentary', id='m')
            send('started', item=mid)
            agent._touch_activity.reset_mock()
            send('agentMessage/delta', itemId='m', delta='中途')
            agent._touch_activity.assert_called_once_with('codex app-server: item/agentMessage/delta')
            self.assertEqual(live(), ['公开摘要。', '💬 中途'])
            send('completed', item=dict(mid, text='中途说明'))
            send('completed', item=dict(mid, text='中途说明'))
            send('completed', item=dict(type='agentMessage', id='u', text='下一步查工具'))
            self.assertEqual(live(), ['公开摘要。', '💬 中途说明'])
            send('started', item=dict(type='commandExecution', id='tool'))
            self.assertEqual(live(), ['公开摘要。', '💬 中途说明', '💬 下一步查工具'])
            agent.tool_progress_callback.assert_called_once()
            final = dict(type='agentMessage', phase='final_answer', id='f')
            send('started', item=final)
            send('agentMessage/delta', itemId='f', delta='ANSWER')
            send('completed', item=dict(final, text='ANSWER'))
            agent._fire_stream_delta.assert_called_once_with('ANSWER')
            return {}

        texts, wire = await self.exercise('codex_app_server', native)
        self.assertEqual(texts, ['公开摘要。', '💬 中途说明', '💬 下一步查工具'])
        self.assertNotIn('PRIVATE_', wire)
        self.assertNotIn('ANSWER', wire)

    async def test_streaming_keeps_private_tags_and_partial_secrets_off_wire(self):
        def native(runner, agent, live):
            def frames():
                yield item_frame(message('m', phase='commentary'), done=False)
                yield text_frame('m', '公开。<thi')
                self.assertEqual(live(), ['💬 公开。'])
                yield text_frame('m', 'nk>PRIVATE_TAG')
                self.assertEqual(live(), ['💬 公开。'])
                yield text_frame('m', '</think>\npassword: UNSETTLED')
                self.assertEqual(live(), ['💬 公开。'])
                yield item_frame(message('m', '公开。<think>PRIVATE_TAG</think>', 'commentary'))
            self.responses(agent, frames())
            live()
            return {}
        texts, wire = await self.exercise('codex_responses', native)
        self.assertEqual(texts, ['💬 公开。'])
        self.assertNotIn('PRIVATE_TAG', wire)
        self.assertNotIn('UNSETTLED', wire)
        self.assertNotIn('<thi', wire)

    async def test_superseded_cancelled_and_unclassified_frames_are_silent(self):
        def native(runner, agent, live):
            def frames():
                yield item_frame(message('m'), done=False)
                yield text_frame('m', 'FINAL_LIKE')
                yield summary_frame('already', '')  # no invented progress
                agent._active_codex_stream_request_token = object()
                yield summary_frame('stale', 'STALE')
            agent._active_codex_stream_request_token = object()
            self.responses(agent, frames())
            runner._ctx._run_still_current = lambda: False
            agent._feishu_public_events.item(dict(type='reasoning', id='c', summary=['CANCELLED']), 't', app=True)
            self.assertEqual(live(), [])
            return {}
        texts, wire = await self.exercise('codex_responses', native)
        self.assertEqual(texts, [])
        self.assertNotIn('FINAL_LIKE', wire)
        self.assertNotIn('STALE', wire)
        self.assertNotIn('CANCELLED', wire)

    async def test_first_public_progress_does_not_wait_for_initial_card_throttle(self):
        for short in (True, False):
            with self.subTest(short=short):
                await self.first_public_progress(short)

    async def first_public_progress(self, short):
        state, runner, _, adapter, event, ops, request = self.fixture()
        state.clock = time.monotonic
        state.started_at = state.clock()
        adapter.delete_message = AsyncMock(return_value=True)
        agent = NS(api_mode='codex_responses', provider='openai-codex', reasoning_callback=None,
                   _stream_writer_superseded=lambda: False)
        first_written, increment_written = Event(), Event()

        async def card_request(*args):
            result = await request(*args)
            _, method, _, body = args
            if method == 'PUT' and '实时第一条' in str(body):
                (increment_written if '后续更新' in str(body) else first_written).set()
            return result

        def native(runner, agent):
            def frames():
                if short:
                    yield dict(type='response.reasoning_summary_text.done', item_id='public',
                               summary_index=0, text='实时第一条。')
                    time.sleep(.055)  # simulated model work, not a delay in the plugin
                    self.assertTrue(first_written.is_set())
                else:
                    yield summary_frame('public', '实时第一条。')
                    self.assertTrue(first_written.wait(.055))
                    yield summary_frame('public', '后续更新。')
                    # Subsequent deltas still use the regular rate limit.
                    self.assertFalse(increment_written.wait(.055))
                    self.assertTrue(increment_written.wait(1))
                yield dict(type='response.completed')
            self.responses(agent, frames())
            return {}

        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', card_request):
                self.assertEqual(a.UPDATE_INTERVAL, .12)
                await state.flush_live()
                await asyncio.to_thread(u._observe(native), runner, agent)
                self.assertTrue((await d.send_quoted_answer(state, adapter, event, 'ANSWER', {})).success)
                self.assertEqual(adapter._send_with_retry.await_args.kwargs['reply_to'], event.message_id)
                self.assertEqual(adapter._send_raw_message.await_count, 1)
                self.assertEqual(len(state.public_handles), 1)
        finally:
            state.phase = 'cancelled'
            state.stop_public()
            n.turn.reset(token)

    async def test_new_public_event_wakes_throttled_revision_before_short_task_finishes(self):
        state, runner, _, adapter, event, ops, request = self.fixture()
        state.clock = time.monotonic
        state.started_at = state.clock()
        adapter.delete_message = AsyncMock(return_value=True)
        agent = NS(api_mode='codex_responses', provider='openai-codex', reasoning_callback=None,
                   interim_assistant_callback=Mock(), _stream_writer_superseded=lambda: False)
        first_written, second_written = Event(), Event()
        public_updates = []

        async def card_request(*args):
            result = await request(*args)
            _, method, _, body = args
            if method == 'PUT':
                wire = str(body)
                public_updates.append(wire)
                if '独立事件二' in wire:
                    second_written.set()
                elif '独立事件一' in wire:
                    first_written.set()
            return result

        def native(runner, agent):
            def frames():
                yield summary_frame('r1', '独立事件一。')
                self.assertTrue(first_written.wait(.055))
                yield summary_frame('r1', '合并增量。')
                time.sleep(.010)  # the same-item sender is in its ordinary throttle window
                yield item_frame(message('m2', '独立事件二。', 'commentary'))
                time.sleep(.055)
                self.assertTrue(second_written.is_set())
                self.assertEqual(len(public_updates), 2)
                self.assertIn('合并增量', public_updates[-1])
                yield dict(type='response.completed')
            self.responses(agent, frames())
            return {}

        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', card_request):
                self.assertEqual(a.UPDATE_INTERVAL, .12)
                await state.flush_live()
                await asyncio.to_thread(u._observe(native), runner, agent)
                self.assertTrue((await d.send_quoted_answer(state, adapter, event, 'ANSWER', {})).success)
                self.assertEqual(adapter._send_with_retry.await_args.kwargs['reply_to'], event.message_id)
                self.assertEqual(adapter._send_raw_message.await_count, 1)
                self.assertEqual(len(state.public_handles), 2)
        finally:
            state.phase = 'cancelled'
            state.stop_public()
            n.turn.reset(token)

    async def test_public_batches_coalesce_without_blocking_final_reply(self):
        state, runner, _, adapter, event, ops, request = self.fixture()
        adapter.delete_message = AsyncMock(return_value=True)
        agent = NS(api_mode='codex_responses', provider='openai-codex', reasoning_callback=None,
                   _stream_writer_superseded=lambda: False)
        started = asyncio.Event()
        cancelled = asyncio.Event()
        stalled = asyncio.Event()

        async def delayed_card(*args):
            _, method, _, body = args
            if method == 'PUT' and '进度片段' in str(body) and not started.is_set():
                started.set()
                try:
                    await stalled.wait()
                finally:
                    cancelled.set()
            return await request(*args)

        async def wait_until_sending():
            await started.wait()

        def native(runner, agent):
            frames = [summary_frame('r', '进度片段 ', sequence=i) for i in range(30)]
            self.responses(agent, [*frames, dict(type='response.completed')])
            asyncio.run_coroutine_threadsafe(wait_until_sending(), state.loop).result(3)
            return {}

        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', delayed_card), patch.object(a, 'UPDATE_INTERVAL', .12):
                await state.flush_live()
                await asyncio.to_thread(u._observe(native), runner, agent)
                async with asyncio.timeout(1):
                    self.assertTrue((await d.send_quoted_answer(state, adapter, event, 'ANSWER', {})).success)
                self.assertTrue(cancelled.is_set())
                self.assertFalse(stalled.is_set())
                self.assertEqual(len(state.public_handles), 1)
                self.assertEqual(adapter._send_with_retry.await_args.kwargs['reply_to'], event.message_id)
        finally:
            stalled.set()
            n.turn.reset(token)

    async def test_final_does_not_backfill_unsent_wire_progress(self):
        state, runner, _, adapter, event, ops, request = self.fixture()
        adapter.delete_message = AsyncMock(return_value=True)
        agent = NS(api_mode='codex_responses', provider='openai-codex', reasoning_callback=None,
                   _stream_writer_superseded=lambda: False)
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
                await state.flush_live()
                u._observe(lambda _, agent: self.responses(agent, [
                    summary_frame('r', 'TOO_LATE'), dict(type='response.completed'),
                ]))(runner, agent)
                self.assertTrue(state.public_items)
                self.assertTrue((await d.send_quoted_answer(state, adapter, event, 'ANSWER', {})).success)
                self.assertFalse(state.public_items)
                self.assertNotIn('TOO_LATE', str(ops))
                self.assertEqual(adapter._send_with_retry.await_args.kwargs['reply_to'], event.message_id)
        finally:
            n.turn.reset(token)
