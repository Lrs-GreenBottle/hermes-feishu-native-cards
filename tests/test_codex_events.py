"""Real plugin turn ownership and Codex wire fixtures, without network calls."""
import asyncio
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

import test_public_summary as base
from test_acceptance import a, n, pkg

u = base.u


class CodexEvents(unittest.IsolatedAsyncioTestCase):
    fixture = base.PublicSummaryTests.fixture

    async def asyncSetUp(self):
        n.install()

    async def exercise(self, mode, thinking, interim, body):
        state, runner, _, adapter, _, _, request = self.fixture(thinking=thinking)
        adapter.delete_message = AsyncMock(return_value=True)
        echo = Mock() if interim else None
        agent = NS(api_mode=mode, provider='openai-codex', reasoning_callback=None,
                   interim_assistant_callback=echo, _visible_commentary=str.strip,
                   _stream_writer_superseded=lambda: False, session_api_calls=0)
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
                await state.flush_live()
                await asyncio.to_thread(u._observe(body), runner, agent)
                state.prepare_final('ANSWER')
                await state.finish()
                self.assertIs(agent.interim_assistant_callback, echo)
                if echo:
                    echo.assert_not_called()
                self.assertTrue(runner._ctx.progress_queue.empty())
                self.assertEqual(adapter._send_raw_message.await_count, 1)
                return [b['text'] for b in state.blocks.values() if b['active']]
        finally:
            n.turn.reset(token)

    async def test_responses_switches_replay_and_native_echo(self):
        def native(runner, agent):
            source = pkg.codex_events
            item = dict(type='message', phase='commentary', id='m1',
                        content=[dict(type='output_text', text='PUBLIC')])
            summary = dict(type='reasoning', id='r1', summary=[dict(type='summary_text', text='SUMMARY')])
            output = [summary, item, dict(item, id='m2'), dict(item, phase='analysis', id='m3'),
                      dict(item, phase='final_answer', id='m4')]
            frames = [dict(type='response.reasoning_summary_text.done', item_id='r1', text='SUMMARY'),
                      dict(type='response.reasoning_text.delta', delta='HIDDEN')]
            frames.extend(dict(type='response.output_item.done', item=obj) for obj in output)
            frames.append(dict(type='response.completed', response=dict(output=output)))

            def call(agent):
                def consume(**kwargs):
                    for event in frames:
                        kwargs['on_event'](event)
                source._consume(consume)(on_event=lambda event: None, interrupt_check=lambda: False)
            source._run(call)(agent)
            if agent.interim_assistant_callback:
                agent.interim_assistant_callback('PUBLIC', already_streamed=False)
            agent._native_reasoning_streamed = True
            u.record_response(task_id='fixture-session', turn_id='t', api_request_id='req',
                              api_mode=agent.api_mode, provider=agent.provider,
                              assistant_message=NS(codex_reasoning_items=[summary]))
            runner.progress_callback('reasoning.available', '_thinking', 'PUBLIC', None)
            return {}

        for thinking in (True, False):
            for interim in (True, False):
                texts = await self.exercise('codex_responses', thinking, interim, native)
                expected = (['思考摘要：SUMMARY'] if thinking else []) + (['PUBLIC', 'PUBLIC'] if interim else [])
                self.assertEqual(texts, expected)

    async def test_app_server_display_bridge_separates_answer_and_commentary(self):
        def native(runner, agent):
            def downstream(note):
                if note['method'] == 'item/agentMessage/delta':
                    self.assertEqual(note['params']['itemId'], 'final_answer')
                if note['method'] == 'item/completed':
                    agent.interim_assistant_callback(note['params']['item']['text'])
            receive = pkg.codex_events.app_server_bridge(lambda agent: downstream)(agent)
            for phase, text in [('commentary', 'PUBLIC'), ('final_answer', 'ANSWER')]:
                item = dict(type='agentMessage', phase=phase, id=phase, text=text)
                for method in ('item/started', 'item/agentMessage/delta', 'item/completed', 'item/completed'):
                    receive(dict(method=method, params=dict(turnId='t', itemId=phase, item=item)))
            return {}
        self.assertEqual(await self.exercise('codex_app_server', False, True, native), ['PUBLIC'])

    async def test_superseded_and_cancelled_streams_are_silent(self):
        def native(runner, agent):
            source = pkg.codex_events
            def call(agent):
                def consume(**kwargs):
                    agent._active_codex_stream_request_token = object()
                    kwargs['on_event'](dict(type='response.reasoning_summary_text.done', item_id='r', text='STALE'))
                source._consume(consume)(on_event=lambda event: None, interrupt_check=lambda: False)
            agent._active_codex_stream_request_token = object()
            source._run(call)(agent)
            runner._ctx._run_still_current = lambda: False
            agent._feishu_public_events.item(dict(type='reasoning', id='c', summary=['STALE']), 't', True)
            return {}
        self.assertEqual(await self.exercise('codex_responses', True, True, native), [])
