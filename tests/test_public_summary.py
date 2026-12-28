"""Only the provider's typed public summary may enter native Feishu progress."""
import asyncio
import json
from queue import Queue
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from agent.codex_responses_adapter import _normalize_codex_response
from agent.turn_response_intake import _relay_thinking
from gateway.config import Platform
from hermes_cli.plugins import PluginManager
import test_acceptance
from test_acceptance import a, c, d, n, pkg

u = pkg.turn_usage


def normalized_receipt(*, public=True):
    summary = [NS(type='summary_text', text='已核对文件格式。')] if public else []
    return _normalize_codex_response(NS(status='completed', output=[
        NS(type='reasoning', id='rs_fixture', status='completed', summary=summary,
           text='UNTYPED_RAW_SENTINEL', encrypted_content='ENCRYPTED_SENTINEL'),
        NS(type='message', role='assistant', phase='final_answer', status='completed',
           content=[NS(type='output_text', text='FINAL_SENTINEL')]),
    ]), issuer_kind='codex_backend')[0]


class PublicSummaryTests(unittest.IsolatedAsyncioTestCase):
    def fixture(self, *, thinking=True, cost=True, chat_type='dm'):
        state, adapter, event, ops, request = test_acceptance.Acceptance.fixture(self)
        event.source.chat_type = chat_type
        state = a.NativeTurnCard(adapter, event, 'route', clock=lambda: 0, footer={'show_cost': cost})
        runner, transport = test_acceptance.Acceptance.progress_runner(self, adapter)
        runner._ctx.__dict__.update(
            source=event.source, session_key='route', session_id='fixture-session',
            inbound_message_id=event.message_id, progress_queue=Queue(), _thinking_enabled=thinking,
            _status_adapter=adapter, _live_status_adapter=None, log_queue=None, _run_still_current=lambda: True,
        )
        return state, runner, transport, adapter, event, ops, request

    def run_hook(self, state, runner, body, *, streamed=True, receiver=None, native_preview=None):
        agent = NS(session_api_calls=0, _native_reasoning_streamed=streamed,
                   reasoning_callback=receiver, tool_progress_callback=runner.progress_callback,
                   _extract_reasoning=lambda message: message.reasoning)
        manager = PluginManager()
        manager._hooks['post_api_request'] = [u.record_response]
        def native(_runner, _agent):
            def emit(message=None, **overrides):
                fields = dict(task_id='fixture-session', turn_id='native-turn', api_request_id='native-call',
                              provider='openai-codex', api_mode='codex_responses', model='gpt-6.2-sol',
                              usage={'input_tokens': 12, 'output_tokens': 3}, assistant_message=message)
                fields.update(overrides)
                manager.invoke_hook('post_api_request', **fields)
            body(emit, _runner)
            if native_preview is not None:
                _relay_thinking(_agent, '', native_preview)
            return {'completed': True}
        token = n.turn.set(state)
        try:
            u._observe(native)(runner, agent)
        finally:
            n.turn.reset(token)

    async def test_real_codex_normalization_to_native_card_once_with_cost_and_quote(self):
        n.install()
        state, runner, transport, adapter, event, ops, request = self.fixture(chat_type='group')
        receipt = normalized_receipt()
        self.assertEqual(receipt.codex_reasoning_items[0]['summary'][0]['type'], 'summary_text')

        def calls(emit, ctl):
            emit(receipt)
            emit(receipt)

        # The actual triggering group sender is known; the native quoted reply needs no lookup.
        event.source.user_id = 'ou_fixture'
        with patch('hermes_cli.plugin_sdk.facts.event_cost', return_value={'status': 'included', 'amount_usd': 0}), \
                patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
            await asyncio.to_thread(self.run_hook, state, runner, calls, native_preview=receipt)
            self.assertEqual(runner._ctx.progress_queue.qsize(), 1)
            text = runner._ctx.progress_queue.get_nowait()
            self.assertEqual(text, '💬 已核对文件格式。')
            token = n.turn.set(state)
            try:
                self.assertTrue((await runner._send_progress_text(transport, text)).success)
                state.clock = lambda: 3.2
                result = await d.send_quoted_answer(state, adapter, event, 'FINAL_SENTINEL', {})
            finally:
                n.turn.reset(token)
        self.assertTrue(result.success)
        self.assertEqual(adapter._send_with_retry.await_args.kwargs.get('reply_to'), event.message_id)
        self.assertIn('FINAL_SENTINEL', adapter._send_with_retry.await_args.kwargs['content'])
        self.assertIn('ou_fixture', adapter._send_with_retry.await_args.kwargs['content'])
        rendered = json.dumps([body for _, _, body in ops], ensure_ascii=False)
        self.assertIn('💬 已核对文件格式。', rendered)
        self.assertNotIn('思考摘要：', rendered)
        for hidden in ('RAW_SENTINEL', 'ENCRYPTED_SENTINEL', 'FINAL_SENTINEL'):
            self.assertNotIn(hidden, rendered)
        self.assertIn('费用计入订阅', rendered)
        self.assertEqual(len(state.blocks), 1)

    async def test_thinking_off_and_missing_typed_summary_stays_silent(self):
        n.install()
        for thinking, public in ((False, True), (True, False)):
            state, runner, *_ = self.fixture(thinking=thinking, cost=False)
            def calls(emit, ctl):
                emit(normalized_receipt(public=public))
            self.run_hook(state, runner, calls)
            self.assertTrue(runner._ctx.progress_queue.empty())
            self.assertEqual(state.usage_label(), '')

    async def test_thinking_on_independent_of_cost_and_unknown_providers(self):
        n.install()
        state, runner, *_ = self.fixture(thinking=True, cost=False)
        def calls(emit, _):
            receipt = normalized_receipt()
            emit(receipt, provider='deepseek', api_mode='chat_completions', api_request_id='fallback')
            emit(receipt, task_id='another-task', api_request_id='child')
            emit(receipt, api_request_id='permitted')
        self.run_hook(state, runner, calls)
        self.assertEqual(runner._ctx.progress_queue.qsize(), 1)
        self.assertEqual(runner._ctx.progress_queue.get_nowait(), '💬 已核对文件格式。')
        self.assertEqual(state.usage_label(), '')

    async def test_existing_native_preview_and_reasoning_receiver_not_intercepted(self):
        n.install()
        receipt = normalized_receipt()
        def calls(emit, _):
            emit(receipt)

        state, runner, *_ = self.fixture(cost=False)
        self.run_hook(state, runner, calls, streamed=False, native_preview=receipt)
        # Official completed-preview path continues unchanged, no second plugin-rendered summary.
        native = runner._ctx.progress_queue.get_nowait()
        self.assertIn('已核对文件格式。', native)
        self.assertNotIn('思考摘要：', native)
        self.assertTrue(runner._ctx.progress_queue.empty())

        state, runner, *_ = self.fixture(cost=False)
        self.run_hook(state, runner, calls, receiver=lambda public_text: None, native_preview=receipt)
        # A previously configured reasoning receiver owns this path; do not publish again.
        self.assertTrue(runner._ctx.progress_queue.empty())

    async def test_wrong_message_channel_thread_or_cancelled_card_cannot_receive_summary(self):
        n.install()
        def calls(emit, _):
            emit(normalized_receipt())
        for mismatch in ('inbound_message_id', 'channel', 'thread', 'cancelled'):
            state, runner, *_ = self.fixture(thinking=True, cost=False)
            if mismatch == 'inbound_message_id':
                runner._ctx.inbound_message_id = 'different-turn'
            elif mismatch == 'channel':
                runner._ctx.source = NS(platform=Platform.TELEGRAM,
                                        chat_id='different-chat')
            elif mismatch == 'thread':
                state.event.source.thread_id = 'original-topic'
                runner._ctx.source = NS(platform=state.event.source.platform,
                                        chat_id=state.event.source.chat_id, thread_id='different-topic')
            elif mismatch == 'cancelled':
                state.phase = 'cancelled'
            self.run_hook(state, runner, calls)
            self.assertTrue(runner._ctx.progress_queue.empty(), mismatch)

    async def test_distinct_requests_deduplicate_exact_receipts_not_similar_text(self):
        n.install()
        state, runner, *_ = self.fixture(cost=False)
        def calls(emit, _):
            # Duplicated provider item within one request cannot print twice; a real
            # subsequent request may legitimately return the same public progress.
            receipt = normalized_receipt()
            receipt.codex_reasoning_items += receipt.codex_reasoning_items[:]
            emit(receipt)
            emit(receipt)
            emit(receipt, api_request_id='native-call-2')
        self.run_hook(state, runner, calls)
        self.assertEqual(runner._ctx.progress_queue.qsize(), 2)
        for _ in (1, 2):
            self.assertEqual(runner._ctx.progress_queue.get_nowait().count('已核对文件格式。'), 1)
