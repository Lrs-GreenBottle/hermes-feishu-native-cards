"""Per-turn receipts feed the real CardKit finalization and quoted reply; no model/network calls."""
import asyncio
import json
import unittest
from types import SimpleNamespace as NS
from unittest.mock import patch

import test_acceptance
from test_acceptance import a, c, d, n, pkg
from hermes_cli.plugins import PluginManager

u = pkg.turn_usage


class TurnUsageTests(unittest.IsolatedAsyncioTestCase):
    def fixture(self, *, message_id='om_fixture_request', chat_type='dm', enabled=True):
        state, adapter, event, ops, request = test_acceptance.Acceptance.fixture(self)
        event.message_id, event.source.chat_type = message_id, chat_type
        state = a.NativeTurnCard(adapter, event, 'route', clock=lambda: 0, footer={'show_cost': enabled})
        owner = NS(_ctx=NS(source=event.source, session_id='same-session', session_key='route',
                           inbound_message_id=message_id))
        return state, owner, adapter, event, ops, request

    def run_turn(self, state, owner, native, *, previous=10):
        agent = NS(session_api_calls=previous)
        token = n.turn.set(state)
        try:
            return u._observe(native)(owner, agent)
        finally:
            n.turn.reset(token)

    async def test_official_request_receipts_and_real_cardkit_final(self):
        state, owner, adapter, event, ops, request = self.fixture()
        manager = PluginManager()
        manager._hooks['post_api_request'] = [u.record_response]

        def native(_runner, agent):
            def call(req, model, provider, usage, *, task='same-session'):
                manager.invoke_hook('post_api_request', task_id=task, turn_id='turn-1', api_request_id=req,
                                    usage=usage, model=model, provider=provider)
            first = {'input_tokens': 7840, 'output_tokens': 580, 'cache_read_tokens': 440, 'cache_write_tokens': 20}
            call('first', 'gpt-6.2-sol', 'openai-codex', first)
            call('first', 'gpt-6.2-sol', 'openai-codex', first)  # duplicated observer, not another charge
            call('child', 'gpt-6.2-sol', 'openai-codex', first, task='child-session')  # exclude delegation
            call('next', 'deepseek-flash', 'deepseek', {'input_tokens': 2100, 'output_tokens': 100})
            agent.session_api_calls += 2
            return {'final_response': 'fixture answer', 'completed': True}

        # Quote the exact network result as configured, with both real implementations and mocked I/O.
        def price(event):
            return {'status': 'included', 'amount_usd': 0} if event['provider'] == 'openai-codex' else {
                   'status': 'estimated', 'amount_usd': .00042}
        with patch('hermes_cli.plugin_sdk.facts.event_cost', side_effect=price), patch.object(a, 'card_request', request):
            with patch.object(a, 'UPDATE_INTERVAL', 0):
                await state.flush_live()
                before = c.build_card(state)['config']['summary']['content']
                self.assertEqual(before, '思考中')
                await asyncio.to_thread(self.run_turn, state, owner, native)
                state.clock = lambda: 12.4
                await d.send_quoted_answer(state, adapter, event, 'fixture answer', {})
        titles = [json.loads(body['card']['data'])['config']['summary']['content']
                  for method, _, body in ops if method == 'PUT']
        self.assertIn('用时 12.4 秒 · 输入 10,400 / 输出 680 tokens（缓存读 440 / 写 20） · 费用估算 $0.00042', titles)
        self.assertTrue(any(method == 'PATCH' and path.endswith('/settings') for method, path, _ in ops))
        self.assertEqual(adapter._send_raw_message.await_count, 1)
        self.assertEqual(adapter._send_with_retry.await_count, 1)
        self.assertEqual(adapter._send_with_retry.await_args.kwargs.get('reply_to'), event.message_id)

    async def test_codex_app_server_uses_turn_receipt_not_session_totals(self):
        state, owner, _, _, _, _ = self.fixture()
        def native(_runner, agent):
            agent.session_api_calls += 1
            return {'codex_turn_id': 'native', 'input_tokens': 3200, 'output_tokens': 160,
                    'cache_read_tokens': 800, 'cost_status': 'included', 'estimated_cost_usd': 0,
                    'completed': True}
        self.run_turn(state, owner, native, previous=900)
        self.assertEqual(state.usage_label(), '输入 4,000 / 输出 160 tokens（缓存读 800） · 费用计入订阅')

    async def test_wrong_inbound_same_text_and_same_session_does_not_transfer_usage(self):
        first, first_owner, *_ = self.fixture(message_id='first')
        second, second_owner, *_ = self.fixture(message_id='second')
        def native(_runner, agent):
            agent.session_api_calls += 1
            return {'codex_turn_id': 'thread-turn', 'input_tokens': 7, 'output_tokens': 2, 'cost_status': 'included'}
        self.run_turn(first, second_owner, native)
        self.assertEqual(first.usage_label(), '')
        self.run_turn(second, second_owner, native)
        self.assertIn('输入 7 / 输出 2', second.usage_label())
        self.run_turn(first, first_owner, native)
        self.assertEqual(first.usage_label(), second.usage_label())

    async def test_unreported_interrupted_or_missing_price_are_not_zero(self):
        state, owner, *_ = self.fixture()
        def native(_runner, agent):
            u.record_response(task_id=owner._ctx.session_id, turn_id='turn', api_request_id='one',
                              usage={'input_tokens': 200, 'output_tokens': 100})
            agent.session_api_calls += 2  # an interruption or fallback can leave only a partial receipt
            return {'interrupted': True}
        with patch('hermes_cli.plugin_sdk.facts.event_cost', return_value=None):
            self.run_turn(state, owner, native)
        self.assertEqual(state.usage_label(), '输入 200 / 输出 100 tokens · 部分用量未报告 · 费用未报告')

    async def test_cost_visible_in_groups_and_disabled_keeps_existing_display(self):
        group, group_owner, *_ = self.fixture(chat_type='group')
        disabled, disabled_owner, *_ = self.fixture(enabled=False)
        def native(_runner, agent):
            agent.session_api_calls += 1
            return {'codex_turn_id': 'id', 'input_tokens': 20, 'output_tokens': 10,
                    'cost_status': 'estimated', 'estimated_cost_usd': .123, 'completed': True}
        self.run_turn(group, group_owner, native)
        self.run_turn(disabled, disabled_owner, native)
        self.assertEqual(group.usage_label(), '输入 20 / 输出 10 tokens · 费用估算 $0.123')
        self.assertEqual(disabled.usage_label(), '')

    async def test_group_normal_codex_subscription_and_unknown_cost(self):
        included, owner, *_ = self.fixture(chat_type='group')
        unknown, other_owner, *_ = self.fixture(chat_type='group')
        def native(_runner, agent):
            u.record_response(task_id='same-session', turn_id='turn', api_request_id='group-receipt',
                              usage={'input_tokens': 3200, 'output_tokens': 160, 'cache_read_tokens': 800},
                              provider='openai-codex', model='gpt-6.2-sol')
            agent.session_api_calls += 1
            return {'completed': True}
        with patch('hermes_cli.plugin_sdk.facts.event_cost',
                   return_value={'status': 'included', 'amount_usd': 0}) as price:
            self.run_turn(included, owner, native)
            price.assert_called_once()
        self.assertEqual(included.usage_label(), '输入 4,000 / 输出 160 tokens（缓存读 800） · 费用计入订阅')
        with patch('hermes_cli.plugin_sdk.facts.event_cost', return_value=None):
            self.run_turn(unknown, other_owner, native)
        self.assertEqual(unknown.usage_label(), '输入 4,000 / 输出 160 tokens（缓存读 800） · 费用未报告')

    async def test_cost_labels_when_free_unknown_and_below_precision(self):
        stats = u.ModelUsage()
        stats.add('tiny', {'input_tokens': 5}, {'status': 'actual', 'amount_usd': .00000001})
        stats.add('no price', {'output_tokens': 1}, {'status': 'unknown', 'amount_usd': None})
        self.assertEqual(stats.label(), '输入 5 / 输出 1 tokens · 费用 <$0.000001（仅已知部分）')
        stats = u.ModelUsage()
        stats.add('free', {'input_tokens': 5}, {'status': 'actual', 'amount_usd': 0})
        self.assertEqual(stats.label(), '输入 5 / 输出 0 tokens · 费用 $0')
        self.assertNotIn('tokens', c.card_title('completed', 600, 1, stats.label())['content'])
