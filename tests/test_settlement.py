"""Exercise durable CardKit close retries without publishing real messages."""
from contextlib import nullcontext
from dataclasses import replace
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock, patch

import test_acceptance as fixtures
from test_acceptance import a, c, n
import importlib

s = importlib.import_module(a.__package__ + '.settlement')


class Settlement(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name).resolve()
        self.state, self.adapter, self.event, self.ops, self.request = fixtures.Acceptance.fixture(self)
        self.journal = self.adapter._card_settlement = s.CardSettlement(self.adapter, self.home, 'fixture')
        self.state.claim_owner = [str(self.home), 'claim-1', 17, 2]

    async def test_live_retry_closes_same_card_and_marks_error_red(self):
        fail = True

        async def request(adapter, method, path, body):
            nonlocal fail
            if method == 'PUT' and not json.loads(body['card']['data'])['config']['streaming_mode'] and fail:
                fail = False
                raise TimeoutError
            return await self.request(adapter, method, path, body)

        with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
            self.assertTrue((await self.state.put('existing progress', n.Purpose('process', 1))).success)
            card_id = self.state.card_id
            self.assertEqual(self.journal.records[card_id]['message_id'], self.state.message_id)
            with self.assertRaises(TimeoutError):
                await self.state.finish(status='error')
            attempted = self.journal.records[card_id]['sequence']
            await self.journal.reconcile()

        self.assertTrue(self.state.process_result.success)
        self.assertEqual(self.state.sequence, attempted + 1)
        self.assertEqual(self.journal.records, {})
        self.assertFalse(self.journal.path(card_id).exists())
        payload = json.loads(self.ops[-1][2]['card']['data'])
        panel = payload['body']['elements'][0]
        self.assertEqual(panel['header']['title']['text_color'], 'red')
        self.assertIn('执行出错', panel['header']['title']['content'])
        self.assertIn('existing progress', json.dumps(panel))
        self.assertFalse(panel['expanded'])
        self.assertFalse(payload['config']['streaming_mode'])
        self.assertNotIn('loading_icon', json.dumps(payload))
        self.adapter._send_raw_message.assert_awaited_once()

    async def test_restart_requires_matching_terminal_admission_and_preserves_progress(self):
        cases = {
            'done': ('terminal', 'completed', 2),
            'replaced': ('terminal', 'interrupted', 2),
            'running': ('started', None, 2),
            'unknown': ('unknown', None, 2),
            'queued': ('queued', None, 2),
            'other-generation': ('terminal', 'completed', 8),
            'delegated': ('terminal', 'completed', 2),
        }
        rows = {}
        self.state.blocks['previous'] = {'active': True, 'text': 'prior progress', 'element_id': 'prior'}
        for card_id, (status, outcome, generation) in cases.items():
            rows[card_id] = NS(status=status, outcome=outcome, owner_epoch=17, generation=generation)
            record = {'card_id': card_id, 'message_id': 'om_' + card_id, 'sequence': 8,
                      'owner': [str(self.home), card_id, 17, 2],
                      'pending': ['delegate-1', 'delegate-2'] if card_id == 'delegated' else [],
                      'payload': json.dumps(c.build_card(self.state)), 'status': None}
            self.journal.save(card_id, record)
        self.journal.save('missing', {**record, 'card_id': 'missing',
                                      'owner': [str(self.home), 'missing', 17, 2], 'pending': []})

        authority = NS(persistence=NS(admissions=NS(get=lambda *, admission_id: rows.get(admission_id))))
        restored = s.CardSettlement(self.adapter, self.home, 'fixture')
        request = AsyncMock(side_effect=self.request)
        with patch('gateway.session_authorities.authority_for_home', return_value=authority), \
             patch.object(s, 'card_request', request):
            await restored.reconcile()
        self.assertEqual(set(restored.records), set(cases) - {'done', 'replaced'} | {'missing'})
        self.assertCountEqual([(method, path, body['sequence']) for method, path, body in self.ops], [
            ('PATCH', 'cards/done/settings', 9), ('PUT', 'cards/done', 10),
            ('PATCH', 'cards/replaced/settings', 9), ('PUT', 'cards/replaced', 10),
        ])
        payloads = {path: json.loads(body['card']['data']) for method, path, body in self.ops if method == 'PUT'}
        done, replaced = payloads['cards/done'], payloads['cards/replaced']
        for payload in (done, replaced):
            self.assertIn('prior progress', json.dumps(payload))
            self.assertFalse(payload['config']['streaming_mode'])
        self.assertEqual(done['body']['elements'][0]['header']['title']['text_color'], 'grey')
        title = replaced['body']['elements'][0]['header']['title']
        self.assertEqual(title['text_color'], 'red')
        self.assertIn('已遗弃', title['content'])
        self.adapter._send_raw_message.assert_not_awaited()

    async def test_recovered_delegation_waits_until_every_claimed_completion_arrives(self):
        card = 'delegated'
        self.journal.save(card, {
            'card_id': card, 'message_id': 'om_delegate', 'sequence': 3, 'owner': self.state.claim_owner,
            'pending': ['first', 'second'], 'payload': json.dumps(c.build_card(self.state)), 'status': None,
        })
        restored = s.CardSettlement(self.adapter, self.home, 'fixture')
        request = AsyncMock(side_effect=self.request)
        with patch.object(s, 'card_request', request):
            restored.delegations_finished(['foreign', 'first'])
            await restored.reconcile()
            request.assert_not_awaited()
            self.assertEqual(restored.records[card]['pending'], ['second'])
            restored.delegations_finished(['second'])
            await restored.reconcile()
        self.assertEqual(restored.records, {})
        title = json.loads(self.ops[-1][2]['card']['data'])['body']['elements'][0]['header']['title']
        self.assertEqual(title['text_color'], 'red')
        self.assertIn('遗弃', title['content'])

    async def test_recovery_retries_unknown_ack_with_a_higher_sequence(self):
        with patch.object(a, 'card_request', self.request), patch.object(a, 'UPDATE_INTERVAL', 0):
            await self.state.put('progress', n.Purpose('process', 1))
        card_id = self.state.card_id
        self.journal.checkpoint(self.state, self.state, status='completed')
        restored = s.CardSettlement(self.adapter, self.home, 'fixture')
        request = AsyncMock(side_effect=[{}, TimeoutError(), {}, {}])
        with patch.object(s, 'card_request', request):
            await restored.reconcile()
            next_boot = s.CardSettlement(self.adapter, self.home, 'fixture')
            await next_boot.reconcile()
        self.assertEqual([call.args[3]['sequence'] for call in request.await_args_list], [1, 2, 3, 4])
        self.assertNotIn(card_id, next_boot.records)
        self.adapter._send_raw_message.assert_awaited_once()

    async def test_replaced_legacy_card_goes_red_but_running_claim_is_untouched(self):
        self.adapter.gateway_runner = NS(_session_key_for_source=lambda source: 'fixture-route')
        self.adapter._media_delivery_scope = lambda source: nullcontext()
        followup = replace(self.event, message_id='om_followup')
        with patch.object(a, 'card_request', self.request), patch.object(a, 'UPDATE_INTERVAL', 0), \
             patch.object(a, 'process_display_enabled', return_value=False), \
             patch.object(a.bundled.FeishuAdapter, 'on_processing_start', new_callable=AsyncMock):
            await self.state.put('previous progress', n.Purpose('process', 1))
            for owner in (self.state.claim_owner, None):
                self.state.claim_owner = owner
                token = n.turn.set(self.state)
                try:
                    await self.adapter.on_processing_start(followup)
                finally:
                    n.turn.reset(token)
                self.assertEqual(self.state.stream_closed, owner is None)
        self.assertEqual(self.state.phase, 'abandoned')
        self.assertEqual(c.build_card(self.state)['body']['elements'][0]['header']['title']['text_color'], 'red')
        self.adapter._send_raw_message.assert_awaited_once()
