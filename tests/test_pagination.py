"""Stateful fake CardKit server; exercise full content and multi-card receipts."""
import copy
import asyncio
import json
import unittest
from types import SimpleNamespace as NS
from unittest.mock import patch
from test_acceptance import Acceptance as Fixture, a, c


class Pagination(unittest.IsolatedAsyncioTestCase):
    fixture = Fixture.fixture
    with_state = Fixture.with_state

    async def asyncSetUp(self):
        self.state, self.adapter, self.event, _, _ = self.fixture()
        self.cards, self.messages, self.sequence, self.operations = {}, {}, {}, []
        self.reject_publish = None
        self.timeout_publish = None
        self.reject_delete_once = False
        self.reject_delete_mid = None
        self.server_budget = c.MAX_CARD_BYTES
        self.publish_calls = []
        self.delete_calls = []

        async def request(adapter, method, path, body):
            self.operations.append((method, path, copy.deepcopy(body)))
            payload = body.get('data') if method == 'POST' else (body.get('card') or {}).get('data')
            if payload and len(payload.encode()) > self.server_budget:
                raise a.CardRejected(200860)
            if method == 'POST':
                cid = 'card_' + str(len(self.cards) + 1)
                self.cards[cid] = json.loads(body['data'])
                self.sequence[cid] = 0
                return {'card_id': cid}
            cid = path.split('/')[1]
            self.assertGreater(body['sequence'], self.sequence[cid])
            self.sequence[cid] = body['sequence']
            if method == 'PATCH':
                self.cards[cid]['config'].update(json.loads(body['settings'])['config'])
            else:
                new = json.loads(body['card']['data'])
                old_tags = {e['element_id']: e['tag'] for e in self.cards[cid]['body']['elements'][0]['elements']
                            if 'element_id' in e}
                for e in new['body']['elements'][0]['elements']:
                    if e.get('element_id') in old_tags:
                        self.assertEqual(e['tag'], old_tags[e['element_id']])
                self.cards[cid] = new
            self.assertLessEqual(len(json.dumps(self.cards[cid], ensure_ascii=False).encode()), c.MAX_CARD_BYTES)
            return {}

        async def publish(**kw):
            cid = json.loads(kw['payload'])['data']['card_id']
            self.publish_calls.append(cid)
            if cid == self.reject_publish:
                self.reject_publish = None
                return NS(code=230000, message_id=None)
            mid = 'om_' + cid
            self.messages[mid] = cid
            if cid == self.timeout_publish:
                self.timeout_publish = None
                raise TimeoutError('accepted remotely but response lost')
            return NS(code=0, message_id=mid)

        async def delete(_adapter, chat, mid):
            self.delete_calls.append(mid)
            if mid == self.reject_delete_mid:
                self.reject_delete_mid = None
                return False
            if self.reject_delete_once:
                self.reject_delete_once = False
                return False
            self.messages.pop(mid, None)
            return True

        self.adapter._send_raw_message.side_effect = publish
        self.adapter._finalize_send_result = lambda response, _: a.SendResult(
            success=response.code == 0, message_id=response.message_id)
        for context in (patch.object(a, 'card_request', side_effect=request),
                        patch.object(a, 'UPDATE_INTERVAL', 0),
                        patch.object(a.bundled.FeishuAdapter, 'delete_message', delete)):
            context.start()
            self.addCleanup(context.stop)

    def rendered(self):
        return [card['body']['elements'][0]['elements']
                for cid in self.messages.values() for card in [self.cards[cid]]]

    def text(self):
        return ''.join(item.get('content', item.get('text', {}).get('content', ''))
                       for page in self.rendered() for item in page)

    async def send(self, text):
        return await self.with_state(self.state, self.adapter.send, self.event.source.chat_id, text)

    async def edit(self, handle, text):
        return await self.with_state(self.state, self.adapter.edit_message,
                                     self.event.source.chat_id, handle, text)

    async def test_long_utf8_plain_message_is_complete_across_cards(self):
        source = '中文🙂' * 12000 + '\n  保留缩进\n\n结尾'
        result = await self.send(source)
        self.assertTrue(result.success)
        self.assertGreater(len(self.messages), 1)
        self.assertEqual(self.text(), source)
        self.assertEqual(len(result.raw_response['card_message_ids']), len(self.messages))
        self.assertFalse(any('容量限制' in str(card) for card in self.cards.values()))

    async def test_many_messages_keep_original_order_and_never_evict(self):
        for i in range(400):
            self.state.blocks[str(i)] = {'text': f'line-{i}', 'active': True,
                'element_id': f'native_{i}', 'markdown': False}
        await self.state.flush_live()
        actual = [item['text']['content'] for page in self.rendered() for item in page]
        self.assertEqual(actual, [f'line-{i}' for i in range(400)])
        self.assertTrue(all(len(page) <= c.MAX_ELEMENTS for page in self.rendered()))

    async def test_long_edit_updates_same_pages(self):
        result = await self.send('A' * 75000)
        ids = list(self.messages)
        self.assertTrue((await self.edit(result.message_id, 'B' * 76000)).success)
        self.assertEqual(list(self.messages), ids)
        self.assertEqual(self.text(), 'B' * 76000)
        self.assertEqual(len(self.publish_calls), len(ids))

    async def test_shrinking_edit_removes_obsolete_tail_pages(self):
        result = await self.send('A' * 75000)
        self.assertTrue((await self.edit(result.message_id, 'short')).success)
        self.assertEqual(len(self.messages), 1)
        self.assertEqual(self.text(), 'short')
        self.assertFalse(self.state.extra_pages)

    async def test_delete_failure_is_not_acknowledged_and_can_retry(self):
        result = await self.send('A' * 75000)
        self.reject_delete_once = True
        self.assertFalse((await self.edit(result.message_id, 'short')).success)
        self.assertTrue(self.state.extra_pages)
        self.assertTrue((await self.edit(result.message_id, 'short')).success)
        self.assertEqual(self.text(), 'short')
        self.assertEqual(len(self.messages), 1)

    async def test_rejected_continuation_refreshes_before_republish(self):
        self.reject_publish = 'card_2'
        self.assertFalse((await self.send('A' * 75000)).success)
        self.assertTrue((await self.send('B' * 76000)).success)
        self.assertEqual(self.text(), 'B' * 76000)
        self.assertEqual(self.publish_calls.count('card_2'), 2)

    async def test_uncertain_continuation_is_not_sent_twice(self):
        self.timeout_publish = 'card_2'
        self.assertFalse((await self.send('A' * 75000)).success)
        with self.assertRaises(RuntimeError):
            await self.state.flush_live()
        self.assertEqual(self.publish_calls.count('card_2'), 1)
        final = await self.state.finish()
        self.assertFalse(final.success)
        self.assertEqual(self.publish_calls.count('card_2'), 1)
        self.assertEqual(self.text(), 'A' * 75000)

    async def test_cancel_folds_every_page_and_preserves_content(self):
        source = 'A' * 75000
        await self.send(source)
        self.assertTrue((await self.state.finish(status='cancelled')).success)
        self.assertEqual(self.text(), source)
        for cid in self.messages.values():
            card = self.cards[cid]
            self.assertFalse(card['config']['streaming_mode'])
            self.assertFalse(card['body']['elements'][0]['expanded'])
            self.assertIn('已停止', card['config']['summary']['content'])

    async def test_exact_final_dedup_clears_all_process_pages(self):
        source = 'A' * 75000
        await self.send(source)
        self.state.prepare_final(source)
        self.assertTrue((await self.state.finish()).success)
        self.assertFalse(self.messages)

    async def test_unchanged_multi_page_edit_sends_no_additional_api_requests(self):
        source = 'A' * 75000
        result = await self.send(source)
        count = len(self.operations)
        with patch.object(a, 'build_cards', side_effect=AssertionError('confirmed unchanged edit must not repaginate')):
            self.assertTrue((await self.edit(result.message_id, source)).success)
        self.assertEqual(count, len(self.operations))

    async def test_failed_sync_cannot_use_unchanged_fast_path(self):
        result = await self.send('A' * 75000)
        self.reject_delete_once = True
        self.assertFalse((await self.edit(result.message_id, 'short')).success)
        self.assertTrue(self.state.needs_sync)
        self.assertTrue((await self.edit(result.message_id, 'short')).success)
        self.assertFalse(self.state.needs_sync)
        self.assertEqual(self.text(), 'short')

    async def test_code_fences_and_indented_lines_are_preserved(self):
        lines = [f'    value_{i} = {i}\n' for i in range(6000)]
        source = '```python\n' + ''.join(lines) + '```'
        result = await self.send(source)
        self.assertTrue(result.success)
        rendered = [item['content'] for page in self.rendered() for item in page]
        actual_lines = [line + '\n' for text in rendered for line in text.splitlines()
                        if line.startswith('    value_')]
        self.assertEqual(actual_lines, lines)
        self.assertTrue(all(sum(s.startswith('```') for s in text.splitlines()) == 2 for text in rendered))

    async def test_format_change_uses_new_component_ids(self):
        result = await self.send('plain text')
        self.assertTrue((await self.edit(result.message_id, '**markdown**')).success)
        self.assertEqual(self.text(), '**markdown**')

    async def test_json_escaping_and_blank_lines_are_not_lost(self):
        source = ('引号"反斜杠\\\n  缩进\t保留🙂\n\n' * 4000) + 'END'
        result = await self.send(source)
        self.assertTrue(result.success)
        self.assertEqual(self.text(), source)

    async def test_server_size_rejection_repartitions_without_losing_text(self):
        self.server_budget = 15000
        source = 'A' * 75000
        self.assertTrue((await self.send(source)).success)
        self.assertLess(self.state.page_budget, c.MAX_CARD_BYTES)
        self.assertEqual(self.text(), source)
        self.assertTrue(all(len(json.dumps(self.cards[cid], ensure_ascii=False).encode()) <= self.server_budget
                            for cid in self.messages.values()))

    async def test_server_rejects_large_update_then_continues_full_edited_text(self):
        result = await self.send('A' * 75000)
        self.server_budget = 15000
        self.assertTrue((await self.edit(result.message_id, 'B' * 76000)).success)
        self.assertEqual(self.text(), 'B' * 76000)

    async def test_empty_cleanup_retries_after_first_page_was_already_deleted(self):
        result = await self.send('A' * 75000)
        await self.state.finish()
        self.reject_delete_mid = 'om_card_2'
        self.assertFalse(await self.with_state(self.state, self.adapter.delete_message,
            self.event.source.chat_id, result.message_id))
        self.assertIsNone(self.state.message_id)
        self.assertTrue(await self.with_state(self.state, self.adapter.delete_message,
            self.event.source.chat_id, result.message_id))
        self.assertFalse(self.messages)
        self.assertEqual(len(self.publish_calls), 3)

    async def test_finish_waits_for_inflight_page_update_and_closes_every_page(self):
        result = await self.send('A' * 75000)
        original = a.card_request.side_effect
        entered, release = asyncio.Event(), asyncio.Event()
        async def slow(adapter, method, path, body):
            if method == 'PUT' and not entered.is_set():
                entered.set()
                await release.wait()
            return await original(adapter, method, path, body)
        with patch.object(a, 'card_request', side_effect=slow):
            update = asyncio.create_task(self.edit(result.message_id, 'B' * 76000))
            await entered.wait()
            self.state.prepare_final('separate final answer')
            final = asyncio.create_task(self.state.finish())
            release.set()
            updated, finished = await asyncio.gather(update, final)
        self.assertTrue(updated.success and finished.success)
        self.assertEqual(self.text(), 'B' * 76000)
        self.assertTrue(all(not self.cards[cid]['config']['streaming_mode'] for cid in self.messages.values()))


del Fixture
