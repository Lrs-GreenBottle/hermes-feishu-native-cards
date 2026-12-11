import asyncio
import json
from dataclasses import replace
from types import SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock, Mock

import test_acceptance as fixtures
from test_acceptance import a


class ForwardQuote(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        _, self.adapter, sample, _, _ = fixtures.Acceptance.fixture(self)
        adapter = self.adapter
        adapter._pending_text_batches = {}
        adapter._pending_text_batch_counts = {}
        adapter._pending_text_batch_tasks = {}
        adapter._text_batch_max_messages = 10
        adapter._text_batch_max_chars = 5000
        adapter._text_batch_delay_seconds = .6
        adapter._text_batch_split_delay_seconds = .9
        adapter._text_batch_key = lambda event: event.source.chat_id
        adapter._schedule_text_batch_flush = Mock()
        adapter._dispatch_text_batch = AsyncMock()
        self.forward = replace(sample, source=replace(sample.source, user_id='ou_sender'),
                               message_id='om_forward', text='[Merged forward message]',
                               raw_message=NS(event=NS(message=NS(message_type='merge_forward'))))
        self.caption = replace(self.forward, message_id='om_caption', text='Process the list',
                               reply_to_message_id=self.forward.message_id,
                               reply_to_text='[Merged forward message]',
                               raw_message=NS(event=NS(message=NS(message_type='text', parent_id='om_forward'))))
        self.channel = self.caption.source.chat_id

    async def test_direct_reply_submits_one_input_with_all_children_and_keeps_reply_anchor(self):
        adapter = self.adapter
        children = [NS(message_id=f'om_child{i}', msg_type='text', upper_message_id='om_forward', deleted=False,
                       body=NS(content=json.dumps({'text': f'line {i}'}))) for i in range(13)]
        root = NS(message_id='om_forward', msg_type='merge_forward', chat_id=self.channel,
                  upper_message_id=None, deleted=False)
        foreign = NS(message_id='om_other', msg_type='text', upper_message_id='om_another', deleted=False)
        adapter._client = NS(im=NS(v1=NS(message=NS(get=object()))))
        adapter._build_get_message_request = Mock(side_effect=lambda message_id: message_id)
        adapter._run_blocking = AsyncMock(return_value=NS(success=lambda: True, data=NS(items=[root, *children, foreign])))
        adapter._extract_text_from_raw_content = lambda **kw: json.loads(kw['raw_content'])['text']
        await adapter._enqueue_text_event(self.forward)
        flush = asyncio.create_task(asyncio.sleep(5))
        adapter._pending_text_batch_tasks[self.channel] = flush
        await adapter._enqueue_text_event(self.caption)
        await asyncio.gather(flush, return_exceptions=True)
        self.assertTrue(flush.cancelled())
        adapter._dispatch_text_batch.assert_awaited_once_with(self.caption)
        self.assertEqual(self.caption.reply_to_text.split('\n\n'), [f'line {i}' for i in range(13)])
        self.assertEqual(self.caption.message_id, 'om_caption')
        self.assertEqual(self.caption.text, 'Process the list')
        self.assertEqual(adapter._pending_text_batches, {})

    async def test_unrelated_plain_text_does_not_get_combined_with_forward(self):
        adapter = self.adapter
        plain = replace(self.caption, reply_to_message_id=None, reply_to_text=None,
                        raw_message=NS(event=NS(message=NS(message_type='text'))))
        adapter._read_forward_context = AsyncMock()
        await adapter._enqueue_text_event(self.forward)
        await adapter._enqueue_text_event(plain)
        adapter._dispatch_text_batch.assert_awaited_once_with(self.forward)
        adapter._read_forward_context.assert_not_awaited()
        self.assertIs(adapter._pending_text_batches[self.channel], plain)

    async def test_late_reply_reads_contents_without_resubmitting_forward(self):
        adapter = self.adapter
        adapter._read_forward_context = AsyncMock(return_value='Complete forward text')
        await adapter._enqueue_text_event(self.caption)
        self.assertEqual(self.caption.reply_to_text, 'Complete forward text')
        adapter._dispatch_text_batch.assert_not_awaited()
        self.assertIs(adapter._pending_text_batches[self.channel], self.caption)

    async def test_reply_normalized_first_can_pair_while_both_are_still_pending(self):
        adapter = self.adapter
        adapter._read_forward_context = AsyncMock(return_value='Complete forward text')
        await adapter._enqueue_text_event(self.caption)
        await adapter._enqueue_text_event(self.forward)
        adapter._dispatch_text_batch.assert_awaited_once_with(self.caption)
        adapter._read_forward_context.assert_awaited_once()
        self.assertFalse(adapter._pending_text_batches)

    async def test_parent_already_flushed_during_lookup_is_not_submitted_again(self):
        adapter = self.adapter

        async def finish_lookup(event, parent):
            await adapter._flush_text_batch_now(self.channel)
            return 'Complete forward text'

        adapter._read_forward_context = finish_lookup
        await adapter._enqueue_text_event(self.forward)
        await adapter._enqueue_text_event(self.caption)
        adapter._dispatch_text_batch.assert_awaited_once_with(self.forward)
        self.assertEqual(self.caption.reply_to_text, 'Complete forward text')
        self.assertIs(adapter._pending_text_batches[self.channel], self.caption)

    async def test_lookup_failure_falls_back_without_dropping_either_input(self):
        adapter = self.adapter
        adapter._read_forward_context = AsyncMock(return_value=None)
        await adapter._enqueue_text_event(self.forward)
        await adapter._enqueue_text_event(self.caption)
        adapter._dispatch_text_batch.assert_awaited_once_with(self.forward)
        self.assertIs(adapter._pending_text_batches[self.channel], self.caption)

    async def test_root_only_link_does_not_pair(self):
        adapter = self.adapter
        self.caption.raw_message.event.message.parent_id = None
        self.caption.raw_message.event.message.root_id = self.forward.message_id
        adapter._read_forward_context = AsyncMock()
        await adapter._enqueue_text_event(self.forward)
        await adapter._enqueue_text_event(self.caption)
        adapter._read_forward_context.assert_not_awaited()
        adapter._dispatch_text_batch.assert_awaited_once_with(self.forward)
