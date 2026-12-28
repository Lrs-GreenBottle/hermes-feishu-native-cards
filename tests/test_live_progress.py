"""Live-only supplemental summary, native commentary wake; simulated CardKit."""
import asyncio
import json
from threading import Event
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

import test_public_summary as base
from test_acceptance import a, c, d, n, GatewayStreamConsumer
from agent.codex_runtime import _CodexResponseAssembler

u = base.u


async def until(predicate):
    async with asyncio.timeout(2):
        while not predicate():
            await asyncio.sleep(.001)


class LiveProgressTests(unittest.IsolatedAsyncioTestCase):
    fixture = base.PublicSummaryTests.fixture
    run_hook = base.PublicSummaryTests.run_hook

    async def asyncSetUp(self):
        n.install()

    async def test_summary_updates_existing_card_before_worker_finishes_and_tools_follow(self):
        state, runner, transport, adapter, event, ops, request = self.fixture()
        release = Event()
        receipt = base.normalized_receipt()

        def body(emit, _):
            emit(receipt)
            emit(receipt)  # same official request, one summary
            release.wait(3)

        with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
            await state.flush_live()
            card = state.message_id
            worker = asyncio.create_task(asyncio.to_thread(self.run_hook, state, runner, body))
            try:
                await until(lambda: len(state.blocks) == 1 and not state.live_summary_updates)
                self.assertFalse(worker.done())
                self.assertTrue(runner._ctx.progress_queue.empty())
                self.assertEqual(state.message_id, card)
                self.assertEqual(next(iter(state.blocks.values()))['text'], '已核对文件格式。')
                self.assertEqual(sum(method == 'PUT' for method, _, _ in ops), 1)
                self.assertEqual(adapter._send_raw_message.await_count, 1)
                # The ordinary native tool sender still owns its own progress.
                token = n.turn.set(state)
                try:
                    await runner._send_progress_text(transport, 'NATIVE_TOOL_FIXTURE')
                finally:
                    n.turn.reset(token)
                self.assertIn('NATIVE_TOOL_FIXTURE', list(state.blocks.values())[1]['text'])
            finally:
                release.set()
                await worker
        wire = json.dumps([body for _, _, body in ops], ensure_ascii=False)
        for forbidden in ('RAW_SENTINEL', 'ENCRYPTED_SENTINEL', 'FINAL_SENTINEL'):
            self.assertNotIn(forbidden, wire)

    async def test_same_text_distinct_live_request_ids_are_not_deduplicated(self):
        state, runner, _, _, _, _, request = self.fixture(cost=False)
        again, release = Event(), Event()
        receipt = base.normalized_receipt()
        receipt.codex_reasoning_items += receipt.codex_reasoning_items[:]

        def body(emit, _):
            emit(receipt)
            emit(receipt)
            if again.wait(3):
                emit(receipt, api_request_id='second-distinct-request')
                emit(receipt, api_request_id='second-distinct-request')
            release.wait(3)

        with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
            await state.flush_live()
            worker = asyncio.create_task(asyncio.to_thread(self.run_hook, state, runner, body))
            try:
                await until(lambda: len(state.blocks) == 1 and not state.live_summary_updates)
                again.set()
                await until(lambda: len(state.blocks) == 2 and not state.live_summary_updates)
                self.assertFalse(worker.done())
                self.assertEqual([block['text'].count('已核对文件格式。') for block in state.blocks.values()], [1, 1])
                self.assertTrue(runner._ctx.progress_queue.empty())
            finally:
                again.set()
                release.set()
                await worker

    async def test_earlier_native_queue_or_absorbed_pending_item_preserves_native_route(self):
        for absorbed in (False, True):
            state, runner, _, _, _, _, request = self.fixture(cost=False)
            queue = runner._ctx.progress_queue
            queue.put('EARLIER_NATIVE_TOOL')
            if absorbed:
                self.assertEqual(queue.get_nowait(), 'EARLIER_NATIVE_TOOL')
                self.assertTrue(queue.empty())  # no receipt: empty does not mean sent
            with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
                await state.flush_live()
                self.run_hook(state, runner, lambda emit, _: emit(base.normalized_receipt()))
            self.assertFalse(state.blocks)
            if not absorbed:
                self.assertEqual(queue.get_nowait(), 'EARLIER_NATIVE_TOOL')
            self.assertEqual(queue.get_nowait(), '💬 已核对文件格式。')
            self.assertTrue(queue.empty())

    async def test_native_reset_boundary_permits_new_live_summary(self):
        state, runner, _, adapter, _, _, request = self.fixture(cost=False)
        queue = runner._ctx.progress_queue
        queue.put('old progress')
        queue.get_nowait()
        queue.put(('__reset__',))
        queue.get_nowait()
        runner._ctx.last_progress_msg, runner._ctx.repeat_count = ['old'], [0]
        progress = NS(adapter=adapter, progress_lines=['old progress'], progress_msg_id='native-id',
                      flood_pending=False, owed_fresh=False, owed_bubbles=[], owed_tail=None)
        token = n.turn.set(state)
        try:
            runner._reset_progress_bubble(progress)
        finally:
            n.turn.reset(token)
        release = Event()
        def body(emit, _):
            emit(base.normalized_receipt())
            release.wait(3)
        with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
            await state.flush_live()
            worker = asyncio.create_task(asyncio.to_thread(self.run_hook, state, runner, body))
            try:
                await until(lambda: len(state.blocks) == 1 and not state.live_summary_updates)
                self.assertFalse(worker.done())
                self.assertTrue(queue.empty())
            finally:
                release.set()
                await worker

    async def test_app_server_completed_summary_only_with_display_enabled(self):
        for enabled in (True, False):
            state, runner, _, adapter, _, _, request = self.fixture(thinking=enabled)
            agent = NS(api_mode='codex_app_server', reasoning_callback=None, session_api_calls=0)
            received = []
            receive = base.pkg.codex_events.app_server_bridge(lambda agent: received.append)(agent)
            item = dict(type='reasoning', id='r1', summary=['PUBLIC_SUMMARY'], content=['HIDDEN'])
            note = dict(method='item/completed', params=dict(turnId='t1', item=item))

            async def wait_for_live_update():
                await until(lambda: not state.public_items and state.public_task is None)

            def native(runner, agent):
                receive(dict(method='item/reasoning/textDelta', params=dict(delta='HIDDEN')))
                receive(note)
                receive(note)
                asyncio.run_coroutine_threadsafe(wait_for_live_update(), state.loop).result(3)
                return {}

            token = n.turn.set(state)
            try:
                with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
                    await state.flush_live()
                    await asyncio.to_thread(u._observe(native), runner, agent)
                    receive(note)
                    self.assertFalse(hasattr(agent, '_feishu_public_events'))
                    self.assertEqual(len(received), 4)
                    if enabled:
                        state.prepare_final('ANSWER')
                        await state.finish()
                    wire = json.dumps(c.build_card(state), ensure_ascii=False)
                    self.assertEqual(wire.count('PUBLIC_SUMMARY'), int(enabled))
                    self.assertNotIn('HIDDEN', wire)
                    self.assertTrue(runner._ctx.progress_queue.empty())
            finally:
                n.turn.reset(token)

    async def test_commentary_waiting_for_consumer_at_finish(self):
        state, runner, _, adapter, event, ops, request = self.fixture()
        consumer = GatewayStreamConsumer(adapter, event.source.chat_id, initial_reply_to_id=event.message_id)
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', request):
                await state.flush_live()
                consumer.on_commentary('PUBLIC_PROGRESS')
                consumer.on_commentary('FINAL')
                state.prepare_final('FINAL')
                await state.finish()
                consumer.finish()
                await consumer.run()
                wire = json.dumps(c.build_card(state), ensure_ascii=False)
                self.assertEqual(wire.count('PUBLIC_PROGRESS'), 1)
                self.assertNotIn('FINAL', wire)
                self.assertEqual(adapter._send_raw_message.await_count, 1)
        finally:
            n.turn.reset(token)

    async def test_immediate_finish_before_live_task_starts(self):
        state, runner, _, adapter, event, ops, request = self.fixture()
        with patch.object(a, 'card_request', request):
            await state.flush_live()
            self.run_hook(state, runner, lambda emit, _: emit(base.normalized_receipt()))
            state.prepare_final('FINAL')
            await state.finish()
            self.assertEqual(json.dumps(c.build_card(state), ensure_ascii=False).count('已核对文件格式。'), 1)
            self.assertEqual(adapter._send_raw_message.await_count, 1)

    async def test_finish_keeps_pending_summary_without_waiting_for_live_update(self):
        state, runner, _, adapter, event, ops, request = self.fixture()
        release = Event()
        started = asyncio.Event()
        cancelled = asyncio.Event()
        def body(emit, _):
            emit(base.normalized_receipt())
            release.wait(3)

        async def delayed_card(_adapter, method, path, body):
            if not started.is_set() and method == 'PUT' and '已核对文件格式。' in json.dumps(body, ensure_ascii=False):
                started.set()
                try:
                    await asyncio.Future()  # no network acknowledgement
                finally:
                    cancelled.set()
            return await request(_adapter, method, path, body)

        with patch.object(a, 'card_request', delayed_card), patch.object(a, 'UPDATE_INTERVAL', 0):
            await state.flush_live()
            worker = asyncio.create_task(asyncio.to_thread(self.run_hook, state, runner, body))
            try:
                await asyncio.wait_for(started.wait(), 2)
                self.assertFalse(worker.done())
            finally:
                release.set()
                await worker
            await asyncio.wait_for(cancelled.wait(), 2)
            await until(lambda: not state.lock.locked())
            self.assertEqual(sum(block['active'] for block in state.blocks.values()), 1)
            token = n.turn.set(state)
            try:
                result = await asyncio.wait_for(d.send_quoted_answer(state, adapter, event, 'FINAL_FIXTURE', {}), 2)
            finally:
                n.turn.reset(token)
            self.assertTrue(result.success)
            self.assertEqual(adapter._send_with_retry.await_count, 1)
            self.assertEqual(json.dumps(c.build_card(state), ensure_ascii=False).count('已核对文件格式。'), 1)
            self.assertTrue(runner._ctx.progress_queue.empty())
        self.assertIn('已核对文件格式。', json.dumps([body for _, _, body in ops], ensure_ascii=False))

    async def test_unknown_release_and_retired_turn_cannot_emit_live_or_native_summary(self):
        for retired in (False, True):
            state, runner, _, _, _, _, request = self.fixture(cost=False)
            if retired:
                runner._ctx._run_still_current = lambda: False
            with patch.object(a, 'card_request', request), patch.object(u, '_verified_summary_gap_release', return_value=retired):
                await state.flush_live()
                self.run_hook(state, runner, lambda emit, _: emit(base.normalized_receipt()))
            self.assertFalse(state.blocks)
            self.assertTrue(runner._ctx.progress_queue.empty())

    async def test_native_commentary_wakes_its_original_consumer_and_preserves_identical_events(self):
        state, runner, _, adapter, event, ops, request = self.fixture(cost=False)
        consumer = GatewayStreamConsumer(adapter, event.source.chat_id, initial_reply_to_id=event.message_id)
        consumer.stream_deltas_enabled = False
        idle, woke = asyncio.Event(), asyncio.Event()
        original_tick, original_set = consumer._tick, consumer._done_wake.set

        async def observed_tick():
            idle.set()
            await original_tick()

        def observed_set():
            woke.set()
            original_set()
        consumer._tick = observed_tick
        consumer._done_wake.set = observed_set
        assembler = _CodexResponseAssembler(model='fixture', on_text_delta=None, on_reasoning_delta=None,
            on_commentary_message=consumer.on_commentary, on_first_delta=None)

        def emit(phase, text, index):
            assembler._on_item_done(NS(item=NS(id=f'fixture-{index}', type='message', role='assistant',
                phase=phase, status='completed', content=[NS(type='output_text', text=text)]),
                output_index=index), 'response.output_item.done')

        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
                await state.flush_live()
                task = asyncio.create_task(consumer.run())
                try:
                    await asyncio.wait_for(idle.wait(), 2)
                    await asyncio.to_thread(emit, 'analysis', 'INTERNAL_FIXTURE', 1)
                    await asyncio.to_thread(emit, 'final_answer', 'FINAL_FIXTURE', 2)
                    self.assertTrue(consumer._queue.empty())
                    self.assertFalse(woke.is_set())
                    await asyncio.to_thread(emit, 'commentary', 'PUBLIC_FIXTURE', 3)
                    await asyncio.wait_for(woke.wait(), 2)
                    await until(lambda: consumer._delivered_commentary_texts == ['PUBLIC_FIXTURE'])
                    self.assertFalse(task.done())
                    self.assertFalse(state.native_commentary_pending)
                    woke.clear()
                    await asyncio.to_thread(emit, 'commentary', 'PUBLIC_FIXTURE', 4)
                    await asyncio.wait_for(woke.wait(), 2)
                    await until(lambda: len(consumer._delivered_commentary_texts) == 2)
                    self.assertEqual([block['text'] for block in state.blocks.values()], ['PUBLIC_FIXTURE', 'PUBLIC_FIXTURE'])
                    self.assertEqual(sum(method == 'PUT' for method, _, _ in ops), 2)
                    self.assertEqual(adapter._send_raw_message.await_count, 1)
                    self.assertTrue(runner._ctx.progress_queue.empty())
                finally:
                    consumer.finish()
                    await task
        finally:
            n.turn.reset(token)
        wire = json.dumps([body for _, _, body in ops])
        self.assertNotIn('INTERNAL_FIXTURE', wire)
        self.assertNotIn('FINAL_FIXTURE', wire)


if __name__ == '__main__':
    unittest.main()
