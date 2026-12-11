"""User messages only publish a process card once the durable FIFO runs them."""
import asyncio
from contextlib import nullcontext
from dataclasses import replace
from types import SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock, patch

from gateway import session_ingress
from gateway.platforms.event import ProcessingOutcome
from gateway.stream_consumer import GatewayStreamConsumer
import test_acceptance as fixtures
from test_acceptance import a, n


class ClaimCards(unittest.IsolatedAsyncioTestCase):
    async def test_claim_order_can_differ_from_arrival_and_steer_opens_no_card(self):
        n.install()
        _, adapter, opener, _, request = fixtures.Acceptance.fixture(self)
        route = 'agent:main:feishu:dm:oc_fixture'
        instruction = replace(opener, text='List the quantities', message_id='om_instruction',
                              reply_to_message_id=opener.message_id)
        steer = replace(opener, text='Sort by quantity', message_id='om_steer')
        authority = NS(runner=NS(_adapter_for_source=lambda source: adapter))
        adapter.gateway_runner = NS(session_authority=authority, _session_key_for_source=lambda source: route)
        adapter._media_delivery_scope = lambda source: nullcontext()
        started = {event.message_id: asyncio.Event() for event in (opener, instruction)}
        finished = {event.message_id: asyncio.Event() for event in (opener, instruction)}
        claims = []

        async def run_claim(event):
            claimed = replace(event)
            row = {'admission_id': event.message_id, 'payload': {'native_text_v1': {'route': route}}}
            async with session_ingress.producer_turn(authority, row, claimed, {}):
                card = n.turn.get()
                self.assertIs(card.event, event)
                controller, transport = fixtures.Acceptance.progress_runner(self, adapter)
                if event is instruction:
                    await adapter._process_message_background(steer, route)
                    self.assertIs(n.turn.get(), card)
                    self.assertEqual(card.phase, 'running')
                    self.assertEqual(adapter._send_raw_message.await_count, 1)
                consumer = GatewayStreamConsumer(adapter, event.source.chat_id, initial_reply_to_id=event.message_id)
                self.assertTrue(await consumer._send_commentary('reading the forward'))
                await controller._send_progress_text(transport, 'progress for ' + event.message_id)
                claims.append(card)
            finished[event.message_id].set()

        async def adapter_background(instance, event, session_key):
            await instance.on_processing_start(event)
            if event is opener:
                started[event.message_id].set()
                await started[instruction.message_id].wait()
                self.assertEqual(instance._send_raw_message.await_count, 0)
                # The actual FIFO executes the instruction before the forward.
                await run_claim(instruction)
                await run_claim(opener)
            elif event is instruction:
                started[event.message_id].set()
            if event is not steer:
                await finished[event.message_id].wait()
            await instance.on_processing_complete(event, ProcessingOutcome.SUCCESS)

        with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0), \
             patch.object(a, 'process_display_enabled', return_value=True), \
             patch.object(a.bundled.FeishuAdapter, '_process_message_background', adapter_background), \
             patch.object(a.bundled.FeishuAdapter, 'on_processing_start', new_callable=AsyncMock), \
             patch.object(a.bundled.FeishuAdapter, 'on_processing_complete', new_callable=AsyncMock), \
             patch.object(a.bundled.FeishuAdapter, 'send', new_callable=AsyncMock) as plain:
            await asyncio.wait_for(asyncio.gather(adapter._process_message_background(opener, route),
                                                   adapter._process_message_background(instruction, route)), 3)
            plain.assert_not_awaited()
        self.assertEqual(adapter._send_raw_message.await_count, 2)
        self.assertEqual([card.event for card in claims], [instruction, opener])
        for card in claims:
            self.assertEqual([b['text'] for b in card.blocks.values()],
                             ['reading the forward', 'progress for ' + card.event.message_id])
            self.assertEqual(card.phase, 'completed')
            self.assertTrue(card.stream_closed)
        self.assertEqual(adapter._feishu_ingress_cards, {})
