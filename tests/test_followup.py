"""Run the plugin against Hermes' unmodified steer and FIFO implementations."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from test_acceptance import Acceptance as Fixture, n

from agent.interrupt_control import InterruptControlMixin
from gateway.platforms.event import MessageEvent
from gateway.run import GatewayRunner
from gateway.session import build_session_key
from gateway.turn_context import TurnContext


class Followup(unittest.IsolatedAsyncioTestCase):
    async def test_tickets_keep_only_unread_events_and_preserve_fifo(self):
        n.install()
        for case in ('late', 'partially_consumed', 'stale', 'interrupted'):
            with self.subTest(case=case):
                _, adapter, opener, _, _ = Fixture.fixture(self)
                adapter._pending_messages = {}
                source = opener.source
                key = build_session_key(source)
                runner = object.__new__(GatewayRunner)
                runner._draining = False
                agent = InterruptControlMixin()
                child_texts = []
                agent._active_children = [SimpleNamespace(steer=lambda text: child_texts.append(text) or True)]
                ctx = TurnContext(source=source, session_key=key, run_generation=1)
                running = runner._session_state(key).turn
                running.agent, running.ctx = agent, ctx
                first, second, queued = [
                    MessageEvent(text='same text', source=source, message_id=f'om_{i}', metadata={'ordinal': i})
                    for i in range(3)
                ]
                runner._enqueue_fifo(key, queued, adapter)
                with patch.object(runner, '_delivery_adapter_for', return_value=adapter), \
                     patch.object(runner, '_steer_text_with_origin', side_effect=lambda text, event: text), \
                     patch.object(runner, '_run_still_current_fn', return_value=lambda: case != 'stale'):
                    self.assertTrue(runner._try_agent_verb(agent, 'steer', first.text, key, event=first))
                    if case == 'partially_consumed':
                        self.assertEqual(agent._drain_pending_steer(), first.text)
                    self.assertTrue(runner._try_agent_verb(agent, 'steer', second.text, key, event=second))
                    self.assertEqual(child_texts, [first.text, second.text])
                    self.assertIsNone(agent._drain_leftover_steer())
                    result = {'final_response': 'done', 'interrupted': case == 'interrupted'}
                    expected = {
                        'late': [first, second, queued],
                        'partially_consumed': [second, queued],
                        'stale': [None],
                        'interrupted': [queued],
                    }[case]
                    for event in expected:
                        actual, _ = await runner._run_agent_drain_pending(
                            result, adapter, source, key, run_generation=1)
                        self.assertIs(actual, event)
                    self.assertFalse(runner._try_agent_verb(agent, 'steer', first.text, key, event=first))
                    self.assertIsNone(agent._drain_pending_steer())
