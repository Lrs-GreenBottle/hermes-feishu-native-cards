from contextlib import nullcontext
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from gateway.run_turn_progress import GatewayTurnProgressMixin
import test_acceptance as fixtures
from test_acceptance import a, c, n


class ToolFailures(unittest.IsolatedAsyncioTestCase):
    async def test_confirmed_failure_renders_red_without_changing_successful_card_title(self):
        n.install()
        state, adapter, _, _, request = fixtures.Acceptance.fixture(self)
        adapter._media_delivery_scope = lambda source: nullcontext()
        runner = GatewayTurnProgressMixin()
        runner._ctx = NS(_status_adapter=adapter, tool_progress_enabled=True, log_queue=None,
                         progress_queue=None, _run_still_current=lambda: True)
        runner._progress_live_status = lambda *args: None
        token = n.turn.set(state)
        try:
            with patch.object(a, 'card_request', request), patch.object(a, 'UPDATE_INTERVAL', 0):
                await state.put('Earlier progress', n.Purpose('process', 1))
                runner.progress_callback('tool.completed', 'terminal', is_error=False, result={'exit_code': 0})
                runner.progress_callback('tool.completed', 'terminal', is_error=True,
                                         result={'exit_code': 1, 'error': None})
                runner.progress_callback('tool.completed', 'terminal', is_error=True,
                                         result='{"exit_code": 2, "output": "fixture diagnostic"}')
                runner.progress_callback('tool.completed', 'terminal', is_error=True,
                                         result={'exit_code': 1, 'status': 'error',
                                                 'error': 'Blocked: fixture permission denied'})
                await state.finish()
        finally:
            n.turn.reset(token)
        panel = c.build_card(state)['body']['elements'][0]
        self.assertEqual(panel['header']['title']['text_color'], 'grey')
        self.assertEqual(len(panel['elements']), 2)
        error = panel['elements'][1]['text']
        self.assertEqual(error['text_color'], 'red')
        self.assertIn('terminal 执行出错', error['content'])
        self.assertIn('Blocked: fixture permission denied', error['content'])
        self.assertTrue(state.stream_closed)
        adapter._send_raw_message.assert_awaited_once()
