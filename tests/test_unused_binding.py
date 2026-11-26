"""Progress-only wrappers do not inspect arguments they never consume."""
import inspect
import unittest
from types import SimpleNamespace as NS
from unittest.mock import patch
from test_acceptance import n


class UnusedBinding(unittest.IsolatedAsyncioTestCase):
    async def test_progress_boundaries_skip_unused_parameter_binding(self):
        for name, owner, lane in (
                ('_send_progress_text', 'Progress', 'process'),
                ('_edit_progress_message', 'Progress', 'process'),
                ('_run_loop', 'GatewayStreamConsumer', 'stream'),
                ('_send_commentary', 'GatewayStreamConsumer', 'process')):
            with self.subTest(name=name):
                async def original(self, text):
                    return text, n.purpose.get().lane
                cls = type(owner, (), {name: original})
                n._wrap_async(cls, name, lane)
                state = NS(final_sources={})
                token = n.turn.set(state)
                try:
                    with patch.object(n, '_state_for', return_value=state), patch.object(
                            inspect.Signature, 'bind', side_effect=AssertionError('unused argument binding')):
                        self.assertEqual(await getattr(cls(), name)('native body'), ('native body', lane))
                finally:
                    n.turn.reset(token)
