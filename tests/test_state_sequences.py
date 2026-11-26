"""Deterministic message-state sequences and ambiguous update/close faults."""
import random
import unittest
from unittest.mock import patch
from test_acceptance import a
from test_pagination import Pagination as Server


class StateSequences(unittest.IsolatedAsyncioTestCase):
    fixture = Server.fixture
    with_state = Server.with_state
    asyncSetUp = Server.asyncSetUp
    rendered = Server.rendered
    text = Server.text
    send = Server.send
    edit = Server.edit


def sequence(seed):
    async def run(self):
        rng = random.Random(seed)
        expected = {}
        active = []
        for step in range(40):
            op = rng.randrange(4) if active else 0
            text = f'seed-{seed}-step-{step} ' + 'A' * rng.choice([0, 20, 1000, 35000]) + ' END'
            if op == 0:
                result = await self.send(text)
                self.assertTrue(result.success)
                active.append(result.message_id)
                expected[result.message_id] = text
            elif op in (1, 2):
                handle = rng.choice(active)
                if op == 2:
                    text = expected[handle]
                self.assertTrue((await self.edit(handle, text)).success)
                expected[handle] = text
            else:
                handle = rng.choice(active)
                self.assertTrue(await self.with_state(self.state, self.adapter.delete_message,
                    self.event.source.chat_id, handle))
                active.remove(handle)
                expected.pop(handle)
            self.assertEqual(self.text(), ''.join(expected.values()) if expected else '处理中…')
        self.assertTrue((await self.state.finish()).success)
        self.assertEqual(self.text(), ''.join(expected.values()))
    return run


def fault(method, after):
    async def run(self):
        result = await self.send('A' * 75000)
        original = a.card_request.side_effect
        fired = False
        async def fail(adapter, verb, path, body):
            nonlocal fired
            if verb == method and not fired:
                fired = True
                if after:
                    await original(adapter, verb, path, body)
                raise TimeoutError('fault injection: response lost' if after else 'request interrupted')
            return await original(adapter, verb, path, body)
        with patch.object(a.card_request, 'side_effect', fail):
            if method == 'PUT':
                self.assertFalse((await self.edit(result.message_id, 'B' * 76000)).success)
            else:
                with self.assertRaises(TimeoutError):
                    await self.state.finish()
        if method == 'PUT':
            self.assertTrue((await self.edit(result.message_id, 'B' * 76000)).success)
            self.assertEqual(self.text(), 'B' * 76000)
        else:
            self.assertTrue((await self.state.finish()).success)
            self.assertEqual(self.text(), 'A' * 75000)
        self.assertEqual(len(self.publish_calls), 3)
    return run


for seed in range(8):
    setattr(StateSequences, f'test_sequence_{seed}', sequence(seed))
for method in ('PUT', 'PATCH'):
    for after in (False, True):
        setattr(StateSequences, f'test_{method}_{after}', fault(method, after))

del Server
