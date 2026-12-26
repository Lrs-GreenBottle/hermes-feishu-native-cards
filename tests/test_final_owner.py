from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
import unittest
import test_audit
from test_audit import a,n,SendResult
from gateway.platforms.event import MessageEvent

class Edge(unittest.IsolatedAsyncioTestCase):
    async def check(self,mode,changing=True,root_request=True):
        state,adapter,event,_,_=test_audit.Audit().fixture()
        if mode=='pending': state.pending={'child':True}
        if mode=='resume': state.resume_quote=event.message_id or 'om_original'
        if not root_request: event.message_id=None
        if changing: event.ledger_message_id='om_next'
        token=n.turn.set(state)
        final=object()
        native=AsyncMock(return_value=final); ledger=AsyncMock(return_value=final)
        try:
            with patch.object(a.bundled.FeishuAdapter,'send_final_ledgered',native),patch.object(a,'ledger_bracket',ledger):
                await adapter.send_final_ledgered(event,'','next result',None,reply_to='om_next')
            expect_native=changing or (not root_request and mode=='normal')
            self.assertEqual(bool(native.await_count),expect_native,(mode,changing,root_request))
            self.assertEqual(native.await_count+ledger.await_count,1)
        finally: n.turn.reset(token)
    async def test_matrix(self):
        for mode in ['normal','pending','resume']:
            for changed in [False,True]:
                for owner in [False,True]:
                    with self.subTest(mode=mode,changed=changed,owner=owner):
                        await self.check(mode,changed,owner)

if __name__ == "__main__": unittest.main()
