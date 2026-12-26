import unittest
from unittest.mock import AsyncMock,patch
import test_audit
from test_audit import a,n
from gateway.platforms.event import MessageEvent

class Ownership(unittest.IsolatedAsyncioTestCase):
    async def test_existing_next_card_wins_over_opener_with_copied_anchor(self):
        old,adapter,event,_,_=test_audit.Audit().fixture()
        next_event=MessageEvent(source=event.source,text='next',message_id='om_next')
        new=a.NativeTurnCard(adapter=adapter,event=next_event,session_key=old.session_key)
        event._feishu_claim_card=old
        event.reply_anchor_override=event.ledger_message_id='om_next'
        token=n.turn.set(new)
        chosen=[]
        async def bracket(adapter,event,key,content,send,**kwargs):
            return await send(adapter,None,kwargs['metadata']) if 'metadata' in kwargs else await send(adapter,None)
        async def deliver(state,*args,**kw):
            chosen.append(state)
        try:
            with patch.object(a,'ledger_bracket',bracket),patch.object(a,'send_quoted_answer',deliver):
                await adapter.send_final_ledgered(event,old.session_key,'next',None,reply_to='om_next')
        finally:
            n.turn.reset(token)
        self.assertEqual(len(chosen),1)
        self.assertIs(chosen[0],new)
if __name__=='__main__':unittest.main()
