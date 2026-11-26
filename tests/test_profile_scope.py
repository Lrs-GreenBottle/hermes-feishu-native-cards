"""Profile and chat-type admission, with native transport installation isolation."""
import unittest
from contextlib import nullcontext
from unittest.mock import patch
from types import SimpleNamespace as NS
from test_acceptance import a


class ProfileScope(unittest.TestCase):
    def test_own_dm_and_group_are_supported_foreign_profile_is_rejected(self):
        own = 'default'
        adapter = object.__new__(a.CardFeishuAdapter)
        adapter._media_delivery_scope = lambda source: nullcontext()
        with patch.object(a, 'diagnostic_wake_muted', return_value=False):
            for chat_type in ('dm', 'group'):
                for profile in ('', own):
                    event = NS(source=NS(profile=profile, chat_type=chat_type), text='test')
                    self.assertIsInstance(adapter._new_turn_card(event, 'key'), a.NativeTurnCard)
                foreign = 'other_profile' if own == 'default' else 'default'
                event = NS(source=NS(profile=foreign, chat_type=chat_type), text='test')
                self.assertIsNone(adapter._new_turn_card(event, 'key'))
