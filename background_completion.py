"""Bind process cards to the native gateway's claimed turns."""
from contextlib import asynccontextmanager
from functools import wraps
import json

from .native_transport import _wrapped_here, turn
from .settlement import claim, claim_owner


def _is_completion(raw):
    try:
        identity = json.loads(raw)
    except (TypeError, ValueError):
        return False
    return (isinstance(identity, list) and len(identity) == 3 and identity[0] == 'completion'
            and isinstance(identity[1], str) and bool(identity[1]) and identity[2] is not None)


def install():
    try:
        from gateway import session_producer_lifecycle as lifecycle
    except ImportError:
        return  # Older Hermes runs internal events through the adapter's background task.
    from gateway import run_turn_followup_ack, session_ingress
    from .adapter import CardFeishuAdapter

    if _wrapped_here(lifecycle._open):
        return
    open_turn = lifecycle._open
    hooks_apply = run_turn_followup_ack._followup_processing_hooks_apply
    producer_turn = session_ingress.producer_turn

    @wraps(open_turn)
    async def open_completion(authority, row, event):
        if event.internal and (event.metadata or {}).get('notification_category') != 'diagnostic':
            descriptor = row['payload'].get('native_text_v1', {}).get('automation', {})
            identities = [descriptor.get('identity'), *(descriptor.get('identities') or [])]
            if any(_is_completion(identity) for identity in identities) and isinstance(
                    authority.runner._adapter_for_source(event.source), CardFeishuAdapter):
                event._feishu_background_card = None
                lifecycle._turns(authority).setdefault(row['admission_id'], None)
        return await open_turn(authority, row, event)

    @wraps(hooks_apply)
    def completion_hooks(adapter, event):
        return hooks_apply(adapter, event) or (
            isinstance(adapter, CardFeishuAdapter) and hasattr(event, '_feishu_background_card'))

    @wraps(producer_turn)
    @asynccontextmanager
    async def completion_scope(authority, row, event, captured):
        token = turn.set(turn.get())
        native = not event.internal and event.message_id and 'native_text_v1' in row['payload']
        adapter = authority.runner._adapter_for_source(event.source) if native else None
        owns_claim = isinstance(adapter, CardFeishuAdapter)
        claim_token = claim.set(claim_owner(authority, row))
        try:
            if owns_claim:
                # A FIFO task's context may belong to another message that woke it.
                key = (event.source.chat_id, event.message_id)
                state = getattr(adapter, '_feishu_ingress_cards', {}).get(key)
                turn.set(state)
                event._feishu_claim_card = state
                if state is not None:
                    await adapter._publish_process_status(state, event)
                else:
                    lifecycle._turns(authority).setdefault(row['admission_id'], None)
            async with producer_turn(authority, row, event, captured):
                yield
        finally:
            claim.reset(claim_token)
            # A later FIFO turn must not inherit this card. Settlement closes it via the event.
            if owns_claim or hasattr(event, '_feishu_background_card'):
                turn.reset(token)

    open_completion._native_container_package = __package__
    lifecycle._open = open_completion
    run_turn_followup_ack._followup_processing_hooks_apply = completion_hooks
    session_ingress.producer_turn = completion_scope
