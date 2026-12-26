"""Preserve Feishu message ownership when Hermes drains a late steer."""
import logging
from functools import wraps
from inspect import signature

from .native_transport import turn

log = logging.getLogger(__name__)


def _route(source):
    return source.platform, source.chat_id, source.thread_id, getattr(source, 'profile', None) or ''


def _take_steers(ctx):
    tickets = getattr(ctx, '_feishu_steer_events', ())
    ctx._feishu_steer_events = None  # future steers must enter the native queue
    return [event for agent, ticket, event in tickets or () if agent.withdraw_steer(ticket)]


def install():
    from agent.interrupt_control import InterruptControlMixin
    from gateway import session_ingress
    from gateway.platforms.event import MessageType
    from gateway.run import GatewayRunner
    from gateway.run_busy import GatewayBusySessionMixin
    from gateway.run_turn import GatewayTurnMixin

    busy, gateway = GatewayBusySessionMixin, GatewayTurnMixin
    contracts = (
        (InterruptControlMixin, 'steer', {'ticket'}),
        (InterruptControlMixin, 'withdraw_steer', {'ticket'}),
        (busy, '_try_agent_verb', {'event', 'running_agent', 'session_key', 'verb', 'text'}),
        (busy, '_steer_active_subagents', set()),
        (busy, '_requeue_event_at_front', set()),
        (GatewayRunner, '_peek_session_state', set()),
        (GatewayRunner, '_delivery_adapter_for', set()),
        (gateway, '_run_still_current_fn', set()),
        (gateway, '_run_agent_drain_pending', {'result', 'adapter', 'source', 'session_key', 'run_generation'}),
        (gateway, '_run_agent_cleanup_turn_tasks', {'turn_ctx'}),
        (gateway, '_handle_message_with_agent', {'event', 'source', '_quick_key', 'run_generation'}),
        (session_ingress, '_move_marker', {'source', 'target'}),
    )
    try:
        for owner, name, params in contracts:
            if not params.issubset(signature(getattr(owner, name)).parameters):
                raise ValueError(name)
    except (AttributeError, TypeError, ValueError) as exc:
        log.warning('Feishu follow-up hooks unavailable, using Hermes native routing: %s', exc)
        return

    def patch(owner, name, factory, marker='_feishu_followup_hook'):
        original = getattr(owner, name)
        if not getattr(original, marker, False):
            wrapped = wraps(original)(factory(original))
            setattr(wrapped, marker, True)
            setattr(owner, name, wrapped)

    def steer(original):
        def wrapped(self, running_agent, verb, text, session_key, *, event=None):
            if (verb != 'steer' or event is None or event.internal or not event.message_id
                    or event.source.platform.value != 'feishu' or event.message_type != MessageType.TEXT
                    or event.media_urls or event.media_types
                    or getattr(getattr(running_agent, 'steer', None), '__func__', None) is not InterruptControlMixin.steer
                    or not callable(getattr(self._delivery_adapter_for(event.source), '_new_turn_card', None))):
                return original(self, running_agent, verb, text, session_key, event=event)
            state = self._peek_session_state(session_key)
            ctx = state.turn.ctx if state and state.turn.agent is running_agent else None
            if ctx is None:
                return original(self, running_agent, verb, text, session_key, event=event)
            tickets = getattr(ctx, '_feishu_steer_events', ())
            if tickets is None:
                return False
            ticket = object()
            try:
                call_text = self._steer_text_with_origin(text, event)
                accepted = running_agent.steer(call_text, ticket=ticket)
            except Exception as exc:
                log.warning('Feishu steer failed for session %s (%s)', session_key, type(exc).__name__)
                return False
            if accepted:
                ctx._feishu_steer_events = [*tickets, (running_agent, ticket, event)]
            return bool(self._steer_active_subagents(running_agent, call_text)) or accepted
        return wrapped

    def drain(original):
        async def wrapped(self, result, adapter, source, session_key, *, run_generation=None):
            if source.platform.value == 'feishu' and callable(getattr(adapter, '_new_turn_card', None)):
                state = self._peek_session_state(session_key) if session_key else None
                ctx = state.turn.ctx if state else None
                if ctx is not None and ctx.run_generation == run_generation:
                    unread = _take_steers(ctx)
                    if (unread and result and not result.get('interrupted')
                            and self._run_still_current_fn(session_key, run_generation)()):
                        for event in reversed(unread):
                            self._requeue_event_at_front(session_key, event, adapter)
            return await original(self, result, adapter, source, session_key, run_generation=run_generation)
        return wrapped

    def cleanup(original):
        async def wrapped(self, turn_ctx, **kwargs):
            if hasattr(turn_ctx, '_feishu_steer_events'):
                _take_steers(turn_ctx)
            return await original(self, turn_ctx, **kwargs)
        return wrapped

    def handle(original):
        async def wrapped(self, event, source, _quick_key, run_generation):
            response = await original(self, event, source, _quick_key, run_generation)
            card = turn.get()
            inbound = event.ledger_message_id
            if (card is not None and not event.internal and inbound and inbound != event.message_id
                    and inbound == card.request_id and _route(card.event.source) == _route(event.source)):
                event._feishu_terminal_card = card
                event.reply_anchor_override = inbound
            return response
        return wrapped

    def move(original):
        def wrapped(source, target):
            original(source, target)
            card = getattr(source, '_feishu_terminal_card', None)
            if (card is not None and source.message_id == target.message_id
                    and _route(source.source) == _route(target.source)):
                target._feishu_terminal_card = card
                target.ledger_message_id = source.ledger_message_id
                target.reply_anchor_override = source.reply_anchor_override
        return wrapped

    patch(busy, '_try_agent_verb', steer)
    patch(gateway, '_run_agent_drain_pending', drain)
    patch(gateway, '_run_agent_cleanup_turn_tasks', cleanup)
    patch(session_ingress, '_move_marker', move)
    # Each profile has its own card context. Shared steering and handoff are installed once.
    patch(gateway, '_handle_message_with_agent', handle, f'_feishu_followup_{__package__}')
