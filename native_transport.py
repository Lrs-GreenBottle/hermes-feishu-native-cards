"""Purpose annotations at native OUTPUT boundaries, never model/tool observers.

Native display gates and content production run untouched. Unclassified reply
TOKEN previews are not process messages: wait for the native segment/final marker,
then deliver the native complete message. Never acknowledge a buffered preview as
visible content. Existing process messages still update the live card immediately.
"""
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
from inspect import signature

turn = ContextVar('feishu_outbound_turn', default=None)
purpose = ContextVar('feishu_outbound_purpose', default=None)
bypass = ContextVar('feishu_outbound_bypass', default=False)
answer_receipts = ContextVar('feishu_answer_receipts', default=None)


@dataclass(frozen=True)
class Purpose:
    lane: str
    owner: int
    final_text: str | None = None


def _state_for(consumer):
    state = turn.get()
    if (state is None or getattr(consumer, 'adapter', None) is not state.adapter
            or str(getattr(consumer, 'chat_id', '')) != str(state.event.source.chat_id)):
        return None
    anchor = getattr(consumer, '_initial_reply_to_id', None)
    from gateway.platforms.base import _reply_anchor_for_event
    parent = (getattr(state.event, 'reply_to_message_id', None)
              if getattr(state.event.source, 'thread_id', None) else None)
    if anchor and anchor not in (state.event.message_id, state.request_id,
                                  parent, _reply_anchor_for_event(state.event)):
        return None
    thread = (getattr(consumer, 'metadata', None) or {}).get('thread_id')
    if thread and str(thread) != str(getattr(state.event.source, 'thread_id', '') or ''):
        return None
    return state


def _wrapped_here(method):
    while method is not None:
        if getattr(method, '_native_container_package', None) == __package__:
            return True
        method = getattr(method, '__wrapped__', None)
    return False


def _wrap_async(cls, name, lane):
    original = getattr(cls, name)
    if _wrapped_here(original):
        return
    params = signature(original)

    @wraps(original)
    async def wrapped(self, *args, **kwargs):
        state = _state_for(self) if cls.__name__ == 'GatewayStreamConsumer' else turn.get()
        if state is None:
            return await original(self, *args, **kwargs)
        selected, full = lane, None
        if name in ('_send_or_edit', '_split_first_send', '_seal_overflow_heads') or lane == 'final':
            bound = params.bind(self, *args, **kwargs)
            bound.apply_defaults()
        parent = purpose.get()
        inherited = parent.lane if parent is not None and parent.owner == id(self) else None
        if name == '_send_or_edit':
            # A segment seal is also used for long-answer heads, so its Boolean
            # alone is NOT a progress/final classifier. The native queue tick is.
            selected = inherited or (('final' if bound.arguments['is_turn_final'] else 'process')
                                      if bound.arguments['finalize'] else 'stream')
            if selected == 'stream':
                return False  # no wire send, no invented success/ID, no final text in the process card
        elif name in ('_split_first_send', '_seal_overflow_heads'):
            if inherited == 'stream':
                # This helper's True means 'loop finished here', NOT 'sent'. A
                # bare DONE with an oversized buffer must exit without discarding
                # DONE and waiting forever; native delivery flags remain false.
                return bool(name == '_split_first_send' and bound.arguments['tick'].got_done)
            selected = inherited or lane
        elif lane == 'final':
            if inherited == 'stream' and id(self) not in state.final_sources:
                return None  # bare finish/abort: the gateway owns the completed final send
            selected = 'process' if inherited == 'process' else 'final'
            text = bound.arguments.get('text', bound.arguments.get('final_text', ''))
            full = self._display_payload(text)
        if selected == 'final':
            full = state.final_sources.get(id(self), full)
        token = purpose.set(Purpose(selected, id(self), full))
        try:
            return await original(self, *args, **kwargs)
        finally:
            purpose.reset(token)

    wrapped._native_container_package = __package__
    setattr(cls, name, wrapped)


def _wrap_sync(cls, name):
    original = getattr(cls, name)
    if _wrapped_here(original):
        return

    @wraps(original)
    def wrapped(self, *args, **kwargs):
        state = turn.get() if name == '_send_status_text' else _state_for(self)
        if state is None:
            return original(self, *args, **kwargs)
        if name == 'finish':
            final = kwargs.get('final_text', args[0] if args else None)
            if final is not None:
                # finish(final_text) is the native authoritative COMPLETED reply,
                # including augmentation; not an agent snapshot or hidden analysis.
                state.final_sources[id(self)] = self._display_payload(final)
            return original(self, *args, **kwargs)
        if name == '_drain_queue':
            tick = original(self, *args, **kwargs)
            parent = purpose.get()
            if parent is not None and parent.owner == id(self):
                # Native commentary also ends the prior text on this transport.
                # A bare DONE is not an authoritative completed final payload.
                lane = ('final' if id(self) in state.final_sources else 'stream') if tick.got_done else (
                    'process' if self._tick_ends_text(tick) else 'stream')
                full = state.final_sources.get(id(self)) if lane == 'final' else None
                # Scoped by _run_loop's finally reset; do not modify the tick,
                # queue, producer, display switches or any native final flags.
                purpose.set(Purpose(lane, id(self), full))
            return tick
        token = purpose.set(Purpose('process', id(self)))
        try:
            return original(self, *args, **kwargs)
        finally:
            purpose.reset(token)

    wrapped._native_container_package = __package__
    setattr(cls, name, wrapped)


def _wrap_receipt(cls, name):
    original = getattr(cls, name)
    if _wrapped_here(original):
        return

    @wraps(original)
    def wrapped(self, text):
        state = _state_for(self)
        if state is not None and id(self) in state.transport_owners:
            # A confirmed PROCESS card update cannot satisfy a separate FINAL
            # obligation. Only a real independently quoted final has that receipt.
            result = state.final_result
            return bool(result is not None and result.success
                        and self._display_payload(state.final_content) == self._display_payload(text))
        return original(self, text)

    wrapped._native_container_package = __package__
    setattr(cls, name, wrapped)


def install():
    # Lazy: register() must not import GatewayRunner while the importing main
    # thread is waiting for plugin discovery's worker (cold-start deadlock).
    from gateway.run_turn_progress import GatewayTurnProgressMixin
    from gateway.stream_consumer import GatewayStreamConsumer

    contracts = (
        (GatewayTurnProgressMixin, '_send_progress_text', 'process'),
        (GatewayTurnProgressMixin, '_edit_progress_message', 'process'),
        (GatewayStreamConsumer, '_run_loop', 'stream'),
        (GatewayStreamConsumer, '_send_commentary', 'process'),
        (GatewayStreamConsumer, '_send_or_edit', 'stream'),
        (GatewayStreamConsumer, '_split_first_send', 'stream'),
        (GatewayStreamConsumer, '_seal_overflow_heads', 'stream'),
        (GatewayStreamConsumer, '_send_fallback_final', 'final'),
    )
    sync = ((GatewayTurnProgressMixin, '_send_status_text'),
            (GatewayStreamConsumer, '_drain_queue'), (GatewayStreamConsumer, 'finish'))
    receipts = ('has_durably_delivered_text', 'delivered_final_matches')
    # Validate the COMPLETE private installed contract before changing any method.
    for cls, name in [(cls, name) for cls, name, _ in contracts] + list(sync):
        if not callable(getattr(cls, name, None)):
            raise RuntimeError('Native outbound contract unavailable: ' + name)
    required = signature(GatewayStreamConsumer._send_or_edit).parameters
    if not {'text', 'finalize', 'is_turn_final'}.issubset(required):
        raise RuntimeError('Native outbound final/segment contract changed')
    for name in receipts:
        if not callable(getattr(GatewayStreamConsumer, name, None)):
            raise RuntimeError('Native delivery receipt contract unavailable: ' + name)
    if not callable(getattr(GatewayStreamConsumer, '_tick_ends_text', None)):
        raise RuntimeError('Native completed-message boundary contract unavailable')
    for cls, name, lane in contracts:
        _wrap_async(cls, name, lane)
    for cls, name in sync:
        _wrap_sync(cls, name)
    for name in receipts:
        _wrap_receipt(GatewayStreamConsumer, name)
    original = GatewayTurnProgressMixin.progress_callback
    if not _wrapped_here(original):
        from .tool_failures import report

        @wraps(original)
        def progress(self, event_type, tool_name=None, preview=None, args=None, **kwargs):
            result = original(self, event_type, tool_name, preview, args, **kwargs)
            if event_type == 'tool.completed':
                report(self, tool_name, kwargs)
            return result

        progress._native_container_package = __package__
        GatewayTurnProgressMixin.progress_callback = progress
    from . import background_completion
    background_completion.install()
