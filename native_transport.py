"""Purpose annotations at native OUTPUT boundaries, never model/tool observers.

Native display gates and content production run untouched. Unclassified reply
TOKEN previews are not process messages: wait for the native segment/final marker,
then deliver the native complete message. Never acknowledge a buffered preview as
visible content. Existing process messages still update the live card immediately.
"""
import re
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
from inspect import signature
from queue import Queue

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
        if name == '_send_commentary' and hasattr(state, 'native_commentary_pending'):
            if state.phase != 'running':
                return False
            pending = state.native_commentary_pending
            if pending and pending[0][1] is self:
                pending.popleft()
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
        metadata = kwargs.get('metadata', args[1] if len(args) > 1 else None) if name == '_send_status_text' else None
        if isinstance(metadata, dict) and metadata.get('_interim_send') is True:
            # This native status lane marks independent notices, not commentary, as interim sends.
            token = bypass.set(True)
            try:
                return original(self, *args, **kwargs)
            finally:
                bypass.reset(token)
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


def _wrap_commentary(cls):
    original = cls.on_commentary
    if _wrapped_here(original):
        return

    @wraps(original)
    def wrapped(self, text):
        state = _state_for(self)
        if state is None or not text or state.phase != 'running':
            return original(self, text)
        # Queue exactly once through the native callback; the native consumer
        # owns ordering, display/egress filtering, sends and delivery receipts.
        pending = state.native_commentary_pending
        identity = (object(), self, text)
        pending.append(identity)
        try:
            result = original(self, text)
        except Exception:
            pending.remove(identity)
            raise
        loop = getattr(self, '_run_loop_ref', None)
        wake = getattr(self, '_done_wake', None)
        if loop is not None and wake is not None:
            try:
                loop.call_soon_threadsafe(wake.set)
            except RuntimeError:
                pass  # a retired loop/consumer must not cause another send
        return result

    wrapped._native_container_package = __package__
    cls.on_commentary = wrapped


def _wrap_progress_reset(cls):
    original = cls._reset_progress_bubble
    if _wrapped_here(original):
        return

    @wraps(original)
    def wrapped(self, progress):
        result = original(self, progress)
        state = turn.get()
        if (state is not None and progress.adapter is state.adapter
                and not progress.progress_lines and progress.progress_msg_id is None
                and not (progress.owed_bubbles or progress.owed_tail)):
            queue = self._ctx.progress_queue
            if not isinstance(queue, Queue):
                return result
            # A native content boundary closed the last mutable progress bubble.
            # Counting queue admissions (not text) also fences consumed but unsent lines.
            with queue.mutex:
                state.native_progress_idle = (queue, queue.unfinished_tasks - len(queue.queue))
        return result

    wrapped._native_container_package = __package__
    cls._reset_progress_bubble = wrapped


def _wrap_receipt(cls, name):
    original = getattr(cls, name)
    if _wrapped_here(original):
        return

    @wraps(original)
    def wrapped(self, text):
        state = _state_for(self)
        if state is not None and id(self) in state.transport_owners:
            # A confirmed pending-task response settles only this model round. resume()
            # clears that receipt before a completed task can owe its independent final.
            result = state.pending_response if state.pending else state.final_result
            content = state.pending_response_text if state.pending else state.final_content
            return bool(result is not None and result.success
                        and self._display_payload(content) == self._display_payload(text))
        return original(self, text)

    wrapped._native_container_package = __package__
    setattr(cls, name, wrapped)


_RECALL_STATUS = re.compile(r'🧠 [^\n]+ — recalled (?:[0-9]+ memor(?:y|ies)|relevant memory)')


def _wrap_recall_status(gateway_run):
    original = gateway_run._send_or_update_status_coro
    if _wrapped_here(original):
        return

    @wraps(original)
    async def wrapped(adapter, chat_id, status_key, content, metadata):
        state = turn.get()
        if (state is not None and state.adapter is adapter and state.phase == 'running'
                and not bypass.get() and str(chat_id) == str(state.event.source.chat_id)
                and (metadata or {}).get('thread_id') == state.event.source.thread_id
                and (status_key == 'lifecycle' or status_key.endswith(':lifecycle'))
                and _RECALL_STATUS.fullmatch(content)):
            return await state.put(content, Purpose('process', id(state)))
        return await original(adapter, chat_id, status_key, content, metadata)

    wrapped._native_container_package = __package__
    gateway_run._send_or_update_status_coro = wrapped


def install():
    from . import delegation, followup, turn_usage
    delegation.validate()
    # Lazy: register() must not import GatewayRunner while the importing main
    # thread is waiting for plugin discovery's worker (cold-start deadlock).
    from gateway import run as gateway_run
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
    # Only the current supported private transport contracts expose this wake
    # and reset boundary; older runtimes keep their original paths.
    if callable(getattr(GatewayStreamConsumer, 'on_commentary', None)):
        _wrap_commentary(GatewayStreamConsumer)
    if callable(getattr(GatewayTurnProgressMixin, '_reset_progress_bubble', None)):
        _wrap_progress_reset(GatewayTurnProgressMixin)
    _wrap_recall_status(gateway_run)
    delegation.install()
    followup.install()
    turn_usage.install()
