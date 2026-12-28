"""A single live-card lane for public Codex wire items; the native lane owns tools and answers."""
from contextvars import ContextVar
from functools import wraps
import logging
import re

from agent.codex_runtime import _CODEX_TOOL_ITEM_TYPES, _call_guarded, _delta_text, _event_field as field
from agent.codex_responses_adapter import _CLIENT_VIDEO_CALL_TYPES, _SERVER_SIDE_TOOL_CALL_TYPES
from agent.history_commentary import visible_commentary
from agent.redact import redact_sensitive_text
from agent.think_scrubber import THINK_OPEN_TAGS, THINK_TAG_NAMES
from gateway.stream_consumer import GatewayStreamConsumer
from gateway.stream_consumer_redact import redact_settled

from .native_transport import _wrapped_here

log = logging.getLogger(__name__)
_stream = ContextVar('feishu_codex_stream', default=None)
_withhold_preview = ContextVar('feishu_codex_withhold_preview', default=None)
_private_span = re.compile(
    r'<(?P<tag>' + '|'.join(map(re.escape, THINK_TAG_NAMES)) + r')(?:\s[^>]*)?>.*?(?:</(?P=tag)>|\Z)',
    re.IGNORECASE | re.DOTALL,
)
_response_tools = {'function_call', 'custom_tool_call'} | _SERVER_SIDE_TOOL_CALL_TYPES | _CLIENT_VIDEO_CALL_TYPES


class PublicText:
    """Parts may stream independently and then settle with an authoritative snapshot."""
    def __init__(self):
        self.parts = {}
        self.sealed = set()

    def add(self, index, text, done):
        if not isinstance(text, str) or (not text and not done):
            return False
        if done:
            self.parts[index] = [text]
            self.sealed.add(index)
        elif index in self.sealed:
            return False
        else:
            self.parts.setdefault(index, []).append(text)
        return True

    def snapshot(self, *, done=False):
        return tuple((chunks, len(chunks)) for _, chunks in sorted(self.parts.items())), (
            done or bool(self.parts) and len(self.sealed) == len(self.parts))


class PublicEvents:
    def __init__(self, scope):
        self.runner, self.card, self.agent, self.closed = scope[3], scope[4], scope[6], scope[7]
        self.summary_ids = set()
        self.owns_preview = False
        self.interim = getattr(self.agent, 'interim_assistant_callback', None)
        self.native_message = getattr(self.agent, '_emit_interim_assistant_message', None)
        self.native_delta = getattr(self.agent, 'stream_delta_callback', None)
        self.reset_items()

    def reset_items(self):
        self.phases = {}
        self.order = {}
        self.texts = {}
        self.confirmed = set()
        self.tool_ids = set()
        self.owned_messages = set()
        self.frames = {}  # wire sequence -> original display ownership
        self.request_id = getattr(self.agent, '_current_api_request_id', None)

    def bind(self):
        self.agent._feishu_public_events = self
        if self.native_message:
            self.native_override = '_emit_interim_assistant_message' in vars(self.agent)
            self.agent._emit_interim_assistant_message = self.forward_native_message
        if self.native_delta:
            self.agent.stream_delta_callback = self.forward_native_delta

    def unbind(self):
        if getattr(self.agent, '_feishu_public_events', None) is self:
            del self.agent._feishu_public_events
            if self.native_message:
                if self.native_override:
                    self.agent._emit_interim_assistant_message = self.native_message
                else:
                    del self.agent._emit_interim_assistant_message
            if self.native_delta:
                self.agent.stream_delta_callback = self.native_delta

    def forward_native_delta(self, text):
        if text is not None and _withhold_preview.get() is self:
            # Do not tell the runtime that an unclassified draft reached Feishu.
            from gateway.run_turn_runner import _NoStreamConsumer
            raise _NoStreamConsumer()
        return self.native_delta(text)

    def without_preview(self, callback, value):
        marker = _withhold_preview.set(self)
        try:
            return callback(value)
        finally:
            _withhold_preview.reset(marker)

    def forward_native_message(self, message):
        if getattr(self.agent, 'api_mode', None) == 'codex_responses' and isinstance(message, dict):
            items = message.get('codex_message_items') or []
            if any((None, field(item, 'id')) in self.owned_messages for item in items):
                return  # Same raw items at the later native tool-round callback, not a second source.
            if (self.owned_messages and getattr(self.agent, '_current_api_request_id', None) == self.request_id
                    and message.get('tool_calls') and any(not field(item, 'id') for item in items)):
                return  # Hermes reconstructed an ID-less body from the same deltas.
        return self.native_message(message)

    def current(self):
        ctx = self.runner._ctx
        return (not self.closed.is_set() and self.card.phase == 'running'
                and ctx._status_adapter is self.card.adapter and ctx._run_still_current()
                and not self.runner._agent_interrupted()
                and not getattr(ctx, 'mute_notification_reply', False)
                and not getattr(self.agent, '_hold_stream', False)
                and not getattr(self.agent, '_hold_silence_reply', False))

    def publish(self, key, *, summary=False, done=False):
        if summary:
            if not self.runner._ctx._thinking_enabled or self.agent.reasoning_callback is not None:
                return False
        elif not self.interim or not getattr(self.agent, 'show_commentary', True):
            return False
        if not self.current():
            return False

        parts, sealed = self.texts[key].snapshot(done=done)

        def render():
            text = ''.join(''.join(chunks[:count]) for chunks, count in parts)
            text = _private_span.sub('', text)
            if not sealed:
                tail = text[text.rfind('<'):] if '<' in text else ''
                if tail and any(tag.startswith(tail.lower()) for tag in THINK_OPEN_TAGS):
                    text = text[:-len(tail)]
                text, end = redact_settled(text, '', done=False)
                text = text[:end]
            visible = visible_commentary(text)
            if summary:
                visible = redact_sensitive_text(visible, force=True, redact_url_credentials=True)
            clean = GatewayStreamConsumer._clean_for_display(visible).strip()
            if clean and clean != '(empty)':
                return clean if summary or clean.startswith('💬') else '💬 ' + clean
            return ''

        self.card.enqueue_public(key, render, self.current)
        if summary:
            self.summary_ids.add(key[1])
        else:
            self.owned_messages.add(key)
        return True

    def summary(self, key, text, done):
        if self.texts.setdefault(key, PublicText()).add(0, text, done):
            self.publish(key, summary=True)

    def message(self, key, phase, order):
        self.order.setdefault(key, order)
        # Missing metadata on another frame is not a phase change.
        if phase is not None or key not in self.phases:
            self.phases[key] = phase
        if self.phases[key] not in (None, 'commentary'):
            self.texts.pop(key, None)

    def message_text(self, key, index, text, done):
        if key not in self.phases or self.phases[key] not in (None, 'commentary'):
            return False
        if self.texts.setdefault(key, PublicText()).add(index, text, done):
            if self.phases[key] == 'commentary' or key in self.confirmed:
                return self.publish(key)
        return False

    def tool(self, turn_id, order):
        # An unphased message is not presumed to be interim. A subsequent tool item
        # on this same response/turn proves it, before tool dispatch, not at task end.
        for key, phase in self.phases.items():
            before = self.order[key]
            if (key[0] == turn_id and phase is None and key not in self.confirmed
                    and (order is None or before is None or before < order)):
                self.confirmed.add(key)
                if key in self.texts:
                    self.publish(key)

    def item(self, item, turn_id, order=None, *, app=False, done=True):
        ident, kind = field(item, 'id'), field(item, 'type')
        if not ident:
            return False
        if kind in (_CODEX_TOOL_ITEM_TYPES if app else _response_tools):
            key = (turn_id, ident)
            if key not in self.tool_ids:
                self.tool(turn_id, order)
                self.tool_ids.add(key)
        elif kind == 'reasoning' and done:
            for index, part in enumerate(field(item, 'summary') or []):
                if app or field(part, 'type') == 'summary_text':
                    self.summary((turn_id, ident, index), part if app else field(part, 'text'), True)
        elif kind == ('agentMessage' if app else 'message') and (app or field(item, 'role', 'assistant') == 'assistant'):
            key = (turn_id, ident)
            self.message(key, field(item, 'phase'), order)
            if done and self.phases[key] in (None, 'commentary'):
                text = field(item, 'text') if app else ''.join(
                    value for part in field(item, 'content') or []
                    if field(part, 'type') == 'output_text' and isinstance(value := field(part, 'text'), str))
                if text:
                    # The completed item's full text is authoritative, including multipart items.
                    self.texts[key] = PublicText()
                    return self.message_text(key, 0, text, True)
                if key in self.texts and (self.phases[key] == 'commentary' or key in self.confirmed):
                    return self.publish(key, done=True)
        return False

    def response(self, event):
        self.owns_preview = True
        sequence = field(event, 'sequence_number')
        if sequence is not None:
            if sequence in self.frames:
                return self.frames[sequence]
            self.frames[sequence] = False
        owned = False
        kind, ident = field(event, 'type'), field(event, 'item_id')
        if kind in ('response.reasoning_summary_text.delta', 'response.reasoning_summary_text.done') and ident:
            done = kind.endswith('.done')
            self.summary((None, ident, field(event, 'summary_index', 0)),
                         field(event, 'text' if done else 'delta'), done)
        elif kind in ('response.output_text.delta', 'response.output_text.done') and ident:
            done = kind.endswith('.done')
            owned = self.message_text((None, ident), field(event, 'content_index', 0),
                                      field(event, 'text' if done else 'delta'), done)
        elif kind in ('response.output_item.added', 'response.output_item.done'):
            owned = self.item(field(event, 'item'), None, field(event, 'output_index'), done=kind.endswith('.done'))
        elif kind == 'response.completed':
            for item in field(field(event, 'response'), 'output') or []:
                # Explicit types are trustworthy here; do not infer interim status from a final snapshot.
                if field(item, 'type') not in _response_tools:
                    self.item(item, None)
        if sequence is not None:
            self.frames[sequence] = owned
        return owned

    def app_event(self, note):
        self.owns_preview = True
        params, method = note.get('params') or {}, note.get('method')
        turn_id = params.get('turnId')
        if not turn_id:
            return False
        if method in ('item/started', 'item/completed'):
            item = params.get('item') or {}
            self.item(item, turn_id, app=True, done=method == 'item/completed')
        elif ident := params.get('itemId'):
            key = (turn_id, ident)
            if method == 'item/reasoning/summaryTextDelta':
                self.summary((*key, params.get('summaryIndex', 0)), params.get('delta'), False)
            elif method == 'item/agentMessage/delta':
                self.message_text(key, 0, params.get('delta'), False)
                return self.phases.get(key) in ('commentary', 'analysis') or key in self.confirmed
        return False


def app_server_bridge(original):
    @wraps(original)
    def build(agent):
        receive = original(agent)

        def on_event(note):
            events = getattr(agent, '_feishu_public_events', None)
            if not isinstance(events, PublicEvents):
                return receive(note)
            withhold = False
            try:
                method, params = note.get('method'), note.get('params') or {}
                item = params.get('item') or {}
                if events.app_event(note):
                    # Preserve the native bridge's liveness signal, not its duplicate text.
                    if _delta_text(params):
                        _call_guarded(getattr(agent, '_touch_activity', None), '_touch_activity raised',
                                      args=(f'codex app-server: {method}',))
                    return
                withhold = (method == 'item/agentMessage/delta' and events.phases.get(
                    (params.get('turnId'), params.get('itemId'))) is None)
                if method == 'item/completed' and item.get('type') == 'agentMessage':
                    # This bridge only drives UI. Keep its bookkeeping, not a second text
                    # delivery. Neither the actual protocol item nor the final result changes.
                    note = {**note, 'params': {**params, 'item': {**item, 'text': ''}}}
            except Exception:
                log.warning('App Server public item unavailable')
            return events.without_preview(receive, note) if withhold else receive(note)
        return on_event
    return build


def _run(original):
    @wraps(original)
    def run(agent, *args, **kwargs):
        events = getattr(agent, '_feishu_public_events', None)
        if not isinstance(events, PublicEvents):
            return original(agent, *args, **kwargs)
        events.owns_preview = False
        request = getattr(agent, '_active_codex_stream_request_token', None)
        token = _stream.set((events, request))
        try:
            return original(agent, *args, **kwargs)
        finally:
            _stream.reset(token)
    return run


def _consume(original):
    @wraps(original)
    def consume(*args, **kwargs):
        stream = _stream.get()
        previous = kwargs.get('on_event')
        if stream and previous and kwargs.get('interrupt_check'):
            events, request = stream
            events.reset_items()
            owned = withhold = False

            def observe(event):
                nonlocal owned, withhold
                previous(event)
                owned = withhold = False
                try:
                    if request is not None and request is not getattr(events.agent, '_active_codex_stream_request_token', None):
                        return
                    if not events.agent._stream_writer_superseded():
                        owned = events.response(event)
                        if field(event, 'type') == 'response.output_text.delta':
                            phase = events.phases.get((None, field(event, 'item_id')))
                            withhold = phase not in ('final', 'final_answer')
                except Exception:
                    log.warning('Responses public item unavailable')
            kwargs['on_event'] = observe
            if native_delta := kwargs.get('on_text_delta'):
                kwargs['on_text_delta'] = lambda text: (
                    events.without_preview(native_delta, text) if withhold else native_delta(text))
            commentary = kwargs.get('on_commentary_message')
            if commentary is not None:
                # The assembler calls this for the just-observed completed item.
                kwargs['on_commentary_message'] = lambda text: None if owned else commentary(text)
        return original(*args, **kwargs)
    return consume


def install():
    from agent import codex_runtime
    for name, factory in (('run_codex_stream', _run), ('_consume_codex_event_stream', _consume),
                          ('make_codex_app_server_event_bridge', app_server_bridge)):
        original = getattr(codex_runtime, name, None)
        if callable(original) and not _wrapped_here(original):
            wrapped = factory(original)
            wrapped._native_container_package = __package__
            setattr(codex_runtime, name, wrapped)
