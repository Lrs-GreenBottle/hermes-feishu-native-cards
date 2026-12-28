"""Route completed public Codex items from the current Feishu model call."""
from contextvars import ContextVar
from functools import wraps
import logging

from agent.codex_runtime import _event_field as field, _output_text_of
from gateway.stream_consumer import GatewayStreamConsumer

from .native_transport import _wrapped_here

log = logging.getLogger(__name__)
_stream = ContextVar('feishu_codex_stream', default=None)


class PublicEvents:
    def __init__(self, scope):
        self.runner, self.card, self.agent, self.closed = scope[3], scope[4], scope[6], scope[7]
        self.seen = set()
        self.echoes = set()
        self.summary_ids = set()
        self.commentary_ids = set()
        self.owns_preview = False
        self.interim = getattr(self.agent, 'interim_assistant_callback', None)

    def bind(self):
        self.agent._feishu_public_events = self
        if self.interim:
            self.agent.interim_assistant_callback = self.forward_interim

    def unbind(self):
        if getattr(self.agent, '_feishu_public_events', None) is self:
            del self.agent._feishu_public_events
            if self.interim:
                self.agent.interim_assistant_callback = self.interim

    def forward_interim(self, text, **kwargs):
        if text.strip() not in self.echoes:
            return self.interim(text, **kwargs)

    def current(self):
        ctx = self.runner._ctx
        return (not self.closed.is_set() and self.card.phase == 'running'
                and ctx._status_adapter is self.card.adapter and ctx._run_still_current()
                and not self.runner._agent_interrupted()
                and not getattr(ctx, 'mute_notification_reply', False)
                and not getattr(self.agent, '_hold_stream', False)
                and not getattr(self.agent, '_hold_silence_reply', False))

    def emit(self, key, text, summary=False):
        if not isinstance(text, str) or not text.strip() or key in self.seen:
            return
        if summary:
            if not self.runner._ctx._thinking_enabled or self.agent.reasoning_callback is not None:
                return
            from agent.redact import redact_sensitive_text
            visible = '思考摘要：' + redact_sensitive_text(text.strip(), force=True, redact_url_credentials=True)
        else:
            if not self.interim or not getattr(self.agent, 'show_commentary', True):
                return
            visible = self.agent._visible_commentary(text)
        clean = GatewayStreamConsumer._clean_for_display(visible)
        if clean.strip() and clean.strip() != '(empty)' and self.current():
            self.card.enqueue_public(clean)
            self.seen.add(key)
            if summary:
                self.summary_ids.add(key[1])
            else:
                self.echoes.update((text.strip(), visible.strip()))

    def item(self, item, turn_id, app=False):
        ident = field(item, 'id')
        if not ident:
            return
        kind = field(item, 'type')
        if kind == 'reasoning':
            self.owns_preview = True
            for index, part in enumerate(field(item, 'summary') or []):
                if app or field(part, 'type') == 'summary_text':
                    self.emit((turn_id, ident, index), part if app else field(part, 'text'), True)
        elif kind == ('agentMessage' if app else 'message'):
            phase = field(item, 'phase')
            if phase == 'commentary':
                self.owns_preview = True
                self.emit((turn_id, ident, 'commentary'), field(item, 'text') if app else _output_text_of(item))
            elif app and phase == 'final_answer' and isinstance(field(item, 'text'), str):
                # Hermes 1.1.1 also offers the final agentMessage to the interim callback.
                self.echoes.add(field(item, 'text').strip())

    def response(self, event):
        kind = field(event, 'type')
        if kind == 'response.reasoning_summary_text.done' and field(event, 'item_id'):
            self.owns_preview = True
            self.emit((None, field(event, 'item_id'), field(event, 'summary_index', 0)),
                      field(event, 'text'), True)
        elif kind == 'response.output_item.done':
            self.item(field(event, 'item'), None)
        elif kind == 'response.completed':
            for item in field(field(event, 'response'), 'output') or []:
                self.item(item, None)


def app_server_bridge(original):
    @wraps(original)
    def build(agent):
        receive = original(agent)

        def on_event(note):
            events = getattr(agent, '_feishu_public_events', None)
            if isinstance(events, PublicEvents):
                try:
                    params = note.get('params') or {}
                    method = note.get('method')
                    item = params.get('item') or {}
                    turn_id = params.get('turnId')
                    if method == 'item/started' and turn_id and item.get('id'):
                        if item.get('type') == 'agentMessage' and item.get('phase') == 'commentary':
                            events.commentary_ids.add((turn_id, item['id']))
                    elif method == 'item/agentMessage/delta':
                        # This display bridge otherwise concatenates commentary into the answer.
                        if (turn_id, params.get('itemId')) in events.commentary_ids:
                            return
                    elif method == 'item/completed' and turn_id:
                        events.item(item, turn_id, app=True)
                except Exception:
                    log.warning('App Server public item unavailable')
            return receive(note)
        return on_event
    return build


def _run(original):
    @wraps(original)
    def run(agent, *args, **kwargs):
        events = getattr(agent, '_feishu_public_events', None)
        if not isinstance(events, PublicEvents):
            return original(agent, *args, **kwargs)
        events.owns_preview = False
        events.echoes.clear()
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
            def observe(event):
                previous(event)
                try:
                    if request is not None and request is not getattr(events.agent, '_active_codex_stream_request_token', None):
                        return
                    if not events.agent._stream_writer_superseded():
                        events.response(event)
                except Exception:
                    log.warning('Responses public item unavailable')
            kwargs['on_event'] = observe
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
