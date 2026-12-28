"""Per-card usage and explicitly typed public summaries from official reply receipts."""
import asyncio
import math
from contextvars import ContextVar
from functools import wraps
from inspect import signature
from queue import Queue
from threading import Event, Lock

from .native_transport import Purpose, turn, _wrapped_here

_active = ContextVar('feishu_model_usage', default=None)
PUBLIC_SUMMARY_EVENT = 'feishu.public_summary'
# Hermes's input_tokens is uncached; show prompt total, with cache as a breakdown.
_BUCKETS = ('input_tokens', 'output_tokens', 'cache_read_tokens', 'cache_write_tokens')


class ModelUsage:
    def __init__(self):
        self.lock = Lock()
        self.receipts = {}
        self.incomplete = False

    def add(self, key, usage, cost=None):
        with self.lock:
            if key in self.receipts:
                return
            tokens = None
            if isinstance(usage, dict):
                values = tuple(usage.get(field, 0) for field in _BUCKETS)
                if all(type(value) is int and value >= 0 for value in values) and any(values):
                    tokens = values
            cost = cost if isinstance(cost, dict) else {}
            status, amount = cost.get('status'), cost.get('amount_usd')
            if type(amount) not in (int, float) or not math.isfinite(amount) or amount < 0:
                amount = None
            self.receipts[key] = (tokens, status, amount)

    def label(self, *, partial=False):
        with self.lock:
            rows = tuple(self.receipts.values())
            incomplete = self.incomplete or partial
        measured = [tokens for tokens, _, _ in rows if tokens is not None]
        if not measured:
            if not rows and not incomplete:
                return ''
            return '模型用量、费用未报告'
        uncached, output, cache_read, cache_write = map(sum, zip(*measured))
        label = f'输入 {uncached + cache_read + cache_write:,} / 输出 {output:,} tokens'
        cache = [f'读 {cache_read:,}'] if cache_read else []
        if cache_write:
            cache.append(f'写 {cache_write:,}')
        if cache:
            label += '（缓存' + ' / '.join(cache) + '）'
        incomplete = incomplete or len(measured) != len(rows)
        if incomplete:
            label += ' · 部分用量未报告'
        priced = [(status, amount) for _, status, amount in rows
                  if status in ('estimated', 'actual') and amount is not None]
        unknown = incomplete or len(priced) + sum(status == 'included' for _, status, _ in rows) < len(rows)
        if priced:
            amount = sum(amount for _, amount in priced)
            caption = '费用' if all(status == 'actual' for status, _ in priced) else '费用估算'
            # A real fractional charge below this precision must not be displayed as zero.
            display = '<$0.000001' if 0 < amount < .000001 else f'${amount:.6f}'.rstrip('0').rstrip('.')
            label += f' · {caption} {display}' + ('（仅已知部分）' if unknown else '')
        elif unknown:
            label += ' · 费用未报告'
        else:
            label += ' · 费用计入订阅'
        return label


def public_summary_owner(runner):
    scope = _active.get()
    # On 1.1.1 the native completed reasoning preview is suppressed after streaming,
    # EVEN when the gateway cleared the Feishu reasoning receiver. Repair only that gap.
    # Non-streamed previews or a configured receiver retain the original behavior.
    return (scope is not None and scope[3] is runner and scope[4].phase == 'running'
            and getattr(runner._ctx, '_status_adapter', None) is scope[4].adapter
            and getattr(scope[6], '_native_reasoning_streamed', False) is True
            and getattr(scope[6], 'reasoning_callback', None) is None)


def _verified_summary_gap_release():
    # The gap was verified on the official v1.1.1 release, not future versions
    # where the native receiver may have been fixed. Unknown identities stay native.
    from hermes_cli.version_info import get_version_info
    info = get_version_info()
    commit = info.commit
    return (info.base_version == info.derived_version == '1.1.1'
            and isinstance(commit, str) and len(commit) >= 7
            and '4f19896848cf7d09d934ec99c12f1c2e6c7de6ec'.startswith(commit))


def _schedule_live_summary(runner, text, scope):
    state, closed, updates = scope[4], scope[7], scope[8]
    ctx = runner._ctx
    queue = ctx.progress_queue
    loop = state.loop
    if (not isinstance(queue, Queue) or loop is None or not loop.is_running()
            or not state.message_id or not state.card_id or state.extra_pages
            or state.uncertain_send or state.stream_closed or state.lock.locked()
            or state.native_commentary_pending or state.live_summary_updates
            or state.tool_error_updates or state.delegation_updates):
        return False
    # An editable native bubble owns all its later edits at its original position.
    # Directly append only before that bubble starts or after its native reset
    # boundary; queue.empty() alone would miss a consumed but unacknowledged event.
    with queue.mutex:
        idle = state.native_progress_idle
        watermark = idle[1] if idle is not None and idle[0] is queue else 0
        if queue.queue or queue.unfinished_tasks != watermark:
            return False

    def live_guard():
        return (not closed.is_set() and state.phase == 'running'
                and state.adapter is getattr(ctx, '_status_adapter', None)
                and ctx._run_still_current() and not runner._agent_interrupted())

    if not live_guard():
        return True  # retired: do not put into any lane
    from agent.i18n import t
    content = t("gateway.progress.thinking_prefix", text=text)

    async def publish():
        await state.put(content, Purpose('process', id(state)), live_guard=live_guard)

    state.pending_summaries[live_guard] = content
    coroutine = publish()
    try:
        future = asyncio.run_coroutine_threadsafe(coroutine, loop)
    except RuntimeError:
        state.pending_summaries.pop(live_guard, None)
        coroutine.close()
        return False  # no live submission occurred
    updates.add(future)
    state.live_summary_updates.add(future)
    future.add_done_callback(updates.discard)
    future.add_done_callback(state.live_summary_updates.discard)
    return True


def _emit_public_summary(runner, provider, api_mode, message):
    if (not getattr(runner._ctx, '_thinking_enabled', False)
            or provider != 'openai-codex' or api_mode != 'codex_responses'
            or not public_summary_owner(runner) or not _verified_summary_gap_release()
            or not runner._ctx._run_still_current() or runner._agent_interrupted()):
        return
    # These are the provider's explicitly public summary blocks on the normalized
    # Codex Responses receipt. Do not read reasoning/content/encrypted_content,
    # generic reasoning deltas, or the final assistant response.
    items = getattr(message, 'codex_reasoning_items', None)
    if not isinstance(items, list):
        return
    parts, item_ids = [], set()
    for item in items:
        if not isinstance(item, dict) or item.get('type') != 'reasoning':
            continue
        ident = item.get('id')
        if isinstance(ident, str) and ident:
            if ident in item_ids:
                continue
            item_ids.add(ident)
        summary = item.get('summary')
        if isinstance(summary, list):
            parts.extend(part['text'].strip() for part in summary
                         if isinstance(part, dict) and part.get('type') == 'summary_text'
                         and isinstance(part.get('text'), str) and part['text'].strip())
    if parts:
        _publish_summary(_active.get(), parts)


def _publish_summary(scope, parts):
    from agent.redact import redact_sensitive_text
    runner = scope[3]
    text = redact_sensitive_text('\n\n'.join(parts), force=True, redact_url_credentials=True)
    if text.strip():
        caption = '思考摘要：' + text
        if not _schedule_live_summary(runner, caption, scope):
            runner.progress_callback(PUBLIC_SUMMARY_EVENT, '_thinking', caption)


def _app_server_bridge(original):
    @wraps(original)
    def build(agent):
        receive = original(agent)

        def on_event(note):
            result = receive(note)
            scope = getattr(agent, '_feishu_summary_scope', None)
            if scope is None or not isinstance(note, dict) or note.get('method') != 'item/completed':
                return result
            try:
                params = note.get('params') or {}
                item = params.get('item') or {}
                parts = item.get('summary')
                if (item.get('type') == 'reasoning' and item.get('id') and params.get('turnId')
                        and isinstance(parts, list) and parts and all(isinstance(part, str) for part in parts)):
                    _app_summary(*scope, (params['turnId'], item['id']), parts)
            except Exception:
                pass  # An optional card must never disrupt the native reader.
            return result
        return on_event
    return build


def _app_summary(scope, seen, key, parts):
    _, _, _, runner, state, guard, agent, closed, _ = scope
    if (closed.is_set() or state.phase != 'running' or runner._ctx._status_adapter is not state.adapter
            or not runner._ctx._run_still_current() or runner._agent_interrupted()
            or agent.reasoning_callback is not None):
        return
    with guard:
        if key in seen:
            return
        seen.add(key)
    _publish_summary(scope, parts)


def record_response(*, task_id=None, turn_id=None, api_request_id=None, usage=None,
                    provider=None, model=None, response_model=None, base_url=None,
                    api_mode=None, assistant_message=None):
    """Read-only post_api_request: numeric usage and explicitly typed public summaries only."""
    scope = _active.get()
    if scope is None or str(task_id or '') != scope[0] or not turn_id or not api_request_id:
        return
    stats, seen, runner, _, guard, _ = scope[1:7]
    key = (turn_id, api_request_id)
    with guard:
        if key in seen:
            return
        seen.add(key)
    if stats is not None:
        _record_cost(stats, key, usage, provider, model, response_model, base_url)
    try:
        _emit_public_summary(runner, provider, api_mode, assistant_message)
    except Exception:
        pass  # A missing/malformed summary must never stop the public reply.


def _record_cost(stats, key, usage, provider, model, response_model, base_url):
    cost = None
    if isinstance(usage, dict):
        try:
            from hermes_cli.plugin_sdk.facts import event_cost
            cost = event_cost({'usage': usage, 'model': model, 'response_model': response_model,
                               'provider': provider, 'base_url': base_url})
        except Exception:
            pass  # No resolver/price must not prevent the reply or the real token count.
    stats.add(key, usage, cost)


def _observe(original):
    @wraps(original)
    def wrapped(runner, agent, *args, **kwargs):
        state = turn.get()
        if state is None or state.phase != 'running':
            return original(runner, agent, *args, **kwargs)
        ctx = runner._ctx
        source = getattr(ctx, 'source', None)
        if (ctx.session_key != state.session_key or source is None
                or source.platform != state.event.source.platform or source.chat_id != state.event.source.chat_id
                or getattr(source, 'thread_id', None) != getattr(state.event.source, 'thread_id', None)
                or str(getattr(ctx, 'inbound_message_id', None) or '') != str(state.event.message_id or '')
                or not ctx.session_id):
            return original(runner, agent, *args, **kwargs)
        if state.usage is None and not getattr(ctx, '_thinking_enabled', False):
            return original(runner, agent, *args, **kwargs)
        previous = getattr(agent, 'session_api_calls', 0)
        seen = set()
        closed, updates = Event(), set()
        marker = _active.set((str(ctx.session_id), state.usage, seen, runner, state, Lock(), agent, closed, updates))
        app_summary = (getattr(agent, 'api_mode', None) == 'codex_app_server'
                       and getattr(ctx, '_thinking_enabled', False) and _verified_summary_gap_release())
        if app_summary:
            agent._feishu_summary_scope = (_active.get(), set())
        result = None
        try:
            result = original(runner, agent, *args, **kwargs)
            return result
        finally:
            closed.set()
            if app_summary:
                del agent._feishu_summary_scope
            for future in tuple(updates):
                future.cancel()  # never await an optional live update at model-run completion
            _active.reset(marker)
            if state.usage is not None:
                # The Codex app-server executes outside the normal model hook path. The native
                # result here (before gateway projection) carries the app-server's per-turn receipt.
                receipt_count = len(seen)
                if isinstance(result, dict) and result.get('codex_turn_id'):
                    state.usage.add(('codex', result['codex_turn_id']), result,
                                    {'status': result.get('cost_status'),
                                     'amount_usd': result.get('estimated_cost_usd')})
                    receipt_count += 1
                current = getattr(agent, 'session_api_calls', 0)
                incomplete = (result is None or (type(previous) is int and type(current) is int
                                                 and current - previous > receipt_count)
                              or (isinstance(result, dict) and
                                  (result.get('interrupted') or result.get('failed') or result.get('error'))))
                if incomplete:
                    with state.usage.lock:
                        state.usage.incomplete = True
    return wrapped


def install():
    # Match the native gateway boundary that already records a per-turn usage delta.
    # This is only a runtime observer in the plugin; old/changed Hermes keeps its original adapter.
    from agent import codex_runtime
    bridge = getattr(codex_runtime, 'make_codex_app_server_event_bridge', None)
    if callable(bridge) and not _wrapped_here(bridge):
        wrapped = _app_server_bridge(bridge)
        wrapped._native_container_package = __package__
        codex_runtime.make_codex_app_server_event_bridge = wrapped
    from gateway.run_turn_runner import TurnRunner
    name = '_run_conversation_with_approval'
    original = getattr(TurnRunner, name, None)
    if callable(original) and not _wrapped_here(original) and 'agent' in signature(original).parameters:
        wrapped = _observe(original)
        wrapped._native_container_package = __package__
        setattr(TurnRunner, name, wrapped)
