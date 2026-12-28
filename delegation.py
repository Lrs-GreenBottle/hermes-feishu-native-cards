"""Bind native async units and resumed producer turns to their owning process card."""
import asyncio
import copy
import json
from contextlib import asynccontextmanager
from functools import partial, wraps
from pathlib import Path
from queue import Queue
from inspect import signature
import re
import weakref

from .native_transport import Purpose, turn, _wrapped_here


def _label(profile):
    if not isinstance(profile, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', profile):
        profile = None
    return {'cto': 'CTO', 'cfo': 'CFO'}.get(profile, profile or '子助手')


def _cards(adapter):
    if not hasattr(adapter, '_delegated_cards'):
        adapter._delegated_cards = {}
    return adapter._delegated_cards


def release(state, ids=None):
    for ident in list(state.pending if ids is None else ids):
        if _cards(state.adapter).get(ident) is state:
            _cards(state.adapter).pop(ident)
        state.pending.pop(ident, None)
        state.child_targets.pop(ident, None)
        for key, unit in list(state.child_units.items()):
            if unit == ident:
                state.child_units.pop(key)
                state.child_workers.pop(key, None)
                state.child_targets.get(key[0], {}).pop(key[1], None)
                state.child_comments.pop(key, None)
    if not state.pending:
        state.child_targets.clear()
        state.child_last_tool.clear()
        state.child_comments.clear()
        state.child_units.clear()
        state.child_workers.clear()


def resume(adapter, event, session_key):
    """Only core-admitted, ID-bearing completions can claim a prior task's card."""
    if not getattr(event, 'internal', False):
        return None
    metadata = event.metadata or {}
    ids = metadata.get('gateway_completion_ids') or []
    states = [_cards(adapter).get(i) for i in ids]
    states = [s for s in states if s is not None]
    if not states:
        return None
    for state in states:
        source = state.event.source
        owner = getattr(adapter, '_owner_profile', 'default')
        if (state.session_key != session_key or str(source.chat_id) != str(event.source.chat_id)
                or str(source.thread_id or '') != str(event.source.thread_id or '')
                or (source.profile or owner) != (event.source.profile or owner)):
            return None
    if any(s is not states[0] for s in states):
        # Distinct original tasks must never be merged just because they share a chat.
        for state in {id(s): s for s in states}.values():
            release(state, ids)
            if not state.pending:
                _schedule(state, state.finish(status='abandoned'), track=False)
        return None
    state = states[0]
    quote = state.request_id
    if quote != state.resume_quote:
        opener = state.event
        state.resume_sender = (opener.sender_id() if quote == opener.message_id
                               and not opener.internal and not opener.source.is_bot else None)
    release(state, ids)
    state.event, state.resume_quote = event, quote
    state.final_result, state.final_content, state.final_chunks = None, '', None
    state.pending_response, state.pending_response_text = None, ''
    state.final_request_id, state.final_uncertain = None, False
    state.final_sources.clear()
    state.transport_owners.clear()
    state.phase, state.process_result = 'running', None
    return state


def _schedule(state, coroutine, *, track=True):
    if state.loop is None or state.loop.is_closed():
        coroutine.close()
        return
    future = asyncio.run_coroutine_threadsafe(coroutine, state.loop)
    if track:
        state.delegation_updates.add(future)
    def done(f):
        state.delegation_updates.discard(f)
        try:
            result = f.result()
            if getattr(result, 'success', True) is False:
                raise RuntimeError('Delegated card publication not confirmed')
        except Exception:
            from .adapter import log
            log.warning('Delegated process card update failed')
    future.add_done_callback(done)


def _register(state, ident):
    state.pending[ident] = None
    _cards(state.adapter)[ident] = state
    for page in state.pages():
        state.checkpoint(page)


async def drain(state):
    # Child callbacks can finish before their scheduled PUT has acquired the card lock.
    # Final delivery must wait for those already accepted updates before closing admission.
    if state.delegation_updates:
        await asyncio.gather(*(asyncio.wrap_future(f) for f in tuple(state.delegation_updates)), return_exceptions=True)


def _brief(state, bound):
    child, parent = bound['child'], bound['parent_agent']
    if getattr(parent, '_delegate_depth', 0) or state.phase != 'running':
        return
    controller = getattr(getattr(parent, 'tool_progress_callback', None), '__self__', None)
    if (controller is None or getattr(controller._ctx, '_status_adapter', None) is not state.adapter
            or getattr(controller._ctx, 'session_key', state.session_key) != state.session_key):
        return
    ref = getattr(child, '_progress_identity_ref', None) or {}
    ident = ref.get('delegation_id') or getattr(child, '_delegation_unit_id', None) or getattr(child, 'session_id', '')
    index = bound['task_index']
    home = getattr(child, '_delegate_profile_home', None)
    label = _label(Path(home).name if home else None)
    state.child_targets.setdefault(ident, {})[index] = label
    state.child_units[(ident, index)] = getattr(child, '_delegation_unit_id', None)
    try:
        state.child_workers[(ident, index)] = weakref.ref(child)
    except TypeError:
        pass  # partial/test agents without weak references keep the native generation gate
    binding = (controller, label, ident, index)
    if not controller._ctx.tool_progress_enabled or (ident, index) in state.prompted:
        return binding
    state.prompted.add((ident, index))
    from .subagents_bridge import child_task_message
    text = bound['goal'] if isinstance(getattr(child, '_delegate_continue_history', None), list) else child_task_message(
        bound['goal'], getattr(child, '_delegate_context', None))
    images = len(getattr(child, '_delegate_images', None) or [])
    title = '委派提示词' + (f'（另附{images}张图像）' if images else '')
    _schedule(state, state.put(text, Purpose('process', id(child)), title=title, plain=True))
    return binding


def _live(controller, state, key):
    if controller._ctx._run_still_current() and not controller._agent_interrupted():
        return True
    unit = state.child_units.get(key)
    worker = state.child_workers.get(key)
    child = worker() if worker is not None else None
    # A detached unit survives later parent turns; its own interrupt flag, not the displaced
    # parent's generation, decides whether its still-owned task card may accept progress.
    return unit in state.pending and child is not None and not getattr(child, 'is_interrupted', False)


def _child_progress(controller, state, event_type, tool_name, preview, args, kwargs):
    ident = kwargs.get('delegation_id') or kwargs.get('child_session_id')
    if ident not in state.child_targets or state.phase != 'running':
        return
    ctx = controller._ctx
    key = (ident, kwargs.get('task_index'))
    if not _live(controller, state, key):
        return
    label = state.child_targets[ident].get(kwargs.get('task_index'), '子助手')
    if event_type == 'subagent.tool':
        # The next real tool seals buffered assistant prose as mid-turn commentary.
        # A child final agentMessage has no following tool and is never promoted into process.
        for text in state.child_comments.pop(key, []):
            _schedule(state, state.put(f'{label} · {text}', Purpose('process', id(controller)),
                                       title='委派进展', group=key))
    if event_type == 'subagent.thinking':
        if ctx._thinking_enabled and (preview or tool_name):
            _schedule(state, state.put(f'{label} · {preview or tool_name}', Purpose('process', id(controller)),
                                       title='委派进展', group=key))
        return
    if event_type != 'subagent.tool' or not ctx.tool_progress_enabled or tool_name == 'clarify':
        return  # subagent.text is a final-token preview, not public process content
    if ctx.progress_mode == 'new' and state.child_last_tool.get(key) == tool_name:
        return
    state.child_last_tool[key] = tool_name
    # The installed native formatter owns preview mode, command formatting and masking. A private
    # queue captures verbose mode's result without writing into a finished parent drain task.
    formatter = copy.copy(controller)
    formatter._ctx = copy.copy(ctx)
    formatter._ctx.progress_queue = Queue()
    formatter._ctx.last_was_terminal_block = [False]
    from .subagents_bridge import redact_child_result, redact_child_text
    safe_args = redact_child_result(args or {}, force=False)
    safe_preview = redact_child_text(preview or '', force=False)
    with state.adapter._media_delivery_scope(state.event.source):
        text = formatter._progress_build_message(tool_name, safe_preview, safe_args)
        texts = [text] if text is not None else list(formatter._ctx.progress_queue.queue)
        for text in texts:
            _schedule(state, state.put(f'{label} · {text}', Purpose('process', id(controller)),
                                       title='委派进展', group=key))


def _dispatch_hook(batch):
    if callable(getattr(batch, '_hand_off', None)):
        return '_hand_off', {'call', 'fields', 'registration', 'unit'}
    return '_dispatch_unit', {'unit', 'unit_id', 'slot_key', 'routing'}


def validate():
    from .subagents_bridge import batch as delegate_tool_dispatch, spawn as delegate_tool
    from gateway import run_turn_followup_ack, session_ingress, session_producer_lifecycle
    from gateway.run_turn_progress import GatewayTurnProgressMixin
    dispatch_hook, dispatch_params = _dispatch_hook(delegate_tool_dispatch)
    for owner, name in ((delegate_tool, '_run_single_child'), (delegate_tool_dispatch, dispatch_hook),
                        (run_turn_followup_ack, '_followup_processing_hooks_apply'),
                        (session_producer_lifecycle, '_open'),
                        (session_producer_lifecycle, '_turns'),
                        (session_ingress, 'producer_turn'),
                        (GatewayTurnProgressMixin, 'progress_callback'),
                        (GatewayTurnProgressMixin, '_progress_build_message')):
        if not callable(getattr(owner, name, None)):
            raise RuntimeError('Delegation display contract unavailable: ' + name)
    for method, required in ((getattr(delegate_tool_dispatch, dispatch_hook), dispatch_params),
                             (delegate_tool._run_single_child, {'task_index', 'goal', 'child', 'parent_agent'}),
                             (GatewayTurnProgressMixin.progress_callback, {'event_type', 'tool_name', 'preview', 'args'}),
                             (session_ingress.producer_turn, {'authority', 'row', 'event', 'captured'}),
                             (session_producer_lifecycle._open, {'authority', 'row', 'event'})):
        if not required.issubset(signature(method).parameters):
            raise RuntimeError('Delegation display signature changed')


def install():
    validate()
    from .subagents_bridge import batch as delegate_tool_dispatch, spawn as delegate_tool
    from gateway import run_turn_followup_ack, session_ingress, session_producer_lifecycle
    from gateway.run_turn_progress import GatewayTurnProgressMixin
    from .adapter import CardFeishuAdapter

    def patch(owner, name, build):
        original = getattr(owner, name)
        if not _wrapped_here(original):
            wrapped = wraps(original)(build(original))
            wrapped._native_container_package = __package__
            setattr(owner, name, wrapped)

    def track_dispatch(unit, unit_id, routing, send):
        state = turn.get()
        if (state is None or state.phase != 'running' or not unit_id
                or getattr(unit.parent_agent, '_delegate_depth', 0)
                or str(routing.get('session_key') or '') != state.session_key):
            return send()
        try:
            _register(state, unit_id)
        except Exception as exc:
            release(state, [unit_id])
            from .adapter import log
            log.warning('Delegated card binding unavailable (%s)', type(exc).__name__)
            return send()
        try:
            result = send()
        except BaseException:
            release(state, [unit_id])
            raise
        if result.get('status') != 'dispatched':
            release(state, [unit_id])
        return result

    def dispatch(original):
        def wrapped(unit, unit_id, slot_key, routing):
            return track_dispatch(unit, unit_id, routing, partial(original, unit, unit_id, slot_key, routing))
        return wrapped

    def hand_off(original):
        def wrapped(call, fields, registration, unit):
            return track_dispatch(unit, unit.unit_id, call, partial(original, call, fields, registration, unit))
        return wrapped

    def child_run(original):
        params = signature(original)
        def wrapped(*args, **kwargs):
            state = turn.get()
            if state is None:
                return original(*args, **kwargs)
            bound = params.bind(*args, **kwargs)
            bound.apply_defaults()
            try:
                binding = _brief(state, bound.arguments)
            except Exception as exc:
                from .adapter import log
                log.warning('Delegation prompt display unavailable (%s)', type(exc).__name__)
                binding = None
            child = bound.arguments['child']
            callback = getattr(child, 'interim_assistant_callback', None)
            attach = bool(binding and callback is None
                          and getattr(binding[0]._ctx, 'interim_assistant_messages_enabled', False))
            key = (binding[2], binding[3]) if binding else None
            old_progress = getattr(child, 'tool_progress_callback', None)
            attach_errors = binding is not None and getattr(binding[0]._ctx, 'tool_progress_enabled', False)
            if attach_errors:
                def child_progress(event_type, tool_name=None, preview=None, args=None, **kwargs):
                    if old_progress is not None:
                        old_progress(event_type, tool_name, preview, args, **kwargs)
                    if event_type == 'tool.completed' and kwargs.get('is_error') is True and _live(binding[0], state, key):
                        from .tool_failures import record
                        label = state.child_targets.get(key[0], {}).get(key[1], '子助手')
                        record(state, tool_name, kwargs.get('result'), label=f'{label} · ')
                child.tool_progress_callback = child_progress
            if attach:
                def interim(text, *, already_streamed=False):
                    controller = binding[0]
                    if state.phase == 'running' and _live(controller, state, key):
                        from .subagents_bridge import redact_child_text
                        state.child_comments.setdefault(key, []).append(redact_child_text(text, force=False))
                child.interim_assistant_callback = interim
            try:
                return original(*args, **kwargs)
            finally:
                if attach_errors:
                    child.tool_progress_callback = old_progress
                if attach:
                    child.interim_assistant_callback = callback
                    state.child_comments.pop(key, None)  # unsealed tail may be the child final answer
        return wrapped

    def progress(original):
        def wrapped(self, event_type, tool_name=None, preview=None, args=None, **kwargs):
            if event_type == 'reasoning.available':
                from .turn_usage import owns_preview
                if owns_preview(self):
                    return
            result = original(self, event_type, tool_name, preview, args, **kwargs)
            state = turn.get()
            if state is not None and state.adapter is getattr(self._ctx, '_status_adapter', None):
                try:
                    if event_type == 'tool.completed':
                        from .tool_failures import report
                        report(self, tool_name, kwargs)
                    else:
                        _child_progress(self, state, event_type, tool_name, preview, args, kwargs)
                except Exception as exc:
                    from .adapter import log
                    log.warning('Delegated progress unavailable (%s)', type(exc).__name__)
            return result
        return wrapped

    def producer_open(original):
        async def wrapped(authority, row, event):
            adapter = authority.runner._adapter_for_source(event.source)
            if (isinstance(adapter, CardFeishuAdapter) and getattr(event, 'internal', False)
                    and (event.metadata or {}).get('notification_category') != 'diagnostic'):
                # Only the claimed native admission owns this descriptor. The queue deliberately
                # drops transient origin/completion metadata, but retains producer identities.
                descriptor = ((row.get('payload') or {}).get('native_text_v1') or {}).get('automation') or {}
                ids = []
                process_completed = False
                for raw in [descriptor.get('identity'), *(descriptor.get('identities') or [])]:
                    try:
                        identity = json.loads(raw)
                    except (TypeError, ValueError):
                        continue
                    if not (isinstance(identity, list) and len(identity) == 3
                            and isinstance(identity[1], str) and identity[1]):
                        continue
                    if identity[0] == 'completion' and identity[2] is not None:
                        process_completed = True
                    if (identity[0] == 'async_delegation' and identity[2] == '' and identity[1] not in ids):
                        ids.append(identity[1])
                if ids:
                    event.metadata = {**(event.metadata or {}),
                                      'notification_origin': 'process_registry_synthetic',
                                      'gateway_completion_ids': ids}
                    journal = getattr(adapter, '_card_settlement', None)
                    if journal is not None:
                        try:
                            journal.delegations_finished(ids)
                        except OSError:
                            from .adapter import log
                            log.warning('Feishu process card delegation receipt could not be updated')
                elif process_completed:
                    event._feishu_background_card = None
                if ids or process_completed:
                    # Automation admissions have no adapter waiter to bracket them. Register
                    # this exact claimed turn before invoking the native lifecycle, once.
                    session_producer_lifecycle._turns(authority).setdefault(row['admission_id'], None)
            return await original(authority, row, event)
        return wrapped

    def producer_scope(original):
        from .settlement import claim, claim_owner
        @asynccontextmanager
        async def wrapped(authority, row, event, captured):
            token = turn.set(turn.get())
            native = not event.internal and event.message_id and 'native_text_v1' in row['payload']
            adapter = authority.runner._adapter_for_source(event.source) if native else None
            owns_claim = isinstance(adapter, CardFeishuAdapter)
            claim_token = claim.set(claim_owner(authority, row))
            try:
                if owns_claim:
                    # A FIFO task's context may belong to a different message that woke it.
                    key = (event.source.chat_id, event.message_id)
                    state = getattr(adapter, '_feishu_ingress_cards', {}).get(key)
                    turn.set(state)
                    event._feishu_claim_card = state
                    if state is not None:
                        await adapter._publish_process_status(state, event)
                    else:
                        # Busy queued/recovered turns can have no original adapter task.
                        session_producer_lifecycle._turns(authority).setdefault(row['admission_id'], None)
                async with original(authority, row, event, captured):
                    yield
            finally:
                claim.reset(claim_token)
                # The FIFO drain can execute another admission in this same context. The
                # completion hook can close this card from the event in the settlement task.
                if owns_claim or hasattr(event, '_feishu_background_card'):
                    turn.reset(token)
        return wrapped

    def hooks(original):
        def wrapped(adapter, event):
            return original(adapter, event) or bool(isinstance(adapter, CardFeishuAdapter)
                and getattr(event, 'internal', False)
                and (hasattr(event, '_feishu_background_card')
                     or ((event.metadata or {}).get('notification_origin') == 'process_registry_synthetic'
                         and (event.metadata or {}).get('gateway_completion_ids')))
                and (event.metadata or {}).get('notification_category') != 'diagnostic')
        return wrapped

    def preview(original):
        def wrapped(self, tool_name, preview, args):
            text = original(self, tool_name, preview, args)
            if turn.get() is not None and tool_name == 'delegate_task' and text and isinstance(args, dict):
                targets = [_label(t.get('profile')) for t in args.get('tasks', []) if isinstance(t, dict)]
                if targets:
                    return '🔀 委派目标：' + '、'.join(targets) + '\n' + text
            return text
        return wrapped

    patch(delegate_tool, '_run_single_child', child_run)
    dispatch_hook, _ = _dispatch_hook(delegate_tool_dispatch)
    patch(delegate_tool_dispatch, dispatch_hook, hand_off if dispatch_hook == '_hand_off' else dispatch)
    patch(GatewayTurnProgressMixin, 'progress_callback', progress)
    patch(run_turn_followup_ack, '_followup_processing_hooks_apply', hooks)
    patch(session_producer_lifecycle, '_open', producer_open)
    patch(session_ingress, 'producer_turn', producer_scope)
    patch(GatewayTurnProgressMixin, '_progress_build_message', preview)
