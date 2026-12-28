"""Aggregate native send/edit payloads; bundled adapter retains auth/media/routing."""
import asyncio
import json
import logging
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from threading import Lock

from gateway.platforms.base import SendResult, _thread_metadata_for_event
from inspect import signature
from gateway.platforms.base_delivery_ledger import ledger_bracket
from gateway.platforms.event import ProcessingOutcome
from gateway.warning_notifications import diagnostic_wake_muted
from .feishu_bridge import feishu_adapter

bundled = feishu_adapter()

from .cards import MAX_CARD_BYTES, build_card, build_cards
from .delivery import CardRejected, card_request, send_quoted_answer
from .native_transport import answer_receipts, bypass, install, purpose, turn
from .settlement import CLOSE_SETTINGS, CardSettlement, claim
from .forward_quote import ForwardQuoteMixin
from .turn_usage import ModelUsage

log = logging.getLogger(__name__)
UPDATE_INTERVAL = .12
RATE_LIMIT_DELAYS = (.5, 1.0, 2.0)


def footer_settings():
    from hermes_cli.config import load_config_readonly
    from gateway.display_config import resolve_display_setting
    cfg = load_config_readonly()
    settings = ((((cfg.get('plugins') or {}).get('entries') or {}).get('feishu-native-reasoning') or {}).get('settings') or {})
    footer = settings.get('footer') or {}
    return {'status': footer.get('status') is True,
            'show_cost': resolve_display_setting(cfg, 'feishu', 'show_cost') is True}


def process_display_enabled():
    from hermes_cli.config import load_config_readonly
    from gateway.display_config import resolve_display_setting, resolve_tool_progress
    from agent.secret_scope import get_secret
    cfg = load_config_readonly()
    return (any(resolve_display_setting(cfg, 'feishu', key) is True
                for key in ('thinking_progress', 'interim_assistant_messages'))
            or resolve_tool_progress(cfg, 'feishu', get_secret('HERMES_TOOL_PROGRESS_MODE'))[0] not in ('off', 'log'))


@dataclass(kw_only=True)
class CardPage:
    card_id: str | None = None
    message_id: str | None = None
    sequence: int = 0
    uncertain_send: bool = False
    last_payload: str | None = None
    stream_closed: bool = False


@dataclass
class NativeTurnCard(CardPage):
    """The controller is also page one; continuation pages use the same transport state."""
    adapter: object
    event: object
    session_key: str = ''
    clock: object = time.monotonic
    footer: dict = field(default_factory=footer_settings)
    blocks: dict = field(default_factory=dict)
    transport_owners: set = field(default_factory=set)
    tool_error_updates: set = field(default_factory=set)
    final_sources: dict = field(default_factory=dict)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    answer_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    phase: str = 'running'
    process_result: object = None
    final_result: object = None
    final_content: str = ''
    pending_response: object = None
    pending_response_text: str = ''
    final_chunks: list | None = None
    final_request_id: str | None = None
    final_uncertain: bool = False
    extra_pages: list = field(default_factory=list)
    pending: dict = field(default_factory=dict)
    child_last_tool: dict = field(default_factory=dict)
    child_targets: dict = field(default_factory=dict)
    child_comments: dict = field(default_factory=dict)
    child_units: dict = field(default_factory=dict)
    child_workers: dict = field(default_factory=dict)
    prompted: set = field(default_factory=set)
    child_process_groups: dict = field(default_factory=dict)
    delegation_updates: set = field(default_factory=set)
    native_commentary_pending: deque = field(default_factory=deque)
    native_progress_idle: tuple | None = None
    public_items: dict = field(default_factory=dict)
    public_lock: object = field(default_factory=Lock)
    public_task: asyncio.Task | None = None
    public_wake: asyncio.Event = field(default_factory=asyncio.Event)
    public_handles: dict = field(default_factory=dict)
    pending_summaries: dict = field(default_factory=dict)
    live_summary_updates: set = field(default_factory=set)
    loop: object = None
    resume_quote: str | None = None
    resume_sender: str | None = None
    page_budget: int = MAX_CARD_BYTES
    needs_sync: bool = True
    claim_owner: list | None = None
    finish_status: str | None = None
    usage: ModelUsage | None = field(init=False, default=None)
    elapsed_ms: float = 0
    last_update: float = 0
    nonce: str = field(default_factory=lambda: uuid.uuid4().hex[:12])

    def __post_init__(self):
        self.started_at = self.clock()
        if self.footer.get('show_cost'):
            self.usage = ModelUsage()
        try:
            self.loop = asyncio.get_running_loop()
        except RuntimeError:
            pass

    def usage_label(self):
        if self.usage is None:
            return ''
        return self.usage.label(partial=self.phase in ('cancelled', 'error', 'abandoned'))

    def owns_request(self, event):
        return self.event is event or bool(event.message_id and event.message_id == self.event.message_id
                                           and event.source.chat_id == self.event.source.chat_id)

    @property
    def request_id(self):
        # Core confirms a redirect by updating BOTH the reply override and ledger identity.
        # A queued chain's ledger id alone must not transfer the opener's ownership.
        redirected = getattr(self.event, 'reply_anchor_override', None) is not None
        return (getattr(self.event, 'ledger_message_id', None) if redirected else None) or self.resume_quote or (None if getattr(self.event, 'internal', False) else self.event.message_id)

    def pages(self):
        return [self, *self.extra_pages]

    def checkpoint(self, page, **changes):
        journal = getattr(self.adapter, '_card_settlement', None)
        if journal is not None:
            journal.checkpoint(self, page, **changes)

    def forget(self, page):
        journal = getattr(self.adapter, '_card_settlement', None)
        if journal is not None:
            journal.forget(page.card_id)

    async def request(self, method, path, body, *, sequenced=False, page=None, live_guard=None):
        page = page or self
        for attempt in range(len(RATE_LIMIT_DELAYS) + 1):
            if live_guard is not None and not live_guard():
                raise asyncio.CancelledError
            payload = dict(body)
            if sequenced:
                page.sequence += 1
                self.checkpoint(page)
                payload.update(sequence=page.sequence, uuid=str(uuid.uuid4()))
            try:
                return await card_request(self.adapter, method, path, payload)
            except CardRejected as exc:
                if exc.code != 230020 or attempt == len(RATE_LIMIT_DELAYS):
                    raise
                await asyncio.sleep(RATE_LIMIT_DELAYS[attempt])

    async def operation(self, method, suffix, *, page=None, live_guard=None, **body):
        page = page or self
        return await self.request(method, f'cards/{page.card_id}{suffix}', body, sequenced=True, page=page,
                                  **({'live_guard': live_guard} if live_guard is not None else {}))

    async def ensure_card(self, payload, page, running):
        if page.message_id:
            return
        if page.uncertain_send:
            raise RuntimeError('Process card send outcome unknown; refusing a duplicate')
        if not page.card_id:
            data = await self.request('POST', 'cards', {'type': 'card_json',
                'data': payload})
            page.card_id = data['card_id']
            page.last_payload = payload
            page.stream_closed = not running
        else:
            # An IM rejection leaves the CardKit object alive, with the previous body.
            await self._flush_page(payload, page)
        content = json.dumps({'type': 'card', 'data': {'card_id': page.card_id}})
        self.checkpoint(page, payload=payload)
        page.uncertain_send = True
        response = await self.adapter._send_raw_message(chat_id=self.event.source.chat_id,
            msg_type='interactive', payload=content, reply_to=None,
            metadata=_thread_metadata_for_event(self.event))
        result = self.adapter._finalize_send_result(response, 'Card send failed')
        if not result.success:
            page.uncertain_send = False
            self.forget(page)
            raise CardRejected(getattr(response, 'code', -1))
        if not result.message_id:
            raise RuntimeError('Process send acknowledged without a message receipt')
        page.uncertain_send = False
        page.message_id = result.message_id
        self.checkpoint(page)
        self.last_update = self.clock()
        log.info('Native outgoing process card created')

    async def _flush_page(self, payload, page, *, live_guard=None, immediate=False):
        if payload == page.last_payload:
            return
        if self.phase == 'running' and not immediate:
            await asyncio.sleep(max(0, UPDATE_INTERVAL - (self.clock() - self.last_update)))
        await self.operation('PUT', '', page=page, card={'type': 'card_json',
            'data': payload}, **({'live_guard': live_guard} if live_guard is not None else {}))
        page.last_payload = payload
        self.checkpoint(page, payload=payload)
        self.last_update = self.clock()

    async def _close_page(self, page):
        if not page.stream_closed:
            await self.operation('PATCH', '/settings', page=page,
                                 settings=CLOSE_SETTINGS)
            page.stream_closed = True

    async def flush_live(self, *, immediate=False):
        self.needs_sync = True
        while True:
            try:
                await self._sync_pages(immediate=immediate)
                self.needs_sync = False
                return
            except CardRejected as exc:
                if exc.code != 200860:
                    raise
                # Some rendered Markdown costs more than its JSON. A definitive rejection
                # permits smaller continuation pages; never discard source content.
                self.page_budget //= 2

    async def _sync_pages(self, *, immediate=False):
        cards = build_cards(self)
        for index, card in enumerate(cards):
            if index > len(self.extra_pages):
                self.extra_pages.append(CardPage())
            page = self if index == 0 else self.extra_pages[index - 1]
            payload = json.dumps(card, ensure_ascii=False)
            running = card['config']['streaming_mode']
            if not (page.uncertain_send and not running):
                await self.ensure_card(payload, page, running)
            if not running:
                await self._close_page(page)
            # The batch may contain new items on more than one continuation page.
            await self._flush_page(payload, page, immediate=immediate)
        # Editing or deleting a long message can make previously published tail pages obsolete.
        while len(self.extra_pages) >= len(cards):
            page = self.extra_pages[-1]
            if page.uncertain_send:
                raise RuntimeError('Continuation publish outcome unknown; cannot confirm removal')
            if page.message_id and not await self.adapter.delete_message(self.event.source.chat_id, page.message_id):
                raise RuntimeError('Continuation card deletion failed')
            self.forget(page)
            self.extra_pages.pop()

    async def clear_empty_pages(self):
        payload = json.dumps(build_card(self), ensure_ascii=False)
        for page in self.pages():
            if not page.message_id and not page.uncertain_send:
                continue
            await self._close_page(page)
            await self._flush_page(payload, page)
            if page.uncertain_send:
                self.forget(page)  # CardKit closed it; there is no IM receipt to recall.
                return False
            if not await self.adapter.delete_message(self.event.source.chat_id, page.message_id):
                return False
            self.forget(page)
            page.message_id = page.card_id = None
        self.extra_pages.clear()
        return True

    def enqueue_public(self, key, render, guard):
        with self.public_lock:
            wake = key not in self.public_items
            self.public_items[key] = render, guard
        if wake:
            self.loop.call_soon_threadsafe(self._wake_public)

    def _wake_public(self):
        if self.phase != 'running' or not self.public_items:
            return
        if self.public_task is None:
            self.public_task = asyncio.create_task(self._flush_public())
        else:
            with self.public_lock:
                if any(key not in self.public_handles for key in self.public_items):
                    self.public_wake.set()  # a new event must not wait behind its predecessor's deltas

    def _take_public(self, *, defer_revisions=False):
        with self.public_lock:
            if defer_revisions and all(key in self.public_handles for key in self.public_items):
                return None
            updates, self.public_items = self.public_items, {}
        changes = {}
        immediate = False
        for key, (render, guard) in updates.items():
            if not guard():
                continue
            handle = self.public_handles.get(key)
            try:
                text = render()
            except Exception as exc:
                log.warning('Public progress rendering unavailable (%s)', type(exc).__name__)
                continue
            if text or handle is not None:
                changes[key] = (text, handle)
                immediate |= handle is None
        if defer_revisions and not immediate and changes:
            # No new visible item. Keep the latest revisions coalesced while
            # waiting; never let an empty/withheld text bypass the rate limit.
            with self.public_lock:
                self.public_items = {**{key: updates[key] for key in changes}, **self.public_items}
            return None
        for key, (text, handle) in changes.items():
            if text:
                self.public_handles[key] = self._store_block(text, handle)
            elif self.blocks[handle]['active']:
                self.blocks[handle]['active'] = False
                self.needs_sync = True
        return immediate

    async def _flush_public(self):
        try:
            while self.phase == 'running':
                self.public_wake.clear()
                async with self.lock:
                    if self.phase != 'running' or not self.public_items:
                        return
                    delay = UPDATE_INTERVAL - (self.clock() - self.last_update)
                    immediate = self._take_public(defer_revisions=delay > 0)
                    if immediate is not None:
                        if self.needs_sync:
                            await self.flush_live(immediate=immediate)
                        return
                # Only revisions wait. A new item can wake the same sender.
                delay = UPDATE_INTERVAL - (self.clock() - self.last_update)
                if delay > 0:
                    try:
                        await asyncio.wait_for(self.public_wake.wait(), timeout=delay)
                    except TimeoutError:
                        pass
        except Exception as exc:
            log.warning('Public progress pending card refresh (%s)', type(exc).__name__)
        finally:
            self.public_task = None
            self._wake_public()

    def stop_public(self):
        with self.public_lock:
            self.public_items.clear()
        if self.public_task is not None:
            self.public_task.cancel()

    def _store_block(self, content, handle=None, *, title=None, plain=False, group=None, error=False):
        try:
            from agent.redact_phone_policy import redact_for_chat_egress
            text = redact_for_chat_egress(content if plain or error else self.adapter.format_message(content))
        except Exception:
            text = '［原生出站正文无法安全脱敏，已隐藏］'
        if group is not None and handle is not None:
            text = self.blocks[handle]['text'] + '\n' + text
        # Keep the bundled transport's own plain-text versus Markdown choice.
        # A plain native error starting with '1.' must not acquire list formatting.
        markdown = self.adapter._build_outbound_payload(text)[0] == 'post'
        if handle is None:
            handle = f'nf_{self.nonce}_{len(self.blocks) + 1}'
            self.blocks[handle] = {'text': text,
                'active': True, 'markdown': False if plain or error else markdown, 'error': error,
                'title': title, 'group': group, 'element_id': f'native_{len(self.blocks) + 1}'}
            if group is not None:
                self.child_process_groups[group] = handle
            self.needs_sync = True
        else:
            block = self.blocks[handle]
            if block['text'] != text or block['markdown'] != markdown or not block['active']:
                block.update(text=text, markdown=markdown, active=True)
                self.needs_sync = True
        return handle

    async def put(self, content, scope, handle=None, *, title=None, plain=False, group=None, error=False,
                  live_guard=None):
        async with self.lock:
            if live_guard is not None and (not live_guard() or not self.message_id or not self.card_id
                    or self.extra_pages or self.uncertain_send or self.stream_closed):
                return SendResult(success=False, error='Live summary no longer eligible')
            if group is not None:
                handle = self.child_process_groups.get(group)
            if self.phase != 'running':
                return SendResult(success=False, error='Native process turn already closed')
            if handle is not None and handle not in self.blocks:
                return SendResult(success=False, error='Unknown native process handle')
            immediate = self._take_public()
            self.transport_owners.add(scope.owner)
            is_new = handle is None
            handle = self._store_block(content, handle, title=title, plain=plain, group=group, error=error)
            if live_guard is not None:
                self.pending_summaries.pop(live_guard, None)
            try:
                if self.needs_sync:
                    if live_guard is None:
                        await self.flush_live(immediate=immediate)
                    else:
                        # Only update the confirmed existing card. Never start a
                        # new IM/continuation card or retry a rejected larger payload.
                        cards = build_cards(self)
                        if len(cards) != 1:
                            raise RuntimeError('Live summary exceeds existing page')
                        await self._flush_page(json.dumps(cards[0], ensure_ascii=False), self,
                                               live_guard=live_guard, immediate=immediate)
                        self.needs_sync = False
            except Exception as exc:
                # Don't manufacture success from a buffer or invent an actual Feishu ID.
                if is_new and live_guard is None and not any(page.uncertain_send for page in self.pages()):
                    self.blocks[handle]['active'] = False
                log.warning('Native process transport failed (%s)', type(exc).__name__)
                return SendResult(success=False, error='Native process card delivery failed')
            return SendResult(success=True, message_id=handle, raw_response={
                'process_only': True, 'virtual_process_handle': True,
                'card_message_id': self.message_id, 'card_id': self.card_id,
                'card_message_ids': tuple(page.message_id for page in self.pages() if page.message_id)})

    def stop_live_summaries(self):
        # No draining or waiting: cancel only this optional live-only transport.
        for future in tuple(self.live_summary_updates):
            future.cancel()

    def prepare_final(self, text):
        self.stop_live_summaries()
        if not self.pending:
            self.phase = 'completed'  # async task cards stay open through the verified continuation
            self.stop_public()
        # A queued commentary can lose the race to the quoted final. Use the
        # native display filter and let the final snapshot own the waiting item.
        while not self.pending and self.native_commentary_pending:
            _, consumer, raw = self.native_commentary_pending.popleft()
            visible = consumer._clean_for_display(raw)
            if visible.strip() and visible.strip() != text.strip():
                self._store_block(visible)
        public = set(self.public_handles.values())
        for handle, block in self.blocks.items():
            # Public wire items have their own identity, even if the final repeats words.
            if handle not in public and text and block['text'] == text:
                if block['active']:
                    self.process_result = None
                block['active'] = False

    async def finish(self, status='completed'):
        self.stop_live_summaries()
        if status == 'completed' and self.pending:
            return SendResult(success=True, message_id=self.message_id, raw_response={'process_only': True, 'waiting': True})
        if status == 'completed':
            from .delegation import drain
            await drain(self)
        from .tool_failures import drain as drain_tool_errors
        await drain_tool_errors(self)
        if self.process_result is not None:
            return self.process_result
        self.phase = status
        self.stop_public()
        async with self.lock:
            if self.process_result is not None:
                return self.process_result
            if status == 'completed':
                for content in self.pending_summaries.values():
                    self._store_block(content)
            self.pending_summaries.clear()
            self.finish_status = status
            if not self.stream_closed:
                self.elapsed_ms = max(0, (self.clock() - self.started_at) * 1000)
            visible = any(b['active'] for b in self.blocks.values())
            published = any(page.message_id or page.uncertain_send for page in self.pages())
            if not published and not visible:
                self.process_result = SendResult(success=True, raw_response={'process_only': True, 'empty': True})
                return self.process_result
            for page in self.pages():
                self.checkpoint(page, status=status)
            if visible or (published and (self.usage_label() or status in ('error', 'abandoned'))):
                await self.flush_live()
            else:
                if not await self.clear_empty_pages():
                    return SendResult(success=False, message_id=self.message_id,
                                      error='Empty process card deletion failed', raw_response={'process_only': True})
            uncertain = any(page.uncertain_send for page in self.pages())
            for page in self.pages():
                self.forget(page)
            self.process_result = SendResult(success=not uncertain, message_id=self.message_id,
                error='Process publish outcome unknown' if uncertain else None,
                raw_response={'process_only': True, 'publish_uncertain': uncertain})
            log.info('Native process card finalized (%d native messages)',
                     sum(b['active'] for b in self.blocks.values()))
            return self.process_result


_LEDGER_ROUTES_REPLY = 'metadata' in signature(ledger_bracket).parameters


class CardFeishuAdapter(ForwardQuoteMixin, bundled.FeishuAdapter):
    async def connect(self, *, is_reconnect=False):
        install()  # native output annotations and async task lifecycle; no producer is suppressed
        connected = await super().connect(is_reconnect=is_reconnect)
        if connected:
            if getattr(self, '_card_settlement_task', None) is None:
                try:
                    if getattr(self, '_card_settlement', None) is None:
                        self._card_settlement = CardSettlement(self, self._dedup_state_path.parent, self._app_id)
                    self._card_settlement_task = asyncio.create_task(self._card_settlement.run())
                except OSError as exc:
                    log.warning('Feishu process card recovery unavailable (%s)', type(exc).__name__)
            log.info('Native-outgoing Feishu adapter connected (v1.1.0; recoverable close; transport aggregation; immediate-status; group-reply-mention-r8; async-delegation; forward quote pairing)')
        return connected

    async def disconnect(self):
        worker = getattr(self, '_card_settlement_task', None)
        if worker is not None:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
            self._card_settlement_task = None
        await super().disconnect()

    def _new_turn_card(self, event, session_key):
        with self._media_delivery_scope(event.source):
            muted = diagnostic_wake_muted(event)
        skip = (muted or (getattr(event.source, 'profile', '') or '') not in ('', 'default')
                or str(event.text or '').lstrip().startswith(('/', '!')))
        return None if skip else NativeTurnCard(self, event, session_key)

    async def _process_message_background(self, event, session_key):
        state = self._new_turn_card(event, session_key)
        deferred = (state is not None and event.message_id and not event.internal
                    and getattr(getattr(self, 'gateway_runner', None), 'session_authority', None) is not None)
        key = (event.source.chat_id, event.message_id)
        if deferred:
            cards = self.__dict__.setdefault('_feishu_ingress_cards', {})
            cards[key] = state
            event._feishu_wait_for_claim = True
        token = turn.set(state)
        try:
            await super()._process_message_background(event, session_key)
        finally:
            turn.reset(token)
            if deferred and cards.get(key) is state:
                cards.pop(key)

    async def _publish_process_status(self, state, event):
        try:
            owner = claim.get()
            if owner is not None and state.claim_owner != owner:
                state.claim_owner = owner
                for page in state.pages():
                    state.checkpoint(page)
            with self._media_delivery_scope(event.source):
                show_status = process_display_enabled()
            if not show_status:
                return
            async with state.lock:
                if not state.card_id and not state.uncertain_send:
                    await state.flush_live()
        except Exception as exc:
            log.warning('Initial process card unavailable (%s); native processing continues', type(exc).__name__)

    async def on_processing_start(self, event):
        previous = turn.get()
        if previous is None or not previous.owns_request(event):
            from .delegation import resume
            runner = getattr(self, 'gateway_runner', None)
            resolver = getattr(runner, '_session_key_for_source', None)
            turn.set(None)  # a failed resolver must not retain another request's owner
            if callable(resolver):
                try:
                    key = resolver(event.source)
                    turn.set(resume(self, event, key) or self._new_turn_card(event, key))
                except Exception as exc:
                    log.warning('Queued process card ownership unresolved (%s)', type(exc).__name__)
        if previous is not None and not previous.owns_request(event):
            # The core drains real queued follow-ups recursively without entering
            # _process_message_background again. This native lifecycle hook DOES run.
            if (previous is not turn.get() and not previous.pending and previous.process_result is None
                    and (previous.phase != 'running' or previous.claim_owner is None)):
                try:
                    status = previous.phase
                    if status == 'running':
                        status = 'abandoned' if any(page.card_id for page in previous.pages()) else 'cancelled'
                    await previous.finish(status=status)
                except Exception as exc:
                    log.warning('Previous process card close failed (%s)', type(exc).__name__)
        state = turn.get()
        if state is not None and state.adapter is self and state.owns_request(event) and state.phase == 'running':
            if hasattr(event, '_feishu_background_card'):
                event._feishu_background_card = state
            if hasattr(event, '_feishu_claim_card'):
                event._feishu_claim_card = state
            if not getattr(event, '_feishu_wait_for_claim', False):
                await self._publish_process_status(state, event)
        if not getattr(event, 'internal', False):
            await super().on_processing_start(event)

    def _native_target(self, chat_id):
        state = turn.get()
        return state if (not bypass.get() and state is not None and state.adapter is self
                         and str(chat_id) == str(state.event.source.chat_id)) else None

    def _finalize_send_result(self, response, default_message):
        result = super()._finalize_send_result(response, default_message)
        capture = answer_receipts.get()
        if capture is not None and capture[0] is self and result.success and result.message_id:
            if result.message_id not in capture[1]:
                capture[1].append(result.message_id)
        return result

    async def _native_final(self, state, content, metadata, scope=None) -> SendResult:
        text = scope.final_text if scope is not None and scope.final_text is not None else content
        result, _delivery_adapter = await self.send_final_ledgered(state.event, state.session_key, text,
            metadata if metadata is not None else _thread_metadata_for_event(state.event), reply_to=None)
        return result

    async def send(self, chat_id, content, reply_to=None, metadata=None) -> SendResult:
        state, scope = self._native_target(chat_id), purpose.get()
        if state is not None and scope is not None:
            if scope.lane == 'stream':
                return SendResult(success=False, error='Native reply segment is not complete')
            if scope.lane == 'final':
                return await self._native_final(state, content, metadata, scope)
            if scope.lane == 'process':
                return await state.put(content, scope)
        # Clarify/approval, media, other chats/profiles and unknown message purposes
        # remain native. Never classify them by keywords in their text.
        return await super().send(chat_id, content, reply_to=reply_to, metadata=metadata)

    async def edit_message(self, chat_id, message_id, content, *, finalize=False, metadata=None) -> SendResult:
        state, scope = self._native_target(chat_id), purpose.get()
        if state is not None and message_id in state.blocks:
            if scope is None:
                return SendResult(success=False, error='Native process edit is missing a transport purpose')
            if scope.lane == 'stream':
                return SendResult(success=False, error='Native reply segment is not complete')
            if scope.lane == 'final':
                return await self._native_final(state, content, metadata, scope)
            if scope.lane != 'process':
                return SendResult(success=False, error='Unknown native process edit purpose')
            return await state.put(content, scope, handle=message_id)
        return await super().edit_message(chat_id, message_id, content, finalize=finalize)

    async def delete_message(self, chat_id, message_id):
        state = self._native_target(chat_id)
        if state is not None and message_id in state.blocks:
            async with state.lock:
                block = state.blocks[message_id]
                if not block['active']:
                    return True
                block['active'] = False
                try:
                    if any(page.message_id or page.uncertain_send for page in state.pages()):
                        if state.phase != 'running' and not any(b['active'] for b in state.blocks.values()):
                            state.process_result = None
                            removed = await state.clear_empty_pages()
                            if not removed:
                                block['active'] = True
                            return removed
                        await state.flush_live()
                except Exception:
                    block['active'] = True
                    raise
            return True
        return await super().delete_message(chat_id, message_id)

    async def send_final_ledgered(self, event, session_key, text_content, metadata, *,
                                  reply_to, is_ephemeral_response=False) -> tuple[SendResult, object]:
        ledger_id = getattr(event, 'ledger_message_id', None)
        inbound = ledger_id or event.message_id
        candidates = (getattr(event, '_feishu_terminal_card', None),
                      getattr(event, '_feishu_claim_card', None),
                      getattr(event, '_feishu_background_card', None), turn.get())
        # A queued chain returns through its opener, but the terminal reply belongs to the last request.
        matching = (card for card in candidates if card is not None and card.adapter is self
                    and event.source.chat_id == card.event.source.chat_id
                    and card.request_id and (inbound == card.request_id if inbound else card.event is event))
        # A copied reply anchor must not outrank the card opened for that very message.
        state = max(matching, key=lambda card: bool(inbound and card.event.message_id == inbound), default=None)
        if state is None and not ledger_id:
            state = next((card for card in candidates if card is not None and card.adapter is self
                          and card.event is event and (card.resume_quote or card.pending)), None)
        if state is None or is_ephemeral_response:
            token = bypass.set(True)
            try:
                return await super().send_final_ledgered(event, session_key, text_content, metadata,
                    reply_to=reply_to, is_ephemeral_response=is_ephemeral_response)
            finally:
                bypass.reset(token)

        async def send(adapter, obligation_id, send_metadata=metadata):
            release = (lambda: self._release_turn_marker(event)) if obligation_id is not None else None
            return await send_quoted_answer(state, adapter, state.event, text_content, send_metadata,
                release_turn_marker=release)

        return await ledger_bracket(self, event, session_key, text_content, send,
                                    is_ephemeral_response=is_ephemeral_response,
                                    **({'metadata': metadata} if _LEDGER_ROUTES_REPLY else {}))

    async def on_processing_complete(self, event, outcome):
        state = getattr(event, '_feishu_claim_card', None) or getattr(event, '_feishu_background_card', None) or turn.get()
        if state is not None and state.adapter is self and state.owns_request(event):
            if outcome != ProcessingOutcome.SUCCESS:
                from .delegation import release
                release(state)
            status = ('completed' if outcome == ProcessingOutcome.SUCCESS else
                      'cancelled' if outcome == ProcessingOutcome.CANCELLED else 'error')
            try:
                if state.process_result is None or state.phase != status:
                    state.process_result = None
                    await state.finish(status=status)
            except Exception as exc:
                log.warning('Native card terminal update failed (%s)', type(exc).__name__)
        if not getattr(event, 'internal', False):
            await super().on_processing_complete(event, outcome)
