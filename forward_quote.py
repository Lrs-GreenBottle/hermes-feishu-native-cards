"""Pair a pending Feishu merged forward with its direct text reply."""
import asyncio
import logging

from .feishu_bridge import feishu_adapter

log = logging.getLogger(__name__)
_WINDOW = 2.5
_FORWARD_PLACEHOLDER = feishu_adapter().FALLBACK_FORWARD_TEXT


def _message(event):
    raw = getattr(event, 'raw_message', None)
    return getattr(getattr(raw, 'event', None), 'message', None)


def _is_forward(event):
    return getattr(_message(event), 'message_type', None) == 'merge_forward'


def _pairs(forward, caption):
    return (_is_forward(forward) and bool(forward.message_id) and caption.reply_to_message_id == forward.message_id
            and getattr(_message(caption), 'parent_id', None) == forward.message_id
            and bool(caption.sender_id()) and caption.sender_id() == forward.sender_id()
            and caption.source.thread_id == forward.source.thread_id)


class ForwardQuoteMixin:
    def _text_batch_delay_for(self, pending):
        delay = super()._text_batch_delay_for(pending)
        if _is_forward(pending) and pending.source.chat_type == 'dm':
            return max(delay, _WINDOW)
        return delay

    async def _enqueue_text_event(self, event):
        if event.source.chat_type != 'dm':
            return await super()._enqueue_text_event(event)

        key = self._text_batch_key(event)
        pending = self._pending_text_batches.get(key)
        if getattr(pending, '_feishu_forward_context_ready', False) and _pairs(event, pending):
            return await self._dispatch_forward_pair(key, event, pending)
        parent = getattr(_message(event), 'parent_id', None)
        # A late quote still gets the message contents. It cannot consume an already admitted turn.
        if parent and parent == event.reply_to_message_id and (
                _pairs(pending, event) or event.reply_to_text == _FORWARD_PLACEHOLDER):
            context = await self._read_forward_context(event, parent)
            if context:
                event.reply_to_text = context
                event._feishu_forward_context_ready = True
                pending = self._pending_text_batches.get(key)
                if _pairs(pending, event):
                    return await self._dispatch_forward_pair(key, pending, event)

        # Do not let a forward join an unrelated plain-text batch in either direction.
        pending = self._pending_text_batches.get(key)
        if pending is not None and (_is_forward(pending) or _is_forward(event)):
            await self._flush_text_batch_now(key)
        return await super()._enqueue_text_event(event)

    async def _dispatch_forward_pair(self, key, forward, caption):
        task = self._pending_text_batch_tasks.pop(key, None)
        if task is not None:
            task.cancel()
        self._pop_text_batch(key)
        caption.absorb_turn_input(forward)
        log.info('Feishu merged forward paired with its direct reply')
        await self._dispatch_text_batch(caption)

    async def _read_forward_context(self, event, parent):
        if not self._client:
            return None
        try:
            response = await asyncio.wait_for(
                self._run_blocking(self._client.im.v1.message.get, self._build_get_message_request(parent)),
                timeout=2.0)
            if not self._response_succeeded(response):
                return None
            items = response.data.items or []
            if not any(item.message_id == parent and item.msg_type == 'merge_forward'
                       and item.chat_id == event.source.chat_id and not item.deleted for item in items):
                return None
            lines = []
            for item in items:
                if item.upper_message_id != parent or item.deleted:
                    continue
                body = getattr(getattr(item, 'body', None), 'content', '') or ''
                text = self._extract_text_from_raw_content(msg_type=item.msg_type, raw_content=body,
                                                           mentions=getattr(item, 'mentions', None))
                lines.append(text or f'［转发的 {item.msg_type} 消息］')
            return '\n\n'.join(lines) or None
        except Exception as exc:
            log.warning('Feishu merged forward details unavailable (%s)', type(exc).__name__)
            return None
