"""Existing authenticated CardKit transport and independent quoted-final guard."""
import json
import logging
import re
from gateway.platforms.base import SendResult
from .feishu_bridge import feishu_adapter
from .native_transport import Purpose, answer_receipts, bypass, purpose

bundled = feishu_adapter()

log = logging.getLogger(__name__)


class CardRejected(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(f'CardKit code={code}')


async def card_request(adapter, method, path, body):
    bundled._load_lark_oapi()
    request = (bundled.BaseRequest.builder().http_method(getattr(bundled.HttpMethod, method))
               .uri('/open-apis/cardkit/v1/' + path)
               .token_types({bundled.AccessTokenType.TENANT}).body(body).build())
    response = await adapter._run_blocking(adapter._client.request, request)
    data = json.loads(response.raw.content)
    if data.get('code') != 0:
        raise CardRejected(data.get('code'))
    return data.get('data', {})


def _chunks(adapter, text):
    return adapter.truncate_message(adapter.format_message(text), adapter.MAX_MESSAGE_LENGTH)


async def _reply_mention(adapter, state, event, anchor):
    if event.source.chat_type != 'group':
        return ''
    if anchor == event.message_id and not event.internal:
        user_id = None if event.source.is_bot else event.sender_id()
    elif anchor == state.resume_quote and state.resume_sender is not None:
        user_id = state.resume_sender
    else:
        # A redirect can change the quoted message without changing the opening sender.
        user_id = None
        try:
            request = adapter._build_get_message_request(anchor)
            response = await adapter._run_blocking(adapter._client.im.v1.message.get, request)
            for item in response.data.items or []:
                if (item.message_id == anchor and item.chat_id == event.source.chat_id
                        and item.sender.sender_type == 'user'):
                    user_id = item.sender.id
                    break
        except Exception:
            log.debug('Quoted Feishu sender could not be resolved', exc_info=True)
    if not isinstance(user_id, str) or user_id.lower() == 'all' or not re.fullmatch(r'[A-Za-z0-9_-]+', user_id):
        return ''
    return f'<at user_id="{user_id}"></at> '


def _with_reply_mention(text, mention):
    # Keep an explicit leading mention of the same sender supplied in the answer.
    if mention and not text.lstrip().startswith(mention.split('>')[0] + '>'):
        return mention + text
    return text


async def _send_answer(state, adapter, event, text, anchor, metadata):
    ids = []
    state.final_uncertain = True
    capture = answer_receipts.set((adapter, ids))
    token = bypass.set(True)
    try:
        result = await adapter._send_with_retry(chat_id=event.source.chat_id, content=text,
                                                reply_to=anchor, metadata=metadata)
    finally:
        bypass.reset(token)
        answer_receipts.reset(capture)
    if result.success and not result.message_id:
        raise RuntimeError('Final send acknowledged without a message receipt')
    if not ids and result.success:
        ids = list(dict.fromkeys([*result.continuation_message_ids, result.message_id]))
        ids = [mid for mid in ids if mid]
        if len(ids) != len(_chunks(adapter, text)):
            ids = None  # A last-chunk receipt alone cannot authorize a whole-answer correction.
    state.final_uncertain = False
    if result.success and ids:
        result.message_id = ids[-1]
        result.continuation_message_ids = tuple(ids[:-1])
    return result, ids


async def _correct_answer(state, adapter, event, text, anchor, metadata, mention):
    if not state.final_chunks:
        return SendResult(success=False, error='Complete final chunk receipts unavailable; correction not confirmed')
    chunks = _chunks(adapter, text)
    result = state.final_result
    previous = _chunks(adapter, _with_reply_mention(state.final_content, mention)) if result is not None and result.success else []
    state.final_result = None  # any partial correction invalidates the whole-answer receipt
    for index, chunk in enumerate(chunks):
        if index < len(state.final_chunks):
            if index < len(previous) and chunk == previous[index]:
                continue
            result = await adapter.edit_message(event.source.chat_id, state.final_chunks[index], chunk, finalize=True)
        else:
            result, ids = await _send_answer(state, adapter, event, chunk, anchor, metadata)
            if ids:
                state.final_chunks.extend(ids)
            if result.success and not ids:
                return SendResult(success=False, error='Additional final chunk receipts unavailable')
        if not result.success:
            return result
    # Shrinking a correction must remove stale trailing chunks; failed cleanup is retryable.
    while len(state.final_chunks) > len(chunks):
        if not await adapter.delete_message(event.source.chat_id, state.final_chunks[-1]):
            return SendResult(success=False, error='Stale final chunk deletion failed')
        state.final_chunks.pop()
    result.message_id = state.final_chunks[-1]
    result.continuation_message_ids = tuple(state.final_chunks[:-1])
    return result


async def send_quoted_answer(state, adapter, event, text_content, metadata, *, release_turn_marker=None):
    """Only a confirmed real send can satisfy the separate final-answer obligation."""
    async with state.answer_lock:
        if state.pending:
            # The model ended a round, but this request's delegated task is still running.
            # Confirm the round's public text in its process card, never as a quoted final.
            if (state.pending_response is not None and state.pending_response.success
                    and state.pending_response_text == text_content):
                return state.pending_response
            if release_turn_marker is not None:
                await release_turn_marker()
            from .delegation import drain
            await drain(state)
            state.prepare_final(text_content)  # replace an exact native interim echo, keep task open
            scope = purpose.get()
            handle = state.pending_response.message_id if state.pending_response is not None else None
            delivered = await state.put(text_content, Purpose('process', scope.owner if scope else id(state)), handle=handle)
            if not delivered.success:
                return delivered
            receipt = (delivered.raw_response or {}).get('card_message_id')
            if not receipt:
                return SendResult(success=False, error='Pending response lacks a confirmed process-card receipt')
            # Keep the virtual process handle for native corrective edits; the real IM
            # receipt remains in raw_response. Editing the IM card as a text reply is invalid.
            delivered.raw_response['pending_delegation'] = True
            state.pending_response, state.pending_response_text = delivered, text_content
            return delivered
        # Request identity selects the quote; reply_to can be only a thread parent.
        anchor = state.request_id or event.message_id or getattr(event.source, 'message_id', None)
        if not isinstance(anchor, str) or not re.fullmatch(r'om_[A-Za-z0-9_]+', anchor):
            return SendResult(success=False, error='Cannot quote the triggering message: source message id is missing or invalid')
        if state.final_request_id is not None and state.final_request_id != anchor:
            # A redirected obligation cannot reuse the previous request's replies or uncertainty.
            state.final_result, state.final_content, state.final_chunks = None, '', None
            state.final_uncertain = False
        state.final_request_id = anchor
        if state.final_uncertain:
            return SendResult(success=False, error='Final publish outcome unknown; delivery ledger owns recovery')
        if state.final_result is not None and state.final_result.success and state.final_content == text_content:
            return state.final_result
        if release_turn_marker is not None:
            await release_turn_marker()
        try:
            mention = await _reply_mention(adapter, state, event, anchor)
            wire_text = _with_reply_mention(text_content, mention)
            if state.final_result is not None or state.final_chunks:
                result = await _correct_answer(state, adapter, event, wire_text, anchor, metadata, mention)
            else:
                try:
                    from .delegation import drain
                    await drain(state)
                    from .tool_failures import drain as drain_tool_errors
                    await drain_tool_errors(state)
                    state.prepare_final(text_content)
                    await state.finish(status='completed')
                except Exception as exc:
                    log.warning('Could not settle process card (%s); still sending quoted answer', type(exc).__name__)
                result, ids = await _send_answer(state, adapter, event, wire_text, anchor, metadata)
                state.final_chunks = ids
        except Exception as exc:
            log.warning('Quoted answer operation unconfirmed (%s)', type(exc).__name__)
            return SendResult(success=False, error='Quoted answer operation unconfirmed')
        if result.success:
            state.final_result = result
            state.final_content = text_content
        return result
