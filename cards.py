"""Card chrome around already-formatted native messages; no tool/model parsing.

Gray panel layout based on larksuite/openclaw-lark builder.ts at
 dde0be3680d6fd5443cab426c8f4b3216266346a.
Copyright (c) 2026 Lark Technologies Pte. Ltd. MIT; see LICENSE.upstream.
"""
import json
import math


class CardTooLarge(RuntimeError):
    pass


MAX_CARD_BYTES = 28000  # headroom below the platform's recommended 30 KB per card
MAX_ELEMENTS = 176
STATUS_TEXT = {'completed': '已完成', 'cancelled': '已停止', 'error': '执行出错',
               'abandoned': '旧过程卡已遗弃'}


def duration(ms):
    if not isinstance(ms, (int, float)) or isinstance(ms, bool) or not math.isfinite(ms) or ms < 0:
        return '未记录'
    seconds = ms / 1000
    return f'{seconds:.1f} 秒' if seconds < 60 else f'{math.floor(seconds / 60)} 分 {math.floor(seconds % 60)} 秒'


def card_title(status, elapsed_ms, page=0, usage=''):
    done = status != 'running'
    label = '用时 ' + duration(elapsed_ms) if done else '思考中'
    if done and status != 'completed':
        label = STATUS_TEXT.get(status, '过程显示受限') + ' · ' + label
    if page:
        label += f' · 续卡 {page + 1}'
    elif done and usage:
        label += ' · ' + usage
    return {'tag': 'plain_text', 'content': label, 'text_size': 'notation',
            'text_color': 'red' if status in ('error', 'abandoned') else 'grey',
            'i18n_content': {'zh_cn': label, 'en_us': label}}


def _card(state, content, status=None, page=0):
    status = status or state.phase
    done = status != 'running'
    usage_label = getattr(state, 'usage_label', None)
    title = card_title(status, state.elapsed_ms, page, usage_label() if done and not page and usage_label else '')
    panel = {'tag': 'collapsible_panel', 'expanded': not done,
                 'header': {'title': title, 'vertical_align': 'center', 'icon_position': 'right',
                            'icon_expanded_angle': -180, 'icon': {'tag': 'standard_icon', 'color': 'grey',
                             'token': 'down-small-ccm_outlined', 'size': '16px 16px'}},
                 'border': {'color': 'grey', 'corner_radius': '5px'}, 'vertical_spacing': '0px',
                 'padding': '8px 8px 8px 8px', 'elements': content}
    elements = [panel]
    if not done:
        elements.append({'tag': 'markdown', 'content': ' ', 'icon': {'tag': 'custom_icon',
                             'img_key': 'img_v3_02vb_496bec09-4b43-4773-ad6b-0cdd103cd2bg',
                             'size': '16px 16px'}, 'element_id': 'loading_icon'})
    elif state.footer.get('status'):
        elements.append({'tag': 'markdown', 'content': STATUS_TEXT.get(status, '过程显示受限'),
                         'text_size': 'notation'})
    return {'schema': '2.0', 'config': {'update_multi': True, 'streaming_mode': not done,
                'locales': ['zh_cn', 'en_us'], 'summary': {'content': title['content']}}, 'body': {'elements': elements}}


def _size(value):
    return len(json.dumps(value, ensure_ascii=False).encode('utf-8'))


def _element(block, text, part=0, *, running=True):
    if block.get('markdown', True):
        item = {'tag': 'markdown', 'content': text, 'text_size': 'notation'}
    else:
        item = {'tag': 'div', 'text': {'tag': 'plain_text', 'content': text, 'text_size': 'notation'}}
        if block.get('error'):
            item['text']['text_color'] = 'red'
    # CardKit cannot change an existing component's tag; a format change needs a new element ID.
    ident = block['element_id'] + ('m' if block.get('markdown', True) else 't')
    item.update(element_id=ident if not part else f'{ident}_p{part:x}', margin='0px')
    if block.get('title'):
        return {'tag': 'collapsible_panel', 'expanded': bool(block.get('group') is not None and running),
                'header': {'title': {'tag': 'plain_text', 'content': block['title'],
                                     'text_color': 'grey', 'text_size': 'notation'},
                           'vertical_align': 'center', 'icon_position': 'right',
                           'icon_expanded_angle': -180, 'icon': {'tag': 'standard_icon', 'color': 'grey',
                            'token': 'down-small-ccm_outlined', 'size': '16px 16px'}},
                'border': {'color': 'grey', 'corner_radius': '5px'}, 'vertical_spacing': '0px',
                'padding': '8px 8px 8px 8px',
                'elements': [item], 'element_id': ident + ('f' if not part else f'f{part:x}')}
    return item


def build_cards(state, status=None):
    """Pack every active message in order, splitting only when a fresh card cannot fit it."""
    from gateway.platforms.helpers import fence_state_after
    pages, content = [], []
    budget = getattr(state, 'page_budget', MAX_CARD_BYTES)
    size = _size(_card(state, [], status))
    components = 0

    def fits(item):
        # Closing streaming_mode changes JSON true -> false, requiring one additional byte.
        count = 1 + len(item.get('elements', []))
        return components + count <= MAX_ELEMENTS and size + _size(item) + (2 if content else 0) < budget

    def append(item):
        nonlocal size, components
        components += 1 + len(item.get('elements', []))
        size += _size(item) + (2 if content else 0)
        content.append(item)

    def next_page():
        nonlocal content, size, components
        components = 0
        pages.append(_card(state, content, status, len(pages)))
        content = []
        size = _size(_card(state, [], status, len(pages)))

    for block in state.blocks.values():
        if not block['active']:
            continue
        item = _element(block, block['text'], running=(status or state.phase) == 'running')
        if fits(item):
            append(item)
            continue
        if content:
            next_page()
        if fits(item):
            append(item)
            continue
        remaining, in_fence, language, part = block['text'], False, '', 0
        while remaining:
            def piece(count):
                raw = remaining[:count]
                inside, lang = (fence_state_after(raw, in_fence, language)
                                if block.get('markdown', True) else (False, ''))
                rendered = (f'```{language}\n' if in_fence else '') + raw + ('\n```' if inside else '')
                return _element(block, rendered, part, running=(status or state.phase) == 'running'), inside, lang
            low, high, count = 1, min(len(remaining), budget), 0
            while low <= high:
                mid = (low + high) // 2
                if fits(piece(mid)[0]):
                    count, low = mid, mid + 1
                else:
                    high = mid - 1
            if not count:
                raise CardTooLarge('A single character and its card formatting cannot fit the platform budget')
            newline = remaining.rfind('\n', 0, count) + 1
            if newline > count // 2 and fits(piece(newline)[0]):
                count = newline
            item, in_fence, language = piece(count)
            append(item)
            remaining = remaining[count:]  # preserve every character, including indentation and blank lines
            part += 1
            if remaining:
                next_page()
    if not content:
        done = (status or state.phase) != 'running'
        content = [{'tag': 'markdown', 'content': '本次没有可展示的过程消息。' if done else '处理中…',
                    'text_size': 'notation', 'margin': '0px'}]
        if _size(_card(state, content, status, len(pages))) >= budget:
            raise CardTooLarge('Card formatting alone exceeds the platform budget')
    pages.append(_card(state, content, status, len(pages)))
    return pages


def build_card(state, status=None):
    return build_cards(state, status)[0]
