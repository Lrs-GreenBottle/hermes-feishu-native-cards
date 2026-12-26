"""Persist card ownership and retry closing cards whose turns are settled."""
import asyncio
from contextvars import ContextVar
import hashlib
import json
import logging
from threading import RLock
import uuid
from weakref import WeakValueDictionary

from utils import atomic_json_write
from .cards import card_title
from .delivery import card_request

log = logging.getLogger(__name__)
claim = ContextVar('feishu_card_claim', default=None)
RETRY_SECONDS = 15
CLOSE_SETTINGS = json.dumps({'config': {'streaming_mode': False}})


def claim_owner(authority, row):
    fence = (row.get('owner_epoch'), row.get('generation'))
    home = getattr(authority, 'profile_id', None)
    if home and all(type(value) is int for value in fence):
        return [str(home), row['admission_id'], *fence]
    return None


def settled_status(home, adapter, owner):
    if not owner or owner[0] != str(home):
        return None
    from gateway.session_authorities import authority_for_home
    authority = authority_for_home(getattr(adapter, 'gateway_runner', None), home)
    if authority is None:
        return None
    row = authority.persistence.admissions.get(admission_id=owner[1])
    if row is None or row.status != 'terminal' or [row.owner_epoch, row.generation] != owner[2:]:
        return None
    return {'completed': 'completed', 'failed': 'error', 'cancelled': 'cancelled',
            'interrupted': 'abandoned'}.get(row.outcome)


def closed_payload(payload, status):
    card = json.loads(payload)
    if not card['config']['streaming_mode']:
        return payload  # The live finalizer already rendered it.
    title = card_title(status, None)
    card['config'].update(streaming_mode=False, summary={'content': title['content']})
    elements = card['body']['elements']
    elements[:] = [element for element in elements if element.get('element_id') != 'loading_icon']
    panel = elements[0]
    panel['header']['title'] = title
    panel['expanded'] = False
    for element in panel['elements']:
        if element.get('tag') == 'collapsible_panel':
            element['expanded'] = False
    return json.dumps(card, ensure_ascii=False)


class CardSettlement:
    def __init__(self, adapter, home, app_id):
        self.adapter, self.home = adapter, home.resolve()
        owner = hashlib.sha256(app_id.encode()).hexdigest()[:16]
        self.directory = self.home / 'state' / 'feishu-process-cards' / owner
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.lock = RLock()
        self.live = WeakValueDictionary()
        self.records = {}
        for path in self.directory.glob('*.json'):
            try:
                record = json.loads(path.read_text())
                if self.path(record['card_id']) == path:
                    self.records[record['card_id']] = record
            except (OSError, ValueError, TypeError, KeyError):
                log.warning('Unreadable Feishu process card receipt')

    def path(self, card_id):
        return self.directory / (hashlib.sha256(card_id.encode()).hexdigest() + '.json')

    def save(self, card_id, record):
        if self.records.get(card_id) != record:
            atomic_json_write(self.path(card_id), record, mode=0o600, indent=None, fsync_dir=True)
            self.records[card_id] = record

    def checkpoint(self, state, page, *, payload=None, status=None):
        if not page.card_id:
            return
        card_id = page.card_id
        with self.lock:
            previous = self.records.get(card_id, {})
            self.live[card_id] = state
            self.save(card_id, {
                'card_id': card_id, 'message_id': page.message_id, 'owner': state.claim_owner,
                'pending': sorted(getattr(state, 'pending', ())),
                'sequence': max(page.sequence, previous.get('sequence', 0)),
                'payload': payload if payload is not None else previous.get('payload', page.last_payload),
                'status': status if status is not None else previous.get('status'),
            })

    def forget(self, card_id):
        if card_id:
            with self.lock:
                self.path(card_id).unlink(missing_ok=True)
                self.records.pop(card_id, None)
                self.live.pop(card_id, None)

    def delegations_finished(self, identities):
        """A claimed continuation proves which old, detached delegation cards may close."""
        with self.lock:
            for card_id, record in self.records.items():
                if card_id in self.live or not record['pending']:
                    continue
                remaining = sorted(set(record['pending']).difference(identities))
                if remaining != record['pending']:
                    self.save(card_id, {**record, 'pending': remaining,
                                        'status': record['status'] if remaining else 'abandoned'})

    async def restore(self, card_id, record, status):
        payload = closed_payload(record['payload'], status)
        operations = (
            ('PATCH', '/settings', {'settings': CLOSE_SETTINGS}),
            ('PUT', '', {'card': {'type': 'card_json', 'data': payload}}),
        )
        for method, suffix, fields in operations:
            with self.lock:
                record = {**record, 'status': status, 'sequence': record['sequence'] + 1}
                self.save(card_id, record)
            await card_request(self.adapter, method, f'cards/{card_id}{suffix}',
                               {**fields, 'sequence': record['sequence'], 'uuid': str(uuid.uuid4())})
        self.forget(card_id)

    async def reconcile(self):
        with self.lock:
            records = list(self.records.items())
        retried = set()
        for card_id, record in records:
            try:
                with self.lock:
                    if self.records.get(card_id) is not record:
                        continue
                    state = self.live.get(card_id)
                if state is not None:
                    if (state.finish_status and state.phase != 'running' and not getattr(state, 'pending', ())
                            and not state.lock.locked() and id(state) not in retried):
                        retried.add(id(state))
                        await state.finish(status=state.finish_status)
                    continue
                if record.get('pending'):
                    continue
                status = record.get('status') or await asyncio.to_thread(
                    settled_status, self.home, self.adapter, record.get('owner'))
                with self.lock:
                    unchanged = self.records.get(card_id) is record and card_id not in self.live
                if status and unchanged:
                    await self.restore(card_id, record, status)
            except Exception as exc:
                log.warning('Feishu process card close will retry (%s)', type(exc).__name__)

    async def run(self):
        while True:
            await self.reconcile()
            await asyncio.sleep(RETRY_SECONDS)
