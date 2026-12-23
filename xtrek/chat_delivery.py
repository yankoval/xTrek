"""One immutable signed S3 message, mutable tags, a single-use send reservation."""
import hashlib
import hmac
import json
import os
import re
import time

from . import max_routing
from .chat_intake import MESSAGE_KEY, enabled, instant
from .max_retry import MaxRetryLater
from .terminal_feedback_max import MaxTerminalTransport, deliver
from .terminal_feedback_messages import frozen_attachment, MAX_MESSAGE_LENGTH
from .terminal_feedback_runtime import read_settings, worker_route

TTL = 7 * 86400
SCHEMA = 'xtrek.chat-message.v1'
MID = re.compile(r'mid\.[a-zA-Z0-9_.-]{1,252}')


class InvalidMessage(ValueError):
    """Untrusted external content. Never send it, nor queue unbounded retries."""


def path_for(config, key):
    prefix = (config.get('event_key_prefix') or '').strip('/')
    bucket = config.get('input_bucket', max_routing.TASK_BUCKET)
    return f's3://{bucket}/' + (prefix + '/' if prefix else '') + key


def guard_path(config, event_id):
    return config['operation_state_path'].rstrip('/') + '/terminal-stop/' + event_id + '.json'


def settings_for(config):
    settings = read_settings(config['terminal_feedback_config'])
    if not settings or not enabled():
        raise MaxRetryLater(60, 'Chat delivery disabled')
    return settings


def canonical(data):
    return json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def signature(message):
    secret = os.environ.get('XTREK_CHAT_HMAC_KEY', '')
    if len(secret) < 32:
        raise MaxRetryLater(60, 'Chat authentication unavailable')
    return hmac.new(secret.encode(), canonical(message).encode(), hashlib.sha256).hexdigest()


def signed(message):
    return canonical(dict(message, signature=signature(message)))


def allowed_recipient(doc, settings):
    chat = doc.get('chat_id')
    if doc.get('audience') == 'input_support':
        return (doc.get('document_type') == 'production_task'
                and doc.get('category') in {'input_format', 'input_schema', 'input_inn', 'input_direct'}
                and not {'article', 'batch', 'gtin', 'attachment'}.intersection(doc)
                and isinstance(chat, str) and chat == settings.get('input_support_chat')
                and chat not in max_routing.APPROVED_CHATS)
    return ('audience' not in doc and isinstance(chat, str)
            and chat in max_routing.APPROVED_CHATS)


def verify(raw, event_id, settings=None):
    try:
        doc = json.loads(raw)
    except (ValueError, RecursionError):
        raise InvalidMessage('Invalid chat JSON') from None
    if not isinstance(doc, dict):
        raise InvalidMessage('Invalid chat message')
    mac = doc.pop('signature', None)
    if (not isinstance(mac, str) or not re.fullmatch('[0-9a-f]{64}', mac)
            or doc.get('id') != event_id or doc.get('schema') != SCHEMA
            or doc.get('kind') != 'document_rejected'
            or not allowed_recipient(doc, settings or {})
            or not isinstance(doc.get('text'), str) or not 0 < len(doc['text']) <= MAX_MESSAGE_LENGTH):
        raise InvalidMessage('Untrusted chat message')
    try:
        if not hmac.compare_digest(signature(doc), mac):
            raise InvalidMessage('Invalid signature')
    except (ValueError, RecursionError):
        raise InvalidMessage('Invalid signature') from None
    return doc


def strict_tags(storage, path, version=None):
    bucket, key = storage._parse_s3_url(path)
    args = dict(Bucket=bucket, Key=key)
    if version:
        args['VersionId'] = version
    tags = storage.s3.get_object_tagging(**args)['TagSet']
    return {t['Key']: t['Value'] for t in tags}


def update_tags(storage, path, tags, changes, version=None):
    merged = dict(tags, **changes)
    if len(merged) > 10 or any(len(v) > 256 for v in merged.values()):
        raise ValueError('S3 tag capacity exceeded')
    bucket, key = storage._parse_s3_url(path)
    args = dict(Bucket=bucket, Key=key)
    if version:
        args['VersionId'] = version
    if merged != tags:
        storage.s3.put_object_tagging(**args, Tagging={
            'TagSet': [dict(Key=k, Value=v) for k, v in merged.items()]})
        if strict_tags(storage, path, version) != merged:
            raise MaxRetryLater(60, 'Tag update requires verification')


def current_age(doc):
    return time.time() - instant(doc['created_at']).timestamp()


def reserve_chat_slot(storage, root, chat_id):
    # Shared across workers, one bounded object per chat. Retry before claiming a POST.
    path = root.rstrip('/') + '/max-chat-rate/' + str(chat_id) + '.json'
    old = storage.read_lock_object(path)
    now = time.time()
    if old and float(old[0]) > now:
        raise MaxRetryLater(1)
    if storage.write_lock_object(path, str(now + 0.55), old[1] if old else None) is None:
        raise MaxRetryLater(1)


class TaggedMessage:
    """Adapter to terminal_feedback_max.deliver. No delivery database or directory scan."""
    def __init__(self, storage, config, doc, route):
        self.storage, self.config, self.doc = storage, config, doc
        self.path = path_for(config, 'outbox/' + doc['id'] + '.json')
        self.base = dict(event_id=doc['id'], message_text=doc['text'], route_json=canonical(route),
                         post_deadline=instant(doc['created_at']).timestamp() + TTL,
                         attachment_json=canonical(doc.get('attachment')))

    def _tags(self, event_id):
        if event_id != self.doc['id']:
            raise ValueError('Message identity conflict')
        tags = strict_tags(self.storage, self.path)
        status = tags.get('max_status')
        if status == 'duplicate':
            owner = tags.get('max_original', '')
            if (not self.doc.get('report_error_id') or owner == event_id
                    or not re.fullmatch('[0-9a-f]{64}', owner)):
                raise MaxRetryLater(120, 'Unsafe duplicate reference')
        if (status not in ('pending', 'post_started', 'confirmed', 'duplicate')
                or (status != 'duplicate' and 'max_original' in tags)
                or tags.get('max_chat') != self.doc['chat_id']
                or (status == 'confirmed' and not MID.fullmatch(tags.get('max_mid', '')))
                or (status != 'confirmed' and 'max_mid' in tags)):
            raise MaxRetryLater(120, 'Unsafe delivery tags')
        return tags

    def is_duplicate(self):
        # Keep one durable owner across workers. Never take over a prior sender,
        # including after an ambiguous POST or expiry of its outbox object.
        group = self.doc.get('report_error_id')
        if group is None:
            return False
        if not isinstance(group, str) or not re.fullmatch('[0-9a-f]{64}', group):
            raise InvalidMessage('Invalid report error identity')
        root = self.config['operation_state_path'].rstrip('/')
        path = f'{root}/max-report-error/{group}.json'
        event_id = self.doc['id']
        if self.storage.write_lock_object(path, canonical(event_id), None) is not None:
            return False
        stored = self.storage.read_lock_object(path)
        if not stored:
            raise MaxRetryLater(15, 'Report notification owner unavailable')
        owner = json.loads(stored[0])
        if not isinstance(owner, str) or not re.fullmatch('[0-9a-f]{64}', owner):
            raise MaxRetryLater(60, 'Invalid report notification owner')
        if owner == event_id:
            return False
        tags = self._tags(event_id)
        if tags['max_status'] not in ('pending', 'duplicate') or tags.get('max_original', owner) != owner:
            raise MaxRetryLater(60, 'Conflicting report notification state')
        update_tags(self.storage, self.path, tags, {'max_status': 'duplicate', 'max_original': owner})
        return True

    def get(self, event_id):
        tags = self._tags(event_id)
        return dict(self.base, delivery_state=tags['max_status'].upper(), message_id=tags.get('max_mid'))

    def claim_post(self, event_id):
        # Signed restriction survives even an erroneous tag reset during migration.
        if self.doc.get('get_only'):
            return False
        tags = self._tags(event_id)
        if tags['max_status'] != 'pending' or not 0 <= current_age(self.doc) < TTL:
            return False
        root = self.config['operation_state_path']
        reserve_chat_slot(self.storage, root, self.doc['chat_id'])
        marker = path_for(self.config, 'outbox/_claims/' + event_id + '.lock')
        # A timeout is not permission to post. Never release or steal this marker.
        if not self.storage.acquire_lock(marker):
            return False
        tags = self._tags(event_id)
        if tags['max_status'] != 'pending':
            return False
        update_tags(self.storage, self.path, tags, {'max_status': 'post_started'})
        return 0 <= current_age(self.doc) < TTL

    def confirmed(self, event_id, message_id):
        tags = self._tags(event_id)
        if not MID.fullmatch(message_id) or tags.get('max_mid', message_id) != message_id:
            raise ValueError('Conflicting MAX confirmation')
        update_tags(self.storage, self.path, tags, {'max_status': 'confirmed', 'max_mid': message_id})


def send_one(config, key, *, storage=None, transport_factory=None):
    from .storage import get_storage
    match = MESSAGE_KEY.fullmatch(key)
    if not match:
        return 'SKIPPED'
    settings = settings_for(config)
    path = path_for(config, key)
    storage = storage or get_storage(path, config.get('s3_config'))
    stored = storage.read_lock_object(path)
    if stored is None:
        return 'MISSING'
    doc = verify(stored[0], match[1], settings)
    if current_age(doc) >= TTL:
        return 'EXPIRED'
    if current_age(doc) < 0:
        raise MaxRetryLater(60)
    route = worker_route(settings)
    if route['bot_user_id'] != doc['bot_user_id']:
        raise MaxRetryLater(120, 'Bot identity changed')
    route['chat_id'] = doc['chat_id']
    adapter = TaggedMessage(storage, config, doc, route)
    row = adapter.get(match[1])
    if row['delivery_state'] in ('CONFIRMED', 'DUPLICATE'):
        return row['delivery_state']
    # ObjectCreate may arrive before the producer has linked the source.
    # The shared stop survives deletion of a short-lived original.
    stop = storage.read_lock_object(guard_path(config, doc['id']))
    if not stop or json.loads(stop[0]) != dict(id=doc['id'], phase='blocked', category=doc['category']):
        raise MaxRetryLater(15, 'Source binding incomplete')
    frozen_attachment(row)
    if adapter.is_duplicate():
        return 'DUPLICATE'
    if transport_factory:
        transport = transport_factory(route)
    else:
        import requests
        with requests.Session() as session:
            session.verify = os.environ[route['ca_env']]
            if not session.verify or not os.environ.get(route['token_env']):
                raise MaxRetryLater(60, 'Worker MAX credentials unavailable')
            transport = MaxTerminalTransport(session=session, token=os.environ[route['token_env']],
                                             route=route, created_at=instant(doc['created_at']).timestamp(),
                                             max_history_pages=settings.get('max_history_pages', 100))
            return _deliver(adapter, row, transport)
    return _deliver(adapter, row, transport)


def _deliver(adapter, row, transport):
    state = deliver(adapter, row, transport)
    if state != 'CONFIRMED':
        raise MaxRetryLater(60, 'GET reconciliation required')
    return state
