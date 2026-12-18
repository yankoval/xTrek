"""Business stop -> one immutable, signed message in the regular input bucket."""
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
import time

from . import chat_intake, max_routing
from .chat_delivery import (SCHEMA, TTL, canonical, guard_path, path_for, settings_for, signed,
                            strict_tags, update_tags, verify)
from .operation_state import OperationBusy
from .storage import get_storage
from .terminal_feedback import ACTIONS, display_value, event_identity, select_route, source_stage
from .terminal_feedback_facts import validated_facts
from .terminal_feedback_messages import compact_message, make_attachment
from .terminal_feedback_runtime import PROTECTED_IDS, _delivery_route, resolve_order
from .terminal_feedback_s3 import S3TerminalLedger


def input_identity(source_id):
    return hashlib.sha256(canonical(['production-task-v1', source_id]).encode()).hexdigest()


def read_input(storage, data):
    from .s3_poller import event_identity as source_identity, read_matching_source, ObjectReplaced, error_kind
    info = data['input_event']
    bucket, key = data['bucket'], data['key']
    if (source_identity(bucket, key, info, ()) != info['id']
            or not chat_intake.input_enabled(info['LastModified'])):
        raise RuntimeError('Unexpected input identity or disabled feedback')
    # A rejected event already contains an allowlisted snapshot. A later
    # correction at this key must neither authorize it nor change its route.
    if info.get('rejected') and 'context' in info:
        return None, info['rejected']
    try:
        raw, version = read_matching_source(storage.s3, bucket, key, info)
    except Exception as exc:
        if error_kind(exc) in ('missing', 'replaced'):
            raise ObjectReplaced() from None
        raise
    if version != info.get('read_version'):
        raise ObjectReplaced()
    try:
        source = json.loads(raw)
    except (ValueError, UnicodeError):
        source = None
    if info.get('rejected'):
        return source, info['rejected']
    inns = {v.strip() for v in os.environ.get('XTREK_LOCAL_ALLOWED_INNS', '').split(',') if v.strip()}
    if not inns:
        raise RuntimeError('Signer policy unavailable')
    try:
        return chat_intake.parse_task(key, raw, inns), None
    except chat_intake.InputRejected as exc:
        return source, exc.category


def document(config, data, relative, legacy):
    """Existing legacy entries are checked by the caller before enabling a new producer."""
    if not chat_intake.enabled():
        if 'input_event' in data:
            raise RuntimeError('Versioned input requires enabled outbox')
        # Pausing the new producer cannot release historic business stops.
        root = config.get('operation_state_path') or ''
        if isinstance(legacy, S3TerminalLedger) and root.startswith('s3://'):
            path = guard_path(config, event_identity(data['bucket'], data['key']))
            if legacy.storage.read_lock_object(path):
                from .terminal_feedback import TerminalRecorded
                raise TerminalRecorded('Outbox stop retained during pause')
        return None
    entry = data.get('input_event')
    if entry is not None:
        if (data['bucket'] != config.get('input_bucket', max_routing.TASK_BUCKET)
                or not relative.startswith('Задания/')):
            raise ValueError('Invalid versioned source')
        from .s3_poller import event_identity as source_identity
        if source_identity(data['bucket'], data['key'], entry, ()) != entry['id']:
            raise ValueError('Mismatched input identity')
    elif legacy is None:
        from .s3_poller import INTERNAL_BUCKET
        if not source_stage(relative) or data['bucket'] != config.get('internal_bucket', INTERNAL_BUCKET):
            return None
    settings = settings_for(config)
    if settings.get('ledger_backend') != 's3':
        raise RuntimeError('Distributed cutover requires shared legacy fences')
    if any(v and v in data['key'] for v in PROTECTED_IDS | set(settings['protected_ids'])):
        return None
    if entry is None and legacy is None:
        raise RuntimeError('Cannot verify historic terminal stops')
    return Stop(config, settings, data, relative)


class Stop:
    """A document fence surviving source overwrite. No delivery state or MID here.

    Keep evidence only while creating the outbox object. After publication retain
    a compact business tombstone so expiring a chat file can never replay a route.
    """
    def __init__(self, config, settings, data, relative, storage=None):
        self.config, self.settings = config, settings
        self.key, self.bucket = data['key'], data['bucket']
        self.relative = relative
        self.input = data.get('input_event')
        self.event_id = (input_identity(self.input['id']) if self.input
                         else event_identity(self.bucket, self.key))
        self.source = f's3://{self.bucket}/{self.key}'
        self.message = path_for(config, 'outbox/' + self.event_id + '.json')
        root = config['operation_state_path'].rstrip('/')
        if not root.startswith('s3://') or root.split('/')[2] in (self.bucket, self.message.split('/')[2]):
            raise ValueError('Separate shared S3 operation storage required')
        self.guard = guard_path(config, self.event_id)
        self.storage = storage or get_storage(root, config.get('s3_config'))

    def load(self):
        stored = self.storage.read_lock_object(self.guard)
        if not stored:
            return None
        row = json.loads(stored[0])
        if row['id'] != self.event_id or row['phase'] not in ('pending', 'blocked'):
            raise ValueError('Invalid terminal stop')
        return row, stored[1]

    def record(self, category, facts=None, context=None):
        if category not in (chat_intake.REASONS if self.input else ACTIONS):
            raise ValueError('Unexpected terminal reason')
        row = dict(id=self.event_id, phase='pending', category=category, created=time.time(),
                   facts=validated_facts(facts), context=context)
        self.storage.write_lock_object(self.guard, canonical(row), None)
        self.resume(self.load())

    def _mark(self, phase, category):
        version = self.input.get('read_version') if self.input else None
        if version == 'null':
            version = None
        # Never tag a replacement using a stale unversioned event. Only use
        # path-only tagging when the installation guarantees immutable keys.
        if self.input and not version and self.settings.get('immutable_input_keys') is not True:
            return
        if self.storage._parse_s3_url(self.source) != (self.bucket, self.key):
            raise ValueError('Ambiguous document path')
        with self.storage.report_check_lock(self.source, self.config):
            tags = strict_tags(self.storage, self.source, version)
            previous = tags.get('outbox')
            if previous == 'created:' + self.event_id:
                return 'created'
            if previous and previous != 'pending:' + self.event_id:
                raise ValueError('Source linked to another message')
            changes = {'outbox': phase + ':' + self.event_id}
            if self.input:
                changes.update(status='error', error=category.removeprefix('input_'))
            elif source_stage(self.relative) == 'report-validation':
                changes['check'] = ('true-api-403-forbidden' if category == 'report_access_denied'
                                    else category)
            update_tags(self.storage, self.source, tags, changes, version)

    def resume(self, stored):
        row, etag = stored
        if row['phase'] == 'blocked':
            return
        if time.time() - row['created'] >= TTL:
            # Remain blocked for manual review without an infinite retry loop.
            logging.getLogger(__name__).error('Expired unpublished stop id=%s', self.event_id)
            return
        linked = self._mark('pending', row['category']) == 'created'
        existing = self.storage.read_lock_object(self.message)
        if existing is None and linked:
            logging.getLogger(__name__).error('Previously published message missing id=%s', self.event_id)
            return
        if existing is None:
            doc = self._message(row)
            tags = {'max_status': 'pending', 'max_chat': doc['chat_id']}
            # On a lost response or concurrent create, adopt only authenticated
            # content from the same durable stop. Never overwrite delivery tags.
            self.storage.write_lock_object(self.message, signed(doc), None, tags=tags)
            existing = self.storage.read_lock_object(self.message)
        if not existing:
            raise OperationBusy('Outbox publication not visible')
        winner = verify(existing[0], self.event_id)
        if (winner['category'] != row['category']
                or winner['created_at'] != datetime.fromtimestamp(row['created'], timezone.utc).isoformat()):
            raise ValueError('Outbox identity conflict')
        self._mark('created', row['category'])
        blocked = dict(id=self.event_id, phase='blocked', category=row['category'])
        if self.storage.write_lock_object(self.guard, canonical(blocked), etag) is None:
            if self.load()[0] != blocked:
                raise OperationBusy('Concurrent terminal stop update')

    def _message(self, stop):
        category, created = stop['category'], stop['created']
        doc = dict(schema=SCHEMA, id=self.event_id, kind='document_rejected', category=category,
                   created_at=datetime.fromtimestamp(created, timezone.utc).isoformat())
        if self.input:
            ctx = stop['context'] or {'restricted': True}
            route = select_route(self.settings, None)
            if ctx.get('restricted'):
                route['chat_id'] = self.settings.get('input_support_chat')
            else:
                if not max_routing.routing_cutoff():
                    raise RuntimeError('Shared routing disabled')
                route['chat_id'] = max_routing.route_chat(
                    self.storage.s3, self.bucket, self.relative,
                    chat_intake.instant(self.input['LastModified']),
                    source={'PasportData': {'operator': ctx.get('operator')}})
            name = display_value(self.relative.rsplit('/', 1)[-1].removesuffix('.json'), 180)
            doc.update(document_type='production_task', document_id=name,
                       source_event_id=self.input['id'], source_time=self.input['LastModified'])
            lines = ['Производственное задание не принято.']
            if not ctx.get('restricted'):
                doc.update(article=ctx['article'], batch=ctx['batch'], gtin=ctx['gtin'])
                lines.append(f"Артикул {ctx['article']} • Партия {ctx['batch']} • GTIN {ctx['gtin']}")
            lines.extend([chat_intake.REASONS[category], 'ID задания ' + name,
                          'Загрузка ' + doc['source_time'], 'Обращение ' + self.event_id[:16]])
            doc['text'] = '\n'.join(lines)
        else:
            row = dict(bucket=self.bucket, source_key=self.key, event_id=self.event_id,
                       created_at=created, category=category, stage=source_stage(self.relative),
                       facts_json=canonical(stop['facts']))
            order_id, operator, ctx = resolve_order(row, self.settings, self.config, with_context=True)
            row.update(production_order_id=order_id, operator_raw=canonical(operator),
                       context_json=canonical(ctx))
            route = _delivery_route(self.settings, self.config, row)
            doc.update(document_type=row['stage'], document_id=display_value(ctx['report_id'], 1500),
                       article=display_value(ctx['article'], 80), batch=display_value(ctx['batch'], 80),
                       text=compact_message(row), attachment=make_attachment(row))
        if route['chat_id'] not in max_routing.APPROVED_CHATS:
            raise RuntimeError('No approved chat for source')
        doc.update(chat_id=route['chat_id'], bot_user_id=route['bot_user_id'])
        return doc
