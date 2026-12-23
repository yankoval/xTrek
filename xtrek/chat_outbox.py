"""Business stop -> one immutable, signed message in the regular input bucket."""
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
import time

from . import chat_intake, max_routing
from .chat_delivery import (SCHEMA, TTL, allowed_recipient, canonical, guard_path, path_for, signed,
                            strict_tags, update_tags, verify)
from .operation_state import OperationBusy, OperationState, fingerprint
from .storage import get_storage
from .terminal_feedback import ACTIONS, display_value, event_identity, source_stage
from .terminal_feedback_facts import validated_facts
from .terminal_feedback_messages import compact_message, make_attachment
from .terminal_feedback_runtime import PROTECTED_IDS, _delivery_route, read_settings, resolve_order, worker_route


def input_identity(source_id):
    return hashlib.sha256(canonical(['production-task-v1', source_id]).encode()).hexdigest()


def recover_input(storage, data, task_id):
    """Bind a queued legacy retry to its original LIST version, never just its key."""
    from .s3_poller import source_envelope, error_kind, ObjectReplaced
    bucket, key = data['bucket'], data['key']
    # HEAD alone loses subsecond precision. An exact match sorts before
    # any longer key starting with the same bytes. Never scan a directory.
    page = storage.s3.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)
    obj = next((o for o in page.get('Contents', []) if o['Key'] == key), None)
    if obj is None:
        try:
            storage.s3.head_object(Bucket=bucket, Key=key)
        except Exception as exc:
            if error_kind(exc) == 'missing':
                return None
            raise
        raise RuntimeError('Source not yet visible in LIST')
    if not obj.get('ETag') or obj.get('Size') is None:
        raise RuntimeError('Incomplete retry metadata')
    chat_intake.instant(obj['LastModified'])
    entry = source_envelope(bucket, key, obj)
    if entry['id'] != task_id:
        raise ObjectReplaced()
    return dict(data, input_event=entry)


def read_input(storage, data, *, recovered=False):
    from .s3_poller import event_identity as source_identity, read_matching_source, ObjectReplaced, error_kind
    info = data['input_event']
    bucket, key = data['bucket'], data['key']
    if (source_identity(bucket, key, info, ()) != info['id']
            or (not recovered and not chat_intake.input_enabled(info['LastModified']))):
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
    if recovered:
        info['read_version'] = version
    elif version != info.get('read_version'):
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
        if recovered and exc.category == 'input_gtin':
            info['invalid_gtin_hash'] = fingerprint(raw)
        info['context'] = chat_intake.input_context(source, exc.category, inns)
        return source, exc.category


def document(config, data, relative):
    """Only the shared operation stop can gate document processing."""
    from .s3_poller import INTERNAL_BUCKET, event_identity as source_identity
    entry = data.get('input_event')
    if entry is not None:
        if (data['bucket'] != config.get('input_bucket', max_routing.TASK_BUCKET)
                or not relative.startswith('Задания/')
                or source_identity(data['bucket'], data['key'], entry, ()) != entry['id']):
            raise ValueError('Invalid versioned source')
    elif not source_stage(relative) or data['bucket'] != config.get('internal_bucket', INTERNAL_BUCKET):
        return None
    path = config.get('terminal_feedback_config')
    if not path and not chat_intake.enabled() and entry is None:
        return None
    settings = read_settings(path) if path else None
    if not settings and not chat_intake.enabled() and entry is None:
        if config.get('operation_state_path', '').startswith('s3://') and path:
            raise RuntimeError('Paused feedback requires active stop protection')
        return None
    if not settings or not chat_intake.enabled():
        raise RuntimeError('Outbox paused or unconfigured')
    if any(v and v in data['key'] for v in PROTECTED_IDS | set(settings['protected_ids'])):
        return None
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
        if self.input and category == 'input_gtin' and self.input.get('invalid_gtin_hash'):
            row['invalid_gtin_hash'] = self.input['invalid_gtin_hash']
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
        if self.input and row.get('invalid_gtin_hash'):
            guard = OperationState(self.storage, self.config['operation_state_path'], 'normalize-task',
                                   self.bucket + '/' + self.key, row['invalid_gtin_hash'])
            guard.confirm_invalid_gtin()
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
        winner = verify(existing[0], self.event_id, self.settings)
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
            catalog_stop = category == 'input_gtin_not_found' or category in chat_intake.CARD_REASONS
            ctx = stop['context'] or {'restricted': True}
            route = worker_route(self.settings)
            if ctx.get('restricted'):
                doc['audience'] = 'input_support'
                route['chat_id'] = self.settings.get('input_support_chat')
            else:
                if not max_routing.routing_cutoff():
                    raise RuntimeError('Shared routing disabled')
                # Even a pre-routing upload may now be stopped for a catalog
                # rejection. Freeze the routing revision at this stop, not at retry.
                routing_time = self.input['LastModified']
                if (catalog_stop
                        and chat_intake.instant(routing_time) < chat_intake.instant(max_routing.routing_cutoff())):
                    routing_time = doc['created_at']
                route['chat_id'] = max_routing.route_chat(
                    self.storage.s3, self.bucket, self.relative,
                    chat_intake.instant(routing_time),
                    source={'PasportData': {'operator': ctx.get('operator')}})
            name = display_value(self.relative.rsplit('/', 1)[-1].removesuffix('.json'), 180)
            doc.update(document_type='production_task', document_id=name,
                       source_event_id=self.input['id'], source_time=self.input['LastModified'])
            lines = ['🔴 Обработка задания остановлена.' if catalog_stop else 'Производственное задание не принято.']
            if not chat_intake.input_enabled(self.input['LastModified']):
                lines.append('Отказ по старой загрузке. Если задание уже исправлено, повторять выгрузку не нужно.')
            if not ctx.get('restricted'):
                doc.update(article=ctx['article'], batch=ctx['batch'], gtin=ctx['gtin'])
                if catalog_stop:
                    lines.extend([f"Арт. {ctx['article']}", f"Партия {ctx['batch']}", f"GTIN {ctx['gtin']}"])
                else:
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
            route = _delivery_route(self.settings, self.config, row, client=self.storage.s3)
            # resolve_order has already verified the parent of a virtual component.
            # Use the full ID before display escaping. References and attachment
            # filenames include the individual receipt ID and must not split a group.
            cause = (stop.get('context') or {}).get('cause_sha256')
            # Pending stops from older workers can lack the rejection details.
            if ctx['report_id'].startswith('T-') and (category != 'introduction_rejected' or cause):
                prefix = (self.config.get('event_key_prefix') or '').strip('/')
                scope = ['max-report-error-v1', self.bucket, prefix,
                         ctx['report_id'], route['bot_user_id'], route['chat_id'], category,
                         stop['facts'], cause]
                doc['report_error_id'] = hashlib.sha256(canonical(scope).encode()).hexdigest()
            doc.update(document_type=row['stage'], document_id=display_value(ctx['report_id'], 1500),
                       article=display_value(ctx['article'], 80), batch=display_value(ctx['batch'], 80),
                       text=compact_message(row), attachment=make_attachment(row))
        doc.update(chat_id=route['chat_id'], bot_user_id=route['bot_user_id'])
        if not allowed_recipient(doc, self.settings):
            raise RuntimeError('No approved chat for source')
        return doc
