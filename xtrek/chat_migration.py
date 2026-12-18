"""Offline validation and one-time transfer of v1 business stops from a trusted frozen export.

No prefix discovery, source rereads, broker operations or MAX calls. The input is
a complete reviewed JSONL snapshot of the stopped v1 writer. Never feed this
command JSON files from the writable input bucket.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import time

from .chat_delivery import (MID, SCHEMA, TTL, canonical, guard_path, path_for, signed,
                            strict_tags, verify)
from .max_routing import APPROVED_CHATS
from .s3_poller import INTERNAL_BUCKET, INPUT_BUCKET
from .terminal_feedback import ACTIONS, display_value, event_identity, select_route, source_stage
from .terminal_feedback_messages import frozen_attachment
from .terminal_feedback_runtime import PROTECTED_IDS, validate_settings


def convert_settings(previous, private):
    if previous.get('version') != 1 or previous.get('ledger_backend') != 's3':
        raise ValueError('Expected the previous shared configuration')
    route = select_route(previous, None)
    result = dict(version=2, enabled=True, bot_user_id=route['bot_user_id'],
                  input_support_chat=private['input_support_chat'],
                  protected_ids=previous['protected_ids'],
                  production_order_overrides=previous['production_order_overrides'],
                  max_history_pages=previous.get('max_history_pages', 100))
    return validate_settings(result)


def prepare(snapshot, count, digest, config, settings, now):
    if hashlib.sha256(snapshot).hexdigest() != digest:
        raise ValueError('Snapshot checksum mismatch')
    prefix = config.get('event_key_prefix', '').strip('/')
    prefix = prefix + '/' if prefix else ''
    bucket = config.get('internal_bucket', INTERNAL_BUCKET)
    seen, plan = set(), []
    for line in snapshot.splitlines():
        row = json.loads(line)
        key, identity = row['source_key'], row['event_id']
        category, state = row['category'], row['delivery_state']
        if (row.get('version') != 1 or row['bucket'] != bucket
                or not key.startswith(prefix) or not source_stage(key[len(prefix):])
                or source_stage(key[len(prefix):]) != row['stage']
                or category not in ACTIONS or identity != event_identity(bucket, key)
                or identity in seen or row['terminal_state'] != 'RECONCILIATION_REQUIRED'):
            raise ValueError('Invalid or duplicate document identity')
        seen.add(identity)
        stop = dict(phase='blocked', id=identity, category=category)
        if state == 'CONFIRMED':
            if not MID.fullmatch(row.get('message_id') or ''):
                raise ValueError('Missing proof of historical delivery')
            plan.append((stop, 'confirmed', None))
            continue
        if state not in ('READY', 'POST_STARTED') or row.get('message_id'):
            raise ValueError('Reconcile unfinished routing before cutover')
        age = now - row['created_at']
        if not age >= 0:
            raise ValueError('Invalid timestamp')
        if age >= TTL:
            plan.append((stop, 'expired_manual', None))
            continue
        route = json.loads(row['route_json'])
        if (route['transport'] != 'max' or route['chat_id'] not in APPROVED_CHATS
                or route['bot_user_id'] != settings['bot_user_id']
                or any(v and (v in key or v in (row.get('production_order_id') or ''))
                       for v in PROTECTED_IDS | set(settings['protected_ids']))):
            raise ValueError('Frozen recipient or protected document requires review')
        context = json.loads(row.get('context_json') or '{}')
        doc = dict(schema=SCHEMA, id=identity, kind='document_rejected', category=category,
                   document_type=row['stage'], created_at=datetime.fromtimestamp(
                       row['created_at'], timezone.utc).isoformat(),
                   document_id=display_value(context.get('report_id') or row['production_order_id'], 1500),
                   chat_id=route['chat_id'], bot_user_id=route['bot_user_id'],
                   text=row['message_text'], attachment=frozen_attachment(row))
        if state == 'POST_STARTED':
            doc['get_only'] = True
        reference = (doc['attachment']['filename'] if doc['attachment'] else doc['text'])
        if not isinstance(reference, str) or identity[:16] not in reference:
            raise ValueError('Missing immutable message reference')
        plan.append((stop, 'post_started' if state == 'POST_STARTED' else 'pending', doc))
    if len(seen) != count:
        raise ValueError('Incomplete export')
    return plan


def transfer(plan, config, settings, storage):
    """Idempotent conditional create only. The legacy writer MUST already be offline."""
    root = config['operation_state_path']
    if not root.startswith('s3://') or root.split('/')[2] in (
            config.get('internal_bucket', INTERNAL_BUCKET), config.get('input_bucket', INPUT_BUCKET)):
        raise ValueError('Private operation bucket required')
    writes = []
    for stop, state, doc in plan:
        identity = stop['id']
        guard = guard_path(config, identity)
        path = path_for(config, 'outbox/' + identity + '.json')
        payload = signed(doc) if doc else None
        if payload:
            verify(payload, identity, settings)
        old = storage.read_lock_object(guard)
        if old is not None and json.loads(old[0]) != stop:
            raise ValueError('Conflicting operation stop')
        existing = storage.read_lock_object(path)
        if existing is not None and (not doc or verify(existing[0], identity, settings) != doc):
            raise ValueError('Conflicting outbox object')
        writes.append((guard, stop, path, payload, state, doc))

    for guard, stop, path, payload, state, doc in writes:
        storage.write_lock_object(guard, canonical(stop), None)
        if json.loads(storage.read_lock_object(guard)[0]) != stop:
            raise ValueError('Stop verification failed')
        if payload:
            storage.write_lock_object(path, payload, None,
                                      tags=dict(max_chat=doc['chat_id'], max_status=state))
            if verify(storage.read_lock_object(path)[0], doc['id'], settings) != doc:
                raise ValueError('Message verification failed')
            tags = strict_tags(storage, path)
            status = tags.get('max_status')
            if (tags.get('max_chat') != doc['chat_id']
                    or status not in (state, 'post_started', 'confirmed')
                    or (status == 'confirmed' and not MID.fullmatch(tags.get('max_mid', '')))
                    or (status != 'confirmed' and 'max_mid' in tags)):
                raise ValueError('Delivery tags require review')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('snapshot', 'previous', 'private', 'worker-config'):
        parser.add_argument('--' + name, type=Path, required=True)
    parser.add_argument('--count', type=int, required=True)
    parser.add_argument('--sha256', required=True)
    parser.add_argument('--apply-after-stop', metavar='NEW_SETTINGS', type=Path)
    args = parser.parse_args()
    def read(path):
        return json.loads(path.read_text(encoding='utf-8-sig'))
    settings = convert_settings(read(args.previous), read(args.private))
    config = read(args.worker_config)
    plan = prepare(args.snapshot.read_bytes(), args.count, args.sha256, config, settings, time.time())
    print(json.dumps(dict(Counter(status for _, status, _ in plan)), sort_keys=True))
    if args.apply_after_stop:
        if args.apply_after_stop.exists():
            parser.error('Choose a new file for the resulting configuration')
        from .storage import get_storage
        storage = get_storage(config['operation_state_path'], config.get('s3_config'))
        transfer(plan, config, settings, storage)
        fd = os.open(args.apply_after_stop, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            stream.write(canonical(settings) + '\n')


if __name__ == '__main__':
    main()
