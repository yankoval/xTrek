"""Offline v1 fixture for archived records and historical replay regressions.

No CLI or network transport. These writers are not installed with xTrek.
The worker and the migration tool never import this file.
"""
import json
import logging
import os
import re
import sqlite3
import time
from pathlib import Path
from urllib.parse import urlparse

from xtrek.operation_state import OperationBusy
from xtrek.terminal_feedback import (ACTIONS, STAGES, RouteConfigurationError, event_identity,
                                     message_text, select_route, source_stage)
from xtrek.terminal_feedback_runtime import PROTECTED_IDS, _delivery_route, _read_s3_json, resolve_order
from xtrek.terminal_feedback_max import deliver


class TerminalLedger:
    def __init__(self, path):
        if not Path(path).is_file():
            raise RuntimeError('Terminal ledger requires explicit initialization')
        self.path = str(Path(path).resolve())
        with self.connect() as db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('PRAGMA user_version').fetchone()[0] != 1:
                raise RuntimeError('Unsupported terminal ledger schema')
            if 'context_json' not in {r[1] for r in db.execute('PRAGMA table_info(terminal_events)')}:
                db.execute('ALTER TABLE terminal_events ADD COLUMN context_json TEXT')
            if 'facts_json' not in {r[1] for r in db.execute('PRAGMA table_info(terminal_events)')}:
                db.execute('ALTER TABLE terminal_events ADD COLUMN facts_json TEXT')
            if 'attachment_json' not in {r[1] for r in db.execute('PRAGMA table_info(terminal_events)')}:
                db.execute('ALTER TABLE terminal_events ADD COLUMN attachment_json TEXT')

    def connect(self):
        # mode=rw prevents silently replacing a missing ledger after rollback/mount loss.
        from urllib.parse import quote
        db = sqlite3.connect('file:' + quote(self.path) + '?mode=rw', uri=True, timeout=30)
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA synchronous=EXTRA')
        return db

    @classmethod
    def initialize(cls, path):
        path = str(Path(path).resolve())
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
        with sqlite3.connect(path) as db:
            db.execute('PRAGMA synchronous=EXTRA')
            db.execute('''CREATE TABLE terminal_events (
                event_id TEXT PRIMARY KEY, bucket TEXT NOT NULL, source_key TEXT NOT NULL,
                stage TEXT NOT NULL, category TEXT NOT NULL, terminal_state TEXT NOT NULL,
                delivery_state TEXT NOT NULL, production_order_id TEXT,
                operator_raw TEXT, route_json TEXT, message_text TEXT,
                created_at REAL NOT NULL, message_id TEXT)''')
            db.execute('PRAGMA user_version=1')
        return cls(path)

    def get(self, event_id):
        with self.connect() as db:
            row = db.execute('SELECT * FROM terminal_events WHERE event_id=?', (event_id,)).fetchone()
            return dict(row) if row else None

    def record(self, bucket, key, stage, category, *, facts=None):
        if category not in ACTIONS or stage not in STAGES.values():
            raise ValueError('Unknown terminal classification')
        from xtrek.terminal_feedback_facts import validated_facts
        facts = validated_facts(facts)
        event_id = event_identity(bucket, key)
        with self.connect() as db:
            db.execute('''INSERT OR IGNORE INTO terminal_events
                (event_id,bucket,source_key,stage,category,terminal_state,delivery_state,created_at,facts_json)
                VALUES (?,?,?,?,?,'RECONCILIATION_REQUIRED','ROUTE_PENDING',?,?)''',
                       (event_id, bucket, key, stage, category, time.time(), json.dumps(facts) if facts else None))
        return self.get(event_id)

    def pending(self):
        with self.connect() as db:
            return [dict(row) for row in db.execute(
                "SELECT * FROM terminal_events WHERE delivery_state != 'CONFIRMED' ORDER BY created_at")]

    def bind_route(self, event_id, production_order_id, operator, route, context=None):
        with self.connect() as db:
            db.execute('BEGIN IMMEDIATE')
            row = dict(db.execute('SELECT * FROM terminal_events WHERE event_id=?', (event_id,)).fetchone())
            if row['route_json'] is not None:
                return row  # Frozen destination/body survive configuration/source changes.
            if (row['production_order_id'] is not None
                    and (row['production_order_id'] != production_order_id
                         or row['operator_raw'] != json.dumps(operator, ensure_ascii=False))):
                return row  # A concurrent resolver cannot replace the first audit snapshot.
            row.update(production_order_id=production_order_id)
            row['context_json'] = row.get('context_json') or json.dumps(context or {}, ensure_ascii=False)
            from xtrek.terminal_feedback_messages import make_attachment
            attachment = make_attachment(row) if route else None
            body = message_text(row) if route else None
            db.execute('''UPDATE terminal_events SET production_order_id=?,operator_raw=?,
                route_json=?,message_text=?,delivery_state=?,context_json=?,attachment_json=? WHERE event_id=?''',
                (production_order_id, json.dumps(operator, ensure_ascii=False),
                 json.dumps(route, sort_keys=True) if route else None, body,
                 'READY' if route else 'ROUTE_HELD', row['context_json'],
                 json.dumps(attachment, ensure_ascii=False) if attachment else None, event_id))
        return self.get(event_id)

    def claim_post(self, event_id):
        # Commit reservation BEFORE POST; only one prefork process can win.
        with self.connect() as db:
            return db.execute("UPDATE terminal_events SET delivery_state='POST_STARTED' "
                              "WHERE event_id=? AND delivery_state='READY'", (event_id,)).rowcount == 1

    def confirmed(self, event_id, message_id):
        if not message_id:
            raise ValueError('GET must prove a message ID')
        with self.connect() as db:
            db.execute("UPDATE terminal_events SET delivery_state='CONFIRMED',message_id=? WHERE event_id=?",
                       (message_id, event_id))


class S3TerminalLedger:
    def __init__(self, storage, root):
        parsed = urlparse(root)
        if (parsed.scheme != 's3' or not parsed.netloc or not parsed.path.strip('/')
                or parsed.query or parsed.fragment):
            raise ValueError('Shared feedback ledger requires an explicit S3 prefix')
        self.storage = storage
        self.root = root.rstrip('/')

    def _path(self, event_id):
        if not re.fullmatch(r'[0-9a-f]{64}', event_id):
            raise ValueError('Invalid terminal event identity')
        return self.root + '/' + event_id + '.json'

    def _read(self, event_id):
        stored = self.storage.read_lock_object(self._path(event_id))
        if stored is None:
            return None, None
        row = json.loads(stored[0])
        if (row.get('version') != 1 or row.get('event_id') != event_id
                or event_identity(row['bucket'], row['source_key']) != event_id
                or row.get('terminal_state') != 'RECONCILIATION_REQUIRED'
                or row.get('delivery_state') not in
                {'ROUTE_PENDING', 'ROUTE_HELD', 'READY', 'POST_STARTED', 'CONFIRMED'}):
            raise ValueError('Invalid shared terminal event; processing held')
        return row, stored[1]

    def get(self, event_id):
        return self._read(event_id)[0]

    def _update(self, event_id, change):
        for _ in range(8):
            row, etag = self._read(event_id)
            if row is None:
                raise ValueError('Shared terminal event missing')
            updated = change(dict(row))
            if updated == row:
                return row
            if self.storage.write_lock_object(self._path(event_id), json.dumps(updated), etag) is not None:
                return updated
        raise OperationBusy('Shared terminal event changed during CAS')

    def record(self, bucket, key, stage, category, *, facts=None):
        if category not in ACTIONS or stage not in STAGES.values():
            raise ValueError('Unknown terminal classification')
        from xtrek.terminal_feedback_facts import validated_facts
        facts = validated_facts(facts)
        event_id = event_identity(bucket, key)
        row = dict(version=1, event_id=event_id, bucket=bucket, source_key=key,
                   stage=stage, category=category, terminal_state='RECONCILIATION_REQUIRED',
                   delivery_state='ROUTE_PENDING', production_order_id=None, operator_raw=None,
                   route_json=None, message_text=None, created_at=time.time(), message_id=None,
                   facts_json=json.dumps(facts) if facts else None)
        self.storage.write_lock_object(self._path(event_id), json.dumps(row), None)
        return self.get(event_id)

    def pending(self):
        rows = []
        for path in self.storage.list_files(self.root, '*.json', include_processed=True, required=True):
            event_id = path.removeprefix(self.root + '/').removesuffix('.json')
            row = self.get(event_id)
            if row is None:
                raise ValueError('Shared terminal event disappeared')
            if row['delivery_state'] != 'CONFIRMED':
                rows.append(row)
        return sorted(rows, key=lambda row: row['created_at'])

    def bind_route(self, event_id, production_order_id, operator, route, context=None):
        def change(row):
            if row['route_json'] is not None:
                return row
            raw = json.dumps(operator, ensure_ascii=False)
            if row['production_order_id'] is not None and (
                    row['production_order_id'] != production_order_id or row['operator_raw'] != raw):
                return row
            row['context_json'] = row.get('context_json') or json.dumps(context or {}, ensure_ascii=False)
            row.update(production_order_id=production_order_id, operator_raw=raw,
                       route_json=json.dumps(route, sort_keys=True) if route else None,
                       delivery_state='READY' if route else 'ROUTE_HELD')
            from xtrek.terminal_feedback_messages import make_attachment
            attachment = make_attachment(row) if route else None
            row['attachment_json'] = json.dumps(attachment, ensure_ascii=False) if attachment else None
            row['message_text'] = message_text(row) if route else None
            return row
        return self._update(event_id, change)

    def claim_post(self, event_id):
        row, etag = self._read(event_id)
        if row is None or row['delivery_state'] != 'READY':
            return False
        row['delivery_state'] = 'POST_STARTED'
        return self.storage.write_lock_object(self._path(event_id), json.dumps(row), etag) is not None

    def confirmed(self, event_id, message_id):
        if not message_id:
            raise ValueError('GET must prove a message ID')
        def change(row):
            if row['delivery_state'] == 'CONFIRMED':
                if row['message_id'] != message_id:
                    raise ValueError('Conflicting GET confirmation')
                return row
            row.update(delivery_state='CONFIRMED', message_id=message_id)
            return row
        self._update(event_id, change)


def read_settings(path):
    settings = json.loads(Path(path).read_text())
    if settings.get('version') != 1:
        raise ValueError('Unsupported feedback configuration')
    if settings.get('enabled') is not True:
        return None
    for key in ('operator_routes', 'routes', 'production_order_overrides'):
        if not isinstance(settings.get(key), dict):
            raise ValueError('Missing feedback mapping')
    if not isinstance(settings.get('protected_ids'), list):
        raise ValueError('Explicit protection list required')
    if settings.get('ledger_backend', 'sqlite') not in {'sqlite', 's3'}:
        raise ValueError('Unknown feedback ledger backend')
    if settings.get('ledger_backend') == 's3':
        if not isinstance(settings.get('ledger_path'), str) or not settings['ledger_path'].startswith('s3://'):
            raise ValueError('Shared feedback ledger requires S3')
    elif not Path(settings['ledger_path']).is_absolute():
        raise ValueError('Feedback ledger must use an absolute persistent path')
    return settings


def worker_ledger(config, bucket, key):
    path = config.get('terminal_feedback_config')
    if not path or bucket != config.get('internal_bucket', '20ab2a0c-2726-4ba1-9c7c-7deae82941ff'):
        return None
    settings = read_settings(path)
    if settings is None or not source_stage(key):
        return None
    if any(identity and identity in key for identity in PROTECTED_IDS | set(settings['protected_ids'])):
        return None
    return open_ledger(settings, config)


def open_ledger(settings, config):
    if settings.get('ledger_backend') == 's3':
        from xtrek.storage import get_storage
        root = settings['ledger_path']
        return S3TerminalLedger(get_storage(root, config.get('s3_config')), root)
    return TerminalLedger(settings['ledger_path'])


def drain(settings, config, *, transport_factory, read_json=_read_s3_json):
    ledger = open_ledger(settings, config)
    counts = {}
    for row in ledger.pending():
        try:
            if not row['route_json']:
                if row['production_order_id'] is None:
                    order_id, operator, context = resolve_order(row, settings, config, read_json, with_context=True)
                else:
                    # Freeze the first resolved source/operator for audit. Route configuration
                    # can be repaired later without silently changing the source.
                    order_id, operator = row['production_order_id'], json.loads(row['operator_raw'])
                    context = json.loads(row.get('context_json') or '{}')
                # Freeze the exact source before route validation, including a broken default.
                row = ledger.bind_route(row['event_id'], order_id, operator, None, context=context)
                if not row['route_json']:
                    route = _delivery_route(settings, config, row)
                    row = ledger.bind_route(row['event_id'], row['production_order_id'],
                                            json.loads(row['operator_raw']), route)
            if not row['route_json']:
                state = 'ROUTE_HELD'
            else:
                route = json.loads(row['route_json'])
                state = deliver(ledger, row, transport_factory(route, row))
        except RouteConfigurationError as error:
            logging.getLogger(__name__).error('%s; event=%s remains pending', error, row['event_id'])
            state = 'ROUTE_CONFIGURATION_ERROR'
        except Exception:
            # Pending stays durable. Only safe aggregate state leaves this command.
            state = 'HELD_OR_RETRYABLE'
        counts[state] = counts.get(state, 0) + 1
    return counts



def archived_document(tasks, config, data, relative):
    """Model the original persistence boundary for router compatibility tests."""
    ledger = worker_ledger(config, data['bucket'], relative)
    if ledger is None:
        return None

    class Document:
        input = None
        event_id = event_identity(data['bucket'], data['key'])

        def load(self):
            return ledger.get(self.event_id)

        def resume(self, row):
            tasks._write_report_stop_check(data['bucket'], data['key'], row['stage'], row['category'])

        def record(self, category, facts=None, context=None):
            self.resume(ledger.record(data['bucket'], data['key'], source_stage(relative), category, facts=facts))

    return Document()
