"""Offline contract of discovery, document rejection and concurrent MAX delivery."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import datetime, timezone
from io import BytesIO
import json
from threading import RLock
from unittest.mock import MagicMock, patch

from botocore.exceptions import ClientError
from celery.exceptions import Retry
import pytest

from xtrek import chat_delivery as delivery, chat_intake, chat_outbox, max_routing
from xtrek.s3_ingress import Intake
from xtrek.s3_poller import EventLedger, S3EventPoller, event_identity, input_envelope
from xtrek.storage import S3Storage
from xtrek.terminal_feedback import TerminalRecorded, TerminalBusinessError
from xtrek.max_retry import MaxRetryLater
from test_equipment_report_prerequisites import router

NOW = datetime(2026, 12, 18, 10, 20, 41, 763000, timezone.utc)
KEY = 'Задания/12345678-1234-4123-8123-123456789abc.json'
CHAT = max_routing.LEGACY_CHAT
SUPPORT = '-12345678901'
MID = 'mid.demo'
RAW = {'Gtin': '46X', 'PasportData': {'operator': 'Alice', 'Manufacturer_inn': '1234567890'},
       'Quantity': 1, 'Article': 'art', 'secret': 'not-for-chat'}


class Fake(S3Storage):
    def __init__(self):
        self.s3 = self
        self.objects, self.tags = {}, {}
        self.lock = RLock()
        self.seq = 0
        self.reset_source(RAW)

    def reset_source(self, value):
        self.raw = value if isinstance(value, bytes) else json.dumps(value).encode()
        self.obj = dict(Key=KEY, ETag='"input"', Size=len(self.raw), LastModified=NOW)
        self.tags['input-bucket', KEY] = {'keep': 'value'}

    def report_check_lock(self, path, config):
        return self.lock

    def get_object_tagging(self, Bucket, Key, **kw):
        return dict(TagSet=[dict(Key=k, Value=v) for k, v in self.tags[Bucket, Key].items()])

    def put_object_tagging(self, Bucket, Key, Tagging, **kw):
        self.tags[Bucket, Key] = {t['Key']: t['Value'] for t in Tagging['TagSet']}

    def list_objects_v2(self, **kwargs):
        return {'Contents': [self.obj]}

    def get_object(self, Bucket, Key, **kwargs):
        if Key == KEY:
            return dict(Body=BytesIO(self.raw), ETag=self.obj['ETag'], VersionId='version',
                        ContentLength=len(self.raw), LastModified=NOW.replace(microsecond=0))
        if Key == 'config/max-routing.json':
            return {'Body': BytesIO(json.dumps({'default_chat': CHAT, 'operators': {'Alice': CHAT}}).encode())}
        raise AssertionError(Key)

    def read_lock_object(self, path):
        with self.lock:
            return self.objects.get(path)

    def write_lock_object(self, path, content, etag, *, tags=None):
        with self.lock:
            if self.objects.get(path, (None, None))[1] != etag:
                return None
            self.seq += 1
            self.objects[path] = content, str(self.seq)
            if tags:
                self.tags[self._parse_s3_url(path)] = tags
            return str(self.seq)

    def put_object(self, Bucket, Key, Body, IfNoneMatch):
        assert IfNoneMatch == '*'
        if not self.write_lock_object('s3://' + Bucket + '/' + Key, Body, None):
            raise ClientError({'Error': {'Code': 'PreconditionFailed'}}, 'PutObject')


@pytest.fixture
def case(monkeypatch, tmp_path):
    for k, v in {'XTREK_OUTBOX_ENABLED': '1', 'XTREK_INPUT_FEEDBACK_FROM_UTC': '2026-12-18T10:00:00Z',
                 'XTREK_MAX_ROUTING_FROM_UTC': '2026-12-17T10:00:00Z',
                 'XTREK_CHAT_HMAC_KEY': 'offline-' * 6, 'XTREK_LOCAL_ALLOWED_INNS': '1234567890'}.items():
        monkeypatch.setenv(k, v)
    settings = dict(enabled=True, version=2, input_support_chat=SUPPORT, bot_user_id='42',
                    production_order_overrides={}, protected_ids=[])
    cfg = tmp_path / 'config.json'
    cfg.write_text(json.dumps(settings))
    config = dict(input_bucket='input-bucket', internal_bucket='internal-bucket',
                  operation_state_path='s3://state/operations', terminal_feedback_config=str(cfg))
    storage = Fake()
    info = input_envelope('input-bucket', KEY, storage.obj, '', 'input-bucket')
    info.update(read_version='version', rejected='input_gtin',
                context=chat_intake.input_context(RAW, 'input_gtin'))
    data = dict(bucket='input-bucket', key=KEY, input_event=info)
    stop = chat_outbox.Stop(config, settings, data, KEY, storage)
    return config, storage, stop, data


def publish(case):
    cfg, storage, stop, data = case
    stop.record('input_gtin', context=chat_intake.input_context(RAW, 'input_gtin'))
    return 'outbox/' + stop.event_id + '.json'


@pytest.mark.parametrize('source,reason', [
    (b'{', 'input_format'), ([], 'input_schema'), (dict(RAW, Gtin=123), 'input_schema'),
    (dict(RAW, directMode=True), 'input_direct'), (dict(RAW, Gtin=''), 'input_gtin'),
    (dict(RAW, Gtin='1' * 15), 'input_gtin'), (dict(RAW, PasportData={}), 'input_inn'),
])
def test_source_validation(source, reason):
    with pytest.raises(chat_intake.InputRejected) as e:
        chat_intake.parse_task(KEY, source if isinstance(source, bytes) else json.dumps(source), {'1234567890'})
    assert e.value.category == reason


@pytest.mark.parametrize('qty', [None, ' ', ''])
def test_scanning_is_not_a_failure(qty):
    src = dict(RAW, Gtin='1', PasportData={}, Quantity=qty)
    assert chat_intake.parse_task(KEY, json.dumps(src), {'other'}) == src


def test_event_identity_and_guard(case):
    cfg, storage, stop, data = case
    key = publish(case)
    assert storage.tags[data['bucket'], KEY] == {
        'keep': 'value', 'outbox': 'created:' + stop.event_id, 'error': 'gtin', 'status': 'error'}
    assert storage.tags['input-bucket', key] == {'max_status': 'pending', 'max_chat': CHAT}
    raw = storage.objects[stop.message][0]
    assert 'not-for-chat' not in raw and 'Alice' not in raw
    assert delivery.verify(raw, stop.event_id)['article'] == 'art'
    assert set(stop.load()[0]) == {'phase', 'category', 'id'}
    del storage.objects[stop.message]
    publish(case)
    assert stop.message not in storage.objects
    obj = dict(storage.obj, ETag='"changed"')
    assert stop.event_id != chat_outbox.input_identity(event_identity(data['bucket'], KEY, obj, ()))


def test_lost_publish_response_repairs_only_source(case, monkeypatch):
    cfg, storage, stop, data = case
    write = storage.write_lock_object
    def lose(path, *args, **kwargs):
        result = write(path, *args, **kwargs)
        if path == stop.message:
            raise TimeoutError()
        return result
    monkeypatch.setattr(storage, 'write_lock_object', lose)
    with pytest.raises(TimeoutError):
        publish(case)
    before = storage.objects[stop.message]
    assert storage.tags[data['bucket'], KEY]['outbox'].startswith('pending:')
    factory = MagicMock()
    with pytest.raises(MaxRetryLater):
        delivery.send_one(cfg, 'outbox/' + stop.event_id + '.json',
                          storage=storage, transport_factory=factory)
    factory.assert_not_called()
    stop.resume(stop.load())
    assert storage.objects[stop.message] == before
    assert storage.tags[data['bucket'], KEY]['outbox'].startswith('created:')


def test_parallel_post_and_restart(case, monkeypatch):
    cfg, storage, stop, data = case
    key = publish(case)
    monkeypatch.setattr(delivery, 'reserve_chat_slot', lambda *a: None)
    transport = MagicMock()
    transport.find.return_value = None
    transport.post.side_effect = TimeoutError('response lost')
    def attempt(_):
        with pytest.raises(MaxRetryLater):
            delivery.send_one(cfg, key, storage=storage, transport_factory=lambda route: transport)
    with ThreadPoolExecutor(5) as pool:
        list(pool.map(attempt, range(12)))
    transport.post.assert_called_once()
    assert storage.tags[data['bucket'], key]['max_status'] == 'post_started'
    assert sum(path.endswith('.lock') for path in storage.objects) == 1
    transport.find.return_value = MID
    assert delivery.send_one(cfg, key, storage=storage, transport_factory=lambda route: transport) == 'CONFIRMED'
    assert storage.tags[data['bucket'], key] == dict(max_chat=CHAT, max_mid=MID, max_status='confirmed')
    assert delivery.send_one(cfg, key, storage=storage) == 'CONFIRMED'
    transport.post.assert_called_once()


def test_invalid_messages_cannot_post(case, monkeypatch):
    cfg, storage, stop, data = case
    key = publish(case)
    factory = MagicMock()
    raw, etag = storage.objects[stop.message]
    storage.objects[stop.message] = raw.replace('art"', 'forge"'), etag
    with pytest.raises(ValueError):
        delivery.send_one(cfg, key, storage=storage, transport_factory=factory)
    storage.objects[stop.message] = raw, etag
    tags = storage.tags[data['bucket'], key]
    tags.pop('max_status')
    with pytest.raises(MaxRetryLater):
        delivery.send_one(cfg, key, storage=storage, transport_factory=factory)
    tags['max_status'] = 'pending'
    monkeypatch.setattr(delivery, 'current_age', lambda d: delivery.TTL)
    assert delivery.send_one(cfg, key, storage=storage, transport_factory=factory) == 'EXPIRED'
    factory.assert_not_called()


def test_strict_tags(case, monkeypatch):
    cfg, storage, stop, data = case
    monkeypatch.setattr(storage, 'get_object_tagging', MagicMock(side_effect=OSError()))
    with pytest.raises(OSError):
        publish(case)
    assert stop.message not in storage.objects


def test_ingress_and_poller_capture_early_denial_once(case, tmp_path):
    import os
    cfg, storage, stop, data = case
    path = str(tmp_path / 'ingress.sqlite3')
    queue = EventLedger(path)
    env = dict(os.environ, XTREK_S3_INPUT_BUCKET=data['bucket'], XTREK_S3_POLL_LEDGER=path,
               XTREK_S3_CUTOFF_UTC='2026-12-01T00:00:00Z',
               XTREK_S3_INGRESS_ROUTES_JSON=json.dumps({data['bucket']: ['outbox/', 'Задания/']}))
    ingress = Intake(storage, env)
    assert ingress.receive([{'bucket': data['bucket'], 'key': KEY}])['registered'] == 1
    poller = S3EventPoller(storage, queue, NOW, input_bucket=data['bucket'],
                           allowed_inns=frozenset({'1234567890'}), routed_prefixes={data['bucket']: ('Задания/',)})
    assert poller.scan(max_pages=1) == 0
    event_id, raw = queue.claim()
    assert event_id == data['input_event']['id']
    assert json.loads(raw) == data
    storage.obj['Key'] = 'outbox/_claims/' + stop.event_id + '.lock'
    poller.routed_prefixes = {data['bucket']: ('outbox/',)}
    assert poller.scan(max_pages=1) == 0
    assert ingress.receive([dict(bucket=data['bucket'], key=storage.obj['Key'])])['ignored'] == 1
    queue.close()


def test_real_celery_no_business_replay(case, router, monkeypatch):
    cfg, storage, stop, data = case
    tasks, task, _ = router
    tasks.config.update(cfg)
    monkeypatch.setattr(tasks, 'get_storage', lambda *args: storage)
    monkeypatch.setattr(chat_outbox, 'get_storage', lambda *args: storage)
    business = MagicMock()
    monkeypatch.setattr(tasks, 'logic_create_order', business)
    for _ in range(2):
        result = task.apply(args=[data])
        assert isinstance(result.result, TerminalRecorded)
    business.assert_not_called()
    assert storage.tags[data['bucket'], KEY]['outbox'] == 'created:' + stop.event_id
    retry = MagicMock(side_effect=Retry())
    monkeypatch.setattr(task, 'retry', retry)
    monkeypatch.setattr(delivery, 'send_one', MagicMock(side_effect=MaxRetryLater(70)))
    result = task.apply(args=[dict(bucket=data['bucket'], key='outbox/' + stop.event_id + '.json')])
    assert result.state == 'RETRY' and retry.call_args.kwargs['countdown'] == 70
    business.assert_not_called()


def test_internal_report_fence_without_legacy_ledger(case, router, monkeypatch):
    cfg, storage, stop, data = case
    tasks, task, _ = router
    tasks.config.update(cfg)
    monkeypatch.setattr(tasks, 'report_completed', lambda *a: False)
    monkeypatch.setattr(chat_outbox, 'get_storage', lambda *a: storage)
    monkeypatch.setattr(chat_outbox, 'resolve_order', lambda *a, **kw:
                        ('order', 'Alice', dict(report_id='order', article='Art', batch='B')))
    monkeypatch.setattr(chat_outbox, '_delivery_route', lambda *a, **kw: {'chat_id': CHAT, 'bot_user_id': '42'})
    exc = TerminalBusinessError('do not publish')
    exc.category = 'empty_report'
    business = MagicMock(side_effect=exc)
    monkeypatch.setattr(tasks, 'logic_start_equipment_reports', business)
    event = dict(bucket='internal-bucket', key='equipment-reports/order.json')
    storage.tags[event['bucket'], event['key']] = {'keep': 'value'}
    for _ in range(2):
        assert isinstance(task.apply(args=[event]).result, TerminalRecorded)
    business.assert_called_once()
    assert all('/old/' not in path for path in storage.objects)
    tags = storage.tags[event['bucket'], event['key']]
    assert tags['check'] == 'empty_report' and tags['keep'] == 'value'
    message = 's3://input-bucket/outbox/' + tags['outbox'].split(':')[1] + '.json'
    assert 'Отчёт пуст' in storage.objects[message][0]
    assert 'do not publish' not in storage.objects[message][0]


def test_versioned_tags_and_replaced_document(case, monkeypatch):
    cfg, storage, stop, data = case
    put = MagicMock(wraps=storage.put_object_tagging)
    monkeypatch.setattr(storage, 'put_object_tagging', put)
    # The rejection snapshot is sufficient even if the current object changes.
    storage.reset_source(dict(RAW, Gtin='123'))
    assert chat_outbox.read_input(storage, data) == (None, 'input_gtin')
    publish(case)
    assert all(c.kwargs['VersionId'] == 'version' for c in put.call_args_list if c.kwargs['Key'] == KEY)
    accepted = dict(data, input_event={k: v for k, v in data['input_event'].items()
                                       if k not in ('rejected', 'context')})
    monkeypatch.setattr(storage, 'get_object', MagicMock(side_effect=ClientError(
        {'Error': {'Code': 'PreconditionFailed'}}, 'GetObject')))
    from xtrek.s3_poller import ObjectReplaced
    with pytest.raises(ObjectReplaced):
        chat_outbox.read_input(storage, accepted)


def test_unversioned_replacement_is_never_tagged(case):
    cfg, storage, stop, data = case
    data['input_event']['read_version'] = None
    publish(case)
    assert storage.tags[data['bucket'], KEY] == {'keep': 'value'}
    assert stop.load()[0]['phase'] == 'blocked'


def test_tag_capacity_preserves_every_existing_value(case):
    cfg, storage, stop, data = case
    original = {str(i): 'x' for i in range(10)}
    storage.tags[data['bucket'], KEY] = dict(original)
    with pytest.raises(ValueError, match='capacity'):
        publish(case)
    assert stop.message not in storage.objects and stop.load()[0]['phase'] == 'pending'
    assert storage.tags[data['bucket'], KEY] == original


def test_support_only_rejection_and_missing_route(case):
    cfg, storage, stop, data = case
    stop.settings.pop('input_support_chat')
    with pytest.raises(RuntimeError, match='approved'):
        stop.record('input_inn', context=chat_intake.input_context(RAW, 'input_inn'))
    assert stop.message not in storage.objects
    stop.settings['input_support_chat'] = SUPPORT
    stop.resume(stop.load())
    doc = delivery.verify(storage.objects[stop.message][0], stop.event_id, stop.settings)
    assert doc['chat_id'] == SUPPORT and 'article' not in doc and '46X' not in doc['text']


def test_crash_after_claim_or_lost_response_never_allows_second_post(case, monkeypatch):
    cfg, storage, stop, data = case
    key = publish(case)
    monkeypatch.setattr(delivery, 'reserve_chat_slot', lambda *a: None)
    original = storage.acquire_lock
    def lose(path):
        assert original(path)
        raise TimeoutError()
    transport = MagicMock()
    transport.find.return_value = None
    monkeypatch.setattr(storage, 'acquire_lock', lose)
    with pytest.raises(TimeoutError):
        delivery.send_one(cfg, key, storage=storage, transport_factory=lambda r: transport)
    monkeypatch.setattr(storage, 'acquire_lock', original)
    with pytest.raises(MaxRetryLater):
        delivery.send_one(cfg, key, storage=storage, transport_factory=lambda r: transport)
    transport.post.assert_not_called()


def test_expired_during_file_upload_cannot_reach_message_post(monkeypatch):
    from xtrek import terminal_feedback_max as adapter
    session = MagicMock()
    transport = adapter.MaxTerminalTransport(session=session, route={'chat_id': CHAT, 'bot_user_id': '42'},
                                            token='offline', created_at=1)
    monkeypatch.setattr(adapter, 'frozen_attachment', lambda row: {'version': 1})
    monkeypatch.setattr(transport, '_upload_file', MagicMock(return_value={}))
    with pytest.raises(adapter.DeliveryUncertain, match='expired'):
        transport.post({'message_text': 'test', 'post_deadline': 2})
    transport._upload_file.assert_called_once()
    session.post.assert_not_called()


def test_catalog_ambiguity_and_diagnostic_flags_do_not_create_rejections(monkeypatch):
    from xtrek import create_emission_task_sample as creation
    source = dict(RAW, Gtin='1')
    monkeypatch.setattr(creation, 'OrganizationManager', MagicMock())
    monkeypatch.setattr(creation, 'TokenProcessor', MagicMock())
    monkeypatch.setattr(creation, 'NK', MagicMock())
    monkeypatch.setattr(creation, 'get_inn_by_gtin', lambda *a, **kw: '1234567890')
    result = MagicMock()
    creation.NK.return_value.feedProduct = result
    for result.return_value in [None, {}, {'result': []}, {'result': [{'name': 'unknown'}]}]:
        with pytest.raises((ValueError, RuntimeError)) as exc:
            creation.incoming_product(source, {})
        assert not isinstance(exc.value, chat_intake.InputRejected)
    result.return_value = {'result': [{'is_set': False, 'good_status': 'published', 'good_signed': True,
                                      'identified_by': [{'type': 'gtin', 'value': '1'}],
                                      'good_turn_flag': False, 'good_mark_flag': False}]}
    with pytest.raises(chat_intake.InputRejected, match='input_unit'):
        creation.incoming_product(source, {})
    assert creation.incoming_product(source, {'allowed_gtins': ['1']})[0] == 'UNIT'
    result.return_value['result'][0]['is_set'] = True
    assert creation.incoming_product(source, {})[0] == 'SET'


def test_retry_holds_business_while_tags_are_unavailable(case, router, monkeypatch):
    cfg, storage, stop, data = case
    tasks, task, _ = router
    tasks.config.update(cfg)
    monkeypatch.setattr(tasks, 'get_storage', lambda *a: storage)
    monkeypatch.setattr(chat_outbox, 'get_storage', lambda *a: storage)
    business = MagicMock()
    monkeypatch.setattr(tasks, 'logic_create_order', business)
    retry = MagicMock(side_effect=Retry())
    monkeypatch.setattr(task, 'retry', retry)
    with monkeypatch.context() as scoped:
        scoped.setattr(storage, 'get_object_tagging', MagicMock(side_effect=OSError()))
        assert task.apply(args=[data]).state == 'RETRY'
    kwargs = retry.call_args.kwargs['kwargs']
    assert kwargs['data']['input_context'] == data['input_event']['context'] and kwargs['terminal_failure'] == 'input_gtin'
    assert isinstance(task.apply(kwargs=kwargs).result, TerminalRecorded)
    business.assert_not_called()
    assert stop.load()[0]['phase'] == 'blocked'


def test_completed_normalization_does_not_repeat_catalog_admission(case, monkeypatch):
    from xtrek import create_emission_task_sample as creation
    cfg, storage, stop, data = case
    monkeypatch.setattr(creation, 'get_storage', lambda *a: storage)
    monkeypatch.setattr(storage, 'read_lock_object', lambda path: ('{"phase":"complete"}', 'etag'))
    monkeypatch.setattr(creation, 'incoming_product', MagicMock(side_effect=AssertionError()))
    assert creation.preflight_product('input-bucket/' + KEY, RAW, cfg) is None


def test_s3_message_fallback_and_ingress_use_one_event(case, tmp_path):
    import os
    cfg, storage, stop, data = case
    key = publish(case)
    storage.obj = dict(storage.obj, Key=key, ETag='"message"')
    path = str(tmp_path / 'queue.sqlite3')
    queue = EventLedger(path)
    env = dict(os.environ, XTREK_S3_INPUT_BUCKET=data['bucket'], XTREK_S3_POLL_LEDGER=path,
               XTREK_S3_CUTOFF_UTC='2026-12-01T00:00:00Z',
               XTREK_S3_INGRESS_ROUTES_JSON=json.dumps({data['bucket']: ['outbox/']}))
    poller = S3EventPoller(storage, queue, NOW, input_bucket=data['bucket'],
                           routed_prefixes={data['bucket']: ('outbox/',)})
    assert poller.scan(max_pages=1) == 1
    event = {'bucket': data['bucket'], 'key': key}
    assert Intake(storage, env).receive([event])['known'] == 1
    assert json.loads(queue.claim()[1]) == event
    assert queue.claim() is None
    queue.close()


def test_real_transport_confirms_only_after_history(case, monkeypatch):
    import requests
    import time
    cfg, storage, stop, data = case
    key = publish(case)
    doc = delivery.verify(storage.objects[stop.message][0], stop.event_id)
    session = MagicMock()
    session.__enter__.return_value = session
    monkeypatch.setenv('XTREK_MAX_PILOT_BOT_TOKEN', 'offline-only')
    monkeypatch.setenv('XTREK_MAX_PILOT_CA_FILE', '/offline/ca.pem')
    monkeypatch.setattr(requests, 'Session', lambda: session)
    message = {'sender': {'user_id': 42}, 'recipient': {'chat_id': CHAT},
               'timestamp': int(time.time() * 1000), 'body': {'text': doc['text'], 'mid': MID}}
    session.get.return_value.json.side_effect = [
        {'user_id': 42}, {'messages': []}, {'user_id': 42}, {'messages': [message]}]
    assert delivery.send_one(cfg, key, storage=storage) == 'CONFIRMED'
    assert session.get.call_count == 4
    assert storage.tags[data['bucket'], key]['max_mid'] == MID
    session.post.assert_called_once()
    assert session.post.call_args.kwargs['json']['text'] == doc['text']


def test_pausing_outbox_cannot_unlock_existing_report(case, monkeypatch):
    from xtrek.terminal_feedback import event_identity as report_identity
    cfg, storage, stop, data = case
    key = 'equipment-reports/test.json'
    event = {'bucket': 'internal-bucket', 'key': key}
    guard = delivery.guard_path(cfg, report_identity(event['bucket'], key))
    storage.write_lock_object(guard, '{"phase":"blocked"}', None)
    for value in ('0', ''):
        monkeypatch.setenv('XTREK_OUTBOX_ENABLED', value)
        with pytest.raises(RuntimeError, match='paused'):
            chat_outbox.document(cfg, event, key)
        with pytest.raises(RuntimeError, match='paused'):
            chat_outbox.document(cfg, data, KEY)


@pytest.fixture
def legacy(case, router, monkeypatch):
    cfg, storage, stop, data = case
    tasks, task, _ = router
    tasks.config.update(cfg)
    monkeypatch.setenv('XTREK_INPUT_FEEDBACK_FROM_UTC', '2026-12-18T12:00:00Z')
    monkeypatch.setattr(tasks, 'get_storage', lambda *args: storage)
    monkeypatch.setattr(chat_outbox, 'get_storage', lambda *args: storage)
    business = MagicMock(return_value='created')
    monkeypatch.setattr(tasks, 'logic_create_order', business)
    monkeypatch.setattr(task, 'retry', MagicMock(side_effect=Retry()))
    old = dict(bucket=data['bucket'], key=KEY)
    return task, old, data['input_event']['id'], business


def test_recover_retry_with_milliseconds_and_correct_same_key(case, legacy, monkeypatch):
    from xtrek.operation_state import OperationState, fingerprint, OperationConflict
    cfg, storage, stop, data = case
    task, old, tid, business = legacy
    full = old['bucket'] + '/' + KEY
    def guard(source):
        return OperationState(storage, cfg['operation_state_path'], 'normalize-task', full,
                              fingerprint(json.dumps(source)))
    previous = guard(RAW)
    previous.acquire()
    previous.release_safe()
    replacement = dict(RAW, Gtin='123456')
    with pytest.raises(OperationConflict):
        guard(replacement).acquire(corrected_input=True)
    for count in (1, 202):
        assert isinstance(task.apply(args=[old], task_id=tid, retries=count).result, TerminalRecorded)
    task.retry.assert_not_called()
    business.assert_not_called()
    assert stop.load()[0]['phase'] == 'blocked'
    assert storage.tags[old['bucket'], KEY]['outbox'] == 'created:' + stop.event_id
    raw = storage.objects[stop.message][0]
    doc = delivery.verify(raw, stop.event_id)
    assert doc['source_event_id'] == tid and doc['category'] == 'input_gtin'
    assert 'старой загрузке' in doc['text'] and doc['chat_id'] == CHAT
    assert len(storage.objects) == 3 and 'input_event' not in old
    storage.reset_source(replacement)
    assert task.apply(args=[old], task_id=tid, retries=2).result == 'Skipped: legacy input replaced'
    business.assert_not_called()
    monkeypatch.setenv('XTREK_INPUT_FEEDBACK_FROM_UTC', '2026-12-18T10:00:00Z')
    entry = input_envelope(old['bucket'], KEY, storage.obj, '', old['bucket'])
    entry['read_version'] = 'version'
    assert entry['id'] != tid
    assert task.apply(args=[dict(old, input_event=entry)], task_id=entry['id']).successful()
    business.assert_called_once_with(full, source_data=replacement, versioned=True)
    with pytest.raises(OperationConflict):
        guard(replacement).acquire()
    fixed = guard(replacement)
    fixed.acquire(corrected_input=True)
    fixed.finish('order')
    previous.confirm_invalid_gtin()
    with pytest.raises(OperationConflict):
        previous.acquire(corrected_input=True)


@pytest.mark.parametrize('status', ['404', 'AccessDenied', 'NoSuchBucket', 'visible'])
def test_deleted_retry_requires_confirmation(case, legacy, monkeypatch, status):
    cfg, storage, stop, data = case
    task, old, tid, business = legacy
    lookup = MagicMock(return_value={'Contents': [dict(storage.obj, Key=KEY + '.backup')]})
    monkeypatch.setattr(storage, 'list_objects_v2', lookup)
    error = ClientError({'Error': {'Code': status}}, 'HeadObject')
    head = MagicMock(side_effect=None if status == 'visible' else error)
    monkeypatch.setattr(storage, 'head_object', head, raising=False)
    result = task.apply(args=[old], task_id=tid, retries=3)
    lookup.assert_called_once_with(Bucket=old['bucket'], Prefix=KEY, MaxKeys=1)
    head.assert_called_once_with(Bucket=old['bucket'], Key=KEY)
    if status == '404':
        assert result.result == 'Skipped: legacy input deleted'
        task.retry.assert_not_called()
    else:
        assert result.state == 'RETRY'
        assert task.retry.call_args.kwargs['kwargs']['data'] == old
    assert not storage.objects
    business.assert_not_called()


def test_recovered_catalog_failure_keeps_retrying(case, legacy):
    cfg, storage, stop, data = case
    task, old, tid, business = legacy
    storage.reset_source(dict(RAW, Gtin='1'))
    tid = event_identity(old['bucket'], KEY, storage.obj, ())
    business.side_effect = ValueError('NK API error or connection failed for GTIN 1')
    assert task.apply(args=[old], task_id=tid, retries=240).state == 'RETRY'
    assert business.call_args.kwargs['versioned']
    assert not storage.objects


GTIN = '04610117674627'
EMPTY_CARD = {'results': [], 'total': 0, 'errorCode': ''}


@pytest.fixture
def catalog(monkeypatch):
    from xtrek import create_emission_task_sample as creation
    from xtrek.nkapi import NK

    client = NK(token='offline')
    monkeypatch.setattr(creation, 'OrganizationManager', MagicMock())
    monkeypatch.setattr(creation, 'TokenProcessor', MagicMock())
    monkeypatch.setattr(creation, 'get_inn_by_gtin', lambda *a, **kw: '1234567890')
    monkeypatch.setattr(creation, 'NK', lambda **kw: client)

    def lookup(feed_status=404, info_status=200, body=EMPTY_CARD, feed_body=b''):
        feed = MagicMock(status_code=feed_status, content=feed_body)
        feed.json.return_value = {'result': []}
        info = MagicMock(status_code=info_status)
        info.json.return_value = body
        client._request = MagicMock(side_effect=[feed, feed, info])
        return creation.incoming_product(dict(RAW, Gtin=GTIN), {})
    return lookup


@pytest.mark.parametrize('feed,info,body', [
    (403, 200, EMPTY_CARD), (401, 200, EMPTY_CARD), (429, 200, EMPTY_CARD),
    (503, 200, EMPTY_CARD), (200, 200, EMPTY_CARD), (404, 503, EMPTY_CARD),
    (404, 200, {}), (404, 200, dict(EMPTY_CARD, errorCode='access_denied')),
    (404, 200, dict(EMPTY_CARD, total=1)), (404, 200, dict(EMPTY_CARD, results=None)),
    (404, 403, EMPTY_CARD), (404, 401, EMPTY_CARD),
    (404, 200, {'results': [], 'total': 0, 'code': 403, 'message': 'access denied'}),
    (404, 200, dict(EMPTY_CARD, code='403')), (404, 200, dict(EMPTY_CARD, message='Access Denied')),
    (404, 200, dict(EMPTY_CARD, total=False)), (404, 200, {'results': [], 'total': 0}),
])
def test_catalog_technical_or_ambiguous_is_not_a_miss(catalog, feed, info, body):
    with pytest.raises(chat_intake.CatalogMiss):
        catalog()
    with pytest.raises(ValueError) as err:
        catalog(feed, info, body)
    assert not isinstance(err.value, chat_intake.InputRejected)


def test_catalog_404_with_denial_body_is_not_a_miss(catalog):
    with pytest.raises(ValueError) as err:
        catalog(feed_body=b'access denied')
    assert not isinstance(err.value, chat_intake.InputRejected)


def test_access_denied_after_two_misses_does_not_stop_order(case, legacy, catalog):
    task, old, _, business = legacy
    tid, _ = catalog_event(case, old)
    business.side_effect = lambda *a, **kw: catalog(body=dict(EMPTY_CARD, code=403, message='access denied'))
    data = dict(old, catalog_misses=2)
    assert task.apply(args=[data], task_id=tid, retries=250).state == 'RETRY'
    assert not case[1].objects
    assert case[1].tags[old['bucket'], KEY] == {'keep': 'value'}


def test_catalog_fallback_card_is_accepted(catalog):
    assert catalog(body={'total': 1, 'errorCode': '', 'results': [
        dict(isSet=True, gtin=GTIN, goodStatus='published', goodSignedFlag=True)]})[0] == 'SET'


def catalog_event(case, old, operator='Alice'):
    _, storage, _, _ = case
    storage.reset_source(dict(RAW, Gtin=GTIN, PasportData=dict(RAW['PasportData'], operator=operator)))
    tid = event_identity(old['bucket'], KEY, storage.obj, ())
    return tid, chat_outbox.input_identity(tid)


@pytest.mark.parametrize('is_old,operator', [(True, 'Alice'), (False, 'Alice'), (False, None)])
def test_catalog_stop_routes_once_after_two_rechecks(case, legacy, catalog, monkeypatch, is_old, operator):
    cfg, storage, _, _ = case
    task, old, _, business = legacy
    tid, event_id = catalog_event(case, old, operator)
    destination = '-82515704780179'
    get = storage.get_object

    def read(Bucket, Key, **kw):
        if Key == 'config/max-routing.json':
            rules = {'default_chat': CHAT, 'operators': {'Alice': destination}}
            return {'Body': BytesIO(json.dumps(rules).encode())}
        return get(Bucket, Key, **kw)

    monkeypatch.setattr(storage, 'get_object', read)
    if is_old:
        monkeypatch.setenv('XTREK_MAX_ROUTING_FROM_UTC', '2026-12-18T12:00:00Z')
        data = old
    else:
        monkeypatch.setenv('XTREK_INPUT_FEEDBACK_FROM_UTC', '2026-12-18T10:00:00Z')
        entry = input_envelope(old['bucket'], KEY, storage.obj, '', old['bucket'])
        data = dict(old, input_event=dict(entry, read_version='version'))
    business.side_effect = lambda *a, **kw: catalog()
    for i, delay in enumerate([300, 600]):
        assert task.apply(args=[data], task_id=tid, retries=245+i).state == 'RETRY'
        assert task.retry.call_args.kwargs['countdown'] == delay
        data = task.retry.call_args.kwargs['kwargs']['data']
        assert data['catalog_misses'] == i+1
        assert not storage.objects
    for _ in range(2):
        assert isinstance(task.apply(args=[data], task_id=tid, retries=247).result, TerminalRecorded)
    assert business.call_count == 3
    assert storage.tags[old['bucket'], KEY] == dict(
        keep='value', status='error', error='gtin_not_found', outbox='created:' + event_id)
    key = 'outbox/' + event_id + '.json'
    raw = storage.objects['s3://input-bucket/' + key][0]
    doc = delivery.verify(raw, event_id)
    assert doc['category'] == 'input_gtin_not_found'
    assert doc['chat_id'] == (destination if operator else CHAT)
    assert GTIN in doc['text'] and 'Национальном каталоге' in doc['text']
    assert 'новый UUID' in doc['text']
    assert 'not-for-chat' not in doc['text']
    transport = MagicMock()
    transport.find.side_effect = [None, MID]
    for _ in range(2):
        assert delivery.send_one(cfg, key, storage=storage, transport_factory=lambda r: transport) == 'CONFIRMED'
    transport.post.assert_called_once()


def test_catalog_recovers_before_final_rejection(case, legacy):
    task, old, _, business = legacy
    tid, _ = catalog_event(case, old)
    business.side_effect = [chat_intake.CatalogMiss(), 'created']
    assert task.apply(args=[old], task_id=tid, retries=500).state == 'RETRY'
    kwargs = task.retry.call_args.kwargs['kwargs']
    assert task.apply(kwargs=kwargs, task_id=tid, retries=501).successful()
    assert business.call_count == 2 and not case[1].objects


def test_catalog_stop_recovers_only_outbox_after_storage_error(case, legacy, monkeypatch):
    _, storage, _, _ = case
    task, old, _, business = legacy
    tid, event_id = catalog_event(case, old)
    business.side_effect = chat_intake.CatalogMiss()
    with monkeypatch.context() as scoped:
        scoped.setattr(storage, 'write_lock_object', MagicMock(side_effect=OSError()))
        result = task.apply(args=[dict(old, catalog_misses=2)], task_id=tid, retries=100)
        assert result.state == 'RETRY'
    intent = task.retry.call_args.kwargs['kwargs']
    assert intent['terminal_failure'] == 'input_gtin_not_found'
    assert isinstance(task.apply(kwargs=intent, task_id=tid, retries=101).result, TerminalRecorded)
    business.assert_called_once()
    assert storage.tags[old['bucket'], KEY]['outbox'] == 'created:' + event_id


def test_catalog_retry_does_not_reject_changed_file(case, legacy):
    task, old, _, business = legacy
    tid, _ = catalog_event(case, old)
    business.side_effect = chat_intake.CatalogMiss()
    assert task.apply(args=[old], task_id=tid, retries=1).state == 'RETRY'
    case[1].reset_source(dict(RAW, Gtin='1'))
    kwargs = task.retry.call_args.kwargs['kwargs']
    assert task.apply(kwargs=kwargs, task_id=tid, retries=2).result == 'Skipped: legacy input replaced'
    business.assert_called_once()
    assert not case[1].objects


def test_catalog_real_celery_retry_envelope(case, legacy, monkeypatch):
    task, old, _, business = legacy
    tid, _ = catalog_event(case, old)
    business.side_effect = chat_intake.CatalogMiss()
    # Celery eager mode runs retry signatures immediately, including their
    # serialized arguments. No RabbitMQ or sleeping is necessary.
    from celery import Task
    monkeypatch.setattr(task, 'retry', Task.retry.__get__(task))
    result = task.apply(args=[old], task_id=tid, retries=99)
    assert isinstance(result.result, TerminalRecorded)
    assert business.call_count == 3


def test_legacy_rejection_retries_persistence_only(case, legacy, monkeypatch):
    cfg, storage, stop, data = case
    task, old, tid, business = legacy
    with monkeypatch.context() as scoped:
        scoped.setattr(storage, 'write_lock_object', MagicMock(side_effect=OSError()))
        assert task.apply(args=[old], task_id=tid, retries=8).state == 'RETRY'
    intent = task.retry.call_args.kwargs['kwargs']
    assert intent['terminal_failure'] == 'input_gtin'
    monkeypatch.setattr(storage, 'list_objects_v2', MagicMock(side_effect=AssertionError))
    assert isinstance(task.apply(kwargs=intent, task_id=tid, retries=9).result, TerminalRecorded)
    assert stop.load()[0]['phase'] == 'blocked'
    business.assert_not_called()


def test_old_envelope_does_not_bypass_cutoff(case, legacy):
    cfg, storage, stop, data = case
    task, old, tid, business = legacy
    assert task.apply(args=[data], task_id=tid, retries=5).state == 'RETRY'
    business.assert_not_called()
    assert not storage.objects


def test_legacy_replaced_between_list_and_get(case, legacy, monkeypatch):
    cfg, storage, stop, data = case
    task, old, tid, business = legacy
    changed = ClientError({'Error': {'Code': 'PreconditionFailed'}}, 'GetObject')
    get = MagicMock(side_effect=changed)
    monkeypatch.setattr(storage, 'get_object', get)
    assert task.apply(args=[old], task_id=tid, retries=1).result == 'Skipped: source replaced'
    assert get.call_args.kwargs['IfMatch'] == storage.obj['ETag']
    assert not storage.objects
    business.assert_not_called()


@pytest.mark.parametrize('phase', ['held', 'external', 'uncertain', 'accepted', 'complete'])
def test_invalid_gtin_cannot_release_an_active_or_committed_order(case, phase):
    from xtrek.operation_state import OperationState, OperationConflict
    cfg, storage, stop, data = case
    args = storage, cfg['operation_state_path'], 'normalize-task', KEY
    first = OperationState(*args, 'original')
    first.acquire()
    first.update(phase)
    before = storage.read_lock_object(first.path)
    first.confirm_invalid_gtin()
    assert storage.read_lock_object(first.path) == before
    with pytest.raises(OperationConflict):
        OperationState(*args, 'replacement').acquire(corrected_input=True)


def _response(status, body=None):
    response = MagicMock(status_code=status, content=b'' if body is None else json.dumps(body).encode())
    response.json.return_value = body
    return response


def _card(**kwargs):
    return dict(dict(identified_by=[dict(type='gtin', value=GTIN[1:])],
                     producer_inn='1234567890', good_status='published', good_signed=True,
                     good_mark_flag=True, good_turn_flag=True, is_set=False), **kwargs)


@pytest.fixture
def admission(case, router, monkeypatch):
    """Use the real Celery router, preflight and HTTP parsing, never a live service."""
    from xtrek import create_emission_task_sample as flow
    from xtrek.nkapi import NK
    cfg, storage, _, original = case
    tasks, task, _ = router
    tasks.config.update(cfg, unit_enabled_inns=['1234567890'])
    client = NK(token='offline')
    client._request = MagicMock()
    token = MagicMock(return_value='offline')
    monkeypatch.setattr(flow, 'OrganizationManager', MagicMock())
    monkeypatch.setattr(flow, 'TokenProcessor', lambda **kw: MagicMock(get_token_value_for=token))
    monkeypatch.setattr(flow, 'NK', lambda **kw: client)
    monkeypatch.setattr(flow, 'get_inn_by_gtin', lambda *a, **kw: '1234567890')
    from xtrek import operation_state, storage as store
    for module in (tasks, flow, chat_outbox, operation_state, store):
        monkeypatch.setattr(module, 'get_storage', lambda *a: storage)
    monkeypatch.setattr(task, 'retry', MagicMock(side_effect=Retry()))
    for name in ('process_incoming_task', 'create_equipment_aggregation_task', 'create_emission_task'):
        monkeypatch.setattr(tasks, name, MagicMock(side_effect=AssertionError(name)))
    storage.reset_source(dict(RAW, Gtin=GTIN, Quantity=''))
    entry = input_envelope(original['bucket'], KEY, storage.obj, '', original['bucket'])
    data = dict(original, input_event=dict(entry, read_version='version'))
    yield tasks, task, client, token, data, entry['id']
    tasks.process_incoming_task.assert_not_called()
    tasks.create_equipment_aggregation_task.assert_not_called()
    tasks.create_emission_task.assert_not_called()


@pytest.mark.parametrize('linked', [False, True])
@pytest.mark.parametrize('status,signed,reason', [
    ('draft', False, 'card_unpublished_unsigned'),
    ('draft', True, 'card_unpublished'),
    ('published', False, 'card_unsigned'),
])
def test_card_refusal_is_immediate_and_delivered_once(case, admission, monkeypatch, linked, status, signed, reason):
    from xtrek import create_emission_task_sample as flow
    cfg, storage, _, _ = case
    tasks, task, client, token, data, tid = admission
    owner = '9876543210' if linked else '1234567890'
    if linked:
        monkeypatch.setattr(flow, 'get_inn_by_gtin', lambda *a, **kw: None)
    card = _card(good_status=status, good_signed=signed, producer_inn=owner, is_set=linked)
    client._request.side_effect = ([_response(403)] if linked else []) + [_response(200, {'result': [card]})]
    for _ in range(2):
        result = task.apply(args=[data], task_id=tid)
        if result.state == 'RETRY':
            raise task.retry.call_args.kwargs['exc']
        assert isinstance(result.result, TerminalRecorded)
    token.assert_called_once_with('1234567890', purpose='true_api')
    calls = client._request.call_args_list
    assert len(calls) == 1 + linked
    assert calls[0].kwargs['params'] == dict(gtin=GTIN, format='json')
    if linked:
        assert calls[1].kwargs['params'] == dict(gtin=GTIN, format='json', subaccount='true')
    task.retry.assert_not_called()
    eid = chat_outbox.input_identity(tid)
    assert storage.tags[data['bucket'], KEY] == dict(keep='value', status='error', error=reason,
                                                    outbox='created:' + eid)
    key = 'outbox/' + eid + '.json'
    assert [p for p in storage.objects if '/outbox/' in p] == ['s3://input-bucket/' + key]
    assert not any('/normalize-task/' in p for p in storage.objects)
    assert json.loads(storage.objects[delivery.guard_path(cfg, eid)][0])['phase'] == 'blocked'
    doc = delivery.verify(storage.objects['s3://input-bucket/' + key][0], eid)
    assert doc['category'] == 'input_' + reason and doc['chat_id'] == CHAT
    assert GTIN in doc['text'] and 'новый UUID' in doc['text'] and 'not-for-chat' not in doc['text']
    assert ('не подписана' in doc['text']) == (not signed)
    assert ('не опубликована' in doc['text']) == (status != 'published')
    transport = MagicMock()
    transport.find.side_effect = [None, MID]
    for _ in range(2):
        assert delivery.send_one(cfg, key, storage=storage, transport_factory=lambda r: transport) == 'CONFIRMED'
    transport.post.assert_called_once()


@pytest.mark.parametrize('failure', [
    [_response(503)], [_response(401)], [_response(429)], [TimeoutError()],
    [_response(403), _response(403)], [_response(403), _response(404)],
    [_response(404), _response(503)], [_response(403), _response(200, {'result': []})],
    [_response(200, {'result': [dict(is_set=True)]})],
    [_response(200, {'result': [_card(good_status='draft', good_signed=0)]})],
    [_response(200, {'result': [_card(good_signed='false')]})],
    [_response(200, {'result': [_card(good_status=None, good_signed=False)]})],
    [_response(200, {'result': [_card(good_status='unknown')]})],
    [_response(200, {'result': [_card(good_signed=False, identified_by=[dict(type='gtin', value='1')])]})],
    [_response(200, {'result': [_card(good_signed=False), _card()]})],
    [_response(200, {'result': [_card(good_signed=False)], 'code': 403})],
    [_response(404), _response(404), _response(200, dict(total=1, errorCode='', results=[
        dict(gtin=GTIN, isSet=True, goodStatus='draft')]))],
])
def test_unconfirmed_admission_retries_even_after_old_misses(case, admission, failure):
    _, task, client, _, data, tid = admission
    client._request.side_effect = failure
    result = task.apply(args=[dict(data, catalog_misses=2)], task_id=tid, retries=250)
    assert result.state == 'RETRY'
    assert client._request.call_count == len(failure)
    assert all('/route-logic_create_order/' in p for p in case[1].objects)
    assert case[1].tags[data['bucket'], KEY] == {'keep': 'value'}


@pytest.mark.parametrize('first', [403, 404])
def test_published_signed_delegated_set_works_without_local_prefix(monkeypatch, first):
    from xtrek import create_emission_task_sample as flow
    from xtrek.nkapi import NK
    client = NK(token='offline')
    client._request = MagicMock(side_effect=[_response(first), _response(200, {'result': [
        _card(is_set=True, producer_inn='9876543210', good_mark_flag=False, good_turn_flag=False)]})])
    monkeypatch.setattr(flow, 'get_inn_by_gtin', lambda *a, **kw: None)
    monkeypatch.setattr(flow, 'NK', lambda **kwargs: client)
    monkeypatch.setattr(flow, 'TokenProcessor', MagicMock())
    monkeypatch.setattr(flow, 'OrganizationManager', MagicMock())
    assert flow.incoming_product(dict(RAW, Gtin=GTIN), {})[0] == 'SET'
    assert client._request.call_args.kwargs['params']['subaccount'] == 'true'


@pytest.mark.parametrize('status,signed,category', [
    ('published', False, 'input_card_unsigned'),
    ('draft', True, 'input_card_unpublished'),
    ('draft', False, 'input_card_unpublished_unsigned'),
])
def test_fallback_cannot_bypass_admission(catalog, status, signed, category):
    result = dict(gtin=GTIN, goodStatus=status, goodSignedFlag=signed, isSet=True)
    with pytest.raises(chat_intake.InputRejected, match=category):
        catalog(body=dict(total=1, errorCode='', results=[result]))


def test_direct_and_allowlisted_unit_require_a_published_card(monkeypatch):
    from xtrek import create_emission_task_sample as flow
    from xtrek.nkapi import NK
    client = NK(token='offline')
    client._request = MagicMock(return_value=_response(200, {'result': [_card(good_status='draft')]}))
    monkeypatch.setattr(flow, 'get_inn_by_gtin', lambda *a, **kw: '1234567890')
    monkeypatch.setattr(flow, 'NK', lambda **kwargs: client)
    monkeypatch.setattr(flow, 'TokenProcessor', MagicMock())
    monkeypatch.setattr(flow, 'OrganizationManager', MagicMock())
    for direct in (True, False):
        with pytest.raises(chat_intake.InputRejected, match='input_card_unpublished'):
            flow.incoming_product(dict(RAW, Gtin=GTIN, directMode=direct), {'allowed_gtins': [GTIN]})


@pytest.fixture
def receipt_events(case, router, monkeypatch):
    """One SET receipt and two virtual component receipts for the same report."""
    cfg, storage, _, _ = case
    tasks, task, _ = router
    tasks.config.update(cfg)
    monkeypatch.setattr(tasks, 'INTERNAL_BUCKET', cfg['internal_bucket'])
    monkeypatch.setattr(chat_outbox, 'get_storage', lambda *a: storage)
    monkeypatch.setattr(storage, 'head_object', lambda **kw: {'LastModified': NOW}, raising=False)
    monkeypatch.setattr(delivery, 'reserve_chat_slot', lambda *a: None)
    parent = 'T-1762-12.2026-03-04-00000000-0000-4000-8000-000000002df4'
    docs = {'productionOrders/' + parent + '.json': RAW}
    keys = ['utilisationReceipts/' + parent + '.json']
    docs[keys[0]] = {'productionOrderId': parent}
    for gtin in ('00000000000001', '00000000000002'):
        order = f'V-{parent}-{gtin}'
        keys.append(f'introduceReceipts/{gtin}.json')
        docs[keys[-1]] = {'productionOrderId': order}
        docs[f'productionOrders/{order}.json'] = {'Gtin': gtin}
    resolve = chat_outbox.resolve_order
    def read(config, path):
        return docs[path.removeprefix('s3://internal-bucket/')]
    monkeypatch.setattr(chat_outbox, 'resolve_order',
                        lambda *args, **kw: resolve(*args, read_json=read, **kw))
    events = [dict(bucket=cfg['internal_bucket'], key=k) for k in keys]
    for key in keys:
        storage.tags[cfg['internal_bucket'], key] = {'keep': 'value'}
    return events


@pytest.fixture
def receipts(receipt_events, router, monkeypatch):
    tasks, task, _ = router
    parent = receipt_events[0]['key'].split('/')[1].removesuffix('.json')
    business = MagicMock(side_effect=tasks.ReconciliationRequired(
        f'{parent}: ИНН участника не совпадает с Manufacturer_inn'))
    monkeypatch.setattr(tasks, 'logic_update_introduce', business)
    monkeypatch.setattr(tasks, 'logic_utilisationReceipt', business)
    return task, business, receipt_events


def recorded(case, receipts):
    cfg, storage, _, _ = case
    task, business, events = receipts
    messages = []
    for event in events:
        assert isinstance(task.apply(args=[event]).result, TerminalRecorded)
        stop = chat_outbox.document(cfg, event, event['key'])
        assert stop.load()[0]['phase'] == 'blocked'
        assert storage.tags[event['bucket'], event['key']] == {
            'keep': 'value', 'outbox': 'created:' + stop.event_id}
        messages.append('outbox/' + stop.event_id + '.json')
    assert len(set(messages)) == len(events)
    return messages


def test_concurrent_receipts_one_report_one_error(case, receipts):
    from threading import Barrier
    cfg, storage, _, _ = case
    keys = recorded(case, receipts)
    barrier = Barrier(len(keys))
    transport = MagicMock()
    transport.find.side_effect = lambda row: MID if transport.post.called else None
    def send(key):
        barrier.wait(timeout=5)
        return delivery.send_one(cfg, key, storage=storage, transport_factory=lambda _: transport)
    with ThreadPoolExecutor(len(keys)) as pool:
        results = list(pool.map(send, keys))
    assert sorted(results) == ['CONFIRMED', 'DUPLICATE', 'DUPLICATE']
    owner = keys[results.index('CONFIRMED')].split('/')[1][:-5]
    for key, result in zip(keys, results):
        tags = storage.tags[cfg['input_bucket'], key]
        if result == 'CONFIRMED':
            assert tags['max_mid'] == MID
        else:
            assert tags == {'max_status': 'duplicate', 'max_original': owner, 'max_chat': CHAT}
        assert delivery.send_one(cfg, key, storage=storage) == result
    assert recorded(case, receipts) == keys
    assert receipts[1].call_count == 3
    transport.post.assert_called_once()


def test_uncertain_report_post_does_not_allow_component_fallback(case, receipts):
    cfg, storage, _, _ = case
    first, second, third = recorded(case, receipts)
    transport = MagicMock()
    transport.find.return_value = None
    transport.post.side_effect = TimeoutError()
    def send(key):
        return delivery.send_one(cfg, key, storage=storage, transport_factory=lambda _: transport)
    with pytest.raises(MaxRetryLater):
        send(first)
    assert send(second) == 'DUPLICATE'
    # A POST_STARTED retry must only read the message, tags and source guard.
    with patch.object(storage, 'write_lock_object', side_effect=AssertionError()), \
            patch.object(storage, 'read_lock_object', wraps=storage.read_lock_object) as read:
        with pytest.raises(MaxRetryLater):
            send(first)
        assert read.call_count == 2
    transport.find.return_value = MID
    assert send(first) == 'CONFIRMED'
    del storage.objects[delivery.path_for(cfg, first)]
    assert send(third) == 'DUPLICATE'
    transport.post.assert_called_once()


def test_report_cause_survives_persistence_retry(case, receipts, router, monkeypatch):
    cfg, storage, _, _ = case
    task, business, events = receipts
    retry = MagicMock(side_effect=Retry())
    monkeypatch.setattr(task, 'retry', retry)
    with monkeypatch.context() as scoped:
        scoped.setattr(storage, 'write_lock_object', MagicMock(side_effect=TimeoutError()))
        assert task.apply(args=[events[0]]).state == 'RETRY'
    intent = retry.call_args.kwargs['kwargs']
    assert 'Manufacturer_inn' not in json.dumps(intent)
    assert isinstance(task.apply(kwargs=intent).result, TerminalRecorded)
    assert isinstance(task.apply(args=[events[1]]).result, TerminalRecorded)
    business.side_effect = router[0].ReconciliationRequired('different cause')
    keys = recorded(case, receipts)
    assert business.call_count == 3
    groups = [json.loads(storage.objects[delivery.path_for(cfg, key)][0])['report_error_id'] for key in keys]
    assert groups[0] == groups[1] != groups[2]
    transport = MagicMock()
    transport.find.side_effect = [None, MID, None, 'mid.other']
    results = [delivery.send_one(cfg, key, storage=storage, transport_factory=lambda _: transport)
               for key in keys]
    assert results == ['CONFIRMED', 'DUPLICATE', 'CONFIRMED']
    assert transport.post.call_count == 2


def test_report_notification_scope(case, receipts, monkeypatch):
    cfg, storage, _, _ = case
    event = receipts[2][0]
    stop = chat_outbox.document(cfg, event, event['key'])
    resolve = chat_outbox.resolve_order
    order, operator, ctx = resolve({'source_key': event['key'], 'bucket': event['bucket']},
                                   stop.settings, cfg, with_context=True)
    def group(report=order, chat=CHAT, category='report_status_rejected', facts=None):
        monkeypatch.setattr(chat_outbox, 'resolve_order',
                            lambda *a, **kw: (report, operator, dict(ctx, report_id=report)))
        monkeypatch.setattr(chat_outbox, '_delivery_route',
                            lambda *a, **kw: dict(bot_user_id='42', chat_id=chat))
        doc = stop._message(dict(category=category, created=NOW.timestamp(), facts=facts))
        return doc.get('report_error_id')
    other_chat = next(c for c in max_routing.APPROVED_CHATS if c != CHAT)
    facts = dict(version=1, scan_case=None, source_sha256='a' * 64, products_total=1,
                 products_checked=1, products_ok=False, issues=[dict(kind='wrongsetstatus', count=1, items=[])])
    assert len({group(), group(report=order[:-1] + '5'), group(chat=other_chat),
                group(category='report_access_denied'), group(facts=facts)}) == 5
    assert group(report='standalone') is None


def test_lost_report_reservation_response(case, receipts, monkeypatch):
    cfg, storage, _, _ = case
    first, second, _ = recorded(case, receipts)
    transport = MagicMock()
    transport.find.side_effect = [None, MID]
    def send(key):
        return delivery.send_one(cfg, key, storage=storage, transport_factory=lambda _: transport)
    write = storage.write_lock_object
    def lost(path, *args, **kwargs):
        result = write(path, *args, **kwargs)
        if '/max-report-error/' in path:
            raise TimeoutError()
        return result
    with monkeypatch.context() as scoped:
        scoped.setattr(storage, 'write_lock_object', lost)
        with pytest.raises(TimeoutError):
            send(first)
    assert send(second) == 'DUPLICATE'
    transport.find.assert_not_called()
    assert send(first) == 'CONFIRMED'
    transport.post.assert_called_once()


def test_set_and_transport_aggregation_are_different_errors(case, receipts, router):
    cfg, storage, _, _ = case
    _, business, _ = receipts
    tasks = router[0]
    business.side_effect = [tasks.AggregationDocumentRejected(f'{op} rejected for same report: CHECKED_NOT_OK')
                            for op in ('aggregation-set', 'aggregation', 'aggregation')]
    keys = recorded(case, receipts)
    groups = [json.loads(storage.objects[delivery.path_for(cfg, key)][0])['report_error_id'] for key in keys]
    assert groups[0] != groups[1] == groups[2]


@pytest.mark.parametrize('first, second, expected', [
    ([{'code': 'A'}], [{'code': 'B'}], 'CONFIRMED'),
    ([{'code': 'A'}, {'code': 'B'}], [{'code': 'B'}, {'code': 'A'}], 'DUPLICATE'),
    ([], [], 'CONFIRMED'),
], ids=['different-reasons', 'same-reasons-reordered', 'unknown-reasons'])
def test_two_gtins_of_one_set(case, receipt_events, router, monkeypatch, first, second, expected):
    cfg, storage, _, _ = case
    tasks, task, _ = router
    monkeypatch.setattr('xtrek.operation_state.get_storage', lambda *a: storage)
    responses = [dict(status='CHECKED_NOT_OK', errors=first, id='doc-one'),
                 [dict(status='CHECKED_NOT_OK', errors=second, id='doc-two')]]
    lookup = MagicMock(side_effect=responses)
    monkeypatch.setattr(tasks, 'update_introduce_status', lookup)
    transport = MagicMock()
    transport.find.side_effect = [None, MID, None, 'mid.other']
    results = []
    for event in receipt_events[1:]:
        assert isinstance(task.apply(args=[event]).result, TerminalRecorded)
        stop = chat_outbox.document(cfg, event, event['key'])
        assert stop.load()[0]['category'] == 'introduction_rejected'
        assert '"errors"' not in storage.objects[stop.message][0]
        results.append(delivery.send_one(cfg, f'outbox/{stop.event_id}.json', storage=storage,
                                         transport_factory=lambda _: transport))
    assert results == ['CONFIRMED', expected]
    assert transport.post.call_count == results.count('CONFIRMED')
    assert lookup.call_count == 2
