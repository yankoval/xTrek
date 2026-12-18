"""Offline contract of discovery, document rejection and concurrent MAX delivery."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import datetime, timezone
from io import BytesIO
import json
from threading import RLock
from unittest.mock import MagicMock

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
    monkeypatch.setattr(creation, 'get_product_info_robust', result)
    for result.return_value in [None, {}, {'result': []}, {'result': [{'name': 'unknown'}]}]:
        with pytest.raises((ValueError, RuntimeError)) as exc:
            creation.incoming_product(source, {})
        assert not isinstance(exc.value, chat_intake.InputRejected)
    result.return_value = {'result': [{'is_set': False, 'good_status': False,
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
