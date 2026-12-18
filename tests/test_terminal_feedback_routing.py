"""Offline delivery checks: no live S3, MAX or business requests."""
import io
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError

from xtrek import max_routing, terminal_feedback_runtime as runtime
from test_terminal_feedback import settings
from test_terminal_feedback_s3 import Store

RID = 'T-test-00000000-0000-4000-8000-000000000001'
VIRTUAL = 'V-' + RID + '-04670017929630'
START = datetime(2026, 12, 17, 10, 59, tzinfo=timezone.utc)
FIRST = '-82515704780179'
SECOND = '-72337156083728'
DEFAULT = max_routing.LEGACY_CHAT


@pytest.fixture
def shared(monkeypatch, settings):
    monkeypatch.setenv('XTREK_MAX_ROUTING_FROM_UTC', START.isoformat())
    settings['routes']['line-a']['chat_id'] = DEFAULT
    rules = {'default_chat': DEFAULT, 'operators': {'A': FIRST, 'B': FIRST, 'C': SECOND}}
    client = Mock()
    client.head_object.return_value = {'LastModified': START}
    client.get_object.side_effect = lambda **kw: {'Body': io.BytesIO(json.dumps(rules).encode())}
    monkeypatch.setattr('boto3.client', lambda *args, **kw: client)
    return client, rules


def record(ledger, rid=RID):
    return ledger.record('bucket', f'equipment-reports/{rid}.json', 'report-validation', 'invalid_report')


def drain(settings, read, factory):
    return runtime.drain(settings, {'s3_config': {}}, read_json=read, transport_factory=factory)


@pytest.mark.parametrize('passport,expected', [
    ({'operator': ' A '}, FIRST), ({'operator': 'B'}, FIRST), ({'operator': 'C'}, SECOND),
    ({'operator': 'Bob'}, DEFAULT), ({'operator': ' '}, DEFAULT), ({'operator': None}, DEFAULT),
    ({'operator': 42}, DEFAULT), ({}, DEFAULT), (None, DEFAULT),
])
def test_error_uses_shared_rules_not_legacy_table_or_scanner(shared, settings, passport, expected):
    client, rules = shared
    ledger = runtime.open_ledger(settings, {})
    event = record(ledger)
    read = Mock(return_value={'operator': 'Bob', 'PasportData': passport})
    factory = Mock()
    factory.return_value.find.side_effect = [None, 'mid.1']
    assert drain(settings, read, factory) == {'CONFIRMED': 1}
    read.assert_called_once_with({'s3_config': {}}, f's3://bucket/productionOrders/{RID}.json')
    client.head_object.assert_called_once_with(Bucket=max_routing.TASK_BUCKET, Key=f'equipment-tasks/{RID}.json')
    client.get_object.assert_called_once_with(Bucket=max_routing.TASK_BUCKET, Key='config/max-routing.json')
    route = factory.call_args.args[0]
    assert route == dict(settings['routes']['line-a'], chat_id=expected)
    assert settings['routes']['line-a']['chat_id'] == DEFAULT
    assert json.loads(ledger.get(event['event_id'])['route_json']) == route
    factory.return_value.post.assert_called_once()


def test_set_uses_parent_passport_and_original_task_revision(shared, settings):
    client, rules = shared
    rules['revisions'] = [{'from_utc': (START + timedelta(seconds=1)).isoformat(),
                           'operators': {'A': SECOND}, 'default_chat': DEFAULT}]
    ledger = runtime.open_ledger(settings, {})
    event = ledger.record('bucket', 'introduceReceipts/receipt.json', 'introduce-status', 'introduction_rejected')
    read = Mock(side_effect=[{'productionOrderId': VIRTUAL},
                             {'Gtin': '04670017929630', 'PasportData': {'operator': 'C'}},
                             {'PasportData': {'operator': 'A'}}])
    factory = Mock()
    factory.return_value.find.return_value = 'mid.2'
    assert drain(settings, read, factory) == {'CONFIRMED': 1}
    assert read.call_args.args[1] == f's3://bucket/productionOrders/{RID}.json'
    client.head_object.assert_called_once_with(Bucket=max_routing.TASK_BUCKET, Key=f'equipment-tasks/{RID}.json')
    assert factory.call_args.args[0]['chat_id'] == FIRST
    row = ledger.get(event['event_id'])
    assert row['production_order_id'] == VIRTUAL
    assert json.loads(row['operator_raw']) == 'A'
    assert json.loads(row['context_json'])['report_id'] == RID


def test_bad_component_gtin_never_guesses_parent(shared, settings):
    ledger = runtime.open_ledger(settings, {})
    record(ledger, VIRTUAL)
    factory = Mock()
    read = Mock(return_value={'Gtin': '04670017929631'})
    assert drain(settings, read, factory) == {'HELD_OR_RETRYABLE': 1}
    factory.assert_not_called()
    read.assert_called_once()


def test_before_cutoff_keeps_legacy_chat(shared, settings):
    client, _ = shared
    client.head_object.return_value = {'LastModified': START - timedelta(seconds=1)}
    record(runtime.open_ledger(settings, {}))
    factory = Mock()
    factory.return_value.find.return_value = 'mid.3'
    assert drain(settings, Mock(return_value={'PasportData': {'operator': 'A'}}), factory) == {'CONFIRMED': 1}
    assert factory.call_args.args[0]['chat_id'] == DEFAULT
    client.get_object.assert_not_called()


def test_existing_code_without_uuid_uses_config_default(shared, settings, monkeypatch):
    monkeypatch.setenv('XTREK_MAX_ROUTING_FROM_UTC', '2000-01-01T00:00:00Z')
    client, rules = shared
    client.head_object.side_effect = ClientError({'Error': {'Code': '404'}}, 'HeadObject')
    rules['default_chat'] = SECOND
    record(runtime.open_ledger(settings, {}), 'T-SET-04610117636281-202611-d5ffcd13')
    factory = Mock()
    factory.return_value.find.return_value = 'mid.4'
    assert drain(settings, Mock(return_value={'operator': 'A'}), factory) == {'CONFIRMED': 1}
    assert factory.call_args.args[0]['chat_id'] == SECOND
    client.head_object.assert_called_once()


def test_task_without_source_uuid_keeps_publisher_default_and_revision(shared, settings):
    client, rules = shared
    rules['revisions'] = [{'from_utc': (START + timedelta(seconds=1)).isoformat(),
                           'operators': {'A': SECOND}, 'default_chat': SECOND}]
    rid = 'T-existing-12345678'
    record(runtime.open_ledger(settings, {}), rid)
    factory = Mock()
    factory.return_value.find.return_value = 'mid.5'
    assert drain(settings, Mock(return_value={'PasportData': {'operator': 'A'}}), factory) == {'CONFIRMED': 1}
    assert factory.call_args.args[0]['chat_id'] == max_routing.route_chat(
        client, max_routing.TASK_BUCKET, rid, START) == DEFAULT


@pytest.mark.parametrize('rid,code', [(RID, '404'), ('T-existing-12345678', '403')])
def test_missing_linked_task_or_access_denial_never_guesses_route(shared, settings, rid, code):
    client, _ = shared
    client.head_object.side_effect = ClientError({'Error': {'Code': code}}, 'HeadObject')
    record(runtime.open_ledger(settings, {}), rid)
    factory = Mock()
    assert drain(settings, Mock(return_value={}), factory) == {'HELD_OR_RETRYABLE': 1}
    factory.assert_not_called()


@pytest.mark.parametrize('already_bound', [True, False])
def test_legacy_snapshot_keeps_its_routing_contract(shared, settings, already_bound):
    client, _ = shared
    ledger = runtime.open_ledger(settings, {})
    event = record(ledger)
    original = dict(settings['routes']['line-a'], chat_id=FIRST) if already_bound else None
    ledger.bind_route(event['event_id'], RID, 'Bob', original, context={'report_id': RID})
    factory, read = Mock(), Mock()
    factory.return_value.find.return_value = 'mid.old'
    assert drain(settings, read, factory) == {'CONFIRMED': 1}
    assert factory.call_args.args[0]['chat_id'] == (FIRST if already_bound else 'chat-b')
    client.head_object.assert_not_called()
    client.get_object.assert_not_called()
    read.assert_not_called()
    factory.return_value.post.assert_not_called()


def test_pending_passport_does_not_switch_to_legacy_route_on_rollback(shared, settings, monkeypatch):
    client, _ = shared
    ledger = runtime.open_ledger(settings, {})
    row = record(ledger)
    read = Mock(return_value={'PasportData': {'operator': 'Bob'}})
    factory = Mock()
    client.head_object.side_effect = TimeoutError()
    assert drain(settings, read, factory) == {'HELD_OR_RETRYABLE': 1}
    monkeypatch.delenv('XTREK_MAX_ROUTING_FROM_UTC')
    assert drain(settings, read, factory) == {'ROUTE_CONFIGURATION_ERROR': 1}
    assert ledger.get(row['event_id'])['route_json'] is None
    factory.assert_not_called()


@pytest.mark.parametrize('backend', ['sqlite', 's3'])
@pytest.mark.parametrize('failure', ['head', 'rules', 'unapproved'])
def test_restart_retains_operator_then_pins_recipient_and_never_reposts(
        shared, settings, tmp_path, monkeypatch, backend, failure):
    client, rules = shared
    if backend == 's3':
        store = Store(str(tmp_path / 's3.db'))
        monkeypatch.setattr('xtrek.storage.get_storage', lambda *args: store)
        settings.update(ledger_backend='s3', ledger_path='s3://shared/events')
    ledger = runtime.open_ledger(settings, {})
    event = record(ledger)
    factory = Mock()
    read = Mock(return_value={'PasportData': {'operator': 'C'}})
    get_rules = client.get_object.side_effect
    if failure == 'head':
        client.head_object.side_effect = TimeoutError()
    elif failure == 'rules':
        client.get_object.side_effect = TimeoutError()
    else:
        rules['operators']['C'] = '-42'
    assert drain(settings, read, factory) == {'HELD_OR_RETRYABLE': 1}
    factory.assert_not_called()
    frozen = ledger.get(event['event_id'])
    assert frozen['delivery_state'] == 'ROUTE_HELD'
    assert json.loads(frozen['operator_raw']) == 'C'
    client.head_object.side_effect = None
    client.get_object.side_effect = get_rules
    rules['operators']['C'] = SECOND
    read.side_effect = AssertionError('do not re-read production order')
    factory.return_value.find.return_value = None
    factory.return_value.post.side_effect = TimeoutError()
    assert drain(settings, read, factory) == {'GET_RECONCILIATION_REQUIRED': 1}
    assert factory.call_args.args[0]['chat_id'] == SECOND
    rules['operators']['C'] = FIRST
    client.head_object.side_effect = AssertionError('route must be frozen')
    client.get_object.side_effect = AssertionError('route must be frozen')
    factory.return_value.find.return_value = 'mid.confirmed'
    assert drain(settings, read, factory) == {'CONFIRMED': 1}
    assert factory.call_args.args[0]['chat_id'] == SECOND
    assert drain(settings, read, factory) == {}
    factory.return_value.post.assert_called_once()
    read.assert_called_once()
