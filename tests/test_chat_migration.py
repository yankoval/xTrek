"""Offline v1 -> shared stops, signed v2 delivery and actual worker routing."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import time
from unittest.mock import MagicMock

from celery.exceptions import Retry
import pytest

from legacy_feedback import S3TerminalLedger
from test_chat_outbox import case, router, CHAT, KEY, MID, SUPPORT
from xtrek import chat_intake, chat_delivery, chat_outbox, chat_migration, max_routing
from xtrek.max_retry import MaxRetryLater
from xtrek.terminal_feedback import event_identity, TerminalRecorded, TerminalBusinessError
from xtrek.terminal_feedback_runtime import read_settings, validate_settings


def old_record(storage, state, name='report'):
    ledger = S3TerminalLedger(storage, 's3://state/old')
    row = ledger.record('internal-bucket', 'equipment-reports/' + name + '.json',
                        'report-validation', 'empty_report')
    route = dict(bot_user_id='42', token_env='OLD_TOKEN', transport='max', chat_id=CHAT)
    row = ledger.bind_route(row['event_id'], 'order', 'Alice', route, context=dict(report_id=name))
    if state in ('CONFIRMED', 'POST_STARTED'):
        assert ledger.claim_post(row['event_id'])
    if state == 'CONFIRMED':
        ledger.confirmed(row['event_id'], MID)
    return ledger.get(row['event_id'])


def plan_for(cfg, rows, **kw):
    data = '\n'.join(json.dumps(r) for r in rows).encode()
    return chat_migration.prepare(data, kw.get('count', len(rows)), kw.get('digest', hashlib.sha256(data).hexdigest()),
                                  cfg, read_settings(cfg['terminal_feedback_config']), time.time())


def test_private_route_and_worker_transport(case, monkeypatch):
    cfg, storage, stop, data = case
    route = dict(bot_user_id='42', token_env='OLD_TOKEN', transport='max', chat_id=CHAT)
    cfg1 = dict(version=1, enabled=True, ledger_backend='s3', ledger_path='s3://state/old',
                production_order_overrides={}, protected_ids=[], operator_routes={},
                default_route='a', routes={'a': route})
    settings = chat_migration.convert_settings(cfg1, {'input_support_chat': SUPPORT})
    assert settings['input_support_chat'] == SUPPORT and 'ledger_path' not in settings
    assert 'OLD_TOKEN' not in str(settings) and SUPPORT not in max_routing.APPROVED_CHATS
    stop.record('input_format', context={'restricted': True})
    doc = chat_delivery.verify(storage.objects[stop.message][0], stop.event_id, settings)
    assert doc['chat_id'] == SUPPORT and doc['audience'] == 'input_support'
    for changes in [dict(document_type='report-validation'), dict(article='secret'),
                    dict(category='input_gtin'), dict(audience='operator')]:
        with pytest.raises(chat_delivery.InvalidMessage):
            chat_delivery.verify(chat_delivery.signed(dict(doc, **changes)), stop.event_id, settings)
    with pytest.raises(ValueError):
        max_routing.select_chat(dict(default_chat=SUPPORT, operators={}), {})
    with pytest.raises(ValueError):
        validate_settings(dict(settings, input_support_chat=CHAT))
    with pytest.raises(ValueError):
        validate_settings(cfg1)
    transport = MagicMock()
    transport.find.side_effect = [None, MID]
    factory = MagicMock(return_value=transport)
    key = 'outbox/' + stop.event_id + '.json'
    assert chat_delivery.send_one(cfg, key, storage=storage, transport_factory=factory) == 'CONFIRMED'
    call = factory.call_args.args[0]
    assert call['chat_id'] == SUPPORT and call['token_env'] == 'XTREK_MAX_PILOT_BOT_TOKEN'
    assert call['ca_env'] == 'XTREK_MAX_PILOT_CA_FILE'
    transport.post.assert_called_once()


@pytest.mark.parametrize('state', ['CONFIRMED', 'READY', 'POST_STARTED'])
def test_migration_keeps_exact_content_and_claim_across_restarts(case, state, router, monkeypatch):
    cfg, storage, stop, data = case
    original = old_record(storage, state)
    plan = plan_for(cfg, [original])
    before = {k:v for k,v in storage.objects.items() if '/old/' in k}
    for _ in range(2):
        chat_migration.transfer(plan, cfg, stop.settings, storage)
    assert before == {k:v for k,v in storage.objects.items() if '/old/' in k}
    for path in before:
        del storage.objects[path]  # v2 is fully independent of retained archives
    tasks, task, _ = router
    tasks.config.update(cfg)
    monkeypatch.setattr(chat_outbox, 'get_storage', lambda *a: storage)
    business = MagicMock()
    monkeypatch.setattr(tasks, 'logic_start_equipment_reports', business)
    ev = {'bucket': original['bucket'], 'key': original['source_key']}
    assert isinstance(task.apply(args=[ev]).result, TerminalRecorded)
    business.assert_not_called()
    key = 'outbox/' + original['event_id'] + '.json'
    path = chat_delivery.path_for(cfg, key)
    if state == 'CONFIRMED':
        assert path not in storage.objects
        return
    doc = chat_delivery.verify(storage.objects[path][0], original['event_id'], stop.settings)
    assert doc['text'] == original['message_text'] and doc['chat_id'] == CHAT
    transport = MagicMock()
    transport.find.return_value = None
    if state == 'POST_STARTED':
        storage.tags['input-bucket', key]['max_status'] = 'pending'
    with pytest.raises(MaxRetryLater):
        chat_delivery.send_one(cfg, key, storage=storage, transport_factory=lambda r: transport)
    assert transport.post.call_count == (1 if state == 'READY' else 0)
    transport.find.return_value = MID
    assert chat_delivery.send_one(cfg, key, storage=storage, transport_factory=lambda r: transport) == 'CONFIRMED'
    assert storage.tags['input-bucket', key]['max_mid'] == MID


def test_old_unfinished_or_inconsistent_snapshot_fails_before_mutation(case):
    cfg, storage, stop, data = case
    row = old_record(storage, 'READY')
    for rows in ([row, row], [dict(row, delivery_state='ROUTE_HELD')],
                 [dict(row, source_key='equipment-reports/other.json')],
                 [dict(row, delivery_state='CONFIRMED')]):
        with pytest.raises(ValueError):
            plan_for(cfg, rows)
    with pytest.raises(ValueError):
        plan_for(cfg, [row], count=2)
    with pytest.raises(ValueError):
        plan_for(cfg, [row], digest='bad')
    expired = plan_for(cfg, [dict(row, created_at=time.time() - chat_delivery.TTL - 5)])
    assert expired[0][1:] == ('expired_manual', None)
    chat_migration.transfer(expired, cfg, stop.settings, storage)
    assert not any('/outbox/' in p for p in storage.objects)


@pytest.mark.parametrize('folder,logic,category', [
    ('equipment-reports', 'logic_start_equipment_reports', 'invalid_report'),
    ('aggReceipts', 'logic_update_agg', 'aggregation_rejected'),
    ('aggSetReceipts', 'logic_update_agg_set', 'aggregation_rejected'),
    ('cisInformationChangeReceipts', 'logic_update_cis_information_change', 'cis_rejected'),
])
def test_v2_actual_worker_without_ledger(case, router, monkeypatch, folder, logic, category):
    cfg, storage, stop, data = case
    tasks, task, _ = router
    key = folder + '/T-report.json'
    settings = dict(stop.settings, production_order_overrides={key:'T-report'})
    Path(cfg['terminal_feedback_config']).write_text(json.dumps(settings))
    tasks.config.update(cfg)
    storage.tags['internal-bucket', key] = {'other':'keep'}
    monkeypatch.setattr(chat_outbox, 'get_storage', lambda *a: storage)
    monkeypatch.setattr(tasks, 'report_completed', lambda *a: False)
    storage.read_text = MagicMock(return_value=json.dumps({'Article': 'A', 'PasportData': {'operator': 'Alice'}}))
    monkeypatch.setattr('xtrek.storage.get_storage', lambda *a: storage)
    storage.head_object = MagicMock(return_value={'LastModified':datetime.now(timezone.utc)})
    monkeypatch.setattr('boto3.client', lambda *a, **kw: storage)
    error = TerminalBusinessError()
    error.category = category
    business = MagicMock(side_effect=error)
    monkeypatch.setattr(tasks, logic, business)
    ev = dict(bucket='internal-bucket', key=key)
    for _ in range(2):
        assert isinstance(task.apply(args=[ev]).result, TerminalRecorded)
    business.assert_called_once()
    identity = event_identity('internal-bucket', key)
    tags = storage.tags['internal-bucket', key]
    assert tags['outbox'] == 'created:' + identity and tags['other'] == 'keep'
    doc = chat_delivery.verify(storage.objects['s3://input-bucket/outbox/' + identity + '.json'][0], identity)
    assert doc['category'] == category and doc['chat_id'] == CHAT and doc['article'] == 'A'
    assert len(storage.objects) == 2


def test_old_settings_never_fall_back_to_writing_v1(case, router, monkeypatch):
    cfg, storage, stop, data = case
    tasks, task, _ = router
    tasks.config.update(cfg)
    Path(cfg['terminal_feedback_config']).write_text(json.dumps(dict(version=1, enabled=True)))
    business = MagicMock()
    monkeypatch.setattr(tasks, 'logic_start_equipment_reports', business)
    monkeypatch.setattr(task, 'retry', MagicMock(side_effect=Retry()))
    assert task.apply(args=[dict(bucket='internal-bucket', key='equipment-reports/r.json')]).state == 'RETRY'
    business.assert_not_called()
    assert not storage.objects
