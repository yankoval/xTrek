"""Final and component receipts processed by workers sharing only persisted state."""
import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import MagicMock

import pytest

from parallel_flow_store import SharedStorage
from test_tasks_unit_set_flow import import_tasks
from xtrek import operation_state, utils
from xtrek.storage import S3Storage, save_report_progress


class WorkerStorage(SharedStorage):
    # Exercise the production S3 lock with a process-safe conditional object store.
    report_check_lock = S3Storage.report_check_lock


@pytest.fixture
def handlers(tmp_path, monkeypatch):
    tasks = import_tasks(monkeypatch)
    rid = 'T-test'
    cfg = {key: f's3://test/{key}' for key in (
        'equipment-reports', 'production_orders_path', 'utilisation_reports',
        'introduces', 'emission_receipts', 'operation_state_path')}
    path = cfg['equipment-reports'] + '/' + rid + '.json'
    store = WorkerStorage(tmp_path)
    for folder, name, data in (
        ('equipment-reports', rid, {'readyBox': [{'boxNumber': 'BOX', 'productNumbersFull': ['SET']}]}),
        ('production_orders_path', rid, {'GtinType': 'SET', 'Gtin': '00000000000001'}),
        ('utilisation_reports', rid, {'reportStatus': 'SUCCESS'}),
        ('emission_receipts', 'V-T-test-00000000000002', {'orderId': 'component'}),
        ('introduces', 'component', [{'status': 'CHECKED_OK'}]),
    ):
        store.write_text(f'{cfg[folder]}/{name}.json', json.dumps(data))
    store.set_tags(path, {'check': 'setReady', 'other': 'retained'})
    api, nk = MagicMock(), MagicMock()
    api.get_list_cis_info.return_value = [{'cisInfo': {'cis': 'SET', 'status': 'INTRODUCED'}}]
    nk.get_set_by_gtin.return_value = {'result': [{'set_gtins': [{'gtin': '2'}]}]}
    monkeypatch.setattr(tasks, 'config', cfg)
    monkeypatch.setattr(utils, '_ensure_resources', lambda *a, **kw: (path, api, nk, cfg))
    monkeypatch.setattr(utils, 'get_storage', lambda *a: WorkerStorage(tmp_path))
    monkeypatch.setattr(operation_state, 'get_storage', lambda *a: WorkerStorage(tmp_path))
    monkeypatch.setattr(tasks, 'update_aggregation_status', MagicMock(return_value={'status': 'CHECKED_OK'}))
    for name in ('create_equipment_set_report_from_report', 'sign_and_send_aggregation_set',
                 'sign_and_send_aggregation'):
        monkeypatch.setattr(tasks, name, MagicMock(side_effect=AssertionError('unexpected business submission')))
    return tasks, rid, path, store, nk


def test_late_component_receipt_keeps_confirmed_finished(handlers):
    tasks, rid, path, store, nk = handlers
    validating, resume = Event(), Event()
    def component_lookup(_):
        validating.set()
        assert resume.wait(5)
        return nk.get_set_by_gtin.return_value
    nk.get_set_by_gtin.side_effect = component_lookup

    with ThreadPoolExecutor(max_workers=1) as pool:
        component = pool.submit(tasks.trigger_set_aggregation_if_ready, rid)
        try:
            assert validating.wait(5)  # Component has already read setReady.
            assert 'confirmed check=finished' in tasks.logic_update_agg('test/aggReceipts/T-test.json')
            assert store.get_tags(path)['check'] == 'finished'
        finally:
            resume.set()
        assert 'already finished' in component.result(timeout=5)
    assert store.get_tags(path) == {'check': 'finished', 'other': 'retained'}


def test_overlapping_tag_writes_exclude_second_worker(handlers, monkeypatch):
    tasks, rid, path, store, _ = handlers
    store.set_tags(path, {'check': ''})
    writing, resume = Event(), Event()
    write = store.set_tags
    def slow_write(target, tags):
        writing.set()
        assert resume.wait(5)
        return write(target, tags)
    monkeypatch.setattr(store, 'set_tags', slow_write)
    receipt = 'test/aggReceipts/T-test.json'
    with ThreadPoolExecutor(max_workers=1) as pool:
        component = pool.submit(save_report_progress, store, path, 'setReady', tasks.config)
        try:
            assert writing.wait(5)  # Read complete, write deliberately in flight.
            with pytest.raises(utils.EquipmentReportResourceError):
                tasks.logic_update_agg(receipt)
        finally:
            resume.set()
        assert component.result(timeout=5) == 'setReady'
    assert 'confirmed check=finished' in tasks.logic_update_agg(receipt)
    assert store.get_tags(path)['check'] == 'finished'


def test_unpersisted_final_tag_retries_even_with_legacy_complete_guard(handlers, monkeypatch):
    tasks, rid, path, store, _ = handlers
    receipt = 'test/aggReceipts/T-test.json'
    guard = operation_state.OperationState(store, tasks.config['operation_state_path'],
                                           'route-logic_update_agg', receipt)
    guard.acquire()
    guard.finish('report checked and tagged')
    with monkeypatch.context() as patch:
        patch.setattr(WorkerStorage, 'set_tags', lambda *_: None)
        with pytest.raises(utils.EquipmentReportResourceError, match='not saved'):
            tasks.logic_update_agg(receipt)
    assert store.get_tags(path)['check'] == 'setReady'
    assert json.loads(store.read_lock_object(guard.path)[0])['phase'] == 'ready'
    assert 'confirmed check=finished' in tasks.logic_update_agg(receipt)
    assert store.get_tags(path)['check'] == 'finished'
    assert json.loads(store.read_lock_object(guard.path)[0])['phase'] == 'complete'
