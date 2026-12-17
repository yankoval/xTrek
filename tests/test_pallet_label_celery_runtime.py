from datetime import datetime, timezone
from pathlib import Path
import pytest
from xtrek.pallet_label_celery_runtime import SnapshotStorage, read_snapshot, validate_source, deliver_pallet_report

UID = '079e8478-6667-4e8d-a3be-179a9de423eb'
RID = 'T-test-' + UID


def settings():
    return {'backlog_report_ids': [], 'backlog_source_uuids': [UID], 'source_cutoff_utc': '2026-10-11T13:43:46+00:00', 'allowed_inns': ['7733154124']}


def source(quantity=5):
    return {'Quantity': quantity, 'PasportData': {'Manufacturer_inn': '7733154124'}}


def test_disabled_route_has_no_network(monkeypatch):
    monkeypatch.delenv('XTREK_PALLET_DELIVERY_CONFIG', raising=False)
    assert deliver_pallet_report(report_key='equipment-reports/x.json', runtime_config={}) == {'state': 'DISABLED'}


def test_exact_backlog_source_allowed():
    validate_source(RID, source(), {'LastModified': datetime(2020, 1, 1, tzinfo=timezone.utc)}, settings())


@pytest.mark.parametrize('quantity', ['', 0, None])
def test_report_delivery_does_not_depend_on_order_quantity(quantity):
    validate_source(RID, source(quantity), {}, settings())


def test_protected_uuid_never_delivered():
    with pytest.raises(ValueError, match='Protected'):
        validate_source('T-623c20fa-f90c-4478-aeae-9c6635cedc9f', source(), {}, settings())


def test_old_source_outside_backlog_is_held():
    s=settings();s['backlog_source_uuids']=[]
    with pytest.raises(ValueError, match='Historical'):
        validate_source(RID, source(), {'LastModified': datetime(2020, 1, 1, tzinfo=timezone.utc)}, s)


def test_fresh_source_allowed():
    s=settings();s['backlog_source_uuids']=[]
    validate_source(RID, source(), {'LastModified': datetime(2026, 10, 11, 14, tzinfo=timezone.utc)}, s)


def test_unconfigured_inn_held():
    x=source();x['PasportData']['Manufacturer_inn']='unknown'
    with pytest.raises(ValueError, match='INN'):
        validate_source(RID, x, {}, settings())


def test_snapshot_read_uses_etag():
    import io
    class Client:
        def head_object(self, **kw):return {'ETag': 'exact'}
        def get_object(self, **kw):
            assert kw['IfMatch']=='exact'
            return {'Body':io.BytesIO(b'{"id":"exact"}')}
    assert read_snapshot(Client(), 'bucket', 'key')[0]['id']=='exact'


def test_snapshot_storage_has_only_frozen_join():
    x=SnapshotStorage({'a':{'id':'a'}})
    assert x.exists('a') and not x.exists('b')
    assert '"a"' in x.read_text('a')


def test_snapshot_network_failure_defers_before_post():
    from unittest.mock import Mock
    from xtrek.max_retry import MaxRetryLater
    client = Mock()
    client.head_object.side_effect = TimeoutError()
    with pytest.raises(MaxRetryLater):
        read_snapshot(client, "tasks", "Задания/test.json")


@pytest.mark.parametrize("operator,expected", [
    (None, "-72448994566325"), ("unknown", "-72448994566325"),
    ("A", "-82515704780179"), ("B", "-72337156083728"),
])
def test_pallet_route_uses_task_time_and_original_order(monkeypatch, tmp_path, operator, expected):
    import io
    import json
    from unittest.mock import Mock
    import xtrek.pallet_label_celery_runtime as runtime
    from xtrek.pallet_label_max_notifier import LabelMessage, DeliveryLedger

    monkeypatch.setenv("XTREK_MAX_ROUTING_FROM_UTC", "2026-12-01T00:00:00Z")
    cfg = dict(settings(), enabled=True, chat_id=runtime.LEGACY_CHAT, bot_user_id="259171708",
               task_bucket="tasks", report_bucket="reports", max_environment_file=str(tmp_path/"max.env"),
               ledger_path=str(tmp_path/"ledger"), png_root=str(tmp_path/"png"), history_start_ms=0,
               previously_delivered_report_ids=[], backlog_source_uuids=[])
    (tmp_path/"max.env").write_text("MAX_CHAT_ID=-72448994566325\nMAX_BOT_TOKEN=test\nMAX_CA_FILE=ca\n")
    path = tmp_path/"cfg.json"
    path.write_text(json.dumps(cfg))
    ledger = DeliveryLedger.initialize(cfg["ledger_path"])
    data = source()
    if operator is not None:
        data["PasportData"]["operator"] = operator
    client = Mock()
    routes = {"default_chat": runtime.LEGACY_CHAT, "operators": {"A": "-82515704780179", "B": "-72337156083728"},
              "revisions": [{"from_utc": "2026-12-03T00:00:00Z", "default_chat": runtime.LEGACY_CHAT, "operators": {}}]}
    client.get_object.return_value = {"Body": io.BytesIO(json.dumps(routes).encode())}
    monkeypatch.setattr("boto3.client", lambda *a, **kw: client)
    def snapshot(client, bucket, key):
        day = 4 if bucket == "reports" else 2
        return (data if key.startswith("Задания/") else {"operator": "A"},
                {"LastModified": datetime(2026, 12, day, tzinfo=timezone.utc)})
    monkeypatch.setattr(runtime, "read_snapshot", snapshot)
    item = LabelMessage(RID, "346070517900000057", "pallet.png", "text", b"fixture", "hash")
    monkeypatch.setattr(runtime, "prepare_report_label_messages", lambda **kw: [item])
    notifier = Mock()
    notifier.return_value.deliver.return_value = {"state": "CONFIRMED"}
    monkeypatch.setattr(runtime, "MaxPalletLabelNotifier", notifier)
    def send():
        return deliver_pallet_report(report_key=f"equipment-reports/{RID}.json",
                                     runtime_config={"s3_config": {}}, delivery_config_path=str(path))
    assert send()["chat_id"] == expected
    assert notifier.call_args.kwargs["chat_id"] == expected
    notifier.return_value.deliver.assert_called_once_with(item)
    ledger.reserve(item, expected)
    ledger.set_state(item, expected, "CONFIRMED", "mid.test")
    assert send()["labels"][0]["state"] == "ALREADY_CONFIRMED_BY_LEDGER"
    client.get_object.assert_called_once()
    notifier.return_value.deliver.assert_called_once()


@pytest.mark.parametrize('existing_state,missing_cache', [(None, False), ('CONFIRMED', False), ('CONFIRMED', True), ('UPLOAD_PENDING', False), ('FILE_UPLOADED', False), ('FILE_UPLOADED', True), ('POST_UNCERTAIN', True), ('POSTED_UNCONFIRMED', True)])
def test_celery_delivery_calls_notifier_and_caches_png(tmp_path, monkeypatch, existing_state, missing_cache):
    import json
    import boto3
    import requests
    import xtrek.pallet_label_celery_runtime as runtime
    from xtrek.pallet_label_max_notifier import LabelMessage, DeliveryLedger
    cfg=settings();cfg.update(enabled=True, chat_id='-72448994566325', bot_user_id='259171708',
        task_bucket='tasks', report_bucket='reports', max_environment_file=str(tmp_path/'max.env'),
        ledger_path=str(tmp_path/'ledger.sqlite3'), png_root=str(tmp_path/'png'),history_start_ms=0,
        previously_delivered_report_ids=[])
    (tmp_path/'max.env').write_text('MAX_CHAT_ID=-72448994566325\nMAX_BOT_TOKEN=fixture\nMAX_CA_FILE=fixture.pem\n')
    (tmp_path/'config.json').write_text(json.dumps(cfg))
    DeliveryLedger.initialize(cfg['ledger_path'])
    monkeypatch.setattr(boto3,'client',lambda *a,**kw:object())
    monkeypatch.setattr(requests,'Session',lambda:type('Session',(),{})())
    monkeypatch.setattr(runtime,'read_snapshot',lambda client,bucket,key:(source() if key.startswith('Задания/') else {},{}))
    item=LabelMessage(RID,'346070517900000057','pallet_1_346070517900000057.png','fixture',b'\x89PNG\r\n\x1a\nfixture','source-hash')
    from dataclasses import replace
    ledger = DeliveryLedger(cfg['ledger_path'])
    original_item = item
    if existing_state:
        ledger.reserve(item, cfg['chat_id'])
        ledger.set_state(item, cfg['chat_id'], existing_state, 'old-mid')
        if not missing_cache:
            cached = tmp_path/'png'/RID/item.file_name
            cached.parent.mkdir(parents=True)
            cached.write_bytes(item.png_bytes)
        item = replace(item, png_bytes=b'\x89PNG\r\n\x1a\nnew renderer', text='new caption')
    monkeypatch.setattr(runtime,'prepare_report_label_messages',lambda **kw:[item])
    calls=[]
    class Notifier:
        def __init__(self,**kw):
            assert kw['chat_id']=='-72448994566325'
            assert kw['expected_bot_user_id']=='259171708'
        def _verify_bot(self):pass
        def _history(self):return []
        def deliver(self,label):
            if existing_state == 'POST_UNCERTAIN':
                raise runtime.DeliveryUncertain('Prior message POST is ambiguous; GET only, never auto-repeat')
            calls.append(label)
            return {'state':'CONFIRMED','message_id':'mid.fixture'}
    monkeypatch.setattr(runtime,'MaxPalletLabelNotifier',Notifier)
    def deliver():
        return runtime.deliver_pallet_report(report_key='equipment-reports/'+RID+'.json',runtime_config={'s3_config':{}},delivery_config_path=str(tmp_path/'config.json'))
    if missing_cache and existing_state not in {'CONFIRMED', 'POSTED_UNCONFIRMED'}:
        with pytest.raises(runtime.DeliveryUncertain, match='never auto-repeat' if existing_state == 'POST_UNCERTAIN' else 'Previous PNG unavailable'):
            deliver()
        assert not calls
        assert ledger.get(RID, item.sscc, cfg['chat_id'])['state'] == existing_state
        return
    out=deliver()
    assert out['state']=='DELIVERED'
    assert len(calls)==(0 if existing_state == 'CONFIRMED' else 1)
    if not missing_cache:
        assert (tmp_path/'png'/RID/item.file_name).read_bytes()==original_item.png_bytes
    if calls and existing_state != 'POSTED_UNCONFIRMED':
        assert calls[0].png_bytes == original_item.png_bytes
    if existing_state:
        assert out['labels'][0]['png_sha256'] == ledger.get(RID, item.sscc, cfg['chat_id'])['file_sha256']
