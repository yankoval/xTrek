import json
import pytest
from unittest.mock import MagicMock, patch
from pathlib import Path
from xtrek.create_emission_task_sample import create_aggregation_report, create_aggregation_set_report
from xtrek.operation_state import ReconciliationRequired

@pytest.fixture
def mock_config():
    return {
        's3_config': None,
        'equipment-tasks': '/tmp/equipment-tasks',
        'equipment-reports': '/tmp/equipment-reports',
        'agg-tasks': '/tmp/agg-tasks',
    }

def test_create_aggregation_report_success(mock_config):
    task_uuid = "task-123"
    report_uuid = "report-456"
    gtin = "04640286999894"
    inn = "7733154124"

    task_data = {
        "id": report_uuid,
        "gtin": gtin,
        "palletNumbers": ["046070517921585754"],
    }

    report_data = {
        "id": report_uuid,
        "readyBox": [
            {
                "boxNumber": "046070517911326848",
                "productNumbersFull": [
                    "0104680038240782215pQsAW\u001d930may",
                    "0104680038240782215QNTeB\u001d931IFR"
                ]
            }
        ]
    }

    with patch('xtrek.create_emission_task_sample.load_config', return_value=mock_config), \
         patch('xtrek.create_emission_task_sample.get_storage') as mock_get_storage, \
         patch('xtrek.create_emission_task_sample.get_inn_by_gtin', return_value=inn):

        mock_storage_tasks = MagicMock()
        mock_storage_reports = MagicMock()
        mock_storage_agg = MagicMock()

        def side_effect_get_storage(path, s3_config):
            if path == mock_config['equipment-tasks']:
                return mock_storage_tasks
            if path == mock_config['equipment-reports']:
                return mock_storage_reports
            if path == mock_config['agg-tasks']:
                return mock_storage_agg
            return MagicMock()

        mock_get_storage.side_effect = side_effect_get_storage

        # Mock task storage
        mock_storage_tasks.exists.return_value = True
        mock_storage_tasks.read_text.return_value = json.dumps(task_data)

        # Mock report storage
        mock_storage_reports.exists.return_value = True
        mock_storage_reports.read_text.return_value = json.dumps(report_data)

        # Mock agg storage
        uploaded_content = None
        def mock_upload(local_path, remote_path):
            nonlocal uploaded_content
            with open(local_path, 'r') as f:
                uploaded_content = json.load(f)
        mock_storage_agg.upload.side_effect = mock_upload

        result = create_aggregation_report(task_uuid)

        assert result == task_uuid

        # Verify upload was called with correct data
        assert mock_storage_agg.upload.called
        assert uploaded_content is not None
        assert uploaded_content['participantId'] == inn
        assert len(uploaded_content['aggregationUnits']) == 2
        assert all(unit['unitSerialNumberType'] == 'BOX' for unit in uploaded_content['aggregationUnits'])
        unit = uploaded_content['aggregationUnits'][0]
        assert unit['unitSerialNumber'] == "00046070517911326848" # 20 digits
        assert unit['sntins'][0] == "0104680038240782215pQsAW" # Clean code
        assert unit['sntins'][1] == "0104680038240782215QNTeB" # Clean code
        pallet = uploaded_content['aggregationUnits'][1]
        assert pallet['unitSerialNumber'] == "00046070517921585754"
        assert pallet['sntins'] == ["00046070517911326848"]


def test_create_aggregation_report_rejects_unassigned_v2_pallet(mock_config):
    task_uuid = "task-v2"
    report_uuid = "report-v2"
    task_data = {
        "id": report_uuid,
        "gtin": "04640286999894",
        "palletNumbers": ["046070517921585754"],
    }
    report_data = {
        "schemaVersion": 2,
        "id": report_uuid,
        "readyPallet": [
            {
                "palletNumber": "046070517921585761",
                "palletAggregate": True,
                "readyBox": [
                    {
                        "boxNumber": "046070517911326848",
                        "boxAgregate": True,
                        "productNumbersFull": [
                            "0104680038240782215pQsAW\u001d930may",
                        ],
                    }
                ],
            }
        ],
    }

    with patch(
        'xtrek.create_emission_task_sample.load_config',
        return_value=mock_config,
    ), patch(
        'xtrek.create_emission_task_sample.get_storage'
    ) as mock_get_storage, patch(
        'xtrek.create_emission_task_sample.get_inn_by_gtin',
        return_value="7733154124",
    ):
        mock_storage_tasks = MagicMock()
        mock_storage_reports = MagicMock()
        mock_storage_agg = MagicMock()

        def side_effect_get_storage(path, s3_config):
            if path == mock_config['equipment-tasks']:
                return mock_storage_tasks
            if path == mock_config['equipment-reports']:
                return mock_storage_reports
            if path == mock_config['agg-tasks']:
                return mock_storage_agg
            return MagicMock()

        mock_get_storage.side_effect = side_effect_get_storage
        mock_storage_tasks.exists.return_value = True
        mock_storage_tasks.read_text.return_value = json.dumps(task_data)
        mock_storage_reports.exists.return_value = True
        mock_storage_reports.read_text.return_value = json.dumps(report_data)

        assert create_aggregation_report(task_uuid) is None
        mock_storage_agg.upload.assert_not_called()


def test_create_aggregation_report_rejects_report_version_mismatch(mock_config):
    task_uuid = "task-version-mismatch"
    report_uuid = "report-version-mismatch"
    task_data = {
        "id": report_uuid,
        "gtin": "04640286999894",
        "reportSchemaVersion": 1,
        "palletNumbers": ["046070517921585754"],
    }
    report_data = {
        "schemaVersion": 2,
        "id": report_uuid,
        "readyPallet": [
            {
                "palletNumber": "046070517921585754",
                "palletAggregate": True,
                "readyBox": [
                    {
                        "boxNumber": "046070517911326848",
                        "boxAgregate": True,
                        "productNumbersFull": [
                            "0104680038240782215pQsAW\u001d930may",
                        ],
                    }
                ],
            }
        ],
    }

    with patch(
        'xtrek.create_emission_task_sample.load_config',
        return_value=mock_config,
    ), patch(
        'xtrek.create_emission_task_sample.get_storage'
    ) as mock_get_storage, patch(
        'xtrek.create_emission_task_sample.get_inn_by_gtin',
        return_value="7733154124",
    ):
        mock_storage_tasks = MagicMock()
        mock_storage_reports = MagicMock()
        mock_storage_agg = MagicMock()

        def side_effect_get_storage(path, s3_config):
            if path == mock_config['equipment-tasks']:
                return mock_storage_tasks
            if path == mock_config['equipment-reports']:
                return mock_storage_reports
            if path == mock_config['agg-tasks']:
                return mock_storage_agg
            return MagicMock()

        mock_get_storage.side_effect = side_effect_get_storage
        mock_storage_tasks.exists.return_value = True
        mock_storage_tasks.read_text.return_value = json.dumps(task_data)
        mock_storage_reports.exists.return_value = True
        mock_storage_reports.read_text.return_value = json.dumps(report_data)

        assert create_aggregation_report(task_uuid) is None
        mock_storage_agg.upload.assert_not_called()


def test_create_aggregation_report_no_report(mock_config):
    task_uuid = "task-123"
    task_data = {"id": "report-456", "gtin": "123"}

    with patch('xtrek.create_emission_task_sample.load_config', return_value=mock_config), \
         patch('xtrek.create_emission_task_sample.get_storage') as mock_get_storage:

        mock_storage = MagicMock()
        mock_get_storage.return_value = mock_storage

        mock_storage.exists.side_effect = lambda path: task_uuid in path # Only task exists
        mock_storage.read_text.return_value = json.dumps(task_data)

        result = create_aggregation_report(task_uuid)
        assert result is None


def test_set_aggregation_builds_product_set_rows_without_crypto_tails(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    source = tmp_path / 'equipmentSetReports'
    target = tmp_path / 'aggSetTasks'
    source.mkdir()
    target.mkdir()
    set_code = '010464028699989421SET01'
    component = '010468003824078221UNIT01'
    report = {'id': 'set-01', 'readyBox': [
        {'boxNumber': set_code + '\x1d93XXX', 'productNumbersFull': [component + '\x1d91ABC', component + 'B']},
        {'boxNumber': set_code[:-1] + '2', 'productNumbersFull': [component + 'C']},
    ]}
    (source / 'set-01.json').write_text(json.dumps(report))
    config = {'equipment_set_reports': str(source), 'agg_set_tasks': str(target)}
    with patch('xtrek.create_emission_task_sample.load_config', return_value=config):
        assert create_aggregation_set_report('set-01', 'chemistry', '9718180660') == 'set-01'

    assert json.loads((target / 'set-01.json').read_text()) == {
        'participantId': '9718180660',
        'productionOrderId': 'set-01',
        'productGroup': 'chemistry',
        'aggregationUnits': [
            {'unitSerialNumber': set_code, 'sntins': [component, component + 'B'],
             'aggregationType': 'AGGREGATION', 'unitSerialNumberType': 'PRODUCT_SET'},
            {'unitSerialNumber': set_code[:-1] + '2', 'sntins': [component + 'C'],
             'aggregationType': 'AGGREGATION', 'unitSerialNumberType': 'PRODUCT_SET'},
        ],
    }


def test_invalid_product_set_stops_before_publishing(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    source = tmp_path / 'equipmentSetReports'
    source.mkdir()
    target = tmp_path / 'aggSetTasks'
    report = {'id': 'set-01', 'readyBox': [
        {'boxNumber': '010464028699989421SET01', 'productNumbersFull': []},
    ]}
    (source / 'set-01.json').write_text(json.dumps(report))
    config = {'equipment_set_reports': str(source), 'agg_set_tasks': str(target)}
    with patch('xtrek.create_emission_task_sample.load_config', return_value=config):
        with pytest.raises(ReconciliationRequired, match='non-empty sntins'):
            create_aggregation_set_report('set-01', 'chemistry', '9718180660')
    assert not (target / 'set-01.json').exists()


@pytest.fixture
def set_order(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    config = {name: str(tmp_path / name) for name in (
        'production_orders_path', 'equipment_set_reports', 'agg_set_tasks',
        'equipment-tasks', 'equipment-reports', 'agg-tasks',
    )}
    for folder in config.values():
        Path(folder).mkdir()
    monkeypatch.setattr('xtrek.create_emission_task_sample.load_config', lambda _: config)
    task = 'T-1760-274c'
    gtin = '04620016243336'
    set_code = '01' + gtin + '21SET01'
    (tmp_path / 'equipment_set_reports' / (task + '.json')).write_text(json.dumps({
        'id': task, 'readyBox': [{'boxNumber': set_code, 'productNumbersFull': [
            '010468003824078221UNIT01', '010468003824078221UNIT02',
        ]}],
    }))
    return task, tmp_path / 'production_orders_path' / (task + '.json')


@pytest.mark.parametrize('fields, expected', [
    ({'PasportData': {'Manufacturer_inn': '7733154124'}}, '7733154124'),
    ({'Manufacturer_inn': ' 123456789012 '}, '123456789012'),
])
def test_set_and_transport_use_order_participant(set_order, tmp_path, fields, expected):
    task, order = set_order
    order.write_text(json.dumps({'GtinType': 'SET', **fields}))
    (tmp_path / 'equipment-tasks' / order.name).write_text(json.dumps({
        'id': task, 'gtin': '04620016243336', 'palletNumbers': ['046070517921585754'],
    }))
    (tmp_path / 'equipment-reports' / order.name).write_text(json.dumps({
        'id': task, 'readyBox': [{'boxNumber': '046070517911326848',
                                  'productNumbersFull': ['010462001624333621SET01']}],
    }))
    with patch('xtrek.create_emission_task_sample.TokenProcessor') as tokens, \
         patch('xtrek.create_emission_task_sample.get_product_info_robust',
               return_value={'owner_inn': '5036141501'}) as catalog, \
         patch('xtrek.create_emission_task_sample.get_inn_by_gtin', return_value='5036141501') as gs1:
        assert create_aggregation_set_report(task, 'chemistry') == task
        assert create_aggregation_report(task) == task
        tokens.assert_not_called()
        catalog.assert_not_called()
        gs1.assert_not_called()
    for folder in ('agg_set_tasks', 'agg-tasks'):
        assert json.loads((tmp_path / folder / order.name).read_text())['participantId'] == expected


@pytest.mark.parametrize('fields, override', [
    (None, None),
    ({}, None),
    ({'Manufacturer_inn': '123'}, None),
    ({'GtinType': 'UNIT', 'Manufacturer_inn': '7733154124'}, None),
    ({'Manufacturer_inn': '7733154124', 'PasportData': {'Manufacturer_inn': '5036141501'}}, None),
    ({'PasportData': {'Manufacturer_inn': '7733154124'}}, '5036141501'),
])
def test_set_requires_unambiguous_participant_before_publication(set_order, tmp_path, fields, override):
    task, order = set_order
    if fields is not None:
        order.write_text(json.dumps({'GtinType': 'SET', **fields}))
    with pytest.raises(ReconciliationRequired):
        create_aggregation_set_report(task, 'chemistry', override)
    assert not (tmp_path / 'agg_set_tasks' / order.name).exists()
