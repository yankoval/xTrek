import importlib
import json
import sys
import types
from unittest.mock import MagicMock, patch

import pytest
import celery as real_celery_module
import celery.signals as real_celery_signals
from celery import Celery as RealCelery


class _EagerResult:
    def __init__(self, value=None, error=None):
        self.result = value if error is None else error
        self._successful = error is None

    def successful(self):
        return self._successful


class _EagerTask:
    def __init__(self, func, bind=False):
        self._func = func
        self._bind = bind

    def __call__(self, *args, **kwargs):
        if self._bind:
            return self._func(types.SimpleNamespace(), *args, **kwargs)
        return self._func(*args, **kwargs)

    def apply(self, args=None, kwargs=None):
        try:
            return _EagerResult(self(*(args or ()), **(kwargs or {})))
        except Exception as exc:
            return _EagerResult(error=exc)


class _FakeCelery:
    def __init__(self, *args, **kwargs):
        self.conf = types.SimpleNamespace(update=lambda **kw: None)

    def task(self, *args, **kwargs):
        def decorator(func):
            return _EagerTask(func, bind=kwargs.get("bind", False))

        return decorator


class _FakeSignal:
    def connect(self, func):
        return func


def import_tasks(monkeypatch, module_name="tasks", celery_class=_FakeCelery):
    monkeypatch.setenv("YMQ_ACCESS_KEY", "test-access")
    monkeypatch.setenv("YMQ_SECRET_KEY", "test-secret")
    monkeypatch.setenv("YMQ_QUEUE_URL", "https://example.test/queue")
    sys.modules.pop("tasks", None)
    sys.modules.pop("xtrek.tasks", None)
    # The compatibility entry point also imports the attribute cached on xtrek.
    monkeypatch.delattr("xtrek.tasks", raising=False)
    monkeypatch.setitem(sys.modules, "celery", real_celery_module if celery_class is RealCelery
                        else types.SimpleNamespace(Celery=celery_class))
    monkeypatch.setitem(
        sys.modules,
        "celery.signals",
        real_celery_signals if celery_class is RealCelery else
        types.SimpleNamespace(task_prerun=_FakeSignal(), task_postrun=_FakeSignal(),
                              worker_ready=_FakeSignal()),
    )
    config = {
        "input_bucket": "input-bucket",
        "internal_bucket": "internal-bucket",
        "product_group": "chemistry",
        "contact_person": "scan",
        "sign": "/tmp/sign",
    }
    with patch("xtrek.config_loader.load_config", return_value=config):
        return importlib.import_module(module_name)


def test_tasks_module_is_available_from_package_and_legacy_entrypoint(monkeypatch):
    legacy_tasks = import_tasks(monkeypatch, "tasks")
    package_tasks = importlib.import_module("xtrek.tasks")

    assert legacy_tasks is package_tasks


@pytest.mark.parametrize("outcome", ["CHECKED_OK", "CHECKED_NOT_OK", "manual_review"])
def test_cis_manifest_router_and_discovery(monkeypatch, outcome):
    from xtrek.s3_poller import configured_routes
    tasks = import_tasks(monkeypatch)
    tasks.config["event_key_prefix"] = "run/"
    key = "run/cisInformationChangeRequests/request-1.json"
    assert "run/cisInformationChangeRequests/" in configured_routes("input", "internal-bucket", "run/")["internal-bucket"]
    seq = MagicMock()
    seq.advance.return_value = outcome
    monkeypatch.setattr(tasks, "CisSequence", lambda config: seq)
    result = tasks.process_s3_event.apply(args=[{"bucket": "internal-bucket", "key": key}])
    seq.advance.assert_called_once_with("s3://internal-bucket/" + key)
    assert result.successful() == (outcome == "CHECKED_OK")
    if outcome == "CHECKED_NOT_OK":
        assert isinstance(result.result, tasks.CisInformationChangeRejected)
    elif outcome == "manual_review":
        assert isinstance(result.result, tasks.ReconciliationRequired)


def test_celery_queue_name_can_be_isolated_by_environment(monkeypatch):
    monkeypatch.setenv("YMQ_QUEUE_NAME", "queue_xtrek_aggregate_test")

    tasks = import_tasks(monkeypatch, "xtrek.tasks")

    assert tasks.REAL_QUEUE_NAME == "queue_xtrek_aggregate_test"


def test_celery_task_boundaries_clear_token_snapshot(monkeypatch):
    tasks = import_tasks(monkeypatch)
    clear = MagicMock()
    monkeypatch.setattr(tasks.TokenProcessor, "clear_command_snapshots", clear)

    tasks._start_token_snapshot()
    tasks._finish_token_snapshot()

    assert clear.call_count == 2


def test_process_s3_event_routes_equipment_report_through_celery(monkeypatch):
    tasks = import_tasks(monkeypatch)
    mock_logic = MagicMock(return_value="equipment report handled")
    monkeypatch.setattr(tasks, "logic_start_equipment_reports", mock_logic)

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "equipment-reports/T-UNIT.json",
    }])

    assert result.successful()
    mock_logic.assert_called_once_with("internal-bucket/equipment-reports/T-UNIT.json")


def test_local_prnsrv_function_is_a_configured_source_event_fanout(monkeypatch, capsys):
    tasks = import_tasks(monkeypatch)
    tasks.config['prnsrv_local_generator_enabled'] = True
    process_generator = MagicMock(return_value={'uuid': '11111111-1111-4111-8111-111111111111',
                                                'result': 'GENERATED'})
    monkeypatch.setitem(sys.modules, 'xtrek.prnsrv_local_runtime',
                        types.SimpleNamespace(process_local_prnsrv_s3_event=process_generator))
    order = MagicMock(return_value='Order created')
    monkeypatch.setattr(tasks, 'logic_create_order', order)
    source = {"Gtin": "04670404500000", "Quantity": "5", "PasportData": {}}
    source_storage = MagicMock()
    source_storage.read_text.return_value = json.dumps(source)
    monkeypatch.setattr(tasks, 'get_storage', MagicMock(return_value=source_storage))
    result = tasks.process_s3_event.apply(args=[{
        'bucket': 'input-bucket',
        'key': 'Задания/11111111-1111-4111-8111-111111111111.json',
    }])
    assert result.successful()
    process_generator.assert_called_once()
    order.assert_called_once_with('input-bucket/Задания/11111111-1111-4111-8111-111111111111.json', source_data=source)
    assert 'local PRNSRV: GENERATED' in capsys.readouterr().out


@pytest.mark.parametrize("quantity", [None, "", "   "])
def test_blank_quantity_routes_equipment_only_and_skips_prnsrv_and_emission(monkeypatch, quantity, capsys):
    tasks = import_tasks(monkeypatch)
    tasks.config['prnsrv_local_generator_enabled'] = True
    source = {"Gtin": "04670404500000", "PasportData": {}}
    if quantity is not None:
        source['Quantity'] = quantity
    source_storage = MagicMock()
    source_storage.read_text.return_value = json.dumps(source)
    monkeypatch.setattr(tasks, 'get_storage', MagicMock(return_value=source_storage))
    process_generator = MagicMock()
    monkeypatch.setitem(sys.modules, 'xtrek.prnsrv_local_runtime',
                        types.SimpleNamespace(process_local_prnsrv_s3_event=process_generator))
    monkeypatch.setattr(tasks, 'process_incoming_task', MagicMock(return_value='T-UNLIMITED'))
    monkeypatch.setattr(tasks, 'create_equipment_aggregation_task', MagicMock(return_value='T-UNLIMITED'))
    emission = MagicMock()
    monkeypatch.setattr(tasks, 'create_emission_task', emission)

    result = tasks.process_s3_event.apply(args=[{
        'bucket': 'input-bucket',
        'key': 'Задания/unlimited.json',
    }])

    assert result.successful()
    assert 'emission skipped' in capsys.readouterr().out
    process_generator.assert_not_called()
    emission.assert_not_called()


def test_unit_equipment_report_creates_utilisation_and_skips_virtual_tasks(monkeypatch):
    tasks = import_tasks(monkeypatch)
    monkeypatch.setattr(tasks, "check_aggregation_reports", MagicMock(return_value={"report": None}))
    create_util = MagicMock(return_value="T-UNIT")
    sign_util = MagicMock(return_value=True)
    create_virtual = MagicMock()
    monkeypatch.setattr(tasks, "create_utilisation_task_from_report", create_util)
    monkeypatch.setattr(tasks, "sign_and_send_utilisation", sign_util)
    monkeypatch.setattr(tasks, "create_virtual_tasks_from_equipment_report", create_virtual)
    monkeypatch.setattr(tasks, "get_production_order_data", MagicMock(return_value={"GtinType": "UNIT"}))

    tasks.logic_start_equipment_reports("internal-bucket/equipment-reports/T-UNIT.json")

    create_util.assert_called_once_with("T-UNIT", "chemistry")
    sign_util.assert_called_once_with("T-UNIT", "/tmp/sign", 120)
    create_virtual.assert_not_called()


def test_equipment_report_raises_when_utilisation_send_returns_error(monkeypatch):
    tasks = import_tasks(monkeypatch)
    monkeypatch.setattr(tasks, "check_aggregation_reports", MagicMock(return_value={"report": None}))
    monkeypatch.setattr(tasks, "create_utilisation_task_from_report", MagicMock(return_value="T-UNIT"))
    monkeypatch.setattr(tasks, "sign_and_send_utilisation", MagicMock(return_value={
        "error": "no healthy upstream",
        "status_code": 503,
    }))

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "equipment-reports/T-UNIT.json",
    }])

    assert not result.successful()
    assert "sign_and_send_utilisation failed for T-UNIT" in str(result.result)


def test_equipment_report_retries_when_precheck_returns_api_error(monkeypatch):
    tasks = import_tasks(monkeypatch)
    create_util = MagicMock()
    sign_util = MagicMock()
    monkeypatch.setattr(
        tasks,
        "check_aggregation_reports",
        MagicMock(return_value={
            "report": {"api_error": ["401 Client Error: Unauthorized"]}
        }),
    )
    monkeypatch.setattr(tasks, "create_utilisation_task_from_report", create_util)
    monkeypatch.setattr(tasks, "sign_and_send_utilisation", sign_util)

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "equipment-reports/T-UNIT.json",
    }])

    assert not result.successful()
    error = str(result.result)
    assert "equipment report precheck True API failure for T-UNIT" in error
    assert "HTTP 401 Unauthorized" in error
    assert (
        "retryable HTTP codes: 401, 408, 429, 500, 502, 503, 504"
        in error
    )
    create_util.assert_not_called()
    sign_util.assert_not_called()


def test_equipment_report_stops_without_retry_on_forbidden_precheck(monkeypatch):
    tasks = import_tasks(monkeypatch)
    create_util = MagicMock()
    sign_util = MagicMock()
    store = MagicMock()
    monkeypatch.setattr(tasks, 'get_storage', MagicMock(return_value=store))
    monkeypatch.setattr(
        tasks,
        "check_aggregation_reports",
        MagicMock(return_value={
            "s3://internal-bucket/equipment-reports/T-UNIT.json": {
                "api_error": ["403 Client Error: Forbidden"]
            }
        }),
    )
    monkeypatch.setattr(tasks, "create_utilisation_task_from_report", create_util)
    monkeypatch.setattr(tasks, "sign_and_send_utilisation", sign_util)

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "equipment-reports/T-UNIT.json",
    }])

    assert not result.successful()
    assert isinstance(result.result, tasks.TerminalBusinessError)
    store.set_tags.assert_called_once_with(
        "s3://internal-bucket/equipment-reports/T-UNIT.json",
        {'check': 'true-api-403-forbidden'},
    )
    create_util.assert_not_called()
    sign_util.assert_not_called()


def test_equipment_report_fails_business_validation_without_retry(monkeypatch):
    tasks = import_tasks(monkeypatch)
    store = MagicMock()
    monkeypatch.setattr(tasks, 'get_storage', MagicMock(return_value=store))
    create_util = MagicMock()
    sign_util = MagicMock()
    monkeypatch.setattr(
        tasks,
        "check_aggregation_reports",
        MagicMock(return_value={
            "report": {"wrongunitstatus": ["010... (Статус: INTRODUCED)"]}
        }),
    )
    monkeypatch.setattr(tasks, "create_utilisation_task_from_report", create_util)
    monkeypatch.setattr(tasks, "sign_and_send_utilisation", sign_util)

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "equipment-reports/T-UNIT.json",
    }])

    assert not result.successful()
    assert isinstance(result.result, tasks.TerminalBusinessError)
    create_util.assert_not_called()
    sign_util.assert_not_called()


def test_unit_utilisation_success_starts_introduce_from_report(monkeypatch):
    tasks = import_tasks(monkeypatch)
    status = tasks.UtilisationReportStatus(
        omsId="oms",
        reportId="report",
        reportStatus="SUCCESS",
    )
    create_intro = MagicMock(return_value="T-UNIT")
    sign_intro = MagicMock(return_value=True)
    monkeypatch.setattr(tasks, "update_utilisation_report_status", MagicMock(return_value=status))
    monkeypatch.setattr(tasks, "get_production_order_data", MagicMock(return_value={"GtinType": "UNIT"}))
    monkeypatch.setattr(tasks, "create_introduce_task_from_report", create_intro)
    monkeypatch.setattr(tasks, "sign_and_send_introduce", sign_intro)
    monkeypatch.setattr(tasks, "trigger_set_aggregation_if_ready", MagicMock())

    result = tasks.logic_utilisationReceipt("internal-bucket/utilisationReceipts/T-UNIT.json")

    assert "Introduction task for UNIT T-UNIT started successfully" in result
    create_intro.assert_called_once_with("T-UNIT", "chemistry")
    sign_intro.assert_called_once_with("T-UNIT", "chemistry", "/tmp/sign", 120)
    tasks.trigger_set_aggregation_if_ready.assert_not_called()


def test_unit_utilisation_raises_when_introduce_send_returns_error(monkeypatch):
    tasks = import_tasks(monkeypatch)
    status = tasks.UtilisationReportStatus(
        omsId="oms",
        reportId="report",
        reportStatus="SUCCESS",
    )
    monkeypatch.setattr(tasks, "update_utilisation_report_status", MagicMock(return_value=status))
    monkeypatch.setattr(tasks, "get_production_order_data", MagicMock(return_value={"GtinType": "UNIT"}))
    monkeypatch.setattr(tasks, "create_introduce_task_from_report", MagicMock(return_value="T-UNIT"))
    monkeypatch.setattr(tasks, "sign_and_send_introduce", MagicMock(return_value={
        "error": "no healthy upstream",
        "status_code": 503,
    }))

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "utilisationReceipts/T-UNIT.json",
    }])

    assert not result.successful()
    assert "sign_and_send_introduce failed for T-UNIT" in str(result.result)


def test_unit_checked_ok_introduce_starts_standard_aggregation(monkeypatch):
    tasks = import_tasks(monkeypatch)
    create_agg = MagicMock(return_value="T-UNIT")
    sign_agg = MagicMock(return_value=True)
    monkeypatch.setattr(tasks, "update_introduce_status", MagicMock(return_value=[{"status": "CHECKED_OK"}]))
    monkeypatch.setattr(tasks, "_find_production_order_id_by_suz_order_id", MagicMock(return_value="T-UNIT"))
    monkeypatch.setattr(tasks, "get_production_order_data", MagicMock(return_value={"GtinType": "UNIT"}))
    monkeypatch.setattr(tasks, "create_aggregation_report", create_agg)
    monkeypatch.setattr(tasks, "sign_and_send_aggregation", sign_agg)
    monkeypatch.setattr(tasks, "trigger_set_aggregation_if_ready", MagicMock())

    result = tasks.logic_update_introduce("internal-bucket/introduceReceipts/T-UNIT.json")

    assert "Standard aggregation for UNIT T-UNIT started successfully" in result
    create_agg.assert_called_once_with("T-UNIT")
    sign_agg.assert_called_once_with("T-UNIT", "chemistry", "/tmp/sign", 120)
    tasks.trigger_set_aggregation_if_ready.assert_not_called()


def test_unit_introduce_raises_when_aggregation_send_returns_error(monkeypatch):
    tasks = import_tasks(monkeypatch)
    monkeypatch.setattr(tasks, "update_introduce_status", MagicMock(return_value=[{"status": "CHECKED_OK"}]))
    monkeypatch.setattr(tasks, "_find_production_order_id_by_suz_order_id", MagicMock(return_value="T-UNIT"))
    monkeypatch.setattr(tasks, "get_production_order_data", MagicMock(return_value={"GtinType": "UNIT"}))
    monkeypatch.setattr(tasks, "create_aggregation_report", MagicMock(return_value="T-UNIT"))
    monkeypatch.setattr(tasks, "sign_and_send_aggregation", MagicMock(return_value={
        "error": "no healthy upstream",
        "status_code": 503,
    }))

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "introduceReceipts/T-UNIT.json",
    }])

    assert not result.successful()
    assert "sign_and_send_aggregation failed for T-UNIT" in str(result.result)


def test_unit_checked_ok_introduce_uses_status_production_order_id(monkeypatch):
    tasks = import_tasks(monkeypatch)
    create_agg = MagicMock(return_value="T-UNIT")
    sign_agg = MagicMock(return_value=True)
    find_prod = MagicMock(return_value=None)
    monkeypatch.setattr(tasks, "update_introduce_status", MagicMock(return_value=[{
        "status": "CHECKED_OK",
        "productionOrderId": "T-UNIT",
    }]))
    monkeypatch.setattr(tasks, "_find_production_order_id_by_suz_order_id", find_prod)
    monkeypatch.setattr(tasks, "get_production_order_data", MagicMock(return_value={"GtinType": "UNIT"}))
    monkeypatch.setattr(tasks, "create_aggregation_report", create_agg)
    monkeypatch.setattr(tasks, "sign_and_send_aggregation", sign_agg)

    result = tasks.logic_update_introduce("internal-bucket/introduceReceipts/T-UNIT.json")

    assert "Standard aggregation for UNIT T-UNIT started successfully" in result
    find_prod.assert_not_called()
    create_agg.assert_called_once_with("T-UNIT")
    sign_agg.assert_called_once_with("T-UNIT", "chemistry", "/tmp/sign", 120)


def test_set_equipment_report_still_creates_virtual_tasks(monkeypatch):
    tasks = import_tasks(monkeypatch)
    monkeypatch.setattr(tasks, "check_aggregation_reports", MagicMock(return_value={"report": None}))
    monkeypatch.setattr(tasks, "create_utilisation_task_from_report", MagicMock(return_value="T-SET"))
    monkeypatch.setattr(tasks, "sign_and_send_utilisation", MagicMock(return_value=True))
    create_virtual = MagicMock(return_value="created")
    monkeypatch.setattr(tasks, "create_virtual_tasks_from_equipment_report", create_virtual)
    monkeypatch.setattr(tasks, "get_production_order_data", MagicMock(return_value={"GtinType": "SET"}))

    tasks.logic_start_equipment_reports("internal-bucket/equipment-reports/T-SET.json")

    create_virtual.assert_called_once_with("T-SET")


def test_set_utilisation_success_still_checks_set_readiness(monkeypatch):
    tasks = import_tasks(monkeypatch)
    status = tasks.UtilisationReportStatus(
        omsId="oms",
        reportId="report",
        reportStatus="SUCCESS",
    )
    trigger_ready = MagicMock(return_value="Set T-SET not ready yet")
    monkeypatch.setattr(tasks, "update_utilisation_report_status", MagicMock(return_value=status))
    monkeypatch.setattr(tasks, "get_production_order_data", MagicMock(return_value={"GtinType": "SET"}))
    monkeypatch.setattr(tasks, "trigger_set_aggregation_if_ready", trigger_ready)
    monkeypatch.setattr(tasks, "create_introduce_task_from_report", MagicMock())
    monkeypatch.setattr(tasks, "sign_and_send_introduce", MagicMock())

    result = tasks.logic_utilisationReceipt("internal-bucket/utilisationReceipts/T-SET.json")

    assert "Utilization report for set T-SET is SUCCESS" in result
    trigger_ready.assert_called_once_with("T-SET")
    tasks.create_introduce_task_from_report.assert_not_called()
    tasks.sign_and_send_introduce.assert_not_called()


def test_process_s3_event_routes_all_aggregate_operation_stages(monkeypatch):
    tasks = import_tasks(monkeypatch)
    routes = {
        "equipment-reports-disaggregation/T-SSCC-1.json": (
            "logic_create_disaggregation",
            "internal-bucket/equipment-reports-disaggregation/T-SSCC-1.json",
        ),
        "disaggregationTasks/T-SSCC-1.json": (
            "logic_send_disaggregation",
            "internal-bucket/disaggregationTasks/T-SSCC-1.json",
        ),
        "disaggregationReceipts/T-SSCC-1.json": (
            "logic_update_disaggregation",
            "internal-bucket/disaggregationReceipts/T-SSCC-1.json",
        ),
        "equipment-reports-reaggregation-removing/T-SSCC-2.json": (
            "logic_create_reaggregation_removing",
            "internal-bucket/equipment-reports-reaggregation-removing/T-SSCC-2.json",
        ),
        "reaggregationTasks/T-SSCC-2.json": (
            "logic_send_reaggregation",
            "internal-bucket/reaggregationTasks/T-SSCC-2.json",
        ),
        "reaggregationReceipts/T-SSCC-2.json": (
            "logic_update_reaggregation",
            "internal-bucket/reaggregationReceipts/T-SSCC-2.json",
        ),
    }
    handlers = {
        name: MagicMock(return_value="handled")
        for name, _ in routes.values()
    }
    for name, handler in handlers.items():
        monkeypatch.setattr(tasks, name, handler)

    for key in routes:
        result = tasks.process_s3_event.apply(args=[{
            "bucket": "internal-bucket",
            "key": key,
        }])
        assert result.successful()

    for _, (handler_name, full_key) in routes.items():
        handlers[handler_name].assert_called_once_with(full_key)


def test_disaggregation_report_creates_task_with_report_task_id(monkeypatch):
    tasks = import_tasks(monkeypatch)
    report_path = (
        "s3://internal-bucket/"
        "equipment-reports-disaggregation/T-SSCC-uuid.json"
    )
    monkeypatch.setattr(
        tasks,
        "check_disaggregation_reports",
        MagicMock(return_value={report_path: None}),
    )
    create_task = MagicMock(return_value="T-SSCC-uuid")
    monkeypatch.setattr(tasks, "create_disaggregation_task_from_report", create_task)

    result = tasks.logic_create_disaggregation(report_path.removeprefix("s3://"))

    assert result == "Disaggregation task T-SSCC-uuid created"
    tasks.check_disaggregation_reports.assert_called_once_with(["T-SSCC-uuid"])
    create_task.assert_called_once_with(report_path, task_id="T-SSCC-uuid")


def test_reaggregation_report_creates_task_with_report_task_id(monkeypatch):
    tasks = import_tasks(monkeypatch)
    report_path = (
        "s3://internal-bucket/"
        "equipment-reports-reaggregation-removing/T-SSCC-uuid.json"
    )
    monkeypatch.setattr(
        tasks,
        "check_reaggregation_removing_reports",
        MagicMock(return_value={report_path: None}),
    )
    create_task = MagicMock(return_value="T-SSCC-uuid")
    monkeypatch.setattr(
        tasks,
        "create_reaggregation_removing_task_from_report",
        create_task,
    )

    result = tasks.logic_create_reaggregation_removing(
        report_path.removeprefix("s3://")
    )

    assert result == "Reaggregation REMOVING task T-SSCC-uuid created"
    tasks.check_reaggregation_removing_reports.assert_called_once_with(
        ["T-SSCC-uuid"]
    )
    create_task.assert_called_once_with(report_path, task_id="T-SSCC-uuid")


def test_aggregate_operation_precheck_api_error_retries_without_creating_task(
    monkeypatch,
):
    tasks = import_tasks(monkeypatch)
    report_path = (
        "s3://internal-bucket/"
        "equipment-reports-disaggregation/T-None-uuid.json"
    )
    monkeypatch.setattr(
        tasks,
        "check_disaggregation_reports",
        MagicMock(return_value={
            report_path: {"api_error": ["503 Service Unavailable"]},
        }),
    )
    create_task = MagicMock()
    monkeypatch.setattr(tasks, "create_disaggregation_task_from_report", create_task)

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "equipment-reports-disaggregation/T-None-uuid.json",
    }])

    assert not result.successful()
    assert "HTTP 503 Service Unavailable" in str(result.result)
    create_task.assert_not_called()


def test_aggregate_operation_business_error_stops_without_retry(monkeypatch):
    tasks = import_tasks(monkeypatch)
    report_path = (
        "s3://internal-bucket/"
        "equipment-reports-reaggregation-removing/T-SSCC-uuid.json"
    )
    monkeypatch.setattr(
        tasks,
        "check_reaggregation_removing_reports",
        MagicMock(return_value={
            report_path: {"wrongowner": ["00000123456789012345"]},
        }),
    )
    create_task = MagicMock()
    monkeypatch.setattr(
        tasks,
        "create_reaggregation_removing_task_from_report",
        create_task,
    )

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "equipment-reports-reaggregation-removing/T-SSCC-uuid.json",
    }])

    assert not result.successful()
    assert isinstance(result.result, tasks.TerminalBusinessError)
    create_task.assert_not_called()


def test_aggregate_operation_task_events_sign_and_send(monkeypatch):
    tasks = import_tasks(monkeypatch)
    send_disaggregation = MagicMock(return_value={"document_id": "doc-1"})
    send_reaggregation = MagicMock(return_value={"document_id": "doc-2"})
    monkeypatch.setattr(
        tasks,
        "sign_and_send_disaggregation",
        send_disaggregation,
    )
    monkeypatch.setattr(
        tasks,
        "sign_and_send_reaggregation",
        send_reaggregation,
    )

    tasks.logic_send_disaggregation(
        "internal-bucket/disaggregationTasks/T-SSCC-1.json"
    )
    tasks.logic_send_reaggregation(
        "internal-bucket/reaggregationTasks/T-SSCC-2.json"
    )

    send_disaggregation.assert_called_once_with(
        "T-SSCC-1",
        "chemistry",
        "/tmp/sign",
        120,
    )
    send_reaggregation.assert_called_once_with(
        "T-SSCC-2",
        "chemistry",
        "/tmp/sign",
        120,
    )


def test_disaggregation_checked_ok_runs_final_report_check(monkeypatch):
    tasks = import_tasks(monkeypatch)
    update_status = MagicMock(return_value={"status": "CHECKED_OK"})
    final_check = MagicMock(return_value={
        "finished": ["All aggregates are disaggregated"],
    })
    monkeypatch.setattr(tasks, "update_disaggregation_status", update_status)
    monkeypatch.setattr(tasks, "check_disaggregation_report", final_check)

    result = tasks.logic_update_disaggregation(
        "internal-bucket/disaggregationReceipts/T-SSCC-1.json"
    )

    assert result == "disaggregation T-SSCC-1 finished and report tagged"
    update_status.assert_called_once_with("T-SSCC-1", "chemistry")
    final_check.assert_called_once_with("T-SSCC-1", final=True)


def test_reaggregation_checked_ok_runs_final_report_check(monkeypatch):
    tasks = import_tasks(monkeypatch)
    update_status = MagicMock(return_value=[{"status": "CHECKED_OK"}])
    final_check = MagicMock(return_value={
        "finished": ["All requested codes are removed"],
    })
    monkeypatch.setattr(tasks, "update_reaggregation_status", update_status)
    monkeypatch.setattr(
        tasks,
        "check_reaggregation_removing_report",
        final_check,
    )

    result = tasks.logic_update_reaggregation(
        "internal-bucket/reaggregationReceipts/T-SSCC-2.json"
    )

    assert result == "reaggregation-removing T-SSCC-2 finished and report tagged"
    update_status.assert_called_once_with("T-SSCC-2", "chemistry")
    final_check.assert_called_once_with("T-SSCC-2")


@pytest.mark.parametrize("retained_composition", [False, True])
@pytest.mark.parametrize("child_type", ["SET", "BOX"])
def test_reaggregation_receipt_finishes_last_child_with_nested_requested_cis(
    monkeypatch, tmp_path, retained_composition, child_type,
):
    from xtrek import utils

    tasks = import_tasks(monkeypatch)
    task_id = "T-SSCC-last-set"
    aggregate = "00000123456789012345"
    child = "00000123456789012346" if child_type == "BOX" else "010460000000000021ABC"
    code_field = "kitu" if child_type == "BOX" else "uit_uitu"
    report = tmp_path / f"{task_id}.json"
    report.write_text(json.dumps({
        "participant_inn": "7701234567",
        "reaggregation_type": "REMOVING",
        "uitu": aggregate,
        "uit_uitu_list": [{code_field: child}],
    }))
    api = MagicMock()
    api.get_list_cis_info.return_value = [
        {"cisInfo": {"requestedCis": aggregate, "status": "DISAGGREGATION"}},
        {"cisInfo": {"cis": child, "status": "INTRODUCED", "packageType": child_type}},
    ]
    api.get_aggregated_cis_list.return_value = {aggregate: {child: []}} if retained_composition else {}
    monkeypatch.setattr(
        utils, "_ensure_aggregate_operation_api",
        lambda *args: (str(report), api, {}),
    )
    monkeypatch.setattr(tasks, "update_reaggregation_status", MagicMock(
        return_value={"status": "CHECKED_OK"},
    ))
    monkeypatch.setattr(tasks, "check_reaggregation_removing_report",
                        utils.check_reaggregation_removing_report)
    send = MagicMock()
    monkeypatch.setattr(tasks, "sign_and_send_reaggregation", send)

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": f"reaggregationReceipts/{task_id}.json",
    }])

    assert result.successful()
    assert json.loads(report.with_suffix(".json.tags").read_text()) == {"check": "finished"}
    send.assert_not_called()


def test_aggregate_operation_nonfinal_status_retries(monkeypatch):
    tasks = import_tasks(monkeypatch)
    final_check = MagicMock()
    monkeypatch.setattr(
        tasks,
        "update_disaggregation_status",
        MagicMock(return_value={"status": "IN_PROGRESS"}),
    )
    monkeypatch.setattr(tasks, "check_disaggregation_report", final_check)

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "disaggregationReceipts/T-SSCC-1.json",
    }])

    assert not result.successful()
    assert "status is IN_PROGRESS" in str(result.result)
    final_check.assert_not_called()


def test_aggregate_operation_waits_for_true_api_state_after_checked_ok(monkeypatch):
    tasks = import_tasks(monkeypatch)
    monkeypatch.setattr(
        tasks,
        "update_reaggregation_status",
        MagicMock(return_value={"status": "CHECKED_OK"}),
    )
    monkeypatch.setattr(
        tasks,
        "check_reaggregation_removing_report",
        MagicMock(return_value=None),
    )

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket",
        "key": "reaggregationReceipts/T-SSCC-2.json",
    }])

    assert not result.successful()
    assert "not reflected in the current aggregate state yet" in str(result.result)


def test_order_stops_before_emission_when_equipment_task_fails(monkeypatch):
    import pytest
    tasks = import_tasks(monkeypatch)
    monkeypatch.setattr(tasks, 'process_incoming_task', MagicMock(return_value='T-SSCC'))
    monkeypatch.setattr(tasks, 'create_equipment_aggregation_task', MagicMock(return_value=None))
    emission = MagicMock()
    monkeypatch.setattr(tasks, 'create_emission_task', emission)
    with pytest.raises(RuntimeError, match='create_equipment_aggregation_task failed'):
        tasks.logic_create_order('input-bucket/Задания/order.json')
    emission.assert_not_called()


def test_order_starts_emission_after_equipment_task_is_ready(monkeypatch):
    tasks = import_tasks(monkeypatch)
    monkeypatch.setattr(tasks, 'process_incoming_task', MagicMock(return_value='T-SSCC'))
    monkeypatch.setattr(tasks, 'create_equipment_aggregation_task', MagicMock(return_value='T-SSCC'))
    monkeypatch.setattr(tasks, 'get_production_order_data', MagicMock(return_value={'Quantity': '1'}))
    emission = MagicMock(return_value=True)
    monkeypatch.setattr(tasks, 'create_emission_task', emission)
    assert 'emission task started' in tasks.logic_create_order(
        'input-bucket/Задания/order.json', source_data={'Quantity': '1'}
    )
    emission.assert_called_once_with('T-SSCC', 'chemistry', 'scan')


def test_local_signer_is_shared_and_tested_only_on_worker_ready(monkeypatch):
    probe = MagicMock(return_value={'7701234567': False})
    monkeypatch.setattr('xtrek.sign.DocumentSigner.self_test', probe)
    tasks = import_tasks(monkeypatch)
    probe.assert_not_called()
    assert tasks._check_local_signing() == {'7701234567': False}
    probe.assert_called_once()
    for name in ('emission', 'utilisation', 'introduce', 'aggregation',
                 'aggregation_set', 'disaggregation', 'reaggregation',
                 'cis_information_change'):
        assert getattr(tasks, 'sign_and_send_' + name).keywords['document_signer'] is tasks.document_signer


@pytest.mark.parametrize("configured_prefix", ["isolated/run/", "/isolated/run", "isolated/run"])
@pytest.mark.parametrize("prefix,logic", [
    ("emissionOrders", "logic_sign_emission"),
    ("cisInformationChangeTasks", "logic_send_cis_information_change"),
    ("cisInformationChangeReceipts", "logic_update_cis_information_change"),
])
def test_isolated_event_prefix_routes_original_storage_key(monkeypatch, prefix, logic, configured_prefix):
    tasks = import_tasks(monkeypatch)
    monkeypatch.setitem(tasks.config, "event_key_prefix", configured_prefix)
    handler = MagicMock(return_value=True)
    monkeypatch.setattr(tasks, logic, handler)
    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket", "key": f"isolated/run/{prefix}/test.json",
    }])
    assert result.successful()
    handler.assert_called_once_with(f"internal-bucket/isolated/run/{prefix}/test.json")
    handler.reset_mock()
    for key in (f"{prefix}/test.json", f"isolated/run-other/{prefix}/test.json"):
        assert tasks.process_s3_event({
            "bucket": "internal-bucket", "key": key,
        }) == "Skipped: Outside configured prefix"
        handler.assert_not_called()


@pytest.mark.parametrize("prefix,logic", [
    ("cisInformationChangeTasks", "logic_send_cis_information_change"),
    ("cisInformationChangeReceipts", "logic_update_cis_information_change"),
])
def test_cis_change_routes_without_isolated_prefix(monkeypatch, prefix, logic):
    tasks = import_tasks(monkeypatch)
    handler = MagicMock(return_value=True)
    monkeypatch.setattr(tasks, logic, handler)
    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket", "key": f"{prefix}/test.json",
    }])
    assert result.successful()
    handler.assert_called_once_with(f"internal-bucket/{prefix}/test.json")


def test_cis_change_failed_send_does_not_ack_as_success(monkeypatch):
    tasks = import_tasks(monkeypatch)
    monkeypatch.setattr(
        tasks, "sign_and_send_cis_information_change", MagicMock(return_value={"error": "failed"}),
    )
    with pytest.raises(RuntimeError):
        tasks.logic_send_cis_information_change("internal-bucket/cisInformationChangeTasks/test.json")


@pytest.mark.parametrize("status", ["IN_PROGRESS", "CHECKED_NOT_OK", None])
def test_cis_change_non_success_status_is_not_accepted(monkeypatch, status):
    tasks = import_tasks(monkeypatch)
    monkeypatch.setattr(
        tasks, "update_cis_information_change_status", MagicMock(return_value=[{"status": status}]),
    )
    with pytest.raises(RuntimeError):
        tasks.logic_update_cis_information_change("internal-bucket/cisInformationChangeReceipts/test.json")


@pytest.mark.parametrize("result", [{"status": "CHECKED_OK"}, [{"status": "CHECKED_OK"}]])
def test_cis_change_success_stops_status_retries(monkeypatch, result):
    tasks = import_tasks(monkeypatch)
    update = MagicMock(return_value=result)
    monkeypatch.setattr(tasks, "update_cis_information_change_status", update)
    assert tasks.logic_update_cis_information_change(
        "internal-bucket/isolated/run/cisInformationChangeReceipts/test.json",
    ) == result
    update.assert_called_once_with("test", "chemistry")


@pytest.mark.parametrize("as_list", [False, True])
def test_cis_change_rejection_fails_without_autoretry_or_resend(monkeypatch, as_list):
    tasks = import_tasks(monkeypatch, celery_class=RealCelery)
    response = {"status": "CHECKED_NOT_OK", "number": "existing-document",
                "commonErrors": [{"errorCode": "ERROR_24", "cis": "private-code"}]}
    update = MagicMock(return_value=[response] if as_list else response)
    send = MagicMock()
    retry = MagicMock(side_effect=AssertionError("must not retry rejected document"))
    monkeypatch.setattr(tasks, "update_cis_information_change_status", update)
    monkeypatch.setattr(tasks, "sign_and_send_cis_information_change", send)
    monkeypatch.setattr(tasks.process_s3_event, "retry", retry)

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket", "key": "cisInformationChangeReceipts/test.json",
    }])

    assert not result.successful()
    assert isinstance(result.result, tasks.CisInformationChangeRejected)
    assert "CHECKED_NOT_OK" in str(result.result)
    assert "private-code" not in str(result.result)
    update.assert_called_once_with("test", "chemistry")
    retry.assert_not_called()
    send.assert_not_called()


@pytest.mark.parametrize("response", [
    {"status": "IN_PROGRESS"}, {"status": "UNKNOWN"}, {}, [], None,
    [{"status": "CHECKED_OK"}, {"status": "CHECKED_NOT_OK"}],
    [{"status": "CHECKED_NOT_OK"}, {"status": "CHECKED_OK"}],
    {"error": "upstream unavailable", "status_code": 503},
])
def test_cis_change_pending_or_ambiguous_response_keeps_autoretry(monkeypatch, response):
    tasks = import_tasks(monkeypatch, celery_class=RealCelery)
    update = MagicMock(return_value=response)
    send = MagicMock()
    retry = MagicMock(side_effect=RuntimeError("retry scheduled"))
    monkeypatch.setattr(tasks, "update_cis_information_change_status", update)
    monkeypatch.setattr(tasks, "sign_and_send_cis_information_change", send)
    monkeypatch.setattr(tasks.process_s3_event, "retry", retry)

    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket", "key": "cisInformationChangeReceipts/test.json",
    }])

    assert not result.successful()
    assert not isinstance(result.result, tasks.CisInformationChangeRejected)
    retry.assert_called_once()
    send.assert_not_called()


def test_cis_change_transport_failure_keeps_autoretry(monkeypatch):
    tasks = import_tasks(monkeypatch, celery_class=RealCelery)
    monkeypatch.setattr(tasks, "update_cis_information_change_status",
                        MagicMock(side_effect=ConnectionError("connection lost")))
    retry = MagicMock(side_effect=RuntimeError("retry scheduled"))
    monkeypatch.setattr(tasks.process_s3_event, "retry", retry)
    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket", "key": "cisInformationChangeReceipts/test.json",
    }])
    assert not result.successful()
    retry.assert_called_once()


@pytest.mark.parametrize("as_list", [False, True])
def test_cis_change_checked_ok_succeeds_in_real_celery(monkeypatch, as_list):
    tasks = import_tasks(monkeypatch, celery_class=RealCelery)
    response = {"status": "CHECKED_OK", "number": "existing-document"}
    monkeypatch.setattr(tasks, "update_cis_information_change_status",
                        MagicMock(return_value=[response] if as_list else response))
    retry = MagicMock(side_effect=AssertionError("must not retry successful document"))
    send = MagicMock()
    monkeypatch.setattr(tasks.process_s3_event, "retry", retry)
    monkeypatch.setattr(tasks, "sign_and_send_cis_information_change", send)
    result = tasks.process_s3_event.apply(args=[{
        "bucket": "internal-bucket", "key": "cisInformationChangeReceipts/test.json",
    }])
    assert result.successful()
    retry.assert_not_called()
    send.assert_not_called()


def test_terminal_task_failure_records_failure_not_success(monkeypatch):
    tasks = import_tasks(monkeypatch)
    record = MagicMock()
    monkeypatch.setattr(tasks, "_record_local_event_state", record)
    tasks._finish_token_snapshot(task_id="existing-event", state="FAILURE")
    record.assert_called_once_with("existing-event", "failed")


def test_direct_route_never_creates_equipment_or_emission(monkeypatch):
    tasks = import_tasks(monkeypatch)
    source = {'directMode': True, 'emissionDocumentId':'58835a34-2c28-4397-bb61-8151f9ac1723'}
    monkeypatch.setattr(tasks, 'process_incoming_task', lambda **_: 'T-direct-test')
    monkeypatch.setattr(tasks, 'get_production_order_data', lambda _: source)
    storage = MagicMock(); storage.read_text.return_value = '{"codes":[]}'
    monkeypatch.setattr(tasks, 'get_storage', lambda *_: storage)
    publish = MagicMock(return_value=source['emissionDocumentId'])
    monkeypatch.setattr(tasks, 'publish_direct_codes', publish)
    equipment = MagicMock(); emission = MagicMock()
    monkeypatch.setattr(tasks, 'create_equipment_aggregation_task', equipment)
    monkeypatch.setattr(tasks, 'create_emission_task', emission)
    tasks.logic_create_order('input-bucket/test/Задания/task.json', source)
    publish.assert_called_once()
    equipment.assert_not_called(); emission.assert_not_called()
    storage.exists.return_value = False
    with pytest.raises(RuntimeError, match='Waiting for emission'):
        tasks.logic_create_order('input-bucket/test/Задания/task.json', source)


def test_direct_codes_and_status_reuse_common_commands(monkeypatch):
    tasks = import_tasks(monkeypatch)
    monkeypatch.setattr(tasks, 'direct_context', lambda *_: ('T-direct-test', {'GtinType': 'UNIT'}))
    calls = {}
    for name in ('create_utilisation_task', 'sign_and_send_utilisation', 'create_introduce_task',
                 'sign_and_send_introduce', 'generate_prn_files', 'create_virtual_utilisation_task',
                 'create_aggregation_report', 'sign_and_send_aggregation'):
        calls[name] = MagicMock(return_value='ok'); monkeypatch.setattr(tasks, name, calls[name])
    tasks.logic_kodes('test/kodes/order.json')
    calls['create_utilisation_task'].assert_called_once_with('order', tasks.PRODUCT_GROUP, production_order_id='T-direct-test')
    calls['generate_prn_files'].assert_not_called()
    calls['create_virtual_utilisation_task'].assert_not_called()
    monkeypatch.setattr(tasks, 'update_utilisation_report_status', lambda _: tasks.UtilisationReportStatus(
        omsId='oms', reportId='report', reportStatus='SUCCESS', productionOrderId='T-direct-test'))
    tasks.logic_utilisationReceipt('test/utilisationReceipts/order.json')
    calls['create_introduce_task'].assert_called_once_with('order', tasks.PRODUCT_GROUP, production_order_id='T-direct-test')
    monkeypatch.setattr(tasks, 'update_introduce_status', lambda *_: {'status':'CHECKED_OK', 'productionOrderId':'T-direct-test'})
    tasks.config['production_orders_path'] = 's3://test/productionOrders'
    store = MagicMock()
    store.get_tags.side_effect = [{}, {'check': 'finished'}]
    monkeypatch.setattr(tasks, 'get_storage', lambda *_: store)
    assert 'completed' in tasks.logic_update_introduce('test/introduceReceipts/order.json')
    store.set_tags.assert_called_once_with('s3://test/productionOrders/T-direct-test.json', {'check': 'finished'})
    calls['create_aggregation_report'].assert_not_called(); calls['sign_and_send_aggregation'].assert_not_called()


def test_code_input_is_inert_and_preserves_test_prefix(monkeypatch):
    tasks = import_tasks(monkeypatch)
    tasks.config['event_key_prefix'] = 'isolated/'
    storage = MagicMock()
    storage.read_text.return_value = json.dumps({'codes':['010467040450000021ABC\x1d93XYZ']})
    factory = MagicMock(return_value=storage); monkeypatch.setattr(tasks, 'get_storage', factory)
    create = MagicMock(); monkeypatch.setattr(tasks, 'logic_create_order', create)
    result = tasks.process_s3_event.apply(args=[{'bucket':'input-bucket', 'key':'isolated/Задания/codes.json'}])
    assert result.successful()
    create.assert_not_called()
    storage.read_text.assert_called_once_with('s3://input-bucket/isolated/Задания/codes.json')
