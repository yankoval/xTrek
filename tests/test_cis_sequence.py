import base64
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from xtrek import create_emission_task_sample as workflow
from xtrek.cis_sequence import Sequence
from xtrek.operation_state import ReconciliationRequired
from xtrek.terminal_feedback import WorkflowPending


INN = "7701234567"
CODE = "010460000000000021AAA"


@pytest.fixture
def cfg(tmp_path):
    return {
        "cis-information-change-tasks": str(tmp_path / "cisInformationChangeTasks"),
        "cis-information-change-receipts": str(tmp_path / "receipts"),
        "cis-information-changes": str(tmp_path / "statuses"),
        "operation_state_path": str(tmp_path / "operations"),
        "s3_config": {},
    }


def plan(rid="request-1", report="T-report"):
    return {"version": 1, "requestId": rid, "reportId": report, "participantInn": INN,
            "documents": [[{"code": [CODE], "productionDate": "2025-08-01"}],
                          [{"code": [CODE], "expirationDate": "2029-08-01"}]]}


def tick(cfg, path):
    # No in-process state is shared between these deliveries.
    return Sequence(cfg).advance(path)


def pending(cfg, path):
    with pytest.raises(WorkflowPending):
        tick(cfg, path)


def artifact(cfg, kind, name):
    return Path(cfg[kind]) / f"{name}.json"


def record(cfg, task, status, **changes):
    doc = {"number": "doc-" + task, "type": "CIS_INFORMATION_CHANGE",
           "senderInn": INN, "status": status, **changes}
    for kind, body in [("cis-information-change-receipts",
                        {"taskId": task, "productGroup": "chemistry", "document_id": "doc-" + task}),
                       ("cis-information-changes", [doc])]:
        target = artifact(cfg, kind, task)
        target.parent.mkdir(exist_ok=True)
        target.write_text(json.dumps(body))


def test_restart_before_and_after_checked_ok_sends_each_document_once(cfg, tmp_path, monkeypatch):
    manifest = plan()
    seq = Sequence(cfg)
    path = seq.publish(manifest)
    first, second = "seq-request-1-1", "seq-request-1-2"
    second_file = artifact(cfg, "cis-information-change-tasks", second)
    monkeypatch.setattr(workflow, "load_config", lambda _: cfg)
    monkeypatch.setattr(workflow, "TokenProcessor", MagicMock())
    monkeypatch.setattr(workflow, "OrganizationManager", MagicMock())
    api = MagicMock()
    api.documents_create.side_effect = ["doc-" + first, "doc-" + second]
    monkeypatch.setattr(workflow, "HonestSignAPI", lambda **_: api)
    signer = MagicMock()
    signed = signer.prepare.return_value.__enter__.return_value
    signed.body_path, signed.signature = tmp_path / "body", "signature"

    def send(task):
        return workflow.sign_and_send_cis_information_change(
            task, "chemistry", str(tmp_path), 1, document_signer=signer)

    pending(cfg, path)
    assert send(first)["document_id"] == "doc-" + first
    pending(cfg, path)  # receipt alone is not confirmation
    record(cfg, first, "IN_PROGRESS")
    pending(cfg, path)
    assert not second_file.exists()
    assert send(first)["document_id"] == "doc-" + first  # duplicate Celery delivery
    assert api.documents_create.call_count == 1
    record(cfg, first, "CHECKED_OK")

    # Simulate SIGKILL just after the second task was durably created.
    original = seq.store.write_lock_object
    def crash(path, body, etag):
        result = original(path, body, etag)
        if path == str(second_file) and result:
            raise SystemExit("worker lost before acknowledgement")
        return result
    monkeypatch.setattr(seq.store, "write_lock_object", crash)
    with pytest.raises(SystemExit):
        seq.advance(path)
    previous_inode = second_file.stat().st_ino
    pending(cfg, path)
    assert second_file.stat().st_ino == previous_inode
    assert send(second)["document_id"] == "doc-" + second
    assert send(second)["document_id"] == "doc-" + second
    pending(cfg, path)
    record(cfg, second, "CHECKED_OK")
    assert tick(cfg, path) == tick(cfg, path) == "CHECKED_OK"
    assert seq.status(manifest["requestId"])["confirmed"] == ["doc-" + first, "doc-" + second]
    assert Sequence(cfg).publish(manifest) == path
    bodies = [json.loads(base64.b64decode(json.loads(call.args[0])["product_document"]))
              for call in api.documents_create.call_args_list]
    assert [body["codes"] for body in bodies] == manifest["documents"]
    assert [name for name, _, _ in api.method_calls] == ["documents_create"] * 2


def test_lost_post_response_does_not_repeat_post_or_release_next(cfg, tmp_path, monkeypatch):
    from test_tasks_unit_set_flow import import_tasks

    router = import_tasks(monkeypatch, "xtrek.tasks")
    monkeypatch.setattr(router, "config", cfg)
    monkeypatch.setattr(workflow, "load_config", lambda _: cfg)
    monkeypatch.setattr(workflow, "TokenProcessor", MagicMock())
    monkeypatch.setattr(workflow, "OrganizationManager", MagicMock())
    api = MagicMock()
    api.documents_create.side_effect = TimeoutError("no response after POST")
    monkeypatch.setattr(workflow, "HonestSignAPI", lambda **_: api)
    signer = MagicMock()
    signed = signer.prepare.return_value.__enter__.return_value
    signed.body_path, signed.signature = tmp_path / "body", "signature"
    monkeypatch.setattr(router, "sign_and_send_cis_information_change", lambda *args:
                        workflow.sign_and_send_cis_information_change(*args, document_signer=signer))
    path = Sequence(cfg).publish(plan())
    pending(cfg, path)
    first = "bucket/cisInformationChangeTasks/seq-request-1-1.json"
    with pytest.raises(TimeoutError):
        router.logic_send_cis_information_change(first)
    with pytest.raises(ReconciliationRequired):
        router.logic_send_cis_information_change(first)
    assert tick(cfg, path) == tick(cfg, path) == "manual_review"
    assert not artifact(cfg, "cis-information-change-tasks", "seq-request-1-2").exists()
    api.documents_create.assert_called_once()


def test_sender_rejects_out_of_order_event_before_signing(cfg, monkeypatch):
    from test_tasks_unit_set_flow import import_tasks

    router = import_tasks(monkeypatch, "xtrek.tasks")
    monkeypatch.setattr(router, "config", cfg)
    post = MagicMock(return_value={"document_id": "doc-seq-request-1-2"})
    monkeypatch.setattr(router, "sign_and_send_cis_information_change", post)
    path = Sequence(cfg).publish(plan())
    pending(cfg, path)
    early = "bucket/cisInformationChangeTasks/seq-request-1-2.json"
    with pytest.raises(WorkflowPending):
        router.logic_send_cis_information_change(early)
    post.assert_not_called()
    record(cfg, "seq-request-1-1", "CHECKED_OK")
    pending(cfg, path)
    router.logic_send_cis_information_change(early)
    record(cfg, "seq-request-1-2", "CHECKED_OK")
    assert tick(cfg, path) == "CHECKED_OK"
    router.logic_send_cis_information_change(early)
    post.assert_called_once()


@pytest.mark.parametrize(("status", "number", "outcome"), [
    ("CHECKED_NOT_OK", "doc-seq-request-1-1", "CHECKED_NOT_OK"),
    ("CHECKED_OK", "wrong-document", "manual_review"),
])
def test_unconfirmed_first_never_releases_second(cfg, status, number, outcome):
    path = Sequence(cfg).publish(plan())
    pending(cfg, path)
    record(cfg, "seq-request-1-1", status, number=number)
    assert tick(cfg, path) == tick(cfg, path) == outcome
    assert not artifact(cfg, "cis-information-change-tasks", "seq-request-1-2").exists()
    next_path = Sequence(cfg).publish(plan("next"))
    pending(cfg, next_path)
    assert artifact(cfg, "cis-information-change-tasks", "seq-next-1").exists() == (outcome != "manual_review")


def test_requests_on_one_report_serialize_other_reports_progress(cfg):
    seq = Sequence(cfg)
    first = plan()
    first["documents"].pop(0)  # expiration alone must not wait for an invented predecessor
    paths = [seq.publish(p) for p in (first, plan("next"), plan("other", "T-other"))]
    for path in paths:
        pending(cfg, path)
    assert not artifact(cfg, "cis-information-change-tasks", "seq-next-1").exists()
    assert artifact(cfg, "cis-information-change-tasks", "seq-other-1").exists()
    record(cfg, "seq-request-1-1", "CHECKED_OK")
    assert tick(cfg, paths[0]) == "CHECKED_OK"
    pending(cfg, paths[1])
    assert artifact(cfg, "cis-information-change-tasks", "seq-next-1").exists()


def test_reusing_request_id_cannot_publish_changed_plan(cfg):
    seq = Sequence(cfg)
    seq.publish(plan())
    changed = plan()
    changed["documents"].reverse()
    with pytest.raises(ReconciliationRequired):
        seq.publish(changed)


def test_bot_cyrillic_report_identifier_is_not_a_storage_path(cfg):
    p = plan(report="T-Партия-" + "А" * 170)
    seq = Sequence(cfg)
    pending(cfg, seq.publish(p))
    assert seq.status(p["requestId"])["reportId"] == p["reportId"]


def test_racing_redeliveries_cannot_skip_a_step_or_complete_early(cfg):
    p = plan()
    path = Sequence(cfg).publish(p)
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda _: pending(cfg, path), range(8)))
        assert not artifact(cfg, "cis-information-change-tasks", "seq-request-1-2").exists()
        record(cfg, "seq-request-1-1", "CHECKED_OK")
        list(pool.map(lambda _: pending(cfg, path), range(8)))
        assert Sequence(cfg).status(p["requestId"])["confirmed"] == ["doc-seq-request-1-1"]
        record(cfg, "seq-request-1-2", "CHECKED_OK")
        assert list(pool.map(lambda _: tick(cfg, path), range(8))) == ["CHECKED_OK"] * 8
    assert len(Sequence(cfg).status(p["requestId"])["confirmed"]) == 2


def test_validate_all_documents_before_publishing(cfg):
    seq = Sequence(cfg)
    bad = plan()
    bad["documents"][1][0]["expirationDate"] = "not-a-date"
    with pytest.raises(ValueError):
        seq.publish(bad)
    assert not Path(seq.request_path(bad["requestId"])).exists()
