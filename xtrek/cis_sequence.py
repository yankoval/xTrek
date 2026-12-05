"""Durable, per-report scheduling of CIS_INFORMATION_CHANGE documents."""
import argparse
import hashlib
import json
import re
from pathlib import Path

from .config_loader import load_config
from .create_emission_task_sample import (
    _cis_information_change_paths, _validate_cis_information_change_payload,
)
from .operation_state import ReconciliationRequired
from .storage import get_storage
from .terminal_feedback import WorkflowPending


REQUESTS = "cisInformationChangeRequests"
STATE = "cisInformationChangeState"
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,159}")
_REPORT_ID = re.compile(r"[A-Za-zА-Яа-яЁё0-9_.-]{3,180}")
SEQUENCE_TASK_ID = re.compile(rf"seq-({_ID.pattern})-([1-9][0-9]*)")


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _digest(value):
    return hashlib.sha256(_json(value).encode()).hexdigest()


def _validate(plan):
    if not isinstance(plan, dict) or set(plan) != {
        "version", "requestId", "reportId", "participantInn", "documents"
    } or type(plan["version"]) is not int or plan["version"] != 1:
        raise ValueError("Invalid CIS request schema")
    for key, pattern in (("requestId", _ID), ("reportId", _REPORT_ID)):
        if not isinstance(plan[key], str) or not pattern.fullmatch(plan[key]):
            raise ValueError("Invalid " + key)
    if not isinstance(plan["participantInn"], str):
        raise ValueError("participantInn must be a string")
    docs = plan["documents"]
    if not isinstance(docs, list) or not docs:
        raise ValueError("Expected a nonempty ordered list of documents")
    for groups in docs:
        _validate_cis_information_change_payload({"participantInn": plan["participantInn"], "codes": groups})


class Sequence:
    def __init__(self, config):
        paths = _cis_information_change_paths(config)
        if not all(paths):
            raise ValueError("Missing CIS task, receipt or status prefix")
        self.tasks, self.receipts, self.statuses = (p.rstrip("/") for p in paths)
        self.root = self.tasks.rsplit("/", 1)[0]
        self.store = get_storage(self.tasks, config.get("s3_config"))
        self.group = config.get("product_group", "chemistry")
        self.guard_root = config.get("operation_state_path")

    def _read(self, path):
        row = self.store.read_lock_object(path)
        return (json.loads(row[0]), row[1]) if row else (None, None)

    def _immutable(self, path, value):
        existing, etag = self._read(path)
        if etag is None:
            if self.store.write_lock_object(path, _json(value), None):
                return
            existing, etag = self._read(path)
        if etag is None or existing != value:
            raise ReconciliationRequired("CIS object conflicts with immutable request: " + path)

    def request_path(self, request_id):
        return f"{self.root}/{REQUESTS}/{request_id}.json"

    def _ledger_path(self, inn, report):
        return f"{self.root}/{STATE}/reports/{_digest([inn, report])}.json"

    def status(self, request_id):
        """Read-only result for the bot; does not drive the workflow."""
        if not isinstance(request_id, str) or not _ID.fullmatch(request_id):
            raise ValueError("Invalid requestId")
        plan, _ = self._read(self.request_path(request_id))
        if plan is None:
            raise FileNotFoundError("Unknown CIS request")
        book, _ = self._read(self._ledger_path(plan["participantInn"], plan["reportId"]))
        entry = (book or {}).get("requests", {}).get(request_id)
        return {"requestId": request_id, "reportId": plan["reportId"], "total": len(plan["documents"]),
                **(entry or {"status": "queued", "confirmed": [], "documentId": None})}

    def publish(self, plan):
        """Producer API. Replaying a request is safe; it never signs or waits."""
        _validate(plan)
        path = self.request_path(plan["requestId"])
        self._immutable(path, plan)
        return path

    def hold_send(self, task):
        self._immutable(f"{self.root}/{STATE}/holds/{task}.json", {"reason": "send_requires_reconciliation"})

    def ready_to_send(self, task):
        """Check eligibility at the actual send route too (early/stale S3 event)."""
        rid, ordinal = SEQUENCE_TASK_ID.fullmatch(task).groups()
        hold, _ = self._read(f"{self.root}/{STATE}/holds/{task}.json")
        if hold is not None:
            raise ReconciliationRequired("CIS submission is on hold")
        plan, _ = self._read(self.request_path(rid))
        pin, _ = self._read(f"{self.root}/{STATE}/requests/{rid}.json")
        if not plan or pin != {"digest": _digest(plan)}:
            raise ReconciliationRequired("Missing or changed CIS request")
        idx = int(ordinal) - 1
        if idx >= len(plan["documents"]):
            raise ReconciliationRequired("Document outside CIS request")
        inn = plan["participantInn"]
        book, _ = self._read(self._ledger_path(inn, plan["reportId"]))
        entry = (book or {}).get("requests", {}).get(rid)
        if entry and (idx < len(entry["confirmed"]) or entry["status"] in ("CHECKED_NOT_OK", "manual_review")):
            return False
        if (not entry or not book["queue"] or book["queue"][0] != rid or idx != len(entry["confirmed"])):
            raise WorkflowPending("CIS document not yet eligible for submission")
        body, _ = self._read(f"{self.tasks}/{task}.json")
        if body != {"participantInn": inn, "codes": plan["documents"][idx]}:
            raise ReconciliationRequired("CIS task does not match request")
        return True

    def _outcome(self, task, inn):
        hold, _ = self._read(f"{self.root}/{STATE}/holds/{task}.json")
        if hold is not None:
            return "manual_review", None
        receipt, _ = self._read(f"{self.receipts}/{task}.json")
        if receipt is None:
            return None, None
        if not isinstance(receipt, dict) or receipt.get("taskId") != task or (
            receipt.get("productGroup") != self.group or not isinstance(receipt.get("document_id"), str)
            or not receipt["document_id"].strip()
        ):
            return "manual_review", None
        doc_id = receipt["document_id"]
        row, _ = self._read(f"{self.statuses}/{task}.json")
        if row is None:
            return None, doc_id
        if isinstance(row, list) and len(row) == 1:
            row = row[0]
        if (not isinstance(row, dict) or "error" in row or row.get("number") != doc_id
                or str(row.get("senderInn")) != inn or row.get("type") != "CIS_INFORMATION_CHANGE"):
            return "manual_review", doc_id
        return row.get("status"), doc_id

    def advance(self, path):
        """One short Celery invocation; all business state survives worker loss."""
        if not self.guard_root:
            raise RuntimeError("CIS sequences require operation_state_path on every sender")
        rid = path.rsplit("/", 1)[-1].removesuffix(".json")
        if not _ID.fullmatch(rid) or path != self.request_path(rid):
            raise ReconciliationRequired("Invalid CIS manifest location")
        plan, _ = self._read(path)
        if plan is None:
            raise WorkflowPending("CIS request not available")
        if not isinstance(plan, dict) or plan.get("requestId") != rid:
            raise ReconciliationRequired("CIS request path/identity mismatch")
        state = f"{self.root}/{STATE}"
        pin = f"{state}/requests/{rid}.json"
        digest = _digest(plan)
        binding, _ = self._read(pin)
        if binding is None:
            try:
                _validate(plan)
            except ValueError:
                raise ReconciliationRequired("Invalid CIS sequence manifest") from None
            self._immutable(pin, {"digest": digest})
        elif binding != {"digest": digest}:
            raise ReconciliationRequired("CIS request changed after registration")
        report, inn = plan["reportId"], plan["participantInn"]
        ledger = self._ledger_path(inn, report)
        # All mutations of the queue and cursor use one CAS. A stale delivery can
        # only encounter the same immutable task key; it cannot move the cursor back.
        for _ in range(12):
            book, etag = self._read(ledger)
            if etag is None:
                book = {"queue": [], "requests": {}}
            entry = book["requests"].get(rid)
            if entry is None:
                book["queue"].append(rid)
                book["requests"][rid] = {"status": "queued", "confirmed": [], "documentId": None}
            elif entry["status"] in ("CHECKED_OK", "CHECKED_NOT_OK", "manual_review"):
                return entry["status"]
            elif book["queue"][0] != rid:
                raise WorkflowPending("Waiting for preceding CIS request on this report")
            else:
                idx = len(entry["confirmed"])
                task = f"seq-{rid}-{idx + 1}"
                payload = {"participantInn": inn, "codes": plan["documents"][idx]}
                try:
                    if entry["status"] == "queued":
                        self._immutable(f"{self.tasks}/{task}.json", payload)
                except ReconciliationRequired:
                    outcome, doc_id = "manual_review", None
                else:
                    outcome, doc_id = self._outcome(task, inn)
                if ((entry["documentId"] and entry["documentId"] != doc_id)
                        or doc_id in entry["confirmed"]):
                    outcome = "manual_review"
                if outcome == "CHECKED_OK":
                    entry["confirmed"].append(doc_id)
                    entry["documentId"] = None
                    if len(entry["confirmed"]) == len(plan["documents"]):
                        entry["status"] = outcome
                        book["queue"].pop(0)
                    else:
                        entry["status"] = "queued"
                elif outcome in ("CHECKED_NOT_OK", "manual_review"):
                    entry.update(status=outcome, documentId=entry["documentId"] or doc_id)
                    if outcome == "CHECKED_NOT_OK":
                        book["queue"].pop(0)
                    # Ambiguous outcome fences the report until reconciled.
                elif entry["status"] != "waiting" or entry["documentId"] != doc_id:
                    entry.update(status="waiting", documentId=doc_id)
                else:
                    raise WorkflowPending("Waiting for CIS document CHECKED_OK")
            if not self.store.write_lock_object(ledger, _json(book), etag):
                continue
        raise WorkflowPending("Resume CIS sequence from its durable checkpoint")


def main():
    parser = argparse.ArgumentParser(description="Publish or inspect an ordered CIS correction request")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--publish", type=Path, metavar="MANIFEST")
    group.add_argument("--status", metavar="REQUEST_ID")
    args = parser.parse_args()
    seq = Sequence(load_config("suz_worker_config"))
    if args.publish:
        print(seq.publish(json.loads(args.publish.read_text("utf-8"))))
    else:
        print(_json(seq.status(args.status)))


if __name__ == "__main__":
    main()
