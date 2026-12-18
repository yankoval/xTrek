"""Read-only MAX routing for equipment tasks, pallet labels and terminal errors."""
import json
import os
import re
from contextlib import closing
from datetime import datetime

from .max_retry import MaxRetryLater

TASK_BUCKET = "1bf11148-3595-4a07-a089-d460153b7c7a"
CONFIG_KEY = "config/max-routing.json"
LEGACY_CHAT = "-72448994566325"
APPROVED_CHATS = frozenset({LEGACY_CHAT, "-82515704780179", "-72337156083728"})
SOURCE_UUID = re.compile(r"-([0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12})$")


def _read(client, bucket, key):
    with closing(client.get_object(Bucket=bucket, Key=key)["Body"]) as body:
        return json.loads(body.read().decode("utf-8-sig"))


def passport_operator(source):
    passport = source.get("PasportData")
    operator = passport.get("operator") if isinstance(passport, dict) else None
    return operator if isinstance(operator, str) else None


def routing_cutoff():
    return os.environ.get("XTREK_MAX_ROUTING_FROM_UTC")


def select_chat(config, source):
    default = config["default_chat"]
    operators = config["operators"]
    if default not in APPROVED_CHATS or not isinstance(operators, dict):
        raise ValueError("Invalid MAX routing configuration")
    operator = passport_operator(source)
    if not operator or not operator.strip():
        return default
    chat = operators.get(operator.strip(), default)
    if chat not in APPROVED_CHATS:
        raise ValueError("Unapproved MAX recipient")
    return chat


def route_chat(client, bucket, task_id, ready, *, source=None):
    """Use S3 task readiness, never the later report date or the scanner ID."""
    cutoff = routing_cutoff()
    if not cutoff:
        return LEGACY_CHAT
    try:
        if ready < datetime.fromisoformat(cutoff.replace("Z", "+00:00")):
            return LEGACY_CHAT
        config = _read(client, bucket, CONFIG_KEY)
        # Append future rule sets instead of overwriting past task destinations.
        previous = None
        for revision in config.get("revisions", []):
            start = datetime.fromisoformat(revision["from_utc"].replace("Z", "+00:00"))
            if previous is not None and start <= previous:
                raise ValueError("MAX routing revisions out of order")
            previous = start
            if ready >= start:
                config = revision
        match = SOURCE_UUID.search(task_id)
        if source is None:
            source = _read(client, bucket, f"Задания/{match[1]}.json") if match else {}
        return select_chat(config, source)
    except Exception as exc:
        # A failed GET is not evidence that the operator was absent. Preserve
        # the task for requeue and request a pre-POST retry for pallet delivery.
        raise MaxRetryLater(60, "MAX routing unavailable") from exc
