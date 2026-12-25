"""Durable per-business-operation CAS state; never steal a lock by its age.

Enabled by operation_state_path, outside all business event prefixes. External
requests reserve their state BEFORE sending. A lost reply requires reconciliation,
not another POST. Completed results survive acknowledgement loss and worker death.
"""
from contextvars import ContextVar
from dataclasses import asdict, is_dataclass
from functools import wraps
import hashlib
import inspect
import json
import logging
import math
import time
from uuid import uuid4

from .storage import get_storage
from .token_master_lock import owner_identity, owner_is_dead

logger = logging.getLogger(__name__)
_current = ContextVar('xtrek_operation', default=None)

def current_operation():
    return _current.get()


class OperationBusy(RuntimeError):
    pass


class OperationConflict(RuntimeError):
    pass


class ReconciliationRequired(RuntimeError):
    pass


class PrintHistoryConflict(ReconciliationRequired):
    """Evidence of an incomplete or ambiguous print delivery."""


def fingerprint(text):
    # Ignore JSON indentation/key order, preserve business values and code bytes.
    value = json.loads(text)
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                    separators=(',', ':')).encode()).hexdigest()


def encode_result(value):
    if is_dataclass(value):
        return {'model': type(value).__name__, 'value': asdict(value)}
    return {'model': None, 'value': value}


def decode_result(result):
    if result['model']:
        from . import suz_api_models
        model = getattr(suz_api_models, result['model'], None)
        if model is None:
            raise OperationConflict('Unsupported saved operation result model')
        value = result['value']
        if result['model'] == 'ProductionOrder' and isinstance(value.get('PasportData'), dict):
            value = dict(value, PasportData=suz_api_models.PasportData(**value['PasportData']))
        return model(**value)
    return result['value']


class OperationState:
    def __init__(self, storage, root, operation, business_key, input_hash=None,
                 retry_mode=None):
        self.storage = storage
        digest = hashlib.sha256(str(business_key).encode()).hexdigest()
        self.path = '{}/{}/{}.json'.format(root.rstrip('/'), operation, digest)
        self.root = root
        self.operation, self.business_key = operation, str(business_key)
        self.input_hash = input_hash
        self.retry_mode = retry_mode
        self.owner = owner_identity()
        self.owner_id = str(uuid4())
        self.value = self.etag = None
        self.cached = False

    def _persist(self, value, etag):
        text = json.dumps(value)
        try:
            return self.storage.write_lock_object(self.path, text, etag)
        except Exception:
            # PUT may have succeeded even if its response was lost. Read back
            # this exact owner/phase/result before adopting it; never guess.
            try:
                stored = self.storage.read_lock_object(self.path)
                if stored and json.loads(stored[0]) == value:
                    return stored[1]
            except Exception:
                pass
            raise

    def confirm_invalid_gtin(self):
        """Only legacy validation before order creation left this ready fingerprint."""
        stored = self.storage.read_lock_object(self.path)
        if not stored:
            return
        previous = json.loads(stored[0])
        if (self.operation != 'normalize-task' or previous.get('operation') != self.operation
                or previous.get('version') != 1 or previous.get('business_key') != self.business_key
                or not self.input_hash or previous.get('input_hash') != self.input_hash
                or previous.get('phase') != 'ready' or previous.get('invalid_gtin') is True):
            return
        if self._persist(dict(previous, invalid_gtin=True), stored[1]) is None:
            raise OperationBusy('Normalization changed during rejection: ' + self.path)

    def acquire(self, *, retry_idempotent_external=False, recheck_complete=False, corrected_input=False):
        stored = self.storage.read_lock_object(self.path)
        previous, etag = (json.loads(stored[0]), stored[1]) if stored else (None, None)
        if previous:
            correction = (corrected_input and self.operation == 'normalize-task'
                          and previous.get('phase') == 'ready' and previous.get('invalid_gtin') is True)
            print_v2 = (self.operation == 'prepare-code-print' and previous.get('version') == 2
                        and bool(previous.get('vdf_name')))
            if ((previous.get('version') != 1 and not print_v2) or previous.get('operation') != self.operation
                    or previous.get('business_key') != self.business_key
                    or (previous.get('input_hash') != self.input_hash and not correction)):
                raise OperationConflict('Operation identity/input conflict: ' + self.path)
            phase = previous.get('phase')
            if phase == 'rejected':
                from .suz_rejection import SuzUtilisationRejected
                # Validate the checkpoint before replaying its typed terminal outcome.
                # Input identity was checked above; changed input remains a conflict.
                raise SuzUtilisationRejected(previous.get('last_error'))
            if phase == 'complete' and not recheck_complete:
                self.value, self.etag, self.cached = previous, etag, True
                return decode_result(previous['result'])
            if phase in {'external', 'uncertain', 'accepted'}:
                # Accepted results may be persisted safely without repeating the API.
                if phase == 'accepted':
                    if (not previous.get('replay_allowed')
                            and not owner_is_dead(previous.get('owner'), self.owner)
                            and time.time() - previous.get('updated_at', 0) < 120):
                        raise OperationBusy('Accepted result is being persisted: ' + self.path)
                    self.value, self.etag, self.cached = previous, etag, True
                    return decode_result(previous['result'])
                if (phase == 'external' and not owner_is_dead(previous.get('owner'), self.owner)
                        and time.time() - previous.get('updated_at', 0) < 120):
                    # A duplicate can arrive while the first request is still
                    # in flight. Retry later; this does not grant ownership.
                    raise OperationBusy('External request still in progress: ' + self.path)
                can_retry = (retry_idempotent_external
                             and previous.get('retry_mode') == 'local-sscc-v1')
                if not can_retry:
                    raise ReconciliationRequired('External outcome requires reconciliation: ' + self.path)
            if (phase not in {'ready', 'held'}
                    and not (phase == 'complete' and recheck_complete)
                    and not (retry_idempotent_external
                             and previous.get('retry_mode') == 'local-sscc-v1'
                             and phase in {'external', 'uncertain'})):
                raise OperationConflict('Unknown operation state: ' + self.path)
            if phase == 'held' and not owner_is_dead(previous.get('owner'), self.owner):
                raise OperationBusy('Operation owned by a live/unknown worker: ' + self.path)
            retry_at = previous.get('next_retry_at')
            if retry_at is not None:
                if isinstance(retry_at, bool) or not isinstance(retry_at, (int, float)) or not math.isfinite(retry_at):
                    raise OperationConflict('Invalid operation backoff timestamp')
                if retry_at > time.time():
                    from .document_create_resilience import DocumentCreateDeferred
                    raise DocumentCreateDeferred(retry_at, 'operation_backoff')
        self.value = {'version': 1, 'operation': self.operation,
                      'business_key': self.business_key, 'input_hash': self.input_hash,
                      'owner_id': self.owner_id, 'owner': self.owner,
                      'phase': 'held', 'updated_at': time.time()}
        if previous:
            for name in ('http_attempt', 'document_attempt_count', 'last_error', 'next_retry_at'):
                if name in previous:
                    self.value[name] = previous[name]
        if self.operation == 'prepare-code-print':
            # Missing: legacy attempt, needs evidence. Null: no publication attempted yet.
            if not previous:
                self.value['vdf_name'] = None
            elif 'vdf_name' in previous:
                self.value['vdf_name'] = previous['vdf_name']
                self.value['version'] = previous['version']
                self.value['print_pending'] = previous.get('print_pending', bool(previous['vdf_name']))
        if self.retry_mode:
            self.value['retry_mode'] = self.retry_mode
        self.etag = self._persist(self.value, etag)
        if self.etag is None:
            raise OperationBusy('Another worker won operation CAS: ' + self.path)
        logger.info('[OPERATION] claimed operation=%s key=%s owner=%s',
                    self.operation, self.business_key, self.owner_id)

    def _print_checkpoint(self, phase, metadata):
        """Keep the reserved name immutable and block v1 workers until completion."""
        value = self.value.copy()
        if 'vdf_name' in metadata:
            name = metadata.pop('vdf_name')
            if (not name or phase != 'held' or value['phase'] != 'held'
                    or value.get('vdf_name') not in (None, name)):
                raise OperationConflict('Cannot change a reserved print filename')
            value.update(vdf_name=name, print_pending=metadata.pop('print_pending', True))
        if value.get('vdf_name'):
            value['version'] = 1 if phase == 'complete' else 2
            if phase == 'complete':
                value.pop('print_pending', None)
        return value

    def update(self, phase, result=None, **metadata):
        if not self.value or self.value.get('owner_id') != self.owner_id or self.cached:
            raise OperationBusy('Operation ownership changed: ' + self.path)
        value = (self._print_checkpoint(phase, metadata) if self.operation == 'prepare-code-print'
                 else self.value.copy())
        if set(metadata) - {'http_attempt', 'document_attempt_count', 'last_error', 'next_retry_at'}:
            raise ValueError('Unsupported operation checkpoint metadata')
        value.update(phase=phase, updated_at=time.time(), **metadata)
        if result is not None or phase == 'complete':
            value['result'] = encode_result(result)
        # The prior ETag proves ownership. IfMatch rejects any newer owner;
        # another GET before this PUT adds cost without improving that proof.
        tag = self._persist(value, self.etag)
        if tag is None:
            raise OperationBusy('Operation state CAS failed: ' + self.path)
        self.value, self.etag = value, tag

    def external(self):
        from .document_create_resilience import before_send
        if not before_send(self):
            self.update('external')

    def accepted(self, result):
        self.update('accepted', result)

    def finish(self, result):
        self.update('complete', result)
        logger.info('[OPERATION] complete operation=%s key=%s owner=%s',
                    self.operation, self.business_key, self.owner_id)

    def release_safe(self):
        if self.value and self.value['phase'] == 'held':
            self.update('ready')

    def failed(self, error):
        if (self.operation == 'prepare-code-print' and self.value['phase'] == 'held'
                and isinstance(error, (PrintHistoryConflict, OperationConflict))):
            # Replace the normal release to ready. Losing the files must not clear the hold.
            self.update('uncertain', last_error=type(error).__name__)
            return
        from .suz_rejection import SuzUtilisationRejected
        if isinstance(error, SuzUtilisationRejected):
            if self.value and self.value['phase'] in {'held', 'external'}:
                self.update('rejected', last_error=error.evidence)
            return
        from .document_create_resilience import DocumentCreateDeferred, DocumentCreateUncertain
        if self.value and isinstance(error, (DocumentCreateDeferred, DocumentCreateUncertain)):
            self.update(self.value['phase'], last_error=error.safety_metadata,
                        next_retry_at=error.next_retry_at)
        if self.value and self.value['phase'] == 'accepted':
            self.value['replay_allowed'] = True
            self.update('accepted')
        if self.value and self.value['phase'] == 'external':
            response = getattr(error, 'response', None)
            if response is not None and getattr(response, 'status_code', None) == 429:
                # Explicit rate rejection accepted no document. Network/5xx
                # failures remain uncertain and are never blindly repeated.
                self.update('held')
            else:
                self.update('uncertain')
        self.release_safe()


def before_external_request():
    guard = _current.get()
    if guard:
        guard.external()


def remember_external_result(result):
    guard = _current.get()
    if guard:
        guard.accepted(result)


def stable_request_id():
    """Return an idempotency key tied to the guarded business operation."""
    guard = _current.get()
    if guard is None or not guard.input_hash:
        raise RuntimeError('Stable request id requires a guarded input fingerprint')
    identity = '\0'.join((guard.operation, guard.business_key, guard.input_hash))
    return hashlib.sha256(identity.encode('utf-8')).hexdigest()


def guarded(operation, *, input_path=None, resume=None, cache_none=False, config_loader=None,
            success=None, retry_idempotent_external=False, recheck_complete=False):
    """Guard a function by its first business argument; optional safe result replay.

    resume receives a confirmed saved result, never sends it to the external API.
    Settings must be identical on every worker; rollout never mixes old/new code.
    recheck_complete reacquires a completed orchestration route with CAS. Use it
    only when downstream mutations have their own durable guards, never on sends.
    """
    def decorate(function):
        @wraps(function)
        def call(*args, **kwargs):
            from .config_loader import load_config
            config = (config_loader or load_config)('suz_worker_config')
            root = config.get('operation_state_path')
            if not root:
                return function(*args, **kwargs)
            bound = inspect.signature(function).bind(*args, **kwargs)
            bound.apply_defaults()
            business_key = bound.arguments[next(iter(inspect.signature(function).parameters))]
            source = input_path(config, business_key) if input_path else None
            input_hash = None
            if source:
                input_hash = fingerprint(get_storage(source, config.get('s3_config')).read_text(source))
                expected = bound.arguments.get('expected_source')
                if expected is not None and input_hash != fingerprint(json.dumps(expected)):
                    raise OperationConflict('Source changed before operation acquisition')
            parameters = {name: bound.arguments[name] for name in
                          ('qty', 'group', 'contact', 'production_date', 'expiration_date',
                           'inn_override', 'participant_inn', 'ignore_duplicate', 'vdf_template_name',
                           'oms_id', 'client_token')
                          if name in bound.arguments}
            if parameters:
                input_hash = fingerprint(json.dumps({'source': input_hash, 'parameters': parameters}))
            # Only a local SSCC request that wrote this marker before the
            # external call may be retried. Older Cloud uncertain records have
            # no marker and remain reconciliation-only.
            safe_local_retry = (retry_idempotent_external
                                and operation == 'allocate-pallet-sscc'
                                and config.get('sscc_auth_mode') == 'mtls')
            guard = OperationState(get_storage(root, config.get('s3_config')), root,
                                   operation, business_key, input_hash,
                                   retry_mode='local-sscc-v1' if safe_local_retry else None)
            result = guard.acquire(retry_idempotent_external=safe_local_retry,
                                   recheck_complete=recheck_complete,
                                   corrected_input=bound.arguments.get('expected_source') is not None)
            if guard.cached:
                if resume and guard.value['phase'] == 'accepted':
                    result = resume(config, business_key, result)
                return result
            token = _current.set(guard)
            try:
                result = function(*args, **kwargs)
                if (result is not None or cache_none) and (success is None or success(result)):
                    guard.finish(result)
                else:
                    guard.release_safe()
                return result
            except BaseException as error:
                try:
                    guard.failed(error)
                except Exception:
                    from .suz_rejection import SuzUtilisationRejected
                    if isinstance(error, SuzUtilisationRejected):
                        # Preserve the observed terminal outcome for the shared
                        # outbox / persistence-only retry. A failed checkpoint is
                        # still external (never safe to POST again). Do not turn
                        # evidence into an ordinary retryable storage exception.
                        logger.error('[OPERATION] rejection checkpoint unconfirmed; terminal persistence required')
                        raise error from None
                    raise
                raise
            finally:
                _current.reset(token)
        return call
    return decorate


def publish_once(storage, path, text, initial_tags=None):
    """Create an immutable result; a conflicting existing object is an error.

    Use plain PUT with IfNoneMatch, not upload_file's multipart/background transfer.
    Coordination objects and immutable business results use different prefixes.
    """
    from .storage import S3Storage
    if initial_tags and isinstance(storage, S3Storage):
        created = storage.write_lock_object(path, text, None, tags=initial_tags) is not None
    else:
        created = storage.write_lock_object(path, text, None) is not None
        if created and initial_tags:
            storage.set_tags(path, initial_tags)
    if created:
        return True
    stored = storage.read_text(path)
    if fingerprint(stored) != fingerprint(text):
        raise OperationConflict('Existing output conflicts with this operation: ' + path)
    return False


def publish_utilisation_status(storage, path, value):
    """CAS a mutable SUZ snapshot without regressing an accepted SUCCESS.

    Only status polling uses this path. Documents and submission receipts remain
    immutable. Return the effective snapshot, including a newer competing result.
    S3 publishes the status tag and body in the same conditional PUT.
    """
    from .storage import S3Storage
    for field in ('omsId', 'reportId', 'reportStatus'):
        if not value.get(field):
            raise OperationConflict('Incomplete utilisation status: ' + path)
    for _ in range(5):
        stored = storage.read_lock_object(path)
        previous, etag = (json.loads(stored[0]), stored[1]) if stored else (None, None)
        if previous is not None:
            for field in ('omsId', 'reportId', 'productionOrderId'):
                if previous.get(field) != value.get(field):
                    raise OperationConflict('Utilisation status identity changed: ' + path)
            if previous.get('failureDetails'):
                from .suz_receipts import merge_failure_details
                value = dict(value, failureDetails=merge_failure_details(
                    previous['failureDetails'], value.get('failureDetails')))
            if (previous == value or previous.get('reportStatus') == 'SUCCESS'
                    or (previous.get('reportStatus') == 'SENT'
                        and value['reportStatus'] == 'READY_TO_SEND')):
                return previous
        tags = storage.get_tags(path) if stored else {}
        tags['reportStatus'] = value['reportStatus']
        text = json.dumps(value, ensure_ascii=False)
        if isinstance(storage, S3Storage):
            written = storage.write_lock_object(path, text, etag, tags=tags)
        else:
            written = storage.write_lock_object(path, text, etag)
        if written is not None:
            if not isinstance(storage, S3Storage):
                storage.set_tags(path, tags)
            return value
    raise OperationBusy('Utilisation status changed during CAS: ' + path)
