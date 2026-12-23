"""Document failure categories, safe display fields and stable business identities."""
from __future__ import annotations

import hashlib
import json
import re
import unicodedata

from .operation_state import OperationConflict, ReconciliationRequired


STAGES = {
    'equipment-reports': 'report-validation',
    'equipment-reports-disaggregation': 'disaggregation-validation',
    'equipment-reports-reaggregation-removing': 'reaggregation-validation',
    'cisInformationChangeTasks': 'cis-submit',
    'cisInformationChangeReceipts': 'cis-status',
    'aggReceipts': 'aggregation-status',
    'aggSetReceipts': 'set-aggregation-status',
    'utilisationReceipts': 'utilisation-status',
    'introduceReceipts': 'introduce-status',
    'disaggregationTasks': 'disaggregation-submit',
    'disaggregationReceipts': 'disaggregation-status',
    'reaggregationTasks': 'reaggregation-submit',
    'reaggregationReceipts': 'reaggregation-status',
}
ACTIONS = {
    'report_repeat_scan': 'Все SSCC и вложения уже в обороте; зарегистрированный состав совпадает. Повторное сканирование по ошибке.',
    'report_partial_repeat': 'Часть коробов и все их вложения уже в обороте; состав совпадает. Частичное повторное сканирование.',
    'report_scan_conflict': 'Состояния или состав SSCC и вложений не позволяют подтвердить безопасное повторное сканирование.',
    'suz_expiration_date_rejected': 'СУЗ отклонил нанесение: HTTP 400, код 7745. Срок годности (attributes.expirationDate) раньше текущей даты. Проверить дату в задании и согласовать исправление.',
    'suz_production_date_range_rejected': 'СУЗ отклонил нанесение: HTTP 400, код 7570. Дата производства (attributes.productionDate) вне разрешённого диапазона 1970-01-01 — 2100-01-01. Сверить фактическую дату производства и исправить её в исходном задании; проверить год и формат YYYY-MM-DD. Дата должна попадать в разрешённый диапазон и не быть позже текущей. Повторную отправку согласовать отдельно.',
    'suz_production_date_future_rejected': 'СУЗ отклонил нанесение: HTTP 400, код 7580. Дата производства (attributes.productionDate) позже текущей даты. Сверить фактическую дату производства и исправить её в исходном задании; проверить год, месяц и день. Не подставлять текущую дату вместо фактической. Повторную отправку согласовать отдельно.',
    'report_status_rejected': 'Коды находятся в недопустимом состоянии. Сверить их состояние в ЧЗ и фактический состав отчёта.',
    'report_aggregate_conflict': 'Короб или паллета уже зарегистрированы. Сверить SSCC и вложения с фактической упаковкой.',
    'report_access_denied': 'ЧЗ отказал в доступе к проверке отчёта (HTTP 403). Проверить полномочия организации.',
    'introduction_rejected': 'ЧЗ отклонил ввод в оборот. Проверить ошибки принятого документа и исправить исходные данные.',
    'utilisation_rejected': 'СУЗ отклонил принятый отчёт о нанесении. Проверить ошибки отчёта и исправить исходные данные.',
    'cis_rejected': 'Проверить отклонённый документ корректировки в ЧЗ; согласовать исправление.',
    'aggregation_rejected': 'Проверить состав и статус агрегации в ЧЗ; согласовать исправление.',
    'invalid_report': 'Проверить исходный отчёт и сканирование; подготовить корректные исходные данные.',
    'empty_report': 'Отчёт пуст или содержит неполные данные сканирования: отсутствуют считанные короба или коды маркировки. Повторно выгрузите задание и отсканируйте продукцию заново.',
    'retry_exhausted': 'Проверить доступность ресурсов и статус принятого документа; согласовать продолжение.',
    'reconciliation_required': 'Сверить исходный документ и журнал операций; согласовать дальнейшее действие.',
}


class TerminalBusinessError(ReconciliationRequired):
    category = 'reconciliation_required'


def cause_context(cause):
    # Persistence retries and S3 receive only the digest, never exception or API text.
    return {'cause_sha256': hashlib.sha256(json.dumps(cause).encode()).hexdigest()}


def introduction_rejected(status, receipt_id):
    # The direct receipt and the parent SET check can see the same rejection.
    # Compare the reasons alone, never publish their raw contents. Without a
    # reason, only observations of the very same document may be combined.
    errors = status.get('errors')
    if isinstance(errors, list) and errors and all(errors):
        cause = ['errors', sorted(json.dumps(e, sort_keys=True) for e in errors)]
    else:
        cause = ['receipt', receipt_id]
    failure = TerminalBusinessError('Introduction document rejected')
    failure.category = 'introduction_rejected'
    failure.feedback_context = cause_context(cause)
    return failure


class WorkflowPending(RuntimeError):
    """Unconfirmed progress; continue durable polling without a terminal fence."""


class TerminalRecorded(ReconciliationRequired):
    """The event is durable; never execute this business route again automatically."""


def classify(error, *, retries, retry_limit):
    from .suz_rejection import SuzUtilisationRejected
    if isinstance(error, (TerminalBusinessError, SuzUtilisationRejected)):
        return error.category
    if isinstance(error, (ReconciliationRequired, OperationConflict)):
        return 'reconciliation_required'
    return None


def event_identity(bucket, key):
    return hashlib.sha256(json.dumps(['equipment-terminal-v1', bucket, key],
                                    ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


def source_stage(key):
    parts = key.split('/')
    if len(parts) != 2 or not parts[1].endswith('.json') or parts[1] == '.json':
        return None
    return STAGES.get(parts[0])


def normalize_operator(value):
    # Exact Unicode/code-point identity. No trim, casefold, NFC, aliases or fuzzy matching.
    # Whitespace-only strings are invalid, but nonempty strings retain all whitespace.
    return value if isinstance(value, str) and value.strip() else None


class RouteConfigurationError(ValueError):
    """Safe operational diagnostic; the event must remain pending."""


def select_route(settings, operator):
    value = normalize_operator(operator)
    name = settings['operator_routes'].get(value, '$default') if value is not None else '$default'
    kind = 'operator'
    if name == '$default':
        name = settings.get('default_route')
        kind = 'default'
    route = settings['routes'].get(name) if isinstance(name, str) and name else None
    if (not isinstance(route, dict) or route.get('transport') != 'max'
            or not all(isinstance(route.get(k), str) and route[k].strip()
                       for k in ('chat_id', 'bot_user_id', 'token_env'))):
        raise RouteConfigurationError('Invalid terminal feedback ' + kind + ' route')
    return dict(route)


STAGE_LABELS = {
    'report-validation': 'Проверка отчёта оборудования',
    'disaggregation-validation': 'Проверка отчёта расформирования',
    'reaggregation-validation': 'Проверка отчёта изъятия',
    'cis-submit': 'Отправка корректировки кодов', 'cis-status': 'Проверка корректировки кодов',
    'aggregation-status': 'Транспортная агрегация', 'set-aggregation-status': 'Агрегация в набор',
    'utilisation-status': 'Нанесение кодов', 'introduce-status': 'Ввод в оборот',
    'disaggregation-submit': 'Отправка расформирования', 'disaggregation-status': 'Расформирование',
    'reaggregation-submit': 'Отправка изъятия', 'reaggregation-status': 'Изъятие из агрегата',
}


def display_value(value, limit=256):
    # MAX receives plain text (no format/HTML). Preserve Unicode and slashes;
    # escape line/control characters so source data cannot forge message fields.
    if not isinstance(value, (str, int)) or isinstance(value, bool) or not str(value).strip():
        return 'не указан'
    value = str(value)
    if (re.search(r'01\d{14}21', value) or '\x1d' in value
            or re.search(r'(?i)(token|bearer|secret|password)[\s:=_-]', value)):
        return '[скрыто: чувствительные данные]'
    escaped = ''.join(c if unicodedata.category(c)[0] != 'C' and c not in '\r\n'
                      else '\\u%04x' % ord(c) for c in value)
    # Report IDs use the S3 object-key bound and are never silently shortened.
    if len(escaped) > limit:
        if limit == 1500:
            raise ValueError('Feedback report ID exceeds safe message limit')
        escaped = escaped[:limit - 1] + '…'
    return escaped


def message_text(row):
    from .terminal_feedback_messages import compact_message
    return compact_message(row)
