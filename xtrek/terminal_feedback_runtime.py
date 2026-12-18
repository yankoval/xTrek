"""Resolve document routes for the shared Celery worker. No sender or journal."""
import json
import re
from datetime import datetime, timezone
from pathlib import Path

from . import max_routing
from .terminal_feedback import RouteConfigurationError, select_route

PROTECTED_IDS = {'623c20fa-f90c-4478-aeae-9c6635cedc9f'}


def read_settings(path):
    return validate_settings(json.loads(Path(path).read_text(encoding='utf-8')))


def validate_settings(settings):
    if settings.get('enabled') is not True:
        return None
    if settings.get('version') != 2 or 'ledger_path' in settings or 'ledger_backend' in settings:
        raise ValueError('Migrate historical stops before enabling chat outbox v2')
    if (not isinstance(settings.get('protected_ids'), list)
            or not isinstance(settings.get('production_order_overrides'), dict)):
        raise ValueError('Missing document protection or mapping')
    if not re.fullmatch(r'[1-9][0-9]{0,19}', settings.get('bot_user_id', '')):
        raise ValueError('Missing expected MAX bot identity')
    support = settings.get('input_support_chat', '')
    if not re.fullmatch(r'-[1-9][0-9]{0,18}', support) or support in max_routing.APPROVED_CHATS:
        raise ValueError('An isolated input support chat is required')
    return settings


def worker_route(settings):
    # Reuse the existing worker credentials for the same MAX bot.
    return {'bot_user_id': settings['bot_user_id'], 'transport': 'max',
            'token_env': 'XTREK_MAX_PILOT_BOT_TOKEN', 'ca_env': 'XTREK_MAX_PILOT_CA_FILE'}


def _read_s3_json(config, path):
    from .storage import get_storage
    if not path.startswith('s3://'):
        raise ValueError('Feedback source must be S3')
    return json.loads(get_storage(path, config.get('s3_config')).read_text(path))


def _identifier(value):
    if (not isinstance(value, str) or not value or value in {'.', '..'}
            or any(c in value for c in ('/', '\\', '\x00', '\n', '\r'))):
        raise ValueError('Source identity is not an exact object name')
    return value


def resolve_order(row, settings, config, read_json=_read_s3_json, *, with_context=False):
    key = row['source_key']
    prefix = config.get('event_key_prefix', '').strip('/')
    if prefix:
        if not key.startswith(prefix + '/'):
            raise ValueError('Source outside configured namespace')
        key = key[len(prefix) + 1:]
    root = f"s3://{row['bucket']}/" + (prefix + '/' if prefix else '')
    folder, name = key.split('/')
    task_id = _identifier(name[:-5])
    override = settings['production_order_overrides'].get(key)
    if override is not None:
        order_id = _identifier(override)
    elif folder.startswith('equipment-reports'):
        order_id = task_id
    elif folder.startswith('cisInformationChange'):
        # Legacy CIS documents do not carry productionOrderId. Never infer by
        # stripping a suffix; an exact audited mapping is required for them.
        raise ValueError('CIS source needs an explicit productionOrder mapping')
    else:
        receipt = read_json(config, root + key)
        order_id = _identifier(receipt.get('productionOrderId'))
    if any(identity and identity in order_id for identity in PROTECTED_IDS | set(settings['protected_ids'])):
        raise ValueError('Protected source is held')
    order_root = config.get('production_orders_path') or root + 'productionOrders/'
    order = read_json(config, order_root.rstrip('/') + '/' + order_id + '.json')
    shared = bool(max_routing.routing_cutoff())
    if settings.get('version') == 2 and not shared:
        raise RouteConfigurationError('Missing shared MAX routing cutoff')
    if not shared and not with_context:
        return order_id, order.get('operator')
    report_id = order_id
    context_order = order
    if order_id.startswith('V-T-'):
        # The virtual ID contract is V-<full parent ID>-<14-digit GTIN>. Verify
        # both stored orders instead of stripping an arbitrary filename suffix.
        parent, separator, gtin = order_id[2:].rpartition('-')
        if separator and len(gtin) == 14 and gtin.isdecimal() and str(order.get('Gtin')) == gtin:
            context_order = read_json(config, order_root.rstrip('/') + '/' + parent + '.json')
            report_id = parent
        elif shared:
            raise ValueError('Unverified virtual order parent')
    operator = max_routing.passport_operator(context_order) if shared else order.get('operator')
    if not with_context:
        return order_id, operator
    passport = context_order.get('PasportData') or {}
    context = {'report_id': report_id, 'article': context_order.get('Article'),
               'batch': passport.get('Batch_number') if isinstance(passport, dict) else None}
    if shared:
        # Distinguish frozen passport data from a legacy ROUTE_HELD snapshot.
        context['routing_source'] = 'PasportData.operator'
    return order_id, operator, context


def _delivery_route(settings, config, row, *, client=None):
    context = json.loads(row.get('context_json') or '{}')
    operator = json.loads(row['operator_raw'])
    if context.get('routing_source') != 'PasportData.operator':
        return select_route(settings, operator)
    if not max_routing.routing_cutoff():
        raise RouteConfigurationError('Shared MAX routing disabled for pending passport event')

    import boto3
    from botocore.exceptions import ClientError

    # Local settings supply the MAX transport, not the destination.
    route = worker_route(settings) if settings.get('version') == 2 else select_route(settings, None)
    if client is None:
        client = boto3.client('s3', **config['s3_config'])
    bucket = config.get('input_bucket', max_routing.TASK_BUCKET)
    prefix = (config.get('event_key_prefix') or '').strip('/')
    prefix = prefix + '/' if prefix else ''
    report_id = _identifier(context['report_id'])
    has_uuid = max_routing.SOURCE_UUID.search(report_id) is not None
    try:
        # The same timestamp selects the same revision even for a late failure.
        head = client.head_object(Bucket=bucket, Key=f'{prefix}equipment-tasks/{report_id}.json')
        ready = head['LastModified']
        if not has_uuid:
            # Without a UUID the task publisher cannot resolve a source passport.
            operator = None
    except ClientError as exc:
        # Standalone existing-code orders need not have an equipment task.
        # A denied or failed lookup is not proof of absence.
        if has_uuid or exc.response.get('Error', {}).get('Code') not in {'404', 'NoSuchKey', 'NotFound'}:
            raise
        ready = datetime.fromtimestamp(row['created_at'], timezone.utc)
    route['chat_id'] = max_routing.route_chat(
        client, bucket, report_id, ready,
        source={'PasportData': {'operator': operator}})
    return route
