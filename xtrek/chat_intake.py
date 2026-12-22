"""Shared admission rules. No worker, signing or MAX dependencies in discovery."""
from datetime import datetime
import json
import os
import re
from .direct_mode import classify_input, validate_direct_task, uuid_key

MESSAGE_KEY = re.compile(r'outbox/([0-9a-f]{64})\.json')
CARD_REASONS = {
    'input_card_unpublished_unsigned': 'Карточка товара в Национальном каталоге не опубликована и не подписана.',
    'input_card_unpublished': 'Карточка товара в Национальном каталоге не опубликована.',
    'input_card_unsigned': 'Карточка товара в Национальном каталоге не подписана.',
}
REASONS = {
    **{key: text + ' Передайте GTIN ответственному за карточку. После подписания и публикации '
                   'сверьте предыдущую выгрузку. Для исправленного задания нужен новый UUID.'
       for key, text in CARD_REASONS.items()},
    'input_format': 'Не удалось прочитать JSON. Проверьте формат файла и повторите выгрузку из 1С.',
    'input_schema': 'Проверьте структуру задания. Нужны строка Gtin и объект PasportData.',
    'input_gtin': 'Некорректный GTIN. Проверьте поле Gtin в 1С. Допустимо от 1 до 14 цифр.',
    'input_gtin_not_found': 'Карточка не найдена в Национальном каталоге. Проверьте GTIN в 1С, публикацию и доступ. Для исправленного задания нужен новый UUID.',
    'input_inn': 'Производитель не допущен. Проверьте ИНН в паспорте и согласуйте допуск.',
    'input_unit': 'Для этого товара не разрешена обработка UNIT. Проверьте GTIN и допуск организации.',
    'input_direct': 'Проверьте данные прямого ввода. Нужны 14 цифр GTIN, ИНН, даты и разные UUID задания и эмиссии.',
    'input_size': 'Документ прямого ввода превышает 30 МБ. Проверьте состав выгрузки из 1С.',
}


class CatalogMiss(Exception):
    """One confirmed negative lookup, not yet a terminal rejection."""


class InputRejected(ValueError):
    def __init__(self, category):
        if category not in REASONS:
            raise ValueError('Unknown input rejection')
        self.category = category
        super().__init__(category)


def enabled(env=None):
    return (os.environ if env is None else env).get('XTREK_OUTBOX_ENABLED') == '1'


def instant(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError('Timestamp requires timezone')
    return value


def input_enabled(modified, env=None):
    env = os.environ if env is None else env
    cutoff = env.get('XTREK_INPUT_FEEDBACK_FROM_UTC')
    return bool(enabled(env) and cutoff and instant(modified) >= instant(cutoff))


def ignored_key(key, prefix='', env=None):
    if not key.startswith(prefix + 'outbox/'):
        return False
    return not enabled(env) or not MESSAGE_KEY.fullmatch(key[len(prefix):])


def input_context(source, category, allowed_inns=None):
    from .terminal_feedback import display_value
    from .max_routing import passport_operator
    passport = source.get('PasportData') if isinstance(source, dict) else None
    if (not isinstance(passport, dict) or category in ('input_inn', 'input_format')
            or not isinstance(source.get('Gtin'), str)):
        return {'restricted': True}
    if allowed_inns and category in ('input_direct', 'input_schema'):
        if str(passport.get('Manufacturer_inn') or '').strip() not in allowed_inns:
            return {'restricted': True}
    return dict(article=display_value(source.get('Article'), 80),
                batch=display_value(passport.get('Batch_number'), 80),
                gtin=display_value(source.get('Gtin'), 32),
                operator=passport_operator(source))


def parse_task(key, raw, allowed_inns):
    """Run only existing task checks. Standalone emission blocks are never tasks."""
    try:
        source = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError):
        raise InputRejected('input_format') from None
    if isinstance(source, dict) and 'codes' in source and not {'Gtin', 'PasportData'} & source.keys():
        classify_input(source)
        return source
    if not key.lower().endswith('.json'):
        raise InputRejected('input_format')
    direct = isinstance(source, dict) and source.get('directMode') is True
    try:
        classify_input(source)
        if direct:
            validate_direct_task(source)
            if uuid_key(key.rsplit('/', 1)[-1][:-5]) == uuid_key(source['emissionDocumentId']):
                raise ValueError('Identical task and block')
    except ValueError:
        raise InputRejected('input_direct' if direct else 'input_schema') from None
    qty = source.get('Quantity')
    if direct or not (qty is None or (isinstance(qty, str) and not qty.strip())):
        inn = str(source['PasportData'].get('Manufacturer_inn') or '')
        if allowed_inns and (inn.strip() if direct else inn) not in allowed_inns:
            raise InputRejected('input_inn')
    gtin = source['Gtin'].strip()
    if len(gtin) > 14 or not gtin.isdigit():
        raise InputRejected('input_gtin')
    return source
