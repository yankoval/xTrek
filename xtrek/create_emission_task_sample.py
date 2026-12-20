import os
import sys
import json
import time
import argparse
import uuid
import logging
import inspect
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

import base64
from .suz_api_models import (
    EmissionOrder, OrderAttributes, OrderProduct, EmissionOrderreceipts,
    EmissionOrderStatus, ProductionOrder, PasportData,
    UtilisationReport, UtilisationReportReceipt, UtilisationReportStatus,
    EquipmentAggTask, EquipmentAggTaskReport,
    EquipmentAggBox, DocumentWrapper, IntroduceMessage, IntroduceProduct, GtinDocument,
    CisInformationChangeCodeGroup, CisInformationChangeMessage,
    DisaggregationProduct, DisaggregationMessage,
    ReaggregationItem, ReaggregationMessage,
)
from .kiz_from_rep import extract_and_flatten
from .suz import SUZ
from .suz_receipts import collect_failure_details, log_failure_details
from .trueapi import HonestSignAPI
from .nkapi import NK
from .gs1_processor import get_inn_by_gtin
from .tokens import TokenProcessor
# Импорт сохранён для обратной совместимости внешних monkeypatch-тестов.
# Клиентские рабочие потоки get_new_token не вызывают.
from .crpt_auth import get_new_token
from .org_manager import OrganizationManager
from .storage import get_storage, LocalStorage, S3Storage
from .config_loader import load_config
from .equipment_task_contract import unlimited_aggregation_source
from .utilisation_attributes import build_utilisation_attributes
from .production_order_identity import make_production_order_id, safe_production_order_component
from .direct_mode import validate_direct_document
from .sign import DocumentSigner, SigningError
from .aggregation_builder import (
    AggregationBuildError,
    build_aggregation_report,
    build_product_set_report,
    cut_crypto_tail,
    extract_full_product_codes,
    get_equipment_report_version,
    iter_equipment_report_pallets,
    iter_equipment_report_boxes,
    normalize_sscc,
)
from .SSCC_Utils import get_sscc_from_service
from .aggregate_operation_reports import (
    normalize_disaggregation_report,
    normalize_reaggregation_removing_report,
    validate_disaggregation_payload,
    validate_reaggregation_removing_payload,
)

# ---------------------------------------------------------------------------
# Изменения 2026-07-09: поддержка linked GTIN и работы через субаккаунты.
#
# Суть изменений:
# - GTIN, доступный участнику через субаккаунт, может принадлежать карточке
#   другого ИНН. Поэтому локальной GS1-базы недостаточно: если ИНН владельца
#   карточки не найден локально, он определяется через True API product/info
#   с токеном текущего участника.
# - Если токен True API владельца карточки отсутствует, для чтения linked-карточки и
#   разрешительных документов используется токен True API текущего участника. Это
#   корректно для карточек, предоставленных участнику по субаккаунту.
# - Для операций СУЗ, подписи, отчета о нанесении и ввода в оборот используется
#   ИНН производителя/участника из производственного задания
#   PasportData.Manufacturer_inn. ИНН владельца карточки товара используется
#   только для поиска карточки и фильтрации разрешительной документации.
# - Для сообщения о вводе в оборот owner_inn, producer_inn и participant_inn
#   заполняются ИНН участника из задания. Иначе ГИС МТ отклоняет linked GTIN
#   ошибкой "ИНН собственника ... не соответствует данным текущего участника".
# ---------------------------------------------------------------------------

from .operation_state import (guarded, before_external_request,
                              remember_external_result, publish_once, publish_utilisation_status, ReconciliationRequired,
                              OperationBusy, OperationConflict, stable_request_id)

def _publish_json_result(storage, temporary, destination, initial_tags=None):
    if load_config('suz_worker_config').get('operation_state_path'):
        publish_once(storage, destination, Path(temporary).read_text(encoding='utf-8'), initial_tags)
    else:
        storage.upload(str(temporary), destination)


def is_unlimited_equipment_quantity(value):
    """Missing/null/blank quantity selects equipment-only aggregation."""
    return unlimited_aggregation_source({'Quantity': value})


# --- НАСТРОЙКИ ПО УМОЛЧАНИЮ ---
DEFAULT_SIGNING_DIR = os.path.join(os.path.expanduser("~"), "tst")
DEFAULT_SIGNING_TIMEOUT = 60
# ------------------------------

# Настройка логирования
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def _load_existing_document_receipt(storage, receipt_path):
    if not storage.exists(receipt_path):
        return None

    try:
        receipt = json.loads(storage.read_text(receipt_path))
    except Exception as exc:
        raise RuntimeError(
            f"[!] Существующий чек отправки поврежден: {receipt_path}. "
            "Повторная отправка заблокирована."
        ) from exc

    if not isinstance(receipt, dict) or not receipt.get("document_id"):
        raise RuntimeError(
            f"[!] В существующем чеке нет document_id: {receipt_path}. "
            "Повторная отправка заблокирована."
        )
    return receipt


def _document_submission_lock_path(receipts_path, operation, task_id):
    safe_task_id = str(task_id).replace("/", "_")
    if str(receipts_path).startswith("s3://"):
        parsed = urlparse(str(receipts_path))
        return (
            f"s3://{parsed.netloc}/documentSubmissionLocks/"
            f"{operation}/{safe_task_id}.lock"
        )

    receipts_root = Path(receipts_path).parent
    return str(
        receipts_root
        / "documentSubmissionLocks"
        / operation
        / f"{safe_task_id}.lock"
    )


def _claim_document_submission(receipts_path, s3_config, operation, task_id):
    storage = get_storage(receipts_path, s3_config)
    receipt_path = f"{str(receipts_path).rstrip('/')}/{task_id}.json"
    existing_receipt = _load_existing_document_receipt(storage, receipt_path)
    if existing_receipt is not None:
        logger.info(
            "[IDEMPOTENCY] %s для %s уже отправлен как %s; повторная "
            "отправка пропущена.",
            operation,
            task_id,
            existing_receipt["document_id"],
        )
        return existing_receipt, storage, receipt_path, None

    if load_config('suz_worker_config').get('operation_state_path'):
        # An old anonymous lock may represent an accepted request with a lost
        # response. Preserve it until reconciliation; a new release is no proof.
        legacy_path = _document_submission_lock_path(receipts_path, operation, task_id)
        if storage.exists(legacy_path):
            raise ReconciliationRequired('Legacy submission requires reconciliation: ' + legacy_path)
        return None, storage, receipt_path, None

    lock_path = _document_submission_lock_path(receipts_path, operation, task_id)
    lock_content = json.dumps(
        {
            "operation": operation,
            "taskId": str(task_id),
            "createdAtUnix": time.time(),
            "pid": os.getpid(),
        },
        ensure_ascii=False,
    )
    if not storage.acquire_lock(lock_path, lock_content):
        existing_receipt = _load_existing_document_receipt(storage, receipt_path)
        if existing_receipt is not None:
            logger.info(
                "[IDEMPOTENCY] %s для %s завершен другим воркером как %s; "
                "повторная отправка пропущена.",
                operation,
                task_id,
                existing_receipt["document_id"],
            )
            return existing_receipt, storage, receipt_path, None
        raise RuntimeError(
            f"[IDEMPOTENCY] Отправка {operation} для {task_id} уже выполняется "
            f"другим воркером; lock={lock_path}"
        )

    try:
        existing_receipt = _load_existing_document_receipt(storage, receipt_path)
    except Exception:
        storage.release_lock(lock_path)
        raise
    if existing_receipt is not None:
        storage.release_lock(lock_path)
        logger.info(
            "[IDEMPOTENCY] %s для %s появился после захвата lock как %s; "
            "повторная отправка пропущена.",
            operation,
            task_id,
            existing_receipt["document_id"],
        )
        return existing_receipt, storage, receipt_path, None

    return None, storage, receipt_path, lock_path


def _release_document_submission_lock(storage, lock_path):
    if not lock_path:
        return
    try:
        storage.release_lock(lock_path)
    except Exception as exc:
        logger.warning(
            "[IDEMPOTENCY] Не удалось удалить lock %s: %s",
            lock_path,
            exc,
        )


def _vbg_diagnostics_enabled(config):
    value = os.getenv("XTREK_VBG_DIAGNOSTICS")
    if value is not None:
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return bool(config.get("vbg_diagnostics"))


def _log_vbg_gtin_diagnostics(gtin):
    try:
        from .vbg import diagnose_gtins
        summary = diagnose_gtins([gtin])[0]
    except Exception as e:
        logger.warning(f"[*] VbG diagnostics failed for GTIN {gtin}: {e}")
        return

    logger.info(
        "[*] VbG GTIN %s: success=%s owner=%s inn=%s gln=%s brand=%s name=%s",
        summary.get("gtin") or gtin,
        summary.get("success"),
        summary.get("licenseeName") or "-",
        summary.get("licenseeINN") or "-",
        summary.get("licenseeGLN") or "-",
        summary.get("brandName") or "-",
        summary.get("productDescription") or "-",
    )


def create_virtual_tasks_from_equipment_report(production_order_id: str):
    """
    Обертка для create_virtual_production_tasks, которая берет количество из отчета оборудования.
    Находит отчет в два этапа: через задание на оборудование и ссылку в нем.
    """
    try:
        from urllib.parse import urlparse, unquote
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        equipment_tasks_path = config.get('equipment-tasks')
        equipment_reports_path = config.get('equipment-reports')

        if not equipment_tasks_path or not equipment_reports_path:
            logger.error("[!] В конфигурации отсутствуют пути equipment-tasks или equipment-reports")
            raise ValueError("Missing equipment paths in config")

        # 1. Сначала находим задание на оборудование
        storage_tasks = get_storage(equipment_tasks_path, s3_config)
        task_path = f"{equipment_tasks_path.rstrip('/')}/{production_order_id}.json"

        if not storage_tasks.exists(task_path):
            logger.error(f"[!] Задание на оборудование не найдено: {task_path}")
            raise FileNotFoundError(f"Equipment task {task_path} not found")

        task_content = storage_tasks.read_text(task_path)
        task_data = json.loads(task_content)

        # По ключу task-export-signed-link получаем ссылку
        signed_link = task_data.get('task-export-signed-link') or task_data.get('task_export_signed_link')
        if not signed_link:
            logger.error(f"[!] В задании {production_order_id} не найден ключ task-export-signed-link")
            raise ValueError(f"Missing task-export-signed-link in task {production_order_id}")

        # Распарсить ссылку и получить ключ (имя файла)
        parsed_url = urlparse(signed_link)
        report_filename = unquote(os.path.basename(parsed_url.path))

        if not report_filename:
             logger.error(f"[!] Не удалось извлечь имя файла из ссылки: {signed_link}")
             raise ValueError(f"Could not parse report filename from link {signed_link}")

        # 2. Получаем отчет оборудования по извлеченному имени файла
        storage_reports = get_storage(equipment_reports_path, s3_config)
        report_path = f"{equipment_reports_path.rstrip('/')}/{report_filename}"

        if not storage_reports.exists(report_path):
            logger.error(f"[!] Отчет оборудования не найден: {report_path}")
            raise FileNotFoundError(f"Equipment report {report_path} not found")

        content = storage_reports.read_text(report_path)
        report_data = json.loads(content)

        total_qty = 0
        ready_boxes = iter_equipment_report_boxes(report_data)
        for box in ready_boxes:
            codes = box.get('productNumbersFull', [])
            total_qty += len(codes)

        logger.info(f"[*] Из отчета оборудования {production_order_id} извлечено количество: {total_qty}")

        if total_qty == 0:
            logger.warning(f"[*] Отчет {production_order_id} не содержит кодов. Виртуальные задания не будут созданы.")
            return

        # This producer historically returns None after successful publication;
        # its complete durable guards also cache None. Do not mistake that for
        # failure and rerun the equipment precheck after utilisation is APPLIED.
        create_virtual_production_tasks(production_order_id, qty=total_qty)
        return True

    except Exception as e:
        logger.error(f"[!] Ошибка в create_virtual_tasks_from_equipment_report: {e}")
        raise

def create_virtual_production_tasks(production_order_id: str, qty: int = 0):
    """
    Создает виртуальные задания на производство для вложений набора (SET).
    production_order_id: ID задания (имя файла без .json) в папке production_orders_path
    qty: принудительное исходное количество наборов (если > 0)
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        production_orders_path = config.get('production_orders_path')

        if not production_orders_path:
            logger.error("[!] В конфигурации отсутствует production_orders_path")
            raise ValueError("Missing production_orders_path in config")

        storage = get_storage(production_orders_path, s3_config)
        source_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"

        if not storage.exists(source_path):
            logger.error(f"[!] Исходный файл задания не найден: {source_path}")
            raise FileNotFoundError(f"Source file {source_path} not found")

        content = storage.read_text(source_path)
        source_data = json.loads(content)

        source_gtin = str(source_data.get('Gtin', '')).strip().zfill(14)
        if not source_gtin or source_gtin == '00000000000000':
            raise ValueError(f"Gtin not found in source file {production_order_id}.json")

        source_qty = qty if qty > 0 else int(source_data.get('Quantity', 0))\
                        * int(source_data.get('PasportData', {}).get('Product_PackQty',1))
        logger.info(f"source_qty :{source_qty} Quantity {source_data.get('Quantity', 0)}"
        +f"* Product_PackQty {source_data.get('PasportData', {}).get('Product_PackQty',1)}")
        source_stem = production_order_id

        # Получаем ИНН и токен для NK
        base_path = os.path.dirname(os.path.abspath(__file__))
        db_path = os.path.join(base_path, 'gs1prefix_inn_db.json')
        inn = get_inn_by_gtin(source_gtin, db_path=db_path)
        if not inn:
            raise ValueError(f"INN not found for GTIN {source_gtin}")

        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(inn, purpose='true_api')
        if not token:
            raise ValueError(f"True API token for INN {inn} not found")

        nk = NK(token=token, token_refresher=lambda: token_processor.refresh_token_for(inn, 'true_api'))

        # 1. Получаем информацию о gtin из исходного задания на производство с помощью NK.feedproduct
        feed = get_product_info_robust(nk, source_gtin)
        if not feed or not feed.get('result'):
            # Попробуем резервный метод
            feed = nk.get_set_by_gtin(source_gtin)

        if not feed or not feed.get('result'):
            raise ValueError(f"Product info for {source_gtin} not found in NK")

        item = feed['result'][0]

        # 2. Проверяем что это набор SET. Если нет то вызываем исключение.
        if not item.get('is_set'):
            raise ValueError(f"GTIN {source_gtin} is not a SET")

        # Получаем состав набора. По инструкции пользователя, вызываем nk.get_set_by_gtin(gtin)
        # для надежности получения состава.
        set_feed = nk.get_set_by_gtin(source_gtin)
        if not set_feed or not set_feed.get('result'):
             raise ValueError(f"Failed to get set composition for {source_gtin}")

        set_item = set_feed['result'][0]
        set_gtins = set_item.get('set_gtins', [])

        if not set_gtins:
            logger.warning(f"[*] Набор {source_gtin} не содержит вложений (set_gtins пуст)")
            return

        logger.info(f"[*] Найдено вложений в наборе: {len(set_gtins)}")

        # 3. Проверяем количество разных gtin входящих в набор. И для каждого gtin вложения:
        for s in set_gtins:
            comp_gtin = str(s['gtin']).strip().zfill(14)
            comp_qty_in_set = s['quantity']

            logger.info(f"[*] Обработка вложения: GTIN {comp_gtin}, кол-во в наборе: {comp_qty_in_set}")

            # 3.1 получаем NK.feedproduct для этого вложения.
            comp_feed = get_product_info_robust(nk, comp_gtin)
            if not comp_feed or not comp_feed.get('result'):
                # Резерв для названия, как просил пользователь
                comp_feed = nk.get_set_by_gtin(comp_gtin)

            if not comp_feed or not comp_feed.get('result'):
                raise ValueError(f"Component GTIN {comp_gtin} not found in NK")

            comp_item = comp_feed['result'][0]

            # 3.2 проверяем что это не набор SET Если набор то вызываем исключение.
            if comp_item.get('is_set'):
                raise ValueError(f"Component GTIN {comp_gtin} is also a SET. Nested sets are not allowed.")

            # 3.3 создаем заказ на производство с количеством равным количеству в исходном задании
            # умноженному на количество указанное в этом вложении .
            new_qty = source_qty * comp_qty_in_set
            logger.info(f"[+++] new_qty {new_qty}, source_qty:{source_qty} * comp_qty_in_set:{comp_qty_in_set}")

            # Названия из данных NK.feedproduct для вложения.
            # Пользователь уточнил: Название берем из NK.get_set_by_gtin из поля good_name
            good_name = comp_item.get('good_name')
            if not good_name:
                 # Если в feedProduct не было, пробуем get_set_by_gtin
                 temp_feed = nk.get_set_by_gtin(comp_gtin)
                 if temp_feed and temp_feed.get('result'):
                     good_name = temp_feed['result'][0].get('good_name')

            # Номер партии и даты берем из исходного задания на производство.
            # Создаем новое задание на основе ProductionOrder (только обязательные поля)
            source_pasport = source_data.get('PasportData', {})

            virtual_data = {
                "virtual": True,
                "Article": comp_gtin,
                "Gtin": comp_gtin,
                "Quantity": str(new_qty),
                "PasportData": {
                    "Format": "",
                    "LabelLanguage": "",
                    "Manufacturer_inn": "",
                    "Manufacturer_name": "",
                    "Manufacturer_address": "",
                    "Manufacturer_phone": "",
                    "Product_id": str(comp_item.get('product_id', '')),
                    "Product_article": comp_gtin,
                    "Product_gtin": comp_gtin,
                    "Product_ShowArticle": "",
                    "Product_name_part1": good_name or "",
                    "Product_name_part2": "",
                    "Product_name_part3": "",
                    "Product_gost": "",
                    "Product_PackInfo": "1",
                    "Product_PackQty": "1",
                    "Product_PackBarcode": "",
                    "Product_PackIcons1": "",
                    "Product_PackIcons2": "",
                    "Product_ClientBarcode": "",
                    "Batch_id": "",
                    "Batch_number": source_pasport.get('Batch_number', ''),
                    "Batch_BN_1С": "",
                    "Batch_BN_1С_full": "",
                    "Batch_date_production": source_pasport.get('Batch_date_production', ''),
                    "Batch_date_packing": source_pasport.get('Batch_date_packing', ''),
                    "Batch_date_expired": source_pasport.get('Batch_date_expired', ''),
                    "Batch_date_packing_descr": "",
                    "Batch_date_expired_descr": "",
                    "client_AdditionalInfo": ""
                }
            }

            if source_data.get('directMode') is True:
                # Preserve the participant of the direct parent, including linked GTINs.
                virtual_data['PasportData']['Manufacturer_inn'] = source_pasport['Manufacturer_inn']

            # Название файла задания создаем по следующей маске
            safe_source_stem = safe_production_order_component(source_stem)
            safe_comp_gtin = safe_production_order_component(comp_gtin)
            new_filename = f"V-{safe_source_stem}-{safe_comp_gtin}.json"
            target_path = f"{production_orders_path.rstrip('/')}/{new_filename}"

            # Сохранение
            temp_file = Path(f"temp_v_{new_filename}")
            with open(temp_file, 'w', encoding='utf-8') as f:
                json.dump(virtual_data, f, indent=4, ensure_ascii=False)

            logger.info(f"[*] Выгрузка виртуального задания в: {target_path}")
            _publish_json_result(storage, temp_file, target_path)

            try: temp_file.unlink()
            except: pass

        logger.info(f"[+++] Виртуальные задания для {production_order_id} успешно созданы")

    except Exception as e:
        logger.error(f"[!] Ошибка в create_virtual_production_tasks: {e}")
        raise


def preflight_product(full_key, source, config):
    """A denied version must not acquire the key-based normalize-task guard.

    A completed normalization must still go through its regular identity
    check, without a later catalog or policy change rejecting an accepted job.
    """
    from .operation_state import OperationState
    root = config['operation_state_path']
    storage = get_storage(root, config.get('s3_config'))
    guard = OperationState(storage, root, 'normalize-task', full_key)
    stored = storage.read_lock_object(guard.path)
    if stored and json.loads(stored[0]).get('phase') == 'complete':
        return None
    product = incoming_product(source, config)
    if source.get('directMode') is True:
        from .direct_mode import uuid_key, validate_document_size
        from .chat_intake import InputRejected
        if not product[2]:
            raise RuntimeError('Catalog did not confirm direct product type')
        normalized = dict(source, GtinType=product[0], TaskType=product[1],
                          emissionDocumentId=uuid_key(source['emissionDocumentId']))
        try:
            validate_document_size(normalized)
        except ValueError:
            raise InputRejected('input_size') from None
    return product


def incoming_product(prod_data, config, storage=None, s3_path=None):
    """Read-only admission before normalize-task for versioned inputs; legacy calls retain tags."""
    normalized_gtin = prod_data['Gtin'].strip().zfill(14)
    # 5. Определение ИНН владельца карточки товара.
    # Для собственных GTIN обычно хватает локальной GS1-базы. Для linked
    # GTIN, предоставленных по субаккаунту, префикс может отсутствовать
    # локально, поэтому владельца карточки определяем через True API
    # product/info с токеном текущего участника.
    base_path = os.path.dirname(os.path.abspath(__file__))
    db_path = os.path.join(base_path, 'gs1prefix_inn_db.json')
    inn = get_inn_by_gtin(normalized_gtin, db_path=db_path)
    participant_token = None

    if not inn:
        logger.warning(f"[*] GTIN {normalized_gtin} не найден в локальной базе GS1. Пробуем через True API...")
        participant_token = _get_participant_token()
        if participant_token:
            temp_nk = NK(token=participant_token)
            p_info = temp_nk.product_info(normalized_gtin)
            if p_info:
                inn = p_info.get('inn')
                if inn:
                    logger.info(f"[*] ИНН {inn} определен через True API для GTIN {normalized_gtin}")

    if not inn:
        logger.error(f"[!] Не удалось определить ИНН для GTIN {normalized_gtin}")
        if storage is not None:
            storage.set_tags(s3_path, {'status': 'error', 'error': 'Gtin_not_found'})
        raise ValueError(f"INN not found for GTIN {normalized_gtin}")

    org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
    token_processor = TokenProcessor(org_manager=org_manager)
    token = token_processor.get_token_value_for(inn, purpose='true_api')

    # У участника может не быть токен True API владельца карточки linked GTIN. При
    # этом его собственный токен True API имеет право читать предоставленную карточку,
    # поэтому используем participant_token только как fallback доступа к НК.
    if not token and participant_token:
        logger.info(f"[*] токен True API владельца карточки {inn} не найден, используем токен участника для доступа к linked GTIN")
        token = participant_token

    if not token:
        raise ValueError(f"токен True API для ИНН {inn} не найден")

    nk = NK(token=token, token_refresher=lambda: token_processor.refresh_token_for(inn, 'true_api'))
    feed = get_product_info_robust(nk, normalized_gtin)

    if feed is None:
        if (storage is None and nk.feed_404_gtin == normalized_gtin
                and nk.empty_info_gtin == normalized_gtin):
            from .chat_intake import CatalogMiss
            raise CatalogMiss('Catalog card not found')
        logger.error(f"[!] Ошибка связи с NK для GTIN {normalized_gtin}")
        raise ValueError(f"NK API error or connection failed for GTIN {normalized_gtin}")

    if not feed.get('result') and storage is None:
        raise RuntimeError('Catalog result unavailable')
    if not feed.get('result'):
        logger.error(f"[!] GTIN {normalized_gtin} не найден в NK")
        if storage is not None:
            storage.set_tags(s3_path, {'status': 'error', 'error': 'Gtin_not_found'})
        return

    # Проверяем, является ли это набором (SET)
    f_res = feed.get('result', [])
    if isinstance(f_res, list) and len(f_res) > 0:
        f_res = f_res[0]

    is_set = f_res.get('is_set', False)
    allowed_gtins = {str(x).strip().zfill(14) for x in (config.get('allowed_gtins') or []) if str(x).strip()}
    unit_enabled_inns = {str(x).strip() for x in (config.get('unit_enabled_inns') or []) if str(x).strip()}
    pasport = prod_data.get('PasportData', {})
    manufacturer_inn = str(
        prod_data.get('Manufacturer_inn') or pasport.get('Manufacturer_inn') or ''
    ).strip()

    gtin_type = "SET" if is_set else "UNIT"
    task_type = "agg-set-virtual" if is_set else "agg-unit"

    if not is_set and prod_data.get('directMode') is not True:
        if normalized_gtin in allowed_gtins:
            logger.info(f"[*] GTIN {normalized_gtin} является UNIT, но разрешен фильтром allowed_gtins. Продолжаем.")
        elif manufacturer_inn and manufacturer_inn in unit_enabled_inns:
            logger.info(f"[*] GTIN {normalized_gtin} является UNIT, но ИНН производителя {manufacturer_inn} разрешен фильтром unit_enabled_inns. Продолжаем.")
        elif inn and str(inn) in unit_enabled_inns:
            logger.info(f"[*] GTIN {normalized_gtin} является UNIT, но ИНН владельца GTIN {inn} разрешен фильтром unit_enabled_inns. Продолжаем.")
        else:
            logger.info(f"[*] GTIN {normalized_gtin} не является набором (is_set=False), не входит в allowed_gtins и не разрешен по ИНН. Пропуск.")
            if _vbg_diagnostics_enabled(config):
                _log_vbg_gtin_diagnostics(normalized_gtin)
            if storage is None:
                if is_set is not False or 'is_set' not in f_res:
                    raise RuntimeError('Catalog did not confirm product type')
                from .chat_intake import InputRejected
                raise InputRejected('input_unit')
            return None

    return gtin_type, task_type, type(f_res.get('is_set')) is bool


def process_incoming_task(s3_full_key: str, *, prepared_product=None, expected_source=None):
    """
    Принимает задание на производство, фильтрует, нормализует и сохраняет.
    s3_full_key: bucket/folder/key
    """
    if not s3_full_key.startswith('s3://'):
        s3_path = f"s3://{s3_full_key}"
    else:
        s3_path = s3_full_key

    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        production_orders_path = config.get('production_orders_path')

        if not production_orders_path:
            logger.error("[!] В конфигурации отсутствует production_orders_path")
            raise ValueError("Missing production_orders_path in config")

        storage = get_storage(s3_path, s3_config)

        # 1. Проверяем наличие тега status
        tags = storage.get_tags(s3_path)
        if 'status' in tags:
            logger.info(f"[*] Объект {s3_path} уже имеет тег status: {tags['status']}. Завершение.")
            #return

        # 2. Скачиваем/читаем файл
        original_filename = os.path.basename(s3_path)
        if not original_filename.lower().endswith('.json'):
            logger.error(f"[!] Некорректное расширение файла: {original_filename}")
            storage.set_tags(s3_path, {'status': 'error', 'error': 'format'})
            raise ValueError(f"File {original_filename} is not JSON")

        content = storage.read_text(s3_path)

        # 3. Парсим и валидируем
        try:
            prod_data = json.loads(content)
        except json.JSONDecodeError as e:
            logger.error(f"[!] Ошибка парсинга JSON: {e}")
            storage.set_tags(s3_path, {'status': 'error', 'error': 'format'})
            raise

        if expected_source is not None and prod_data != expected_source:
            raise OperationConflict('Incoming version changed during normalization')
        mandatory_fields = ['Gtin', 'PasportData']
        for field in mandatory_fields:
            if field not in prod_data:
                logger.error(f"[!] В задании отсутствует обязательное поле: {field}")
                # Для ошибок валидации в задании не указан тег, но логично поставить error
                storage.set_tags(s3_path, {'status': 'error', 'error': 'validation'})
                raise ValueError(f"Missing mandatory field: {field}")

        if prod_data.get('directMode') is True:
            from .direct_mode import validate_direct_task
            validate_direct_task(prod_data)

        # 4. Нормализация GTIN
        gtin = str(prod_data.get('Gtin', '')).strip()
        if len(gtin) > 14 or not gtin.isdigit():
            logger.error(f"[!] Некорректный GTIN: {gtin}")
            storage.set_tags(s3_path, {'status': 'error', 'error': 'gtin'})
            raise ValueError(f"Invalid GTIN format: {gtin}")

        normalized_gtin = gtin.zfill(14)
        prod_data['Gtin'] = normalized_gtin

        # Пустое количество означает неограниченную агрегацию на оборудовании.
        # Сохраняем исходное значение (включая отсутствие поля), не превращая его
        # в ноль: downstream emission должен быть пропущен, а pallet SSCC выдан.

        product = prepared_product or incoming_product(prod_data, config, storage, s3_path)
        if product is None:
            return None
        gtin_type, task_type, explicit_type = product
        if prod_data.get('directMode') is True:
            from .direct_mode import validate_direct_task, uuid_key, validate_document_size
            validate_direct_task(prod_data)
            if not explicit_type:
                raise ValueError('NK did not confirm UNIT/SET type')
            prod_data['GtinType'] = gtin_type
            prod_data['TaskType'] = task_type
            prod_data['emissionDocumentId'] = uuid_key(prod_data['emissionDocumentId'])
            task_uuid = uuid_key(original_filename[:-5])
            if task_uuid == uuid_key(prod_data['emissionDocumentId']):
                raise ValueError('Task and emission must have distinct filenames')
            production_order_id = make_production_order_id(prod_data, task_uuid)
            target_path = production_orders_path.rstrip('/') + '/' + production_order_id + '.json'
            publish_once(get_storage(target_path, s3_config), target_path,
                         validate_document_size(prod_data))
            return production_order_id

        # 6. Выгрузка
        prod_data['GtinType'] = gtin_type
        prod_data['TaskType'] = task_type

        production_order_id = make_production_order_id(prod_data, original_filename[:-5])
        new_filename = f"{production_order_id}.json"
        target_path = f"{production_orders_path.rstrip('/')}/{new_filename}"

        storage_prod = get_storage(production_orders_path, s3_config)

        # Сохраняем нормализованный JSON
        temp_file = Path(f"temp_norm_{uuid.uuid4().hex}.json")
        with open(temp_file, 'w', encoding='utf-8') as f:
            json.dump(prod_data, f, indent=4, ensure_ascii=False)

        logger.info(f"[*] Выгрузка нормализованного задания в: {target_path}")
        _publish_json_result(storage_prod, temp_file, target_path)

        try: temp_file.unlink()
        except: pass

        # 7. Устанавливаем тег task:created
        storage.set_tags(s3_path, {'task': 'created'})
        logger.info(f"[+++] Задание {original_filename} успешно обработано")

        return production_order_id

    except Exception as e:
        logger.error(f"[!] Ошибка в process_incoming_task: {e}")
        raise

def create_emission_task(production_order_id: str, group: str, contact: str):
    """
    Создает структуру заказа на эмиссию на основе производственного заказа из S3
    и сохраняет её обратно в S3.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        production_orders_path = config.get('production_orders_path')
        emission_orders_path = config.get('emission_orders_path')

        if not all([production_orders_path, emission_orders_path]):
            logger.error("[!] В конфигурации отсутствуют необходимые пути (production_orders_path, emission_orders_path)")
            return None

        storage_prod = get_storage(production_orders_path, s3_config)
        prod_order_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"

        if not storage_prod.exists(prod_order_path):
            logger.error(f"[!] Файл производственного заказа не найден: {prod_order_path}")
            return None

        prod_data = json.loads(storage_prod.read_text(prod_order_path))
        gtin = prod_data.get('Gtin')
        if is_unlimited_equipment_quantity(prod_data.get('Quantity')):
            raise ValueError(
                "Emission task is disabled for an unlimited equipment quantity"
            )

        # Количество в заказе указано в коробках.
        # Чтобы получить количество КМ, умножаем на количество в одной коробке (Product_PackQty)
        boxes_qty = int(prod_data.get('Quantity', 0))
        pack_qty_str = prod_data.get('PasportData', {}).get('Product_PackQty', '1')
        try:
            pack_qty = int(pack_qty_str)
        except (ValueError, TypeError):
            logger.warning(f"[!] Некорректный Product_PackQty: '{pack_qty_str}', используем 1")
            pack_qty = 1

        quantity = boxes_qty * pack_qty

        if not gtin:
            logger.error(f"[!] Некорректные данные в производственном заказе {production_order_id}: gtin={gtin}")
            return None

        if quantity == 0:
            logger.info(f"[*] Количество равно 0 для {production_order_id}. Пропуск создания заказа на эмиссию.")
            return production_order_id

        # Определяем ИНН владельца карточки по GTIN. Для linked GTIN это не
        # обязательно ИНН участника, который создает заказ на эмиссию.
        base_path = os.path.dirname(os.path.abspath(__file__))
        db_path = os.path.join(base_path, 'gs1prefix_inn_db.json')
        inn = get_inn_by_gtin(gtin, db_path=db_path)
        participant_token = None

        if not inn:
            logger.warning(f"[*] GTIN {gtin} не найден в локальной базе GS1. Пробуем через True API...")
            participant_token = _get_participant_token()
            if participant_token:
                temp_nk = NK(token=participant_token)
                p_info = temp_nk.product_info(gtin)
                if p_info:
                    inn = p_info.get('inn')
                    if inn:
                        logger.info(f"[*] ИНН {inn} определен через True API для GTIN {gtin}")

        if not inn:
            logger.error(f"[!] Не удалось определить ИНН для GTIN {gtin}. Проверьте {db_path}")
            return None

        logger.info(f"[*] Определен ИНН: {inn} для GTIN: {gtin}")

        # Получаем данные из НК для определения типа (UNIT/SET) или используем кэш из задания
        cis_type = prod_data.get('GtinType')

        if not cis_type:
            org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
            token_processor = TokenProcessor(org_manager=org_manager)
            token = token_processor.get_token_value_for(inn, purpose='true_api')

            # Для linked GTIN карточка читается токеном текущего участника,
            # если токен True API владельца карточки недоступен.
            if not token and participant_token:
                logger.info(f"[*] токен True API владельца карточки {inn} не найден, используем токен участника для доступа к linked GTIN")
                token = participant_token

            if not token:
                raise ValueError(f"токен True API для ИНН {inn} отсутствует в актуальном снимке S3")

            nk = NK(token=token, token_refresher=lambda: token_processor.refresh_token_for(inn, 'true_api'))
            feed = get_product_info_robust(nk, gtin)
            if not feed:
                raise ValueError(f"Не удалось получить информацию о товаре из НК (feedProduct) для GTIN {gtin}")

            f_res = feed.get('result', [])
            if isinstance(f_res, list) and len(f_res) > 0:
                f_res = f_res[0]
            else:
                raise ValueError(f"Пустой результат в feedProduct для GTIN {gtin}")

            is_set = f_res.get('is_set', False)
            cis_type = "SET" if is_set else "UNIT"
            logger.info(f"[*] Для GTIN {gtin} определен тип: {cis_type} (из НК, is_set={is_set})")
        else:
            logger.info(f"[*] Для GTIN {gtin} использован тип из задания: {cis_type}")

        # Формируем структуру заказа
        attr = OrderAttributes(
            productionOrderId=production_order_id,
            createMethodType="SELF_MADE",
            releaseMethodType="PRODUCTION",
            paymentType=2,
            contactPerson=contact
        )

        product = OrderProduct(
            gtin=gtin,
            quantity=quantity,
            serialNumberType="OPERATOR",
            templateId=47,
            cisType=cis_type
        )

        order = EmissionOrder(
            productGroup=group,
            attributes=attr,
            products=[product]
        )

        # Сохраняем в S3
        storage_emission = get_storage(emission_orders_path, s3_config)
        remote_path = f"{emission_orders_path.rstrip('/')}/{production_order_id}.json"

        # Временный локальный файл
        temp_local = Path(f"temp_order_{production_order_id}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            f.write(order.to_json())

        logger.info(f"[*] Выгрузка заказа на эмиссию в S3: {remote_path}")
        _publish_json_result(storage_emission, temp_local, remote_path)

        try: temp_local.unlink()
        except: pass

        return production_order_id

    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.error(f"[!] Ошибка в create_emission_task: {e}")
        return None

def sign_and_send_emission(production_order_id: str, signing_dir: str, timeout: int,
                  oms_id: str = None, client_token: str = None, *, document_signer=None):
    """
    Загружает заказ из S3, подписывает выбранным для ИНН способом и отправляет в СУЗ
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        emission_orders_path = config.get('emission_orders_path')
        emission_receipts_path = config.get('emission_receipts')

        if not all([emission_orders_path, emission_receipts_path]):
            raise RuntimeError("[!] В конфигурации отсутствуют необходимые пути (emission_orders_path, emission_receipts)")

        if config.get('operation_state_path'):
            receipt_root = config['emission_receipts']
            receipt_store = get_storage(receipt_root, s3_config)
            receipt_file = f"{receipt_root.rstrip('/')}/{production_order_id}.json"
            if receipt_store.exists(receipt_file):
                receipt = json.loads(receipt_store.read_text(receipt_file))
                if not isinstance(receipt, dict) or not receipt.get('orderId'):
                    raise RuntimeError('Existing receipt is invalid; resend blocked')
                return EmissionOrderreceipts(**receipt)

        storage_orders = get_storage(emission_orders_path, s3_config)
        order_path = f"{emission_orders_path.rstrip('/')}/{production_order_id}.json"

        if not storage_orders.exists(order_path):
            raise RuntimeError(f"[!] Файл заказа не найден: {order_path}")

        # 1. Устанавливаем тег status:processing
        logger.info(f"[*] Пометка заказа {production_order_id} как processing")
        storage_orders.mark_processing(order_path)

        # Загружаем заказ
        order_content = storage_orders.read_text(order_path)
        order_data = json.loads(order_content)

        # Для подписи/СУЗ нужен ИНН фактического участника, а не обязательно
        # владелец карточки GTIN. В контрактном производстве и subaccount
        # сценариях он хранится в производственном задании как
        # PasportData.Manufacturer_inn.
        gtin = order_data['products'][0]['gtin']
        production_orders_path = config.get('production_orders_path')
        base_path = os.path.dirname(os.path.abspath(__file__))
        db_path = os.path.join(base_path, 'gs1prefix_inn_db.json')
        inn = get_inn_by_gtin(gtin, db_path=db_path)

        if production_orders_path:
            storage_prod = get_storage(production_orders_path, s3_config)
            prod_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"
            if storage_prod.exists(prod_path):
                prod_data = json.loads(storage_prod.read_text(prod_path))
                manufacturer_inn = prod_data.get('Manufacturer_inn') or prod_data.get('PasportData', {}).get('Manufacturer_inn')
                if manufacturer_inn:
                    if inn and manufacturer_inn != inn:
                        logger.info(f"[*] GTIN принадлежит ИНН {inn}, для подписи/СУЗ используем Manufacturer_inn {manufacturer_inn}")
                    inn = manufacturer_inn

        if not inn:
            storage_orders.mark_error(order_path)
            raise RuntimeError(f"[!] Не удалось определить ИНН для GTIN {gtin}")

        # Сначала проверяем учетные данные
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))

        # Поиск подходящей организации
        final_oms_id = oms_id
        final_client_token = client_token

        if not final_oms_id or not final_client_token:
            found_org = None
            for o in org_manager.list():
                if o.inn == inn and o.oms_id:
                    found_org = o
                    break

            if not found_org:
                found_org = org_manager.find(inn=inn)

            if found_org:
                logger.info(f"[*] Используется профиль организации: {found_org.name}")
                final_oms_id = final_oms_id or found_org.oms_id
                final_client_token = final_client_token or found_org.connection_id

        if not final_oms_id or not final_client_token:
            storage_orders.mark_error(order_path)
            raise RuntimeError(f"[!] Недостаточно данных для ИНН {inn} (OMS ID или Client Token)")

        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(inn, purpose='suz', conid=final_client_token, oms_id=final_oms_id)

        if not token:
            storage_orders.mark_error(order_path)
            raise RuntimeError(f"[!] Активный токен для ИНН {inn} и Connection ID {final_client_token} не найден.")

        # 2. Подготовка к подписи
        unique_id = uuid.uuid4()
        body_filename = f"{inn}_{unique_id}_order.json"
        body_bytes = json.dumps(order_data, separators=(',', ':')).encode('utf-8')
        signer = document_signer if document_signer is not None else DocumentSigner(config)
        try:
            with signer.prepare(inn, body_bytes, body_filename, signing_dir, timeout) as signed:
                local_body_path = signed.body_path
                local_signature_path = signed.signature_path
                local_dir = local_body_path.parent
                # 3. Отправка в СУЗ
                suz_api = SUZ(token=token, omsId=final_oms_id, clientToken=final_client_token)
                logger.info(f"[*] Отправка заказа в СУЗ (omsId: {final_oms_id})...")
                before_external_request()
                result = suz_api.order_create(str(local_body_path), str(local_signature_path))

                # 4. Сохранение результата и обновление статуса
                if isinstance(result, EmissionOrderreceipts):
                    logger.info("[+++] Заказ успешно создан!")

                    if emission_receipts_path:
                        storage_receipts = get_storage(emission_receipts_path, s3_config)
                        remote_receipt_path = f"{emission_receipts_path.rstrip('/')}/{production_order_id}.json"

                        temp_receipt = local_dir / f"receipt_{unique_id}.json"
                        result.productionOrderId = production_order_id
                        remember_external_result(result)
                        with open(temp_receipt, 'w', encoding='utf-8') as f:
                            json.dump(result.to_dict(), f, indent=4)

                        logger.info(f"[*] Выгрузка чека в S3: {remote_receipt_path}")
                        _publish_json_result(storage_receipts, temp_receipt, remote_receipt_path)
                        try: temp_receipt.unlink()
                        except: pass

                    storage_orders.mark_finished(order_path)
                    return result
                else:
                    message = f"[!] Ошибка СУЗ: {result}"
                    logger.error(message)
                    storage_orders.mark_error(order_path)
                    raise RuntimeError(message)
        except SigningError:
            storage_orders.mark_error(order_path)
            raise

    except Exception as e:
        logger.error(f"[!] Ошибка в sign_and_send_emission: {e}")
        raise

def _local_emission_files(directory, order_id):
    # LocalStorage may rename data to status suffixes; never read its sidecars.
    suffixes = ('.json', '.processing', '.finished', '.error', '.ACTIVE', '.CLOSED', '.EXHAUSTED')
    return [directory / (order_id + suffix) for suffix in suffixes
            if (directory / (order_id + suffix)).is_file()]


def get_emission_kodes(order_id: str):
    """
    Получает коды маркировки для заказа, если он в статусе ACTIVE и еще не обрабатывался.
    """
    MAX_CODES_QTY = 10000
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        emissions_path = config.get('emissions_path')
        kodes_path = config.get('kodes')

        if not all([emissions_path, kodes_path]):
            logger.error("[!] В конфигурации отсутствуют необходимые пути (emissions_path, kodes)")
            return None

        storage_emissions = get_storage(emissions_path, s3_config)

        # Поиск файла статуса
        target_path = None
        if isinstance(storage_emissions, LocalStorage):
            p = Path(emissions_path)
            if not p.exists():
                logger.error(f"[!] Директория {emissions_path} не существует.")
                return None
            matches = _local_emission_files(p, order_id)
            if matches:
                target_path = str(matches[0])
        else:
            target_path = f"{emissions_path.rstrip('/')}/{order_id}.json"
            if not storage_emissions.exists(target_path):
                target_path = None

        if not target_path:
            logger.error(f"[!] Файл статуса для orderId {order_id} не найден в {emissions_path}")
            return None

        storage_kodes = get_storage(kodes_path, s3_config)
        output_path = f"{kodes_path.rstrip('/')}/{order_id}.json"
        if config.get('operation_state_path') and storage_kodes.exists(output_path):
            saved = json.loads(storage_kodes.read_text(output_path))
            _validate_codes_result(saved)
            return saved

        # Проверка на status:processing / finished
        is_processing = False
        if isinstance(storage_emissions, S3Storage):
            bucket, key = storage_emissions._parse_s3_url(target_path)
            try:
                resp = storage_emissions.s3.get_object_tagging(Bucket=bucket, Key=key)
                tags = {t['Key']: t['Value'] for t in resp.get('TagSet', [])}
                if tags.get('status') == 'processing':
                    is_processing = True
                if tags.get('status') == 'finished' and not config.get('operation_state_path'):
                    logger.info(f"[*] Заказ {order_id} уже обработан (status:finished).")
                    return {'bufferStatus': 'EXHAUSTED'}  # Возвращаем статус, как если бы он был скачен, чтобы не пытаться снова
            except Exception as e:
                logger.error(f"Ошибка при проверке тегов S3: {e}")
        elif isinstance(storage_emissions, LocalStorage):
            if target_path.endswith('.processing'):
                is_processing = True
            if target_path.endswith('.finished'):
                logger.info(f"[*] Заказ {order_id} уже обработан (status:finished).")
                return None

        if is_processing and not config.get('operation_state_path'):
            logger.info(f"[*] Заказ {order_id} уже в обработке.")
            return None

        # Читаем данные из файла статуса
        status_content = storage_emissions.read_text(target_path)
        status_data = json.loads(status_content)
        gtin = status_data.get('gtin')
        oms_id = status_data.get('omsId')
        production_order_id = status_data.get('productionOrderId')

        if not production_order_id:
             production_order_id = _find_production_order_id_by_suz_order_id(order_id)

        if not gtin or not oms_id:
            logger.error(f"[!] Не удалось получить gtin или omsId из файла {target_path}")
            return None

        # Инициализация API
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))

        found_org = None
        for o in org_manager.list():
            if o.oms_id == oms_id:
                found_org = o
                break

        if not found_org:
            logger.error(f"[!] Организация с omsId {oms_id} не найдена в базе my_orgs.")
            return None

        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(found_org.inn, purpose='suz', conid=found_org.connection_id, oms_id=oms_id)
        if not token:
            logger.error(f"[!] Активный UUID токен для ИНН {found_org.inn} не найден.")
            return None

        suz_api = SUZ(
            token=token, omsId=oms_id, clientToken=found_org.connection_id,
            token_refresher=lambda: token_processor.refresh_token_for(
                found_org.inn, 'suz', found_org.connection_id, oms_id=oms_id
            ),
        )

        # Проверяем статус в СУЗ
        logger.info(f"[*] Запрос актуального статуса из СУЗ для orderId: {order_id}, gtin: {gtin}")
        try:
            api_status_res = suz_api.order_status(order_id, gtin)
        except Exception as api_err:
            logger.error(f"[!] Ошибка API при запросе статуса: {api_err}")
            return None

        if not api_status_res or not isinstance(api_status_res, list):
            logger.error(f"[!] Некорректный ответ от API: {api_status_res}")
            return None

        api_status = api_status_res[0]
        if api_status.get('bufferStatus') == 'EXHAUSTED':
            logger.info(f"[*] Заказ {order_id} имеет статус {api_status.get('bufferStatus')}, он уже скачен. Пропуск.")
            if config.get('operation_state_path'):
                codes_res = _recover_codes_blocks(suz_api, order_id, gtin, api_status)
                remember_external_result(codes_res)
                _resume_codes(config, order_id, codes_res)
                return codes_res
            return api_status
        if api_status.get('bufferStatus') == 'REJECTED':
            _record_terminal_emission(config, order_id, api_status)
            logger.error('[TERMINAL] SUZ order rejected: %s', order_id)
            return api_status
        if api_status.get('bufferStatus') != 'ACTIVE':
            logger.info(f"[*] Заказ {order_id} имеет статус {api_status.get('bufferStatus')}, а не ACTIVE. Пропуск.")
            return None

        # Устанавливаем статус processing
        logger.info(f"[*] Пометка заказа {order_id} как processing")
        new_path = storage_emissions.mark_processing(target_path)
        if isinstance(storage_emissions, LocalStorage):
            target_path = new_path

        # Получаем коды
        available_codes = api_status.get('availableCodes', 0)

        if available_codes > MAX_CODES_QTY:
            error_msg = f"Количество доступных кодов ({available_codes}) превышает максимально допустимое ({MAX_CODES_QTY})"
            logger.error(f"[!] {error_msg}")
            storage_emissions.mark_error(target_path)
            raise ValueError(error_msg)

        if available_codes == 0:
            logger.info("[*] Доступных кодов нет (availableCodes=0). Завершение.")
            storage_emissions.mark_finished(target_path)
            return None

        logger.info(f"[*] Получение {available_codes} кодов из СУЗ...")
        try:
            before_external_request()
            codes_res = suz_api.codes(order_id, available_codes, gtin)
        except Exception as codes_err:
            logger.error(f"[!] Ошибка при получении кодов: {codes_err}")
            storage_emissions.mark_error(target_path)
            if config.get('operation_state_path'):
                raise
            return None

        if config.get('operation_state_path'):
            _validate_codes_result(codes_res, available_codes)
        remember_external_result(codes_res)

        # Сохранение кодов
        storage_kodes = get_storage(kodes_path, s3_config)
        output_path = f"{kodes_path.rstrip('/')}/{order_id}.json"

        temp_file = Path(f"temp_codes_{order_id}.json")
        with open(temp_file, 'w', encoding='utf-8') as f:
            json.dump(codes_res, f, indent=4)

        kodes_tags = {"print-status": "not-printed"}
        if production_order_id:
            kodes_tags["productionOrderId"] = production_order_id
        logger.info(f"[*] Выгрузка кодов в: {output_path}")
        _publish_json_result(storage_kodes, temp_file, output_path, kodes_tags)
        if not config.get('operation_state_path'):
            storage_kodes.set_tags(output_path, kodes_tags)

        # Пометка как finished
        logger.info(f"[*] Пометка заказа {order_id} как finished")
        storage_emissions.mark_finished(target_path)

        try: temp_file.unlink()
        except: pass

        return codes_res

    except ReconciliationRequired:
        raise
    except Exception as e:
        logger.error(f"[!] Ошибка в get_emission_kodes: {e}")
        if locals().get("config", {}).get("operation_state_path"):
            raise
        return None

def _find_production_order_id_by_suz_order_id(order_id: str):
    """
    Находит productionOrderId по привязке directMode в kodes либо статусу эмиссии.
    """
    config = load_config('suz_worker_config')
    if config.get('kodes'):
        from .direct_mode import direct_context
        context = direct_context(config, order_id, get_storage)
        if context:
            return context[0]
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        emissions_path = config.get('emissions_path')

        if not emissions_path:
            logger.error("[!] В конфигурации отсутствует emissions_path")
            return None

        storage_emissions = get_storage(emissions_path, s3_config)

        # Пытаемся найти файл статуса {order_id}.json
        target_path = None
        if isinstance(storage_emissions, LocalStorage):
            p = Path(emissions_path)
            if p.exists():
                # Читаем JSON, исключая служебные sidecar-файлы LocalStorage.
                matches = _local_emission_files(p, order_id)
                if matches:
                    target_path = str(matches[0])
        else:
            target_path = f"{emissions_path.rstrip('/')}/{order_id}.json"
            if not storage_emissions.exists(target_path):
                target_path = None

        if target_path:
            try:
                content = storage_emissions.read_text(target_path)
                data = json.loads(content)
                production_order_id = data.get('productionOrderId')
                if production_order_id:
                    logger.info(f"[*] Для orderId {order_id} найден productionOrderId: {production_order_id}")
                    return production_order_id
            except Exception as e:
                logger.error(f"Ошибка при чтении файла статуса {target_path}: {e}")

        return None
    except Exception as e:
        logger.error(f"[!] Ошибка в _find_production_order_id_by_suz_order_id: {e}")
        return None

def _get_participant_token():
    """
    Возвращает любой доступный токен True API для выполнения запросов к True API (product/info).
    Используется для определения владельца карточки товара (ИНН).
    """
    try:
        # Назначение client_token неоднозначно: True API читаем только из реестра.
        # Ищем доступного участника для чтения карточки товара.
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        tp = TokenProcessor(org_manager=org_manager)

        # Берем любой первый попавшийся активный токен True API
        for org in org_manager.list():
            if not getattr(org, 'inn', None):
                continue
            t = tp.get_token_value_for(org.inn, purpose='true_api')
            if t: return t

        return None
    except Exception as e:
        logger.error(f"[!] Ошибка в _get_participant_token: {e}")
        return None

def _get_order_id_from_receipt(production_order_id: str):
    """
    Получает SUZ orderId из чека эмиссии по production_order_id.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        production_path = config.get('production_orders_path')
        if production_path:
            path = production_path.rstrip('/') + '/' + production_order_id + '.json'
            store = get_storage(production_path, s3_config)
            if store.exists(path):
                production = json.loads(store.read_text(path))
                if production.get('directMode') is True:
                    from .direct_mode import direct_context
                    order_id = production['emissionDocumentId']
                    context = direct_context(config, order_id, get_storage)
                    if not context or context[0] != production_order_id:
                        raise ValueError('Direct emission binding is missing or inconsistent')
                    return order_id
        emission_receipts_path = config.get('emission_receipts')

        if not emission_receipts_path:
            logger.error("[!] В конфигурации отсутствует emission_receipts")
            return None

        storage_receipts = get_storage(emission_receipts_path, s3_config)
        receipt_path = f"{emission_receipts_path.rstrip('/')}/{production_order_id}.json"

        if not storage_receipts.exists(receipt_path):
            logger.error(f"[!] Чек эмиссии не найден: {receipt_path}")
            return None

        content = storage_receipts.read_text(receipt_path)
        data = json.loads(content)
        return data.get('orderId')
    except Exception as e:
        logger.error(f"[!] Ошибка в _get_order_id_from_receipt: {e}")
        return None

def get_product_info_robust(nk: NK, gtin: str, rd_info: bool = False):
    """
    Получает информацию о товаре, используя feedProduct с fallback на product_info.
    Маппит поля product_info к формату feedProduct.
    """
    feed = nk.feedProduct(gtin)
    if feed and feed.get('result'):
        return feed

    # Fallback на product_info (для GTIN через субаккаунт)
    product = nk.product_info(gtin, rd_info=rd_info)
    if product:
        # Маппинг полей
        mapped = {
            "is_set": product.get("isSet"),
            "tnved_code": product.get("tnVedCode10"),
            "good_name": product.get("name"),
            "owner_inn": product.get("inn"),
            "product_id": product.get("gtin"), # product_info не дает внутреннего ID, используем GTIN
            "gtin": product.get("gtin"),
            "_raw": product
        }
        return {"result": [mapped]}

    return None

def format_date_suz(date_str: str) -> str:
    """Преобразует дату из dd.mm.yyyy в yyyy-MM-dd"""
    if not date_str:
        return None
    try:
        # Пробуем dd.mm.yyyy
        if '.' in date_str:
            parts = date_str.split('.')
            if len(parts) == 3:
                return f"{parts[2]}-{parts[1]}-{parts[0]}"
        return date_str
    except:
        return date_str

def create_virtual_utilisation_task(order_id: str, group: str, production_date: str = None, expiration_date: str = None):
    """
    Обертка для create_utilisation_task.
    Делает заказ на утилизацию только в том случае, если коды были эмитированы
    в рамках виртуального заказа на производство.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        production_orders_path = config.get('production_orders_path')

        if not production_orders_path:
            logger.error("[!] В конфигурации отсутствует production_orders_path")
            return None

        # 1. Находим production_order_id через чек эмиссии
        production_order_id = _find_production_order_id_by_suz_order_id(order_id)

        if not production_order_id:
            logger.error(f"[!] Не удалось найти production_order_id для orderId: {order_id}")
            return None

        # 2. Загружаем производственный заказ
        storage_prod = get_storage(production_orders_path, s3_config)
        prod_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"

        if not storage_prod.exists(prod_path):
            logger.error(f"[!] Файл производственного заказа {production_order_id} не найден.")
            return None

        prod_data = json.loads(storage_prod.read_text(prod_path))

        # 3. Десериализация и проверка на виртуальность
        pasport_raw = prod_data.get('PasportData', {})
        # Фильтруем поля для PasportData
        sig_pasport = inspect.signature(PasportData.__init__)
        valid_fields_pasport = {k for k, v in sig_pasport.parameters.items() if k != 'self'}
        pasport_data_filtered = {k: v for k, v in pasport_raw.items() if k in valid_fields_pasport}
        # Для обязательных полей, которых нет в JSON, подставляем пустую строку, чтобы избежать TypeError
        for field_name in valid_fields_pasport:
            if (field_name not in pasport_data_filtered
                    and sig_pasport.parameters[field_name].default is inspect.Parameter.empty):
                pasport_data_filtered[field_name] = ""

        pasport_obj = PasportData(**pasport_data_filtered)

        # Собираем ProductionOrder
        po_obj = ProductionOrder(
            Article=prod_data.get('Article', ''),
            Gtin=prod_data.get('Gtin', ''),
            Quantity=str(prod_data.get('Quantity', '0')),
            PasportData=pasport_obj,
            virtual=prod_data.get('virtual', False)
        )

        if po_obj.virtual:
            logger.info(f"[*] Заказ {production_order_id} является виртуальным. Продолжаем создание задачи утилизации.")
            res = create_utilisation_task(order_id, group, production_date, expiration_date, production_order_id=production_order_id)
            if res is None:
                return None
        else:
            logger.info(f"[*] Заказ {production_order_id} НЕ является виртуальным. Пропуск создания задачи утилизации.")

        return po_obj

    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.error(f"[!] Ошибка в create_virtual_utilisation_task: {e}")
        return None

def create_virtual_introduce_task(order_id: str, group: str, production_date: str = None):
    """
    Обертка для create_introduce_task.
    Делает заказ на ввод в оборот только в том случае, если коды были эмитированы
    в рамках виртуального заказа на производство.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        production_orders_path = config.get('production_orders_path')

        if not production_orders_path:
            logger.error("[!] В конфигурации отсутствует production_orders_path")
            return None

        # 1. Находим production_order_id через чек эмиссии
        production_order_id = _find_production_order_id_by_suz_order_id(order_id)

        if not production_order_id:
            logger.error(f"[!] Не удалось найти production_order_id для orderId: {order_id}")
            return None

        # 2. Загружаем производственный заказ
        storage_prod = get_storage(production_orders_path, s3_config)
        prod_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"

        if not storage_prod.exists(prod_path):
            logger.error(f"[!] Файл производственного заказа {production_order_id} не найден.")
            return None

        prod_data = json.loads(storage_prod.read_text(prod_path))

        # 3. Десериализация и проверка на виртуальность
        pasport_raw = prod_data.get('PasportData', {})
        # Фильтруем поля для PasportData
        sig_pasport = inspect.signature(PasportData.__init__)
        valid_fields_pasport = {k for k, v in sig_pasport.parameters.items() if k != 'self'}
        pasport_data_filtered = {k: v for k, v in pasport_raw.items() if k in valid_fields_pasport}
        # Для обязательных полей, которых нет в JSON, подставляем пустую строку, чтобы избежать TypeError
        for field_name in valid_fields_pasport:
            if (field_name not in pasport_data_filtered
                    and sig_pasport.parameters[field_name].default is inspect.Parameter.empty):
                pasport_data_filtered[field_name] = ""

        pasport_obj = PasportData(**pasport_data_filtered)

        # Собираем ProductionOrder
        po_obj = ProductionOrder(
            Article=prod_data.get('Article', ''),
            Gtin=prod_data.get('Gtin', ''),
            Quantity=str(prod_data.get('Quantity', '0')),
            PasportData=pasport_obj,
            virtual=prod_data.get('virtual', False)
        )

        if po_obj.virtual:
            logger.info(f"[*] Заказ {production_order_id} является виртуальным. Продолжаем создание задачи ввода в оборот.")
            res = create_introduce_task(order_id, group, production_date)
            if res is None:
                return None
        else:
            logger.info(f"[*] Заказ {production_order_id} НЕ является виртуальным. Пропуск создания задачи ввода в оборот.")

        return po_obj

    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.error(f"[!] Ошибка в create_virtual_introduce_task: {e}")
        return None

def create_utilisation_task_from_report(production_order_id: str, group: str = "chemistry"):
    """
    Создает задачу на отчет о нанесении на основе отчета оборудования.
    Извлекает коды КМ из отчета оборудования и создает задачу.
    """
    try:
        from urllib.parse import urlparse, unquote
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        equipment_tasks_path = config.get('equipment-tasks')
        equipment_reports_path = config.get('equipment-reports')
        production_orders_path = config.get('production_orders_path')
        utilisation_tasks_path = config.get('utilisation_tasks_path')

        if not all([equipment_tasks_path, equipment_reports_path, production_orders_path, utilisation_tasks_path]):
            logger.error("[!] В конфигурации отсутствуют необходимые пути (equipment-tasks, equipment-reports, production_orders_path, utilisation_tasks_path)")
            return None

        storage_util = get_storage(utilisation_tasks_path, s3_config)
        stem = production_order_id[:-5] if production_order_id.lower().endswith('.json') else production_order_id
        remote_path = f"{utilisation_tasks_path.rstrip('/')}/{stem}.json"
        if storage_util.exists(remote_path):
            logger.info("[*] Существующее задание на нанесение сохранено без изменений: %s", remote_path)
            return production_order_id

        # 1. Находим задание на оборудование
        storage_tasks = get_storage(equipment_tasks_path, s3_config)
        task_filename = production_order_id if production_order_id.lower().endswith('.json') else f"{production_order_id}.json"
        task_path = f"{equipment_tasks_path.rstrip('/')}/{task_filename}"

        if not storage_tasks.exists(task_path):
            logger.error(f"[!] Задание на оборудование не найдено: {task_path}")
            return None

        task_content = storage_tasks.read_text(task_path)
        task_data = json.loads(task_content)

        # Получаем ссылку на отчет
        signed_link = task_data.get('task-export-signed-link') or task_data.get('task_export_signed_link')
        if not signed_link:
            logger.error(f"[!] В задании {production_order_id} не найден ключ task-export-signed-link")
            return None

        # Извлекаем имя файла отчета
        parsed_url = urlparse(signed_link)
        report_filename = unquote(os.path.basename(parsed_url.path))

        # 2. Получаем отчет оборудования
        storage_reports = get_storage(equipment_reports_path, s3_config)
        report_path = f"{equipment_reports_path.rstrip('/')}/{report_filename}"

        if not storage_reports.exists(report_path):
            logger.error(f"[!] Отчет оборудования не найден: {report_path}")
            return None

        report_content = storage_reports.read_text(report_path)
        report_data = json.loads(report_content)

        # Извлекаем коды
        codes = extract_full_product_codes(report_data)
        if not codes:
            logger.warning(f"[*] Отчет {report_filename} не содержит кодов.")
            return None

        # 3. Получаем даты из производственного заказа
        storage_prod = get_storage(production_orders_path, s3_config)
        prod_path = f"{production_orders_path.rstrip('/')}/{task_filename}"

        auto_prod_date = None
        auto_exp_date = None
        pasport = {}

        if storage_prod.exists(prod_path):
            prod_data = json.loads(storage_prod.read_text(prod_path))
            pasport = prod_data.get('PasportData', {})
            auto_prod_date = format_date_suz(pasport.get('Batch_date_production'))
            auto_exp_date = format_date_suz(pasport.get('Batch_date_expired'))
            logger.info(f"[+] Извлечены даты: prod={auto_prod_date}, exp={auto_exp_date}")
        else:
            logger.warning(f"[!] Файл производственного заказа {prod_path} не найден.")

        # 4. Формируем отчет
        attributes = build_utilisation_attributes(
            group, pasport, config, auto_prod_date, auto_exp_date
        )

        report = UtilisationReport(
            productGroup=group,
            sntins=codes,
            attributes=attributes,
            productionOrderId=production_order_id
        )

        # 5. Сохраняем
        temp_local = Path(f"temp_util_rep_{stem}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            f.write(report.to_json())

        logger.info(f"[*] Выгрузка задачи на отчет о нанесении в S3: {remote_path}")
        _publish_json_result(storage_util, temp_local, remote_path)

        try: temp_local.unlink()
        except: pass

        return production_order_id

    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.error(f"[!] Ошибка в create_utilisation_task_from_report: {e}")
        return None

def create_introduce_task_from_report(production_order_id: str, group: str = None):
    """
    Создает задачу на ввод в оборот на основе отчета оборудования.
    """
    try:
        from urllib.parse import urlparse, unquote
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        equipment_tasks_path = config.get('equipment-tasks')
        equipment_reports_path = config.get('equipment-reports')
        production_orders_path = config.get('production_orders_path')
        introduce_tasks_path = config.get('introduce-tasks')
        emission_orders_path = config.get('emission_orders_path')

        if not all([equipment_tasks_path, equipment_reports_path, production_orders_path, introduce_tasks_path]):
            logger.error("[!] В конфигурации отсутствуют необходимые пути (equipment-tasks, equipment-reports, production_orders_path, introduce-tasks)")
            return None

        # 1. Находим задание на оборудование
        storage_tasks = get_storage(equipment_tasks_path, s3_config)
        task_filename = production_order_id if production_order_id.lower().endswith('.json') else f"{production_order_id}.json"
        task_path = f"{equipment_tasks_path.rstrip('/')}/{task_filename}"

        if not storage_tasks.exists(task_path):
            logger.error(f"[!] Задание на оборудование не найдено: {task_path}")
            return None

        task_content = storage_tasks.read_text(task_path)
        task_data = json.loads(task_content)

        # Получаем ссылку на отчет
        signed_link = task_data.get('task-export-signed-link') or task_data.get('task_export_signed_link')
        if not signed_link:
            logger.error(f"[!] В задании {production_order_id} не найден ключ task-export-signed-link")
            return None

        # Извлекаем имя файла отчета
        parsed_url = urlparse(signed_link)
        report_filename = unquote(os.path.basename(parsed_url.path))

        # 2. Получаем отчет оборудования
        storage_reports = get_storage(equipment_reports_path, s3_config)
        report_path = f"{equipment_reports_path.rstrip('/')}/{report_filename}"

        if not storage_reports.exists(report_path):
            logger.error(f"[!] Отчет оборудования не найден: {report_path}")
            return None

        report_content = storage_reports.read_text(report_path)
        report_data = json.loads(report_content)

        # Извлекаем коды
        codes = extract_full_product_codes(report_data)
        if not codes:
            logger.warning(f"[*] Отчет {report_filename} не содержит кодов.")
            return None

        # 3. Определяем GTIN и дату производства
        gtin = None
        first_code = codes[0]
        if first_code.startswith('01'):
            gtin = first_code[2:16]
        else:
            logger.error(f"[!] Не удалось определить GTIN из кода: {first_code}")
            return None

        storage_prod = get_storage(production_orders_path, s3_config)
        prod_path = f"{production_orders_path.rstrip('/')}/{task_filename}"

        auto_prod_date = None
        found_group = group

        if storage_prod.exists(prod_path):
            prod_data = json.loads(storage_prod.read_text(prod_path))
            pasport = prod_data.get('PasportData', {})
            auto_prod_date = format_date_suz(pasport.get('Batch_date_production'))
            logger.info(f"[+] Извлечена дата производства: {auto_prod_date}")

            # Пытаемся получить группу из заказа на эмиссию
            if emission_orders_path:
                storage_em_orders = get_storage(emission_orders_path, s3_config)
                em_order_path = f"{emission_orders_path.rstrip('/')}/{task_filename}"
                if storage_em_orders.exists(em_order_path):
                    em_data = json.loads(storage_em_orders.read_text(em_order_path))
                    found_group = em_data.get('productGroup') or found_group
                    logger.debug(f"[*] Определена товарная группа из заказа: {found_group}")
        else:
            logger.warning(f"[!] Файл производственного заказа {prod_path} не найден.")

        if not auto_prod_date:
            logger.error("[!] Не удалось определить дату производства")
            return None

        # 4. Получаем ИНН
        base_path = os.path.dirname(os.path.abspath(__file__))
        inn = get_inn_by_gtin(gtin, db_path=os.path.join(base_path, 'gs1prefix_inn_db.json'))
        participant_token = None
        if not inn:
            logger.warning(f"[*] GTIN {gtin} не найден в локальной базе GS1. Пробуем через True API...")
            participant_token = _get_participant_token()
            if participant_token:
                temp_nk = NK(token=participant_token)
                p_info = temp_nk.product_info(gtin)
                if p_info:
                    inn = p_info.get('inn')
                    if inn:
                        logger.info(f"[*] ИНН {inn} определен через True API для GTIN {gtin}")

        if not inn:
            logger.error(f"[!] Не удалось определить ИНН для GTIN {gtin}")
            return None

        # 5. Получаем данные из НК (ТН ВЭД и разрешительные документы)
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(inn, purpose='true_api')

        if not token:
            logger.error(f"[!] токен True API для ИНН {inn} не найден")
            return None

        nk = NK(token=token, token_refresher=lambda: token_processor.refresh_token_for(inn, 'true_api'))
        feed = get_product_info_robust(nk, gtin, rd_info=True)
        if not feed:
            logger.error(f"[!] Не удалось получить информацию из НК для GTIN {gtin}")
            return None

        f_res = feed.get('result', {})
        if isinstance(f_res, list) and len(f_res) > 0:
            f_res = f_res[0]

        tnved = feed.get('tnved_code') or f_res.get('tnvedCode') or f_res.get('tnved_code')
        if not tnved and 'good_attrs' in f_res:
            for attr in f_res['good_attrs']:
                if attr.get('attr_id') == 13933 or attr.get('attr_name') == 'Код ТНВЭД':
                    tnved = attr.get('attr_value')
                    break

        if not tnved and 'categories' in f_res:
            for cat in f_res['categories']:
                cat_name = cat.get('cat_name', '')
                if cat_name and cat_name[0].isdigit():
                    potential_tnved = cat_name.split(' ')[0]
                    if len(potential_tnved) >= 4:
                        tnved = potential_tnved
                        break

        if not tnved:
            logger.error(f"[!] Не удалось получить код ТН ВЭД для GTIN {gtin}")
            return None

        # Получаем разрешительные документы через специальный метод (с фильтрацией Прекращен)
        permit_data = nk.get_active_permit_documents_by_gtin(gtin, product=f_res.get('_raw'))
        permits = [GtinDocument(
            certificate_number=p['number'],
            certificate_date=p['date'],
            certificate_type=p['type']
        ) for p in permit_data]

        if not permits:
            logger.error(f"[!] Отсутствует разрешительная документация для GTIN {gtin}")
            return None

        # 6. Формируем сообщение
        introduce_products = []
        for code in codes:
            clean_code = code.split('\u001d')[0]
            introduce_products.append(IntroduceProduct(
                uit_code=clean_code,
                tnved_code=tnved,
                certificate_document_data=permits
            ))

        message = IntroduceMessage(
            production_date=auto_prod_date,
            owner_inn=inn,
            producer_inn=inn,
            participant_inn=inn,
            products=introduce_products,
            productionOrderId=production_order_id
        )

        # 7. Сохраняем
        storage_intro = get_storage(introduce_tasks_path, s3_config)
        stem = production_order_id[:-5] if production_order_id.lower().endswith('.json') else production_order_id
        remote_path = f"{introduce_tasks_path.rstrip('/')}/{stem}.json"

        temp_local = Path(f"temp_intro_rep_{stem}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            f.write(message.to_json())

        logger.info(f"[*] Выгрузка задачи на ввод в оборот в S3: {remote_path}")
        _publish_json_result(storage_intro, temp_local, remote_path)

        try: temp_local.unlink()
        except: pass

        return production_order_id

    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.exception(f"[!] Ошибка в create_introduce_task_from_report: {e}")
        return None

def create_utilisation_task(order_id: str, group: str, production_date: str = None, expiration_date: str = None, production_order_id: str = None):
    """
    Создает задачу на отчет о нанесении на основе полученных кодов.
    Пытается автоматически найти даты в исходном производственном заказе.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        kodes_path = config.get('kodes')
        utilisation_tasks_path = config.get('utilisation_tasks_path')
        emission_receipts_path = config.get('emission_receipts')
        production_orders_path = config.get('production_orders_path')

        if not all([kodes_path, utilisation_tasks_path]):
            logger.error("[!] В конфигурации отсутствуют пути (kodes, utilisation_tasks_path)")
            return None

        storage_util = get_storage(utilisation_tasks_path, s3_config)
        remote_path = f"{utilisation_tasks_path.rstrip('/')}/{order_id}.json"
        if storage_util.exists(remote_path):
            validate_direct_document(config, order_id,
                json.loads(storage_util.read_text(remote_path)), 'utilisation', get_storage)
            logger.info("[*] Существующее задание на нанесение сохранено без изменений: %s", remote_path)
            return order_id

        storage_kodes = get_storage(kodes_path, s3_config)
        kodes_file_path = f"{kodes_path.rstrip('/')}/{order_id}.json"

        if not storage_kodes.exists(kodes_file_path):
            logger.error(f"[!] Файл кодов не найден: {kodes_file_path}")
            return None

        codes_data = json.loads(storage_kodes.read_text(kodes_file_path))
        codes = codes_data.get('codes', [])

        if not codes:
            logger.error(f"[!] В файле {kodes_file_path} нет кодов")
            return None

        # 1. Попытка найти даты автоматически
        auto_prod_date = production_date
        auto_exp_date = expiration_date
        pasport = {}

        # Read the passport even when both dates were supplied explicitly:
        # its alcoholVolume takes precedence over the group default.
        if group == 'chemistry' or not auto_prod_date or not auto_exp_date:
            logger.info(f"[*] Поиск паспорта в исходном заказе для orderId: {order_id}")
            if not production_order_id:
                production_order_id = _find_production_order_id_by_suz_order_id(order_id)

            if production_order_id and production_orders_path:
                storage_prod = get_storage(production_orders_path, s3_config)
                prod_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"
                if storage_prod.exists(prod_path):
                    prod_data = json.loads(storage_prod.read_text(prod_path))
                    pasport = prod_data.get('PasportData', {})
                    if not auto_prod_date:
                        auto_prod_date = format_date_suz(pasport.get('Batch_date_production'))
                    if not auto_exp_date:
                        auto_exp_date = format_date_suz(pasport.get('Batch_date_expired'))
                    logger.info(f"[+] Извлечены даты: prod={auto_prod_date}, exp={auto_exp_date}")
                else:
                    logger.warning(f"[!] Файл производственного заказа {production_order_id} не найден по пути {prod_path}")

        # Определяем GTIN по первому коду (01 + 14 цифр)
        first_code = codes[0]
        if first_code.startswith('01'):
            gtin = first_code[2:16]
        else:
            logger.error(f"[!] Не удалось определить GTIN из кода: {first_code}")
            return None

        # Формируем атрибуты
        # participantId ИСКЛЮЧЕН, так как это вызывает ошибку 400 в СУЗ,
        # но если мы нашли manufacturer_inn, можно попробовать (или оставить исключенным)
        # В примере пользователя participantId отсутствовал в успешно принятом JSON.

        attributes = build_utilisation_attributes(
            group, pasport, config, auto_prod_date, auto_exp_date
        )

        report = UtilisationReport(
            productGroup=group,
            sntins=codes,
            attributes=attributes,
            productionOrderId=production_order_id
        )

        # Сохраняем в S3
        is_direct = validate_direct_document(config, order_id, json.loads(report.to_json()), 'utilisation', get_storage)
        temp_local = Path(f"temp_util_{order_id}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            f.write(report.to_json())

        logger.info(f"[*] Выгрузка задачи на отчет о нанесении в S3: {remote_path}")
        if is_direct:
            publish_once(storage_util, remote_path, temp_local.read_text(encoding='utf-8'))
        else:
            _publish_json_result(storage_util, temp_local, remote_path)

        try: temp_local.unlink()
        except: pass

        return order_id

    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.error(f"[!] Ошибка в create_utilisation_task: {e}")
        return None

def sign_and_send_utilisation(order_id: str, signing_dir: str, timeout: int,
                            oms_id: str = None, client_token: str = None, *, document_signer=None):
    """
    Загружает задачу отчета о нанесении, подписывает и отправляет в СУЗ
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        utilisation_tasks_path = config.get('utilisation_tasks_path')
        utilisation_receipts_path = config.get('utilisation_receipts')

        if not all([utilisation_tasks_path, utilisation_receipts_path]):
            raise RuntimeError("[!] В конфигурации отсутствуют пути (utilisation_tasks_path, utilisation_receipts)")

        if config.get('operation_state_path'):
            receipt_root = config['utilisation_receipts']
            receipt_store = get_storage(receipt_root, s3_config)
            receipt_file = f"{receipt_root.rstrip('/')}/{order_id}.json"
            if receipt_store.exists(receipt_file):
                receipt = json.loads(receipt_store.read_text(receipt_file))
                if not isinstance(receipt, dict) or not receipt.get('reportId'):
                    raise RuntimeError('Existing receipt is invalid; resend blocked')
                return receipt['reportId']

        storage_tasks = get_storage(utilisation_tasks_path, s3_config)
        task_path = f"{utilisation_tasks_path.rstrip('/')}/{order_id}.json"

        if not storage_tasks.exists(task_path):
            raise RuntimeError(f"[!] Файл задачи не найден: {task_path}")

        # Помечаем как processing
        storage_tasks.mark_processing(task_path)

        task_content = storage_tasks.read_text(task_path)
        task_data = json.loads(task_content)
        validate_direct_document(config, order_id, task_data, 'utilisation', get_storage)
        production_order_id = task_data.pop('productionOrderId', None)

        # Получаем ИНН участника для подписи отчета о нанесении. В linked GTIN
        # код товара может принадлежать чужой карточке, поэтому приоритетно
        # берем participantId из задачи, затем Manufacturer_inn из исходного
        # производственного задания.
        inn = task_data.get('attributes', {}).get('participantId')
        if not inn and production_order_id:
            production_orders_path = config.get('production_orders_path')
            if production_orders_path:
                storage_prod = get_storage(production_orders_path, s3_config)
                prod_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"
                if storage_prod.exists(prod_path):
                    prod_data = json.loads(storage_prod.read_text(prod_path))
                    inn = prod_data.get('Manufacturer_inn') or prod_data.get('PasportData', {}).get('Manufacturer_inn')
                    if inn:
                        logger.info(f"[*] Для отчета о нанесении используем Manufacturer_inn из производственного задания: {inn}")
        if not inn:
             first_code = task_data['sntins'][0]
             gtin = first_code[2:16] if first_code.startswith('01') else None
             base_path = os.path.dirname(os.path.abspath(__file__))
             inn = get_inn_by_gtin(gtin, db_path=os.path.join(base_path, 'gs1prefix_inn_db.json'))

        if not inn:
            storage_tasks.mark_error(task_path)
            raise RuntimeError(f"[!] Не удалось определить ИНН для задачи {order_id}")

        # Разрешение учетных данных
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))

        final_oms_id = oms_id
        final_client_token = client_token

        if not final_oms_id or not final_client_token:
            found_org = None
            for o in org_manager.list():
                if o.inn == inn and o.oms_id:
                    found_org = o
                    break
            if not found_org:
                found_org = org_manager.find(inn=inn)

            if found_org:
                final_oms_id = final_oms_id or found_org.oms_id
                final_client_token = final_client_token or found_org.connection_id

        if not final_oms_id or not final_client_token:
            storage_tasks.mark_error(task_path)
            raise RuntimeError(f"[!] Недостаточно данных для ИНН {inn}")

        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(inn, purpose='suz', conid=final_client_token, oms_id=final_oms_id)

        if not token:
            storage_tasks.mark_error(task_path)
            raise RuntimeError("[!] Токен не найден.")

        # Подпись
        unique_id = uuid.uuid4()
        body_filename = f"{inn}_{unique_id}_utilisation.json"
        body_bytes = json.dumps(task_data, separators=(',', ':')).encode('utf-8')
        signer = document_signer if document_signer is not None else DocumentSigner(config)
        try:
            with signer.prepare(inn, body_bytes, body_filename, signing_dir, timeout) as signed:
                local_body_path = signed.body_path
                local_signature_path = signed.signature_path
                local_dir = local_body_path.parent
                # Отправка
                suz_api = SUZ(token=token, omsId=final_oms_id, clientToken=final_client_token)
                logger.info(f"[*] Отправка отчета в СУЗ (orderId: {order_id})...")
                before_external_request()
                report_id = suz_api.utilisation_send(str(local_body_path), str(local_signature_path), orderId=order_id)

                if report_id and not report_id.startswith('{') and 'Error' not in report_id:
                    logger.info(f"[+++] Отчет принят! ID: {report_id}")

                    storage_receipts = get_storage(utilisation_receipts_path, s3_config)
                    remote_receipt_path = f"{utilisation_receipts_path.rstrip('/')}/{order_id}.json"

                    temp_receipt = local_dir / f"receipt_util_{unique_id}.json"
                    with open(temp_receipt, 'w', encoding='utf-8') as f:
                        json.dump({
                            "reportId": report_id,
                            "orderId": order_id,
                            "omsId": final_oms_id,
                            "productionOrderId": production_order_id
                        }, f, indent=4)

                    remember_external_result(json.loads(temp_receipt.read_text()))
                    _publish_json_result(storage_receipts, temp_receipt, remote_receipt_path)
                    storage_tasks.mark_finished(task_path)
                    try: temp_receipt.unlink()
                    except: pass

                    return report_id
                else:
                    message = f"[!] Ошибка СУЗ: {report_id}"
                    logger.error(message)
                    storage_tasks.mark_error(task_path)
                    raise RuntimeError(message)
        except SigningError:
            storage_tasks.mark_error(task_path)
            raise

    except Exception as e:
        logger.error(f"[!] Ошибка в sign_and_send_utilisation: {e}")
        raise

def update_emission_order_status(production_order_id: str):
    """
    Получает статус заказа из СУЗ и сохраняет его в S3
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        emission_receipts_path = config.get('emission_receipts')
        production_orders_path = config.get('production_orders_path')
        emissions_path = config.get('emissions_path')

        if not all([emission_receipts_path, production_orders_path, emissions_path]):
            logger.error("[!] В конфигурации отсутствуют необходимые пути (emission_receipts, production_orders_path, emissions_path)")
            return None

        # 1. Загружаем чек заказа на эмиссию
        storage_receipts = get_storage(emission_receipts_path, s3_config)
        receipt_path = f"{emission_receipts_path.rstrip('/')}/{production_order_id}.json"

        if not storage_receipts.exists(receipt_path):
            logger.error(f"[!] Файл чека не найден: {receipt_path}")
            return None

        receipt_data = json.loads(storage_receipts.read_text(receipt_path))
        order_id = receipt_data.get('orderId')
        oms_id = receipt_data.get('omsId')

        # 2. Загружаем производственный заказ для получения GTIN
        storage_production = get_storage(production_orders_path, s3_config)
        prod_order_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"

        if not storage_production.exists(prod_order_path):
            logger.error(f"[!] Файл производственного заказа не найден: {prod_order_path}")
            return None

        prod_data = json.loads(storage_production.read_text(prod_order_path))
        gtin = prod_data.get('Gtin')

        if not all([order_id, oms_id, gtin]):
            logger.error(f"[!] Не удалось получить все данные (orderId, omsId, gtin) для {production_order_id}")
            return None

        # 3. Инициализация API и получение статуса
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))

        # Ищем организацию по oms_id
        found_org = None
        for o in org_manager.list():
            if o.oms_id == oms_id:
                found_org = o
                break

        if not found_org:
            logger.error(f"[!] Организация с omsId {oms_id} не найдена в базе.")
            return None

        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(found_org.inn, purpose='suz', conid=found_org.connection_id, oms_id=oms_id)

        if not token:
            logger.error(f"[!] Активный токен для ИНН {found_org.inn} не найден.")
            return None

        suz_api = SUZ(
            token=token, omsId=oms_id, clientToken=found_org.connection_id,
            token_refresher=lambda: token_processor.refresh_token_for(
                found_org.inn, 'suz', found_org.connection_id, oms_id=oms_id
            ),
        )
        logger.info(f"[*] Запрос статуса для orderId: {order_id}, gtin: {gtin}")

        try:
            status_response = suz_api.order_status(order_id, gtin)
        except Exception as api_err:
            logger.error(f"[!] Ошибка при запросе статуса: {api_err}")
            return str(api_err)

        if not status_response or not isinstance(status_response, list):
            logger.error(f"[!] Получен некорректный ответ от СУЗ: {status_response}")
            return str(status_response)

        # Берем первый элемент статуса
        status_data = status_response[0]
        if status_data.get('bufferStatus') == 'REJECTED':
            _record_terminal_emission(config, production_order_id, status_data)

        # Фильтруем поля для инициализации dataclass, на случай появления новых полей в API
        sig = inspect.signature(EmissionOrderStatus.__init__)
        valid_fields = {k for k, v in sig.parameters.items() if k != 'self'}
        filtered_data = {k: v for k, v in status_data.items() if k in valid_fields}

        status_obj = EmissionOrderStatus(**filtered_data)
        status_obj.productionOrderId = production_order_id

        # 4. Сохранение результата
        storage_emissions = get_storage(emissions_path, s3_config)
        output_filename = f"{order_id}.json"
        output_path = f"{emissions_path.rstrip('/')}/{output_filename}"

        # Временный локальный файл
        temp_local = Path(f"temp_status_{order_id}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            f.write(status_obj.to_json())

        logger.info(f"[*] Сохранение статуса в {output_path}")
        if (not config.get('operation_state_path') or not storage_emissions.exists(output_path)
                or json.loads(storage_emissions.read_text(output_path)) != json.loads(temp_local.read_text())):
            storage_emissions.upload(str(temp_local), output_path)

        # Установка тегов/расширения
        storage_emissions.set_tags(output_path, {"bufferStatus": status_obj.bufferStatus})

        try: temp_local.unlink()
        except: pass

        return status_obj

    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.error(f"[!] Ошибка в update_emission_order_status: {e}")
        return str(e)

def _validate_pallet_assignments(
    *,
    report_data,
    task_data,
):
    """Validate assigned pallet SSCCs and return the one used for legacy v1."""
    report_version = get_equipment_report_version(report_data)
    task_report_version = task_data.get('reportSchemaVersion')
    if task_report_version is not None:
        try:
            task_report_version = int(task_report_version)
        except (TypeError, ValueError) as e:
            raise AggregationBuildError(
                "task.reportSchemaVersion must be 1 or 2"
            ) from e
        if task_report_version not in (1, 2):
            raise AggregationBuildError(
                "task.reportSchemaVersion must be 1 or 2"
            )
        if task_report_version != report_version:
            raise AggregationBuildError(
                f"Equipment report schemaVersion {report_version} does not "
                f"match task.reportSchemaVersion {task_report_version}"
            )

    raw_assigned = task_data.get('palletNumbers')
    if raw_assigned is None:
        legacy_value = (
            task_data.get('palletNumber')
            or task_data.get('palletSSCC')
            or task_data.get('palletSscc')
        )
        raw_assigned = [legacy_value] if legacy_value else []

    if not isinstance(raw_assigned, list):
        raise AggregationBuildError("task.palletNumbers must be an array")

    assigned = []
    for pallet_index, value in enumerate(raw_assigned):
        normalized = normalize_sscc(
            value,
            f"task.palletNumbers[{pallet_index}]",
        )
        if normalized in assigned:
            raise AggregationBuildError(
                f"Duplicate assigned pallet SSCC: {normalized}"
            )
        assigned.append(normalized)

    if report_version == 2:
        if not assigned:
            raise AggregationBuildError(
                "task.palletNumbers is required for schemaVersion=2"
            )

        for pallet_index, pallet in enumerate(
            iter_equipment_report_pallets(report_data)
        ):
            reported = normalize_sscc(
                pallet.get('palletNumber'),
                f"readyPallet[{pallet_index}].palletNumber",
            )
            if reported not in assigned:
                raise AggregationBuildError(
                    f"readyPallet[{pallet_index}].palletNumber was not "
                    "assigned in task.palletNumbers"
                )
        return None

    if len(assigned) > 1:
        raise AggregationBuildError(
            "Legacy v1 report can use exactly one assigned pallet SSCC"
        )

    report_value = report_data.get('palletNumber')
    if report_value:
        reported = normalize_sscc(report_value, "palletNumber")
        if assigned and reported != assigned[0]:
            raise AggregationBuildError(
                "Legacy report palletNumber does not match task.palletNumbers[0]"
            )
        if not assigned:
            raise AggregationBuildError(
                "Legacy report palletNumber was not assigned in the task"
            )

    return assigned[0][2:] if assigned else None


def create_aggregation_report(task_uuid: str, inn_override: str = None):
    """
    Создает отчет об агрегации для ЛК на основе отчета оборудования.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        equipment_tasks_path = config.get('equipment-tasks')
        equipment_reports_path = config.get('equipment-reports')
        agg_tasks_path = config.get('agg-tasks')

        if not all([equipment_tasks_path, equipment_reports_path, agg_tasks_path]):
            logger.error("[!] В конфигурации отсутствуют пути (equipment-tasks, equipment-reports, agg-tasks)")
            return None

        storage_tasks = get_storage(equipment_tasks_path, s3_config)

        # 1. Загружаем задание оборудования
        task_path = f"{equipment_tasks_path.rstrip('/')}/{task_uuid}.json"
        if not storage_tasks.exists(task_path):
            logger.error(f"[!] Задание оборудования не найдено: {task_path}")
            return None

        task_data = json.loads(storage_tasks.read_text(task_path))
        # Заменяем дефисы на подчеркивания для совместимости с dataclass
        task_data_clean = {k.replace('-', '_'): v for k, v in task_data.items()}
        # Фильтрация полей для dataclass
        sig_task = inspect.signature(EquipmentAggTask.__init__)
        valid_fields_task = {k for k, v in sig_task.parameters.items() if k != 'self'}
        filtered_task_data = {k: v for k, v in task_data_clean.items() if k in valid_fields_task}
        task_obj = EquipmentAggTask(**filtered_task_data)

        # 2. Получаем ID отчета из задания и ищем сам отчет в equipment-reports
        report_uuid = task_obj.id
        storage_reports = get_storage(equipment_reports_path, s3_config)
        report_path = f"{equipment_reports_path.rstrip('/')}/{report_uuid}.json"

        if not storage_reports.exists(report_path):
            logger.info(f"[*] Отчет оборудования {report_uuid} не найден в {equipment_reports_path}. Завершение без ошибки.")
            return None

        report_data = json.loads(storage_reports.read_text(report_path))
        if not report_data.get('readyBox') and not report_data.get('readyPallet'):
            logger.info(
                f"[*] Отчет {report_uuid} не содержит readyBox/readyPallet. "
                "Завершение без ошибки."
            )
            return None

        # 3. Определяем ИНН по GTIN задания или используем переопределение
        inn = inn_override
        if not inn:
            base_path = os.path.dirname(os.path.abspath(__file__))
            inn = get_inn_by_gtin(task_obj.gtin, db_path=os.path.join(base_path, 'gs1prefix_inn_db.json'))

        if not inn:
            logger.error(f"[!] Не удалось определить ИНН для GTIN {task_obj.gtin} и не задан --inn")
            return None

        logger.info(f"[*] Используется ИНН участника: {inn}")

        # 4. Формируем универсальный отчет v1/v2. SSCC паллетов выделяются
        # при создании задания оборудования. Здесь они только сверяются с
        # отчетом и используются для формирования документа агрегации.
        try:
            legacy_pallet_sscc = _validate_pallet_assignments(
                report_data=report_data,
                task_data=task_data,
            )
            final_report = build_aggregation_report(
                report_data,
                participant_id=inn,
                legacy_pallet_sscc=legacy_pallet_sscc,
            )
        except AggregationBuildError as e:
            logger.error(f"[!] Некорректный отчет оборудования {report_uuid}: {e}")
            return None

        # 5. Сохраняем итоговый отчет
        storage_agg = get_storage(agg_tasks_path, s3_config)
        output_path = f"{agg_tasks_path.rstrip('/')}/{task_uuid}.json"

        temp_local = Path(f"temp_agg_{task_uuid}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            f.write(final_report.to_json())

        logger.info(f"[*] Выгрузка отчета об агрегации в S3: {output_path}")
        _publish_json_result(storage_agg, temp_local, output_path)

        try: temp_local.unlink()
        except: pass

        return task_uuid

    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.error(f"[!] Ошибка в create_aggregation_report: {e}")
        return None

def sign_and_send_aggregation(task_uuid: str, group: str, signing_dir: str, timeout: int, refresh_token: bool = False, *, document_signer=None):
    """
    Загружает отчет об агрегации, подписывает его и отправляет в ЛК ЧЗ в обертке.
    """
    submission_storage = None
    submission_lock_path = None
    submission_ambiguous = False
    accepted_not_persisted = False
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        agg_tasks_path = config.get('agg-tasks')
        agg_receipts_path = config.get('agg-receipts')

        if not all([agg_tasks_path, agg_receipts_path]):
            raise RuntimeError(
                "[!] В конфигурации отсутствует путь agg-tasks или agg-receipts"
            )

        (
            existing_receipt,
            submission_storage,
            remote_receipt_path,
            submission_lock_path,
        ) = _claim_document_submission(
            agg_receipts_path,
            s3_config,
            "aggregation",
            task_uuid,
        )
        if existing_receipt is not None:
            return existing_receipt

        # 1. Сначала загружаем отчет и проверяем ИНН
        storage_agg = get_storage(agg_tasks_path, s3_config)
        report_path = f"{agg_tasks_path.rstrip('/')}/{task_uuid}.json"

        if not storage_agg.exists(report_path):
            raise RuntimeError(f"[!] Файл отчета об агрегации не найден: {report_path}")

        logger.info(f"[*] Загрузка отчета {task_uuid} из {report_path}...")
        report_content = storage_agg.read_text(report_path)
        report_data = json.loads(report_content)
        inn = report_data.get('participantId')

        if not inn:
            raise RuntimeError(f"[!] Не найден participantId в отчете {task_uuid}")

        # 2. Проверяем токен ДО цикла подписи, чтобы не ждать зря
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)

        token = token_processor.get_token_value_for(inn, purpose='true_api')
        if not token:
            raise RuntimeError(f"[!] токен True API для ИНН {inn} отсутствует в актуальном снимке S3")

        logger.info("[*] Выбран токен True API участника ИНН %s", inn)

        # 3. Подготовка к подписи
        unique_id = uuid.uuid4()
        body_filename = f"{inn}_{unique_id}_agg.json"
        body_bytes = report_content if isinstance(report_content, bytes) else report_content.encode('utf-8')
        signer = document_signer if document_signer is not None else DocumentSigner(config)
        with signer.prepare(inn, body_bytes, body_filename, signing_dir, timeout) as signed:
            local_body_path = signed.body_path
            local_dir = local_body_path.parent
            doc_base64 = base64.b64encode(body_bytes).decode("utf-8")
            sig_base64 = signed.signature

            # Создаем обертку
            wrapper = DocumentWrapper(
                document_format="MANUAL",
                product_document=doc_base64,
                type="AGGREGATION_DOCUMENT",
                signature=sig_base64
            )

            # Отправка через TrueAPI
            api = HonestSignAPI(token=token)
            wrapped_json = wrapper.to_json()

            before_external_request()
            submission_ambiguous = True
            result = api.documents_create(wrapped_json, pg=group)
            submission_ambiguous = False

            if result and "error" not in str(result).lower():
                logger.info(f"[+++] Отчет об агрегации успешно отправлен в ЛК! Результат: {result}")
                accepted_not_persisted = True

                # Сохраняем чек отправки
                temp_receipt = local_dir / f"receipt_agg_{unique_id}.json"
                # Если result это строка UUID, оборачиваем её (как в trueapi.py)
                if isinstance(result, str):
                    result = {"document_id": result}
                result["productionOrderId"] = task_uuid

                with open(temp_receipt, 'w', encoding='utf-8') as f:
                    json.dump(result, f, indent=4, ensure_ascii=False)

                logger.info(f"[*] Выгрузка чека агрегации в S3: {remote_receipt_path}")
                remember_external_result(json.loads(temp_receipt.read_text()))
                _publish_json_result(submission_storage, temp_receipt, remote_receipt_path)
                accepted_not_persisted = False
                _release_document_submission_lock(
                    submission_storage,
                    submission_lock_path,
                )
                submission_lock_path = None
                try:
                    temp_receipt.unlink()
                except:
                    pass

                return result
            else:
                message = f"[!] Ошибка отправки отчета в ЛК: {result}"
                logger.error(message)
                raise RuntimeError(message)

    except Exception as e:
        if (
            submission_lock_path
            and not submission_ambiguous
            and not accepted_not_persisted
        ):
            _release_document_submission_lock(
                submission_storage,
                submission_lock_path,
            )
        logger.error(f"[!] Ошибка в sign_and_send_aggregation: {e}")
        raise

def update_utilisation_report_status(order_id: str):
    """
    Получает актуальный статус отчета о нанесении из СУЗ и сохраняет в S3/Локально.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        utilisation_receipts_path = config.get('utilisation_receipts')
        utilisation_reports_path = config.get('utilisation_reports')

        if not all([utilisation_receipts_path, utilisation_reports_path]):
            logger.error("[!] В конфигурации отсутствуют пути (utilisation_receipts, utilisation_reports)")
            return None

        # 1. Загружаем чек отчета (там reportId и omsId)
        storage_receipts = get_storage(utilisation_receipts_path, s3_config)
        receipt_path = f"{utilisation_receipts_path.rstrip('/')}/{order_id}.json"

        if not storage_receipts.exists(receipt_path):
            logger.error(f"[!] Чек отчета о нанесении не найден: {receipt_path}")
            return None

        receipt_data = json.loads(storage_receipts.read_text(receipt_path))
        report_id = receipt_data.get('reportId')
        oms_id = receipt_data.get('omsId')
        production_order_id = receipt_data.get('productionOrderId')

        if not report_id or not oms_id:
            logger.error(f"[!] Недостаточно данных в чеке для {order_id}: reportId={report_id}, omsId={oms_id}")
            return None

        # 2. Инициализация API
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))

        found_org = None
        for o in org_manager.list():
            if o.oms_id == oms_id:
                found_org = o
                break

        if not found_org:
            logger.error(f"[!] Организация с omsId {oms_id} не найдена.")
            return None

        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(found_org.inn, purpose='suz', conid=found_org.connection_id, oms_id=oms_id)

        if not token:
            logger.error(f"[!] Токен не найден.")
            return None

        suz_api = SUZ(
            token=token, omsId=oms_id, clientToken=found_org.connection_id,
            token_refresher=lambda: token_processor.refresh_token_for(
                found_org.inn, 'suz', found_org.connection_id, oms_id=oms_id
            ),
        )

        # 3. Запрос статуса
        logger.info(f"[*] Запрос статуса отчета {report_id} для заказа {order_id}...")
        try:
            status_res = suz_api.report_info(report_id)
        except Exception as e:
            logger.error(f"[!] Ошибка API: {e}")
            return None

        if not status_res:
            logger.error("[!] Пустой ответ от СУЗ.")
            return None

        # Фильтрация полей для dataclass
        sig = inspect.signature(UtilisationReportStatus.__init__)
        valid_fields = {k for k, v in sig.parameters.items() if k != 'self'}
        filtered_data = {k: v for k, v in status_res.items() if k in valid_fields}

        status_obj = UtilisationReportStatus(**filtered_data)
        status_obj.productionOrderId = production_order_id

        # 4. Сохранение
        storage_reports = get_storage(utilisation_reports_path, s3_config)
        output_path = f"{utilisation_reports_path.rstrip('/')}/{order_id}.json"

        previous_details = None
        if status_obj.reportStatus == 'FAILED':
            try:
                if storage_reports.exists(output_path):
                    previous = json.loads(storage_reports.read_text(output_path))
                    if all(previous.get(key) == getattr(status_obj, key)
                           for key in ('omsId', 'reportId', 'productionOrderId')):
                        previous_details = previous.get('failureDetails')
                status_obj.failureDetails = collect_failure_details(
                    suz_api, report_id, previous_details)
            except Exception as error:
                # Diagnostics must not hide a known FAILED status. Never log an
                # unbounded exception message (it may contain a response body).
                logger.warning('СУЗ: подробности отказа недоступны (%s)', type(error).__name__)
                status_obj.failureDetails = previous_details

        logger.info(f"[*] Сохранение статуса отчета в {output_path}")
        if config.get('operation_state_path'):
            effective = publish_utilisation_status(
                storage_reports, output_path, json.loads(status_obj.to_json()))
            status_obj = UtilisationReportStatus(**effective)
        else:
            temp_local = Path(f"temp_util_status_{order_id}.json")
            try:
                temp_local.write_text(status_obj.to_json(), encoding='utf-8')
                storage_reports.upload(str(temp_local), output_path)
                storage_reports.set_tags(output_path, {"reportStatus": status_obj.reportStatus})
            finally:
                temp_local.unlink(missing_ok=True)

        if status_obj.reportStatus == 'FAILED' and status_obj.failureDetails:
            try:
                log_failure_details(
                    status_obj.failureDetails, suz_api.headers, report_id, output_path,
                    include_details=status_obj.failureDetails != previous_details)
            except Exception as error:
                logger.warning('СУЗ: не удалось записать диагностику в журнал (%s)', type(error).__name__)

        return status_obj

    except Exception as e:
        logger.error(f"[!] Ошибка в update_utilisation_report_status: {e}")
        return None


def create_introduce_task(order_id: str, group: str = None, production_date: str = None, production_order_id: str = None):
    """
    Создает сообщение о вводе в оборот на основании выгруженных кодов.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        kodes_path = config.get('kodes')
        introduce_tasks_path = config.get('introduce-tasks')
        emission_receipts_path = config.get('emission_receipts')
        production_orders_path = config.get('production_orders_path')
        emission_orders_path = config.get('emission_orders_path')

        if not all([kodes_path, introduce_tasks_path]):
            logger.error("[!] В конфигурации отсутствуют пути (kodes, introduce-tasks)")
            return None

        storage_kodes = get_storage(kodes_path, s3_config)
        kodes_file_path = f"{kodes_path.rstrip('/')}/{order_id}.json"

        if not storage_kodes.exists(kodes_file_path):
            logger.error(f"[!] Файл кодов не найден: {kodes_file_path}")
            return None

        codes_data = json.loads(storage_kodes.read_text(kodes_file_path))
        codes = codes_data.get('codes', [])

        if not codes:
            logger.error(f"[!] В файле {kodes_file_path} нет кодов")
            return None

        # 1. Поиск даты производства и GTIN
        auto_prod_date = production_date
        gtin = None

        # Определяем GTIN по первому коду
        first_code = codes[0]
        if first_code.startswith('01'):
            gtin = first_code[2:16]
        else:
            logger.error(f"[!] Не удалось определить GTIN из кода: {first_code}")
            return None

        production_order_id = production_order_id or _find_production_order_id_by_suz_order_id(order_id)
        found_group = group
        producer_inn = None

        if production_order_id:
            # Пытаемся получить группу из заказа на эмиссию
            storage_em_orders = get_storage(emission_orders_path, s3_config) if emission_orders_path else None
            em_order_path = f"{emission_orders_path.rstrip('/')}/{production_order_id}.json" if emission_orders_path else None
            if storage_em_orders and storage_em_orders.exists(em_order_path):
                em_data = json.loads(storage_em_orders.read_text(em_order_path))
                found_group = em_data.get('productGroup') or found_group
                logger.debug(f"[*] Определена товарная группа из заказа: {found_group}")

            storage_prod = get_storage(production_orders_path, s3_config)
            prod_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"
            if storage_prod.exists(prod_path):
                prod_data = json.loads(storage_prod.read_text(prod_path))
                producer_inn = prod_data.get('Manufacturer_inn') or prod_data.get('PasportData', {}).get('Manufacturer_inn')
                if not auto_prod_date:
                    auto_prod_date = format_date_suz(prod_data.get('PasportData', {}).get('Batch_date_production'))

        if not auto_prod_date:
            logger.error("[!] Не удалось определить дату производства (ни из CLI, ни из заказа)")
            return None

        # 2. Получаем ИНН владельца карточки товара.
        # Он нужен для чтения карточки, ТН ВЭД и разрешительных документов.
        # Это значение может отличаться от producer_inn для linked GTIN.
        base_path = os.path.dirname(os.path.abspath(__file__))
        inn = get_inn_by_gtin(gtin, db_path=os.path.join(base_path, 'gs1prefix_inn_db.json'))
        participant_token = None
        if not inn:
            logger.warning(f"[*] GTIN {gtin} не найден в локальной базе GS1. Пробуем через True API...")
            participant_token = _get_participant_token()
            if participant_token:
                temp_nk = NK(token=participant_token)
                p_info = temp_nk.product_info(gtin)
                if p_info:
                    inn = p_info.get('inn')
                    if inn:
                        logger.info(f"[*] ИНН {inn} определен через True API для GTIN {gtin}")

        if not inn:
            logger.error(f"[!] Не удалось определить ИНН для GTIN {gtin}")
            return None

        # producer_inn - это ИНН участника/производителя из задания. Именно он
        # должен попасть в документ ввода и использоваться для подписи. Если
        # поля нет, оставляем старое поведение как fallback для собственных GTIN.
        if not producer_inn:
            logger.warning("[!] Manufacturer_inn отсутствует в производственном задании, используем owner_inn как fallback")
            producer_inn = inn

        # 3. Получаем данные из НК (ТН ВЭД и разрешительные документы) через
        # ИНН владельца карточки или через participant_token для linked доступа.
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(inn, purpose='true_api')

        # Если карточка предоставлена по субаккаунту, токена владельца карточки
        # может не быть. Для чтения НК используем токен текущего участника.
        if not token and participant_token:
            logger.info(f"[*] токен True API владельца карточки {inn} не найден, используем токен участника для доступа к linked GTIN")
            token = participant_token

        if not token:
            logger.error(f"[!] токен True API для ИНН {inn} не найден, не удалось получить данные из НК")
            return None

        nk = NK(token=token, token_refresher=lambda: token_processor.refresh_token_for(inn, 'true_api'))
        feed = get_product_info_robust(nk, gtin, rd_info=True)
        if not feed:
            logger.error(f"[!] Не удалось получить информацию о товаре из НК (feedProduct) для GTIN {gtin}")
            return None

        f_res = feed.get('result', {})
        if isinstance(f_res, list) and len(f_res) > 0:
            f_res = f_res[0]

        tnved = feed.get('tnved_code') or f_res.get('tnvedCode') or f_res.get('tnved_code')

        # Если все еще нет, ищем в good_attrs (attr_id 13933 - Код ТНВЭД)
        if not tnved and 'good_attrs' in f_res:
            for attr in f_res['good_attrs']:
                if attr.get('attr_id') == 13933 or attr.get('attr_name') == 'Код ТНВЭД':
                    tnved = attr.get('attr_value')
                    break

        # Или в категориях
        if not tnved and 'categories' in f_res:
            for cat in f_res['categories']:
                cat_name = cat.get('cat_name', '')
                # Обычно начинается с 10 цифр кода
                if cat_name and cat_name[0].isdigit():
                    potential_tnved = cat_name.split(' ')[0]
                    if len(potential_tnved) >= 4:
                        tnved = potential_tnved
                        break

        if not tnved:
            logger.error(f"[!] Не удалось получить код ТН ВЭД для GTIN {gtin}")
            return None

        # Получаем разрешительные документы через специальный метод (с фильтрацией Прекращен)
        permit_data = nk.get_active_permit_documents_by_gtin(gtin, product=f_res.get('_raw'))
        permits = [GtinDocument(
            certificate_number=p['number'],
            certificate_date=p['date'],
            certificate_type=p['type']
        ) for p in permit_data]

        if not permits:
            error_msg = "отсутсвует разрешительная документация"
            logger.error(f"[!] {error_msg} для GTIN {gtin}")
            # Присваиваем тег ошибке
            storage_kodes.set_tags(kodes_file_path, {"статусСообщенияВводаВОборот": "Error"})
            return None

        # 4. Формируем сообщение
        introduce_products = []
        for code in codes:
            # Очистка кодов от криптохвоста (до первого \u001d) для ввода в оборот
            clean_code = code.split('\u001d')[0]
            introduce_products.append(IntroduceProduct(
                uit_code=clean_code,
                tnved_code=tnved,
                certificate_document_data=permits
            ))

        # Важно: owner_inn в LP_INTRODUCE_GOODS должен соответствовать текущему
        # участнику/собственнику кодов, а не владельцу карточки linked GTIN.
        # Иначе ГИС МТ возвращает CHECKED_NOT_OK / INTRO_ERROR:
        # "ИНН собственника ... не соответствует данным текущего участника".
        message = IntroduceMessage(
            production_date=auto_prod_date,
            owner_inn=producer_inn,
            producer_inn=producer_inn,
            participant_inn=producer_inn,
            products=introduce_products,
            productionOrderId=production_order_id
        )

        # 5. Сохраняем
        storage_intro = get_storage(introduce_tasks_path, s3_config)
        remote_path = f"{introduce_tasks_path.rstrip('/')}/{order_id}.json"

        is_direct = validate_direct_document(config, order_id, json.loads(message.to_json()), 'introduce', get_storage)
        temp_local = Path(f"temp_intro_{order_id}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            f.write(message.to_json())

        logger.info(f"[*] Выгрузка задачи на ввод в оборот в S3: {remote_path}")
        if is_direct:
            publish_once(storage_intro, remote_path, temp_local.read_text(encoding='utf-8'))
        else:
            _publish_json_result(storage_intro, temp_local, remote_path)

        try: temp_local.unlink()
        except: pass

        return order_id

    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.error(f"[!] Ошибка в create_introduce_task: {e}")
        return None

def sign_and_send_introduce(order_id: str, group: str, signing_dir: str, timeout: int, refresh_token: bool = False, *, document_signer=None):
    """
    Подписывает и отправляет сообщение о вводе в оборот в ЛК ЧЗ.
    """
    submission_storage = None
    submission_lock_path = None
    submission_ambiguous = False
    accepted_not_persisted = False
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        introduce_tasks_path = config.get('introduce-tasks')
        introduce_receipts_path = config.get('introduce-receipts')

        if not all([introduce_tasks_path, introduce_receipts_path]):
            raise RuntimeError("[!] В конфигурации отсутствуют необходимые пути (introduce-tasks, introduce-receipts)")

        (
            existing_receipt,
            submission_storage,
            remote_receipt_path,
            submission_lock_path,
        ) = _claim_document_submission(
            introduce_receipts_path,
            s3_config,
            "introduce",
            order_id,
        )
        if existing_receipt is not None:
            return existing_receipt

        storage_intro = get_storage(introduce_tasks_path, s3_config)
        task_path = f"{introduce_tasks_path.rstrip('/')}/{order_id}.json"

        if not storage_intro.exists(task_path):
            raise RuntimeError(f"[!] Файл задачи на ввод в оборот не найден: {task_path}")

        # Читаем задачу
        task_content = storage_intro.read_text(task_path)
        task_data = json.loads(task_content)
        is_direct = validate_direct_document(config, order_id, task_data, 'introduce', get_storage)
        production_order_id = task_data.pop('productionOrderId', None)
        if is_direct:
            task_content = json.dumps(task_data, ensure_ascii=True, separators=(',', ':'))
        inn = task_data.get('participant_inn') or task_data.get('owner_inn')

        if not inn:
            raise RuntimeError(f"[!] Не найден participant_inn/owner_inn в задаче {order_id}")

        # Токен
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)

        token = token_processor.get_token_value_for(inn, purpose='true_api')

        if not token:
            raise RuntimeError(f"[!] Не удалось получить токен True API для ИНН {inn}")

        # Подпись
        unique_id = uuid.uuid4()
        body_filename = f"{inn}_{unique_id}_introduce.json"
        body_bytes = task_content if isinstance(task_content, bytes) else task_content.encode('utf-8')
        signer = document_signer if document_signer is not None else DocumentSigner(config)
        with signer.prepare(inn, body_bytes, body_filename, signing_dir, timeout) as signed:
            local_body_path = signed.body_path
            local_dir = local_body_path.parent
            doc_base64 = base64.b64encode(body_bytes).decode("utf-8")
            sig_base64 = signed.signature

            wrapper = DocumentWrapper(
                document_format="MANUAL",
                product_document=doc_base64,
                type="LP_INTRODUCE_GOODS", # Тип документа для ввода в оборот
                signature=sig_base64
            )

            if is_direct:
                from .direct_mode import validate_document_size
                validate_document_size(json.loads(wrapper.to_json()))
            api = HonestSignAPI(token=token)
            before_external_request()
            submission_ambiguous = True
            result = api.documents_create(wrapper.to_json(), pg=group)
            submission_ambiguous = False

            if result and "error" not in str(result).lower():
                logger.info(f"[+++] Сообщение о вводе в оборот успешно отправлено! ID: {result}")
                accepted_not_persisted = True

                temp_receipt = local_dir / f"receipt_intro_{unique_id}.json"
                if isinstance(result, str):
                    result = {"document_id": result}
                result["productionOrderId"] = production_order_id

                with open(temp_receipt, 'w', encoding='utf-8') as f:
                    json.dump(result, f, indent=4, ensure_ascii=False)

                logger.info(f"[*] Выгрузка чека ввода в оборот в S3: {remote_receipt_path}")
                remember_external_result(json.loads(temp_receipt.read_text()))
                _publish_json_result(submission_storage, temp_receipt, remote_receipt_path)
                accepted_not_persisted = False
                _release_document_submission_lock(
                    submission_storage,
                    submission_lock_path,
                )
                submission_lock_path = None
                try: temp_receipt.unlink()
                except: pass

                return result
            else:
                message = f"[!] Ошибка отправки: {result}"
                logger.error(message)
                raise RuntimeError(message)

    except Exception as e:
        if (
            submission_lock_path
            and not submission_ambiguous
            and not accepted_not_persisted
        ):
            _release_document_submission_lock(
                submission_storage,
                submission_lock_path,
            )
        logger.error(f"[!] Ошибка в sign_and_send_introduce: {e}")
        raise

def update_aggregation_status(task_uuid: str, group: str):
    """
    Получает актуальный статус документа агрегации из ЛК ЧЗ и сохраняет чек.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        agg_receipts_path = config.get('agg-receipts')
        agg_tasks_path = config.get('agg-tasks')
        aggs_path = config.get('aggs')

        if not all([agg_receipts_path, agg_tasks_path, aggs_path]):
            logger.error("[!] В конфигурации отсутствуют пути (agg-receipts, agg-tasks, aggs)")
            return None

        # 1. Загружаем чек отправки (там docId и ИНН)
        storage_receipts = get_storage(agg_receipts_path, s3_config)
        receipt_path = f"{agg_receipts_path.rstrip('/')}/{task_uuid}.json"

        if not storage_receipts.exists(receipt_path):
            logger.error(f"[!] Чек отправки агрегации не найден: {receipt_path}")
            return None

        receipt_data = json.loads(storage_receipts.read_text(receipt_path))
        doc_id = receipt_data.get('document_id')
        production_order_id = receipt_data.get('productionOrderId')

        # Если в чеке нет doc_id, возможно это старая версия или ошибка
        if not doc_id:
            logger.error(f"[!] В чеке {task_uuid} отсутствует document_id")
            return None

        # 2. Получаем ИНН из исходного отчета для авторизации
        storage_agg = get_storage(agg_tasks_path, s3_config)
        report_path = f"{agg_tasks_path.rstrip('/')}/{task_uuid}.json"
        if not storage_agg.exists(report_path):
            logger.error(f"[!] Файл отчета об агрегации не найден: {report_path}")
            return None

        report_data = json.loads(storage_agg.read_text(report_path))
        inn = report_data.get('participantId')
        production_order_id = (
            report_data.get('productionOrderId') or production_order_id
        )

        if not inn:
            logger.error(f"[!] Не найден participantId в отчете {task_uuid}")
            return None

        # 3. Инициализация API
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(inn, purpose='true_api')

        if not token:
            logger.error(f"[!] токен True API для ИНН {inn} не найден.")
            return None

        api = HonestSignAPI(token=token)

        # 4. Запрос статуса
        logger.info(f"[*] Запрос статуса документа {doc_id} для задачи {task_uuid}...")
        status_res = api.doc(doc_id, pg=group)

        if not status_res:
            logger.error("[!] Пустой ответ от API.")
            return None

        if isinstance(status_res, dict) and "error" in status_res:
            logger.error(f"[!] Ошибка API при запросе статуса: {status_res}")
            return status_res

        # 5. Сохранение актуального статуса
        storage_aggs = get_storage(aggs_path, s3_config)
        output_status_path = f"{aggs_path.rstrip('/')}/{task_uuid}.json"

        if isinstance(status_res, dict):
            status_res["productionOrderId"] = production_order_id
        elif isinstance(status_res, list) and len(status_res) > 0:
            status_res[0]["productionOrderId"] = production_order_id

        temp_local = Path(f"temp_agg_status_{task_uuid}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            json.dump(status_res, f, indent=4, ensure_ascii=False)

        logger.info(f"[*] Сохранение статуса агрегации в {output_status_path}")
        storage_aggs.upload(str(temp_local), output_status_path)

        # Установка тегов статуса
        target_obj = status_res[0] if isinstance(status_res, list) and len(status_res) > 0 else status_res

        doc_status = None
        if isinstance(target_obj, dict):
            doc_status = target_obj.get('status')

        if doc_status:
            storage_aggs.set_tags(output_status_path, {"status": doc_status})

        try:
            temp_local.unlink()
        except:
            pass

        return status_res

    except Exception as e:
        logger.error(f"[!] Ошибка в update_aggregation_status: {e}")
        return str(e)


def create_aggregation_set_report(task_uuid: str, group: str, inn_override: str = None):
    """
    Создает отчет об агрегации наборов (SET) для ЛК на основе отчета оборудования.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        equipment_set_reports_path = config.get('equipment_set_reports')
        agg_set_tasks_path = config.get('agg_set_tasks')

        if not all([equipment_set_reports_path, agg_set_tasks_path]):
            logger.error("[!] В конфигурации отсутствуют пути (equipment_set_reports, agg_set_tasks)")
            return None

        storage_reports = get_storage(equipment_set_reports_path, s3_config)

        # 1. Загружаем отчет оборудования
        report_path = f"{equipment_set_reports_path.rstrip('/')}/{task_uuid}.json"
        if not storage_reports.exists(report_path):
            logger.error(f"[!] Отчет оборудования не найден: {report_path}")
            return None

        report_content = storage_reports.read_text(report_path)
        report_data = json.loads(report_content)
        if not report_data.get('readyBox'):
            logger.info(f"[*] Отчет {task_uuid} содержит пустой readyBox. Завершение без ошибки.")
            return None

        # Фильтрация полей для отчета
        sig_report = inspect.signature(EquipmentAggTaskReport.__init__)
        valid_fields_report = {k for k, v in sig_report.parameters.items() if k != 'self'}

        boxes_raw = report_data.get('readyBox', [])
        boxes_objs = []
        sig_box = inspect.signature(EquipmentAggBox.__init__)
        valid_fields_box = {k for k, v in sig_box.parameters.items() if k != 'self'}
        for b_dict in boxes_raw:
            filtered_box_data = {k: v for k, v in b_dict.items() if k in valid_fields_box}
            boxes_objs.append(EquipmentAggBox(**filtered_box_data))

        filtered_report_data = {k: v for k, v in report_data.items() if k in valid_fields_report}
        filtered_report_data['readyBox'] = boxes_objs
        report_obj = EquipmentAggTaskReport(**filtered_report_data)

        # 2. Определяем ИНН. Берем GTIN из первого кода набора (boxNumber)
        inn = inn_override
        if not inn:
            first_box = report_obj.readyBox[0]
            box_number = first_box.boxNumber
            # Очищаем код набора от криптохвоста
            clean_box_number = box_number.split('')[0]
            # Извлекаем GTIN (позиции 3-16 для формата 01...)
            if clean_box_number.startswith('01'):
                gtin = clean_box_number[2:16]

                # Ищем ИНН через NK.feedProduct
                # Нам нужен токен для NK. Попробуем найти любой доступный токен True API.
                base_path = os.path.dirname(os.path.abspath(__file__))
                org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
                token_processor = TokenProcessor(org_manager=org_manager)

                # Перебираем организации, пока не найдем токен
                token = None
                for org in org_manager.list():
                    token = token_processor.get_token_value_for(org.inn, purpose='true_api')
                    if token: break

                if token:
                    nk = NK(token=token, token_refresher=lambda: token_processor.refresh_token_for(org.inn, 'true_api'))
                    feed = get_product_info_robust(nk, gtin)
                    if feed:
                        # В feedProduct обычно ИНН владельца лежит в owner_inn или в result[0].owner_inn
                        f_res = feed.get('result', {})
                        if isinstance(f_res, list) and len(f_res) > 0:
                            f_res = f_res[0]
                        inn = feed.get('owner_inn') or f_res.get('owner_inn') or feed.get('inn') or f_res.get('inn')

                if not inn:
                    # Резервный вариант через gs1_processor
                    inn = get_inn_by_gtin(gtin, db_path=os.path.join(base_path, 'gs1prefix_inn_db.json'))

        if not inn:
            logger.error("[!] Не удалось определить ИНН и не задан --inn")
            return None

        logger.info(f"[*] Используется ИНН участника: {inn}")

        # Метаданные сохраняются только в задании xTrek.
        final_report = build_product_set_report([
            {"unitSerialNumber": box.boxNumber, "sntins": box.productNumbersFull}
            for box in report_obj.readyBox
        ], inn)
        final_report.productGroup = group
        final_report.productionOrderId = task_uuid

        # 4. Сохраняем итоговый отчет
        storage_agg = get_storage(agg_set_tasks_path, s3_config)
        output_path = f"{agg_set_tasks_path.rstrip('/')}/{task_uuid}.json"

        temp_local = Path(f"temp_agg_set_{task_uuid}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            f.write(final_report.to_json())

        logger.info(f"[*] Выгрузка отчета об агрегации наборов в S3: {output_path}")
        _publish_json_result(storage_agg, temp_local, output_path)

        try: temp_local.unlink()
        except: pass

        return task_uuid

    except AggregationBuildError as exc:
        # Повтор того же задания не исправит состав или формат КИН.
        raise ReconciliationRequired(str(exc)) from exc
    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.error(f"[!] Ошибка в create_aggregation_set_report: {e}")
        return None

def sign_and_send_aggregation_set(task_uuid: str, group: str, signing_dir: str, timeout: int, refresh_token: bool = False, *, document_signer=None):
    """
    Загружает отчет об агрегации наборов, подписывает его и отправляет в ЛК ЧЗ.
    """
    submission_storage = None
    submission_lock_path = None
    submission_ambiguous = False
    accepted_not_persisted = False
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        agg_set_tasks_path = config.get('agg_set_tasks')
        agg_set_receipts_path = config.get('agg_set_receipts')

        if not all([agg_set_tasks_path, agg_set_receipts_path]):
            raise RuntimeError("[!] В конфигурации отсутствуют пути agg_set_tasks или agg_set_receipts")

        (
            existing_receipt,
            submission_storage,
            remote_receipt_path,
            submission_lock_path,
        ) = _claim_document_submission(
            agg_set_receipts_path,
            s3_config,
            "aggregation-set",
            task_uuid,
        )
        if existing_receipt is not None:
            return existing_receipt

        # 1. Загружаем отчет и проверяем ИНН
        storage_agg = get_storage(agg_set_tasks_path, s3_config)
        report_path = f"{agg_set_tasks_path.rstrip('/')}/{task_uuid}.json"

        if not storage_agg.exists(report_path):
            raise RuntimeError(f"[!] Файл отчета об агрегации наборов не найден: {report_path}")

        report_content = storage_agg.read_text(report_path)
        report_data = json.loads(report_content)
        inn = report_data.get('participantId')

        if not inn:
            raise RuntimeError(f"[!] Не найден participantId в отчете {task_uuid}")

        # Не перезаписываем старые aggSetTasks: их содержимое входит в хеш операции.
        if (report_data.get('productionOrderId', task_uuid) != task_uuid
                or report_data.get('productGroup', group) != group):
            raise ReconciliationRequired("Set aggregation task identity mismatch")
        try:
            document = build_product_set_report(report_data.get('aggregationUnits'), inn)
        except AggregationBuildError as exc:
            raise ReconciliationRequired(str(exc)) from exc

        # 2. Токен
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)

        token = token_processor.get_token_value_for(inn, purpose='true_api')

        if not token:
            raise RuntimeError(f"[!] Не удалось получить токен True API для ИНН {inn}")

        # 3. Подготовка к подписи
        unique_id = uuid.uuid4()
        body_filename = f"{inn}_{unique_id}_agg_set.json"
        body_bytes = document.to_json().encode('utf-8')
        signer = document_signer if document_signer is not None else DocumentSigner(config)
        with signer.prepare(inn, body_bytes, body_filename, signing_dir, timeout) as signed:
            local_body_path = signed.body_path
            local_dir = local_body_path.parent
            doc_base64 = base64.b64encode(body_bytes).decode("utf-8")
            sig_base64 = signed.signature

            wrapper = DocumentWrapper(
                document_format="MANUAL",
                product_document=doc_base64,
                type="AGGREGATION_DOCUMENT",
                signature=sig_base64
            )

            # Отправка через TrueAPI
            api = HonestSignAPI(token=token)
            before_external_request()
            submission_ambiguous = True
            result = api.documents_create(wrapper.to_json(), pg=group)
            submission_ambiguous = False

            if result and "error" not in str(result).lower():
                logger.info(f"[+++] Отчет об агрегации наборов успешно отправлен! ID: {result}")
                accepted_not_persisted = True

                temp_receipt = local_dir / f"temp_receipt_agg_set_{task_uuid}.json"
                if isinstance(result, str):
                    result = {"document_id": result}
                result["productionOrderId"] = task_uuid

                with open(temp_receipt, 'w', encoding='utf-8') as f:
                    json.dump(result, f, indent=4, ensure_ascii=False)

                logger.info(f"[*] Выгрузка чека агрегации наборов в S3: {remote_receipt_path}")
                remember_external_result(json.loads(temp_receipt.read_text()))
                _publish_json_result(submission_storage, temp_receipt, remote_receipt_path)
                accepted_not_persisted = False
                _release_document_submission_lock(
                    submission_storage,
                    submission_lock_path,
                )
                submission_lock_path = None
                try: temp_receipt.unlink()
                except: pass

                return result
            else:
                message = f"[!] Ошибка отправки: {result}"
                logger.error(message)
                raise RuntimeError(message)

    except Exception as e:
        if (
            submission_lock_path
            and not submission_ambiguous
            and not accepted_not_persisted
        ):
            _release_document_submission_lock(
                submission_storage,
                submission_lock_path,
            )
        logger.error(f"[!] Ошибка в sign_and_send_aggregation_set: {e}")
        raise

def create_equipment_set_report(production_order_id: str):
    """
    Создает виртуальный отчет оборудования об агрегации в наборы SET.
    """
    temp_files = []
    try:
        from .kinGenerator import KinReportGenerator

        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        production_orders_path = config.get('production_orders_path')
        kodes_path = config.get('kodes')
        equipment_set_reports_path = config.get('equipment_set_reports')

        if not all([production_orders_path, kodes_path, equipment_set_reports_path]):
            logger.error("[!] В конфигурации отсутствуют необходимые пути (production_orders_path, kodes, equipment_set_reports)")
            return None

        # 1. Загружаем производственный заказ
        storage_prod = get_storage(production_orders_path, s3_config)
        prod_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"
        if not storage_prod.exists(prod_path):
            logger.error(f"[!] Файл производственного заказа {production_order_id} не найден")
            return None

        prod_data = json.loads(storage_prod.read_text(prod_path))
        main_gtin = str(prod_data.get('Gtin', '')).strip().zfill(14)
        pasport = prod_data.get('PasportData', {})

        # 2. Получаем информацию из NK
        base_path = os.path.dirname(os.path.abspath(__file__))
        inn = get_inn_by_gtin(main_gtin, db_path=os.path.join(base_path, 'gs1prefix_inn_db.json'))
        if not inn:
             raise ValueError(f"INN not found for GTIN {main_gtin}")

        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(inn, purpose='true_api')
        if not token:
            raise ValueError(f"True API token for INN {inn} not found")

        nk = NK(token=token, token_refresher=lambda: token_processor.refresh_token_for(inn, 'true_api'))
        set_feed = nk.get_set_by_gtin(main_gtin)
        if not set_feed or not set_feed.get('result'):
             raise ValueError(f"Failed to get set composition for {main_gtin}")

        set_item = set_feed['result'][0]
        set_gtins = set_item.get('set_gtins', [])
        good_name = set_item.get('good_name', '')

        if not set_gtins:
             raise ValueError(f"GTIN {main_gtin} has no components in NK")

        # 3. Создаем файл рецепта (Hierarchy)
        kits_packs = []
        for s in set_gtins:
            comp_gtin = str(s['gtin']).strip().zfill(14)
            comp_feed = get_product_info_robust(nk, comp_gtin)
            comp_name = ""
            if comp_feed and comp_feed.get('result'):
                comp_name = comp_feed['result'][0].get('good_name', '')

            for _ in range(s['quantity']):
                kits_packs.append({
                    "GTIN": comp_gtin,
                    "PackName": comp_name
                })

        serial_number = ""
        batch_date_expired = pasport.get('Batch_date_expired', '')
        if batch_date_expired and len(batch_date_expired) == 10:
             parts = batch_date_expired.split('.')
             if len(parts) == 3:
                 serial_number = f"{parts[1]}.{parts[2]}"

        recipe = {
            "Hierarchy": [
                {
                    "LevelType": "Kit",
                    "Packs": kits_packs
                },
                {
                    "LevelType": "Kigu",
                    "Packs": [
                        {
                            "CountLayers": 0,
                            "CountPacksInside": len(kits_packs),
                            "GTIN": main_gtin,
                            "PackName": good_name
                        }
                    ]
                }
            ],
            "id": str(uuid.uuid4()),
            "SerialNumber": serial_number
        }

        recipe_file = Path(f"temp_recipe_{production_order_id}.json")
        with open(recipe_file, 'w', encoding='utf-8') as f:
            json.dump(recipe, f, ensure_ascii=False, indent=3)
        temp_files.append(recipe_file)

        # 4. Собираем файлы кодов
        storage_kodes = get_storage(kodes_path, s3_config)

        main_order_id = _get_order_id_from_receipt(production_order_id)
        if not main_order_id:
            raise ValueError(f"Order ID not found for {production_order_id}")

        main_kodes_path = f"{kodes_path.rstrip('/')}/{main_order_id}.json"
        if not storage_kodes.exists(main_kodes_path):
            raise ValueError(f"Codes not found for main set {production_order_id}")

        main_codes_content = storage_kodes.read_text(main_kodes_path)
        main_codes_file = Path(f"temp_codes_{main_order_id}.json")
        with open(main_codes_file, 'w', encoding='utf-8') as f:
            f.write(main_codes_content)
        temp_files.append(main_codes_file)

        main_codes_count = len(json.loads(main_codes_content).get('codes', []))
        if main_codes_count == 0:
             raise ValueError(f"No codes found for main set {production_order_id}")

        for s in set_gtins:
            comp_gtin = str(s['gtin']).strip().zfill(14)
            comp_prod_order_id = f"V-{production_order_id}-{comp_gtin}"
            comp_order_id = _get_order_id_from_receipt(comp_prod_order_id)
            if not comp_order_id:
                 raise ValueError(f"Order ID not found for component {comp_prod_order_id}")

            comp_kodes_path = f"{kodes_path.rstrip('/')}/{comp_order_id}.json"
            if not storage_kodes.exists(comp_kodes_path):
                 raise ValueError(f"Codes not found for component {comp_prod_order_id}")

            comp_codes_file = Path(f"temp_codes_{comp_order_id}.json")
            with open(comp_codes_file, 'w', encoding='utf-8') as f:
                 f.write(storage_kodes.read_text(comp_kodes_path))
            temp_files.append(comp_codes_file)

        # 5. Генерируем отчет
        generator = KinReportGenerator()
        file_paths = [str(tf) for tf in temp_files]

        report_local_name = generator.generate_kin_report(file_paths, num_kits=main_codes_count)

        if not report_local_name or not os.path.exists(report_local_name):
             raise ValueError("Failed to generate KIN report")

        # Проверка, что сгенерировано нужное количество
        with open(report_local_name, 'r', encoding='utf-8') as f:
             report_res_data = json.load(f)
             if len(report_res_data.get('readyBox', [])) < main_codes_count:
                  raise ValueError(f"Недостаточно кодов для создания {main_codes_count} наборов")

        # 6. Загружаем в S3
        storage_reports = get_storage(equipment_set_reports_path, s3_config)
        target_path = f"{equipment_set_reports_path.rstrip('/')}/{production_order_id}.json"

        logger.info(f"[*] Выгрузка отчета оборудования в: {target_path}")
        _publish_json_result(storage_reports, report_local_name, target_path)

        try: os.remove(report_local_name)
        except: pass

        logger.info(f"[+++] Виртуальный отчет оборудования для {production_order_id} успешно создан")
        return production_order_id

    except Exception as e:
        logger.error(f"[!] Ошибка в create_equipment_set_report: {e}")
        raise
    finally:
        for tf in temp_files:
            try: tf.unlink()
            except: pass

def create_equipment_set_report_from_report(production_order_id: str):
    """
    Создает отчет об агрегации наборов на основании отчета оборудования об агрегации.
    Извлекает коды наборов из отчета оборудования и собирает наборы из кодов вложений виртуальных заданий.
    """
    temp_files = []
    try:
        from .kinGenerator import KinReportGenerator
        from urllib.parse import urlparse, unquote

        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        production_orders_path = config.get('production_orders_path')
        kodes_path = config.get('kodes')
        equipment_set_reports_path = config.get('equipment_set_reports')
        equipment_tasks_path = config.get('equipment-tasks')
        equipment_reports_path = config.get('equipment-reports')

        if not all([production_orders_path, kodes_path, equipment_set_reports_path, equipment_tasks_path, equipment_reports_path]):
            logger.error("[!] В конфигурации отсутствуют необходимые пути")
            return None

        # 1. Находим и загружаем отчет оборудования
        storage_tasks = get_storage(equipment_tasks_path, s3_config)
        task_path = f"{equipment_tasks_path.rstrip('/')}/{production_order_id}.json"
        if not storage_tasks.exists(task_path):
            logger.error(f"[!] Задание на оборудование не найдено: {task_path}")
            return None

        task_data = json.loads(storage_tasks.read_text(task_path))
        signed_link = task_data.get('task-export-signed-link') or task_data.get('task_export_signed_link')
        if not signed_link:
            logger.error(f"[!] В задании {production_order_id} не найден ключ task-export-signed-link")
            return None

        parsed_url = urlparse(signed_link)
        report_filename = unquote(os.path.basename(parsed_url.path))
        storage_reports = get_storage(equipment_reports_path, s3_config)
        report_path = f"{equipment_reports_path.rstrip('/')}/{report_filename}"

        if not storage_reports.exists(report_path):
            logger.error(f"[!] Отчет оборудования не найден: {report_path}")
            return None

        eq_report_data = json.loads(storage_reports.read_text(report_path))
        # Извлекаем коды наборов (kigu)
        eq_set_codes = extract_and_flatten(eq_report_data)
        if not eq_set_codes:
            logger.error(f"[!] В отчете оборудования {production_order_id} не найдено кодов")
            return None

        set_codes_count = len(eq_set_codes)
        logger.info(f"[*] Из отчета оборудования извлечено {set_codes_count} кодов наборов")

        # 2. Загружаем производственный заказ
        storage_prod = get_storage(production_orders_path, s3_config)
        prod_path = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"
        if not storage_prod.exists(prod_path):
            logger.error(f"[!] Файл производственного заказа {production_order_id} не найден")
            return None

        prod_data = json.loads(storage_prod.read_text(prod_path))
        main_gtin = str(prod_data.get('Gtin', '')).strip().zfill(14)
        pasport = prod_data.get('PasportData', {})

        # 3. Получаем информацию из NK
        base_path = os.path.dirname(os.path.abspath(__file__))
        inn = get_inn_by_gtin(main_gtin, db_path=os.path.join(base_path, 'gs1prefix_inn_db.json'))
        if not inn:
             raise ValueError(f"INN not found for GTIN {main_gtin}")

        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(inn, purpose='true_api')
        if not token:
            raise ValueError(f"True API token for INN {inn} not found")

        nk = NK(token=token, token_refresher=lambda: token_processor.refresh_token_for(inn, 'true_api'))
        set_feed = nk.get_set_by_gtin(main_gtin)
        if not set_feed or not set_feed.get('result'):
             raise ValueError(f"Failed to get set composition for {main_gtin}")

        set_item = set_feed['result'][0]
        set_gtins = set_item.get('set_gtins', [])
        good_name = set_item.get('good_name', '')

        if not set_gtins:
             raise ValueError(f"GTIN {main_gtin} has no components in NK")

        # 4. Создаем файл рецепта (Hierarchy)
        kits_packs = []
        for s in set_gtins:
            comp_gtin = str(s['gtin']).strip().zfill(14)
            comp_feed = get_product_info_robust(nk, comp_gtin)
            comp_name = ""
            if comp_feed and comp_feed.get('result'):
                comp_name = comp_feed['result'][0].get('good_name', '')

            for _ in range(s['quantity']):
                kits_packs.append({
                    "GTIN": comp_gtin,
                    "PackName": comp_name
                })

        serial_number = ""
        batch_date_expired = pasport.get('Batch_date_expired', '')
        if batch_date_expired and len(batch_date_expired) == 10:
             parts = batch_date_expired.split('.')
             if len(parts) == 3:
                 serial_number = f"{parts[1]}.{parts[2]}"

        recipe = {
            "Hierarchy": [
                {
                    "LevelType": "Kit",
                    "Packs": kits_packs
                },
                {
                    "LevelType": "Kigu",
                    "Packs": [
                        {
                            "CountLayers": 0,
                            "CountPacksInside": len(kits_packs),
                            "GTIN": main_gtin,
                            "PackName": good_name
                        }
                    ]
                }
            ],
            "id": str(uuid.uuid4()),
            "SerialNumber": serial_number
        }

        recipe_file = Path(f"temp_recipe_{production_order_id}.json")
        with open(recipe_file, 'w', encoding='utf-8') as f:
            json.dump(recipe, f, ensure_ascii=False, indent=3)
        temp_files.append(recipe_file)

        # 5. Собираем файлы кодов
        storage_kodes = get_storage(kodes_path, s3_config)

        # Файл с кодами наборов (берем из отчета оборудования)
        set_codes_file = Path(f"temp_set_codes_{production_order_id}.json")
        with open(set_codes_file, 'w', encoding='utf-8') as f:
            json.dump({"codes": eq_set_codes}, f, ensure_ascii=False, indent=3)
        temp_files.append(set_codes_file)

        # Файлы с кодами компонентов (из виртуальных заданий)
        for s in set_gtins:
            comp_gtin = str(s['gtin']).strip().zfill(14)
            comp_prod_order_id = f"V-{production_order_id}-{comp_gtin}"
            comp_order_id = _get_order_id_from_receipt(comp_prod_order_id)
            if not comp_order_id:
                 raise ValueError(f"Order ID not found for component {comp_prod_order_id}")

            comp_kodes_path = f"{kodes_path.rstrip('/')}/{comp_order_id}.json"
            if not storage_kodes.exists(comp_kodes_path):
                 raise ValueError(f"Codes not found for component {comp_prod_order_id}")

            comp_codes_file = Path(f"temp_codes_{comp_order_id}.json")
            with open(comp_codes_file, 'w', encoding='utf-8') as f:
                 f.write(storage_kodes.read_text(comp_kodes_path))
            temp_files.append(comp_codes_file)

        # 6. Генерируем отчет
        generator = KinReportGenerator()
        file_paths = [str(tf) for tf in temp_files]

        report_local_name = generator.generate_kin_report(file_paths, num_kits=set_codes_count)

        if not report_local_name or not os.path.exists(report_local_name):
             raise ValueError("Failed to generate KIN report")

        # Проверка, что сгенерировано нужное количество
        with open(report_local_name, 'r', encoding='utf-8') as f:
             report_res_data = json.load(f)
             generated_kits_count = len(report_res_data.get('readyBox', []))
             if generated_kits_count < set_codes_count:
                  raise ValueError(f"Недостаточно кодов для создания {set_codes_count} наборов (создано только {generated_kits_count})")

        # 7. Загружаем в S3
        storage_reports = get_storage(equipment_set_reports_path, s3_config)
        target_report_path = f"{equipment_set_reports_path.rstrip('/')}/{production_order_id}.json"
        logger.info(f"[*] Загрузка отчета агрегации наборов в: {target_report_path}")
        _publish_json_result(storage_reports, report_local_name, target_report_path)

        try: os.unlink(report_local_name)
        except: pass

        return production_order_id

    except Exception as e:
        logger.error(f"[!] Ошибка в create_equipment_set_report_from_report: {e}")
        raise
    finally:
        for tf in temp_files:
            try: tf.unlink()
            except: pass

def _create_pallet_assignment(prod_data, config):
    """Build the task pallet assignment and allocate all SSCCs once."""
    raw_boxes_per_pallet = prod_data.get('numBoxesInPallet')
    has_pallet_norm = raw_boxes_per_pallet not in (None, '')

    unlimited_quantity = is_unlimited_equipment_quantity(prod_data.get('Quantity'))

    if has_pallet_norm and not unlimited_quantity:
        try:
            boxes_per_pallet = int(raw_boxes_per_pallet)
        except (TypeError, ValueError) as e:
            raise ValueError(
                "numBoxesInPallet must be a positive integer"
            ) from e
        if boxes_per_pallet <= 0:
            raise ValueError("numBoxesInPallet must be a positive integer")

        try:
            boxes_quantity = int(prod_data.get('Quantity'))
        except (TypeError, ValueError) as e:
            raise ValueError(
                "Quantity must be a positive integer when "
                "numBoxesInPallet is specified"
            ) from e
        if boxes_quantity <= 0:
            raise ValueError(
                "Quantity must be a positive integer when "
                "numBoxesInPallet is specified"
            )

        try:
            reserve = int(config.get('pallet_sscc_reserve', 1))
        except (TypeError, ValueError) as e:
            raise ValueError(
                "pallet_sscc_reserve must be a non-negative integer"
            ) from e
        if reserve < 0:
            raise ValueError(
                "pallet_sscc_reserve must be a non-negative integer"
            )

        planned_pallet_count = (
            boxes_quantity + boxes_per_pallet - 1
        ) // boxes_per_pallet
        sscc_count = planned_pallet_count + reserve
        report_schema_version = 2
    else:
        boxes_per_pallet = None
        planned_pallet_count = 1
        reserve = 0
        sscc_count = 1
        report_schema_version = 1

    sscc_service_url = (
        config.get('sscc_service_url')
        or config.get('sscc_url')
    )
    sscc_prefix = config.get('sscc_prefix')
    sscc_extension = config.get('sscc_extension')
    if not sscc_service_url or not sscc_prefix:
        raise ValueError(
            "Pallet SSCC allocation requires sscc_service_url "
            "and sscc_prefix"
        )

    sscc_request_kwargs = {}
    if config.get('sscc_auth_mode'):
        sscc_request_kwargs['auth_mode'] = config['sscc_auth_mode']
    if config.get('sscc_auth_mode') == 'mtls':
        sscc_request_kwargs['request_id'] = stable_request_id()
    before_external_request()
    raw_codes = get_sscc_from_service(
        sscc_service_url,
        sscc_prefix,
        sscc_count,
        sscc_extension,
        **sscc_request_kwargs,
    )
    if not isinstance(raw_codes, list) or len(raw_codes) != sscc_count:
        actual_count = len(raw_codes) if isinstance(raw_codes, list) else 0
        raise ValueError(
            f"SSCC service returned {actual_count} pallet codes "
            f"instead of {sscc_count}"
        )

    pallet_numbers = []
    for code_index, raw_code in enumerate(raw_codes):
        pallet_number = normalize_sscc(
            raw_code,
            f"allocated pallet SSCC[{code_index}]",
        )[2:]
        if pallet_number in pallet_numbers:
            raise ValueError(
                f"SSCC service returned duplicate pallet code: "
                f"{pallet_number}"
            )
        pallet_numbers.append(pallet_number)

    assignment = {
        "reportSchemaVersion": report_schema_version,
        "plannedPalletCount": planned_pallet_count,
        "palletSsccReserve": reserve,
        "palletNumbers": pallet_numbers,
    }
    if boxes_per_pallet is not None:
        assignment["numBoxesInPallet"] = boxes_per_pallet
    remember_external_result(assignment)
    return assignment


def _allocate_task_pallets(production_order_id, prod_data, config):
    return _create_pallet_assignment(prod_data, config)


def create_equipment_aggregation_task(production_order_id: str):
    """
    Создает задание для оборудования на агрегацию по заданию на производство.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        production_orders_path = config.get('production_orders_path')
        equipment_tasks_path = config.get('equipment-tasks')
        equipment_reports_path = config.get('equipment-reports')

        if not all([production_orders_path, equipment_tasks_path, equipment_reports_path]):
            logger.error("[!] В конфигурации отсутствуют необходимые пути (production_orders_path, equipment-tasks, equipment-reports)")
            return None

        storage_prod = get_storage(production_orders_path, s3_config)
        # Если production_order_id передается без .json, добавляем его
        prod_filename = production_order_id if production_order_id.lower().endswith('.json') else f"{production_order_id}.json"
        prod_order_path = f"{production_orders_path.rstrip('/')}/{prod_filename}"

        storage_tasks = get_storage(equipment_tasks_path, s3_config)
        target_path = f"{equipment_tasks_path.rstrip('/')}/{prod_filename}"

        if storage_tasks.exists(target_path):
            # A Celery retry must reuse an already allocated SSCC assignment.
            existing = json.loads(storage_tasks.read_text(target_path))
            expected_id = prod_filename[:-5]
            codes = existing.get('palletNumbers')
            if existing.get('id') != expected_id or not isinstance(codes, list) or not codes:
                raise ValueError(f"Existing equipment task has no valid pallet assignment: {target_path}")
            normalized = [normalize_sscc(code, 'existing pallet SSCC') for code in codes]
            required = int(existing.get('plannedPalletCount', 1)) + int(existing.get('palletSsccReserve', 0))
            if required < 1 or len(codes) < required or len(set(normalized)) != len(codes):
                raise ValueError(f"Existing equipment task has incomplete or duplicate pallet SSCCs: {target_path}")
            logger.info("Задание оборудования с SSCC уже создано: %s", target_path)
            return production_order_id

        if not storage_prod.exists(prod_order_path):
            logger.error(f"[!] Файл производственного заказа не найден: {prod_order_path}")
            return None

        prod_data = json.loads(storage_prod.read_text(prod_order_path))
        pasport = prod_data.get('PasportData', {})
        if unlimited_aggregation_source(prod_data) and not config.get('operation_state_path'):
            raise RuntimeError('Unlimited task SSCC requires durable operation state')
        pallet_assignment = _allocate_task_pallets(production_order_id, prod_data, config)

        # Поле id теперь совпадает с production_order_id (без расширения .json)
        task_uuid = production_order_id
        if task_uuid.lower().endswith('.json'):
            task_uuid = task_uuid[:-5]

        # expDate используй Batch_date_expired и YYMMDD
        batch_date_expired = pasport.get('Batch_date_expired', '') # dd.mm.yyyy
        exp_date = ""
        if batch_date_expired and len(batch_date_expired) == 10:
            parts = batch_date_expired.split('.')
            if len(parts) == 3:
                # YYMMDD
                exp_date = f"{parts[2][2:]}{parts[1]}{parts[0]}"

        # lotNo используй Batch_number
        lot_no = pasport.get('Batch_number', '')

        # numРacksInBox (с кириллической 'р'): Это PasportData.Product_PackQty
        try:
            num_packs_in_box = int(pasport.get('Product_PackQty', 0))
        except (ValueError, TypeError):
            num_packs_in_box = 0

        # productName: Собирать из Product_name_part1, part2, part3
        product_name = " ".join(filter(None, [
            pasport.get('Product_name_part1'),
            pasport.get('Product_name_part2'),
            pasport.get('Product_name_part3')
        ])).strip()

        # Generate presigned URL
        # Название объекта это поле "id" и расширение json
        report_filename = f"{task_uuid}.json"

        storage_reports = get_storage(equipment_reports_path, s3_config)
        presigned_url = ""
        if isinstance(storage_reports, S3Storage):
            bucket, prefix = storage_reports._parse_s3_url(equipment_reports_path)
            report_key = f"{prefix.rstrip('/')}/{report_filename}"
            try:
                presigned_url = storage_reports.s3.generate_presigned_url(
                    'put_object',
                    Params={
                        'Bucket': bucket,
                        'Key': report_key
                    },
                    ExpiresIn=604800 # 7 days
                )
            except Exception as e:
                logger.error(f"Error generating presigned URL: {e}")
        else:
            # Для локального хранилища
            presigned_url = str(Path(equipment_reports_path).absolute() / report_filename)

        # lineNum используй константу
        line_num = "75f3d435-8582-11f0-bfdc-dcf401e5df3f"

        task_data = {
            "addProdInfo": "",
            "boxLabelFields": [
                {
                    "FieldData": product_name,
                    "FieldName": "#productName#"
                },
                {
                    "FieldData": prod_data.get('Gtin', ''),
                    "FieldName": "#productGTIN#"
                },
                {
                    "FieldData": "",
                    "FieldName": "#productKIGU#"
                }
            ],
            "boxNumbers": [],
            "date": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "expDate": exp_date,
            "gtin": prod_data.get('Gtin', ''),
            "id": task_uuid,
            "isGroup": False,
            "lengthBox": 0.04,
            "lineNum": line_num,
            "lotNo": lot_no,
            "maxNoRead": 0,
            "numLabelAtBox": 1,
            "numLayersInBox": 1,
            "numPacksInParcel": 0,
            "numРacksInBox": num_packs_in_box,
            "productNumbers": [],
            "task-export-signed-link": presigned_url,
            "urlLabelBoxTemplate": "1",
            "urlLabelProductTemplate": "1",
            **pallet_assignment,
        }

        # Сохранение в S3 (equipment-tasks)
        temp_local = Path(
            f"temp_eq_task_{task_uuid}_{uuid.uuid4().hex}.json"
        )
        with open(temp_local, 'w', encoding='utf-8') as f:
            json.dump(task_data, f, indent=3, ensure_ascii=False)

        logger.info(f"[*] Выгрузка задания для оборудования в: {target_path}")
        _publish_json_result(storage_tasks, temp_local, target_path)

        try: temp_local.unlink()
        except: pass

        return production_order_id

    except Exception as e:
        if isinstance(e, (OperationBusy, OperationConflict, ReconciliationRequired)):
            raise
        logger.error(f"[!] Ошибка в create_equipment_aggregation_task: {e}")
        return None

def update_aggregation_set_status(task_uuid: str, group: str):
    """
    Получает актуальный статус документа агрегации наборов из ЛК ЧЗ.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        agg_set_receipts_path = config.get('agg_set_receipts')
        agg_set_tasks_path = config.get('agg_set_tasks')
        agg_sets_path = config.get('agg_sets')

        if not all([agg_set_receipts_path, agg_set_tasks_path, agg_sets_path]):
            logger.error("[!] В конфигурации отсутствуют пути (agg_set_receipts, agg_set_tasks, agg_sets)")
            return None

        # 1. Загружаем чек отправки
        storage_receipts = get_storage(agg_set_receipts_path, s3_config)
        receipt_path = f"{agg_set_receipts_path.rstrip('/')}/{task_uuid}.json"

        if not storage_receipts.exists(receipt_path):
            logger.error(f"[!] Чек отправки агрегации наборов не найден: {receipt_path}")
            return None

        receipt_data = json.loads(storage_receipts.read_text(receipt_path))
        doc_id = receipt_data.get('document_id')
        production_order_id = receipt_data.get('productionOrderId')

        if not doc_id:
            logger.error(f"[!] В чеке {task_uuid} отсутствует document_id")
            return None

        # 2. Получаем ИНН из исходного отчета
        storage_agg = get_storage(agg_set_tasks_path, s3_config)
        report_path = f"{agg_set_tasks_path.rstrip('/')}/{task_uuid}.json"
        if not storage_agg.exists(report_path):
            logger.error(f"[!] Файл отчета об агрегации наборов не найден: {report_path}")
            return None

        report_data = json.loads(storage_agg.read_text(report_path))
        inn = report_data.get('participantId')
        if not production_order_id:
            production_order_id = report_data.get('productionOrderId')

        if not inn:
            logger.error(f"[!] Не найден participantId в отчете {task_uuid}")
            return None

        # 3. Инициализация API
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(inn, purpose='true_api')

        if not token:
            logger.error(f"[!] токен True API для ИНН {inn} не найден.")
            return None

        api = HonestSignAPI(token=token)

        # 4. Запрос статуса
        logger.info(f"[*] Запрос статуса документа {doc_id} для наборов {task_uuid}...")
        status_res = api.doc(doc_id, pg=group)

        if not status_res:
            logger.error("[!] Пустой ответ от API.")
            return None

        # 5. Сохранение
        storage_aggs = get_storage(agg_sets_path, s3_config)
        output_status_path = f"{agg_sets_path.rstrip('/')}/{task_uuid}.json"

        if isinstance(status_res, dict):
            status_res["productionOrderId"] = production_order_id
        elif isinstance(status_res, list) and len(status_res) > 0:
            status_res[0]["productionOrderId"] = production_order_id

        temp_local = Path(f"temp_agg_set_status_{task_uuid}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            json.dump(status_res, f, indent=4, ensure_ascii=False)

        logger.info(f"[*] Сохранение статуса агрегации наборов в {output_status_path}")
        storage_aggs.upload(str(temp_local), output_status_path)

        # Установка тегов статуса
        target_obj = status_res[0] if isinstance(status_res, list) and len(status_res) > 0 else status_res
        doc_status = target_obj.get('status') if isinstance(target_obj, dict) else None
        if doc_status:
            storage_aggs.set_tags(output_status_path, {'status': doc_status})

        try: temp_local.unlink()
        except: pass

        return status_res

    except Exception as e:
        logger.error(f"[!] Ошибка в update_aggregation_set_status: {e}")
        return str(e)

def update_introduce_status(order_id: str, group: str):
    """
    Получает актуальный статус документа ввода в оборот из ЛК ЧЗ и сохраняет чек.
    """
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')
        introduce_receipts_path = config.get('introduce-receipts')
        introduce_tasks_path = config.get('introduce-tasks')
        introduces_path = config.get('introduces')

        if not all([introduce_receipts_path, introduce_tasks_path, introduces_path]):
            logger.error("[!] В конфигурации отсутствуют пути (introduce-receipts, introduce-tasks, introduces)")
            return None

        # 1. Загружаем чек отправки (там document_id)
        storage_receipts = get_storage(introduce_receipts_path, s3_config)
        receipt_path = f"{introduce_receipts_path.rstrip('/')}/{order_id}.json"

        if not storage_receipts.exists(receipt_path):
            logger.error(f"[!] Чек отправки ввода в оборот не найден: {receipt_path}")
            return None

        receipt_data = json.loads(storage_receipts.read_text(receipt_path))
        doc_id = receipt_data.get('document_id')
        production_order_id = receipt_data.get('productionOrderId')

        if not doc_id:
            logger.error(f"[!] В чеке {order_id} отсутствует document_id")
            return None

        # 2. Получаем ИНН из исходной задачи для авторизации
        storage_intro = get_storage(introduce_tasks_path, s3_config)
        task_path = f"{introduce_tasks_path.rstrip('/')}/{order_id}.json"
        if not storage_intro.exists(task_path):
            logger.error(f"[!] Файл задачи на ввод в оборот не найден: {task_path}")
            return None

        task_data = json.loads(storage_intro.read_text(task_path))
        inn = task_data.get('participant_inn') or task_data.get('owner_inn')

        if not inn:
            logger.error(f"[!] Не найден participant_inn/owner_inn в задаче {order_id}")
            return None

        # 3. Инициализация API
        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, 'my_orgs'))
        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(inn, purpose='true_api')

        if not token:
            logger.error(f"[!] токен True API для ИНН {inn} не найден.")
            return None

        api = HonestSignAPI(token=token)

        # 4. Запрос статуса
        logger.info(f"[*] Запрос статуса документа {doc_id} для заказа {order_id}...")
        status_res = api.doc(doc_id, pg=group)

        if not status_res:
            logger.error("[!] Пустой ответ от API.")
            return None

        if isinstance(status_res, dict) and "error" in status_res:
            logger.error(f"[!] Ошибка API при запросе статуса: {status_res}")
            return status_res

        # 5. Сохранение актуального статуса
        storage_introduces = get_storage(introduces_path, s3_config)
        output_status_path = f"{introduces_path.rstrip('/')}/{order_id}.json"

        if isinstance(status_res, dict):
            status_res["productionOrderId"] = production_order_id
        elif isinstance(status_res, list) and len(status_res) > 0:
            status_res[0]["productionOrderId"] = production_order_id

        temp_local = Path(f"temp_intro_status_{order_id}.json")
        with open(temp_local, 'w', encoding='utf-8') as f:
            json.dump(status_res, f, indent=4, ensure_ascii=False)

        logger.info(f"[*] Сохранение статуса ввода в оборот в {output_status_path}")
        storage_introduces.upload(str(temp_local), output_status_path)

        # Установка тегов статуса
        target_obj = status_res[0] if isinstance(status_res, list) and len(status_res) > 0 else status_res

        doc_status = None
        if isinstance(target_obj, dict):
            doc_status = target_obj.get('status')

        if doc_status:
            storage_introduces.set_tags(output_status_path, {"status": doc_status})

        try:
            temp_local.unlink()
        except:
            pass

        return status_res

    except Exception as e:
        logger.error(f"[!] Ошибка в update_introduce_status: {e}")
        return str(e)


# --- Расформирование и изъятие из агрегата (True API) ---

AGGREGATE_OPERATION_MAX_CODES = 30000
ALLOWED_TRUE_API_HOSTS = {
    "https://markirovka.crpt.ru",
    "https://markirovka.sandbox.crptech.ru",
}
AGGREGATE_OPERATION_SPECS = {
    "disaggregation": {
        "document_type": "DISAGGREGATION_DOCUMENT",
        "task_keys": ("disaggregation-tasks", "disaggregation_tasks"),
        "receipt_keys": ("disaggregation-receipts", "disaggregation_receipts"),
        "status_keys": ("disaggregations", "disaggregation-statuses", "disaggregation_statuses"),
        "fallback_leaves": (
            "disaggregationTasks",
            "disaggregationReceipts",
            "disaggregations",
        ),
    },
    "reaggregation": {
        "document_type": "REAGGREGATION_DOCUMENT",
        "task_keys": ("reaggregation-tasks", "reaggregation_tasks"),
        "receipt_keys": ("reaggregation-receipts", "reaggregation_receipts"),
        "status_keys": ("reaggregations", "reaggregation-statuses", "reaggregation_statuses"),
        "fallback_leaves": (
            "reaggregationTasks",
            "reaggregationReceipts",
            "reaggregations",
        ),
    },
}


def _first_config_value(config, keys):
    for key in keys:
        value = config.get(key)
        if value:
            return value
    return None


def _sibling_storage_path(base_path, leaf):
    if not base_path:
        return None
    clean_path = str(base_path).rstrip("/")
    parent, separator, _ = clean_path.rpartition("/")
    if not separator:
        return leaf
    return f"{parent}/{leaf}"


def _aggregate_operation_paths(config, operation):
    """Return task, receipt and status paths with backwards-compatible fallbacks."""
    spec = AGGREGATE_OPERATION_SPECS[operation]
    explicit = (
        _first_config_value(config, spec["task_keys"]),
        _first_config_value(config, spec["receipt_keys"]),
        _first_config_value(config, spec["status_keys"]),
    )
    fallback_bases = (
        config.get("agg-tasks"),
        config.get("agg-receipts"),
        config.get("aggs"),
    )
    return tuple(
        value or _sibling_storage_path(base, leaf)
        for value, base, leaf in zip(
            explicit,
            fallback_bases,
            spec["fallback_leaves"],
        )
    )


def _validate_aggregate_operation_task_id(task_id):
    task_id = str(task_id or "").strip()
    if not task_id or task_id in {".", ".."} or "/" in task_id or "\\" in task_id:
        raise ValueError("ID задачи не должен быть пустым или содержать разделители пути")
    return task_id


def _validate_participant_inn(participant_inn):
    participant_inn = str(participant_inn or "").strip()
    if not participant_inn.isdigit() or len(participant_inn) not in (10, 12):
        raise ValueError("ИНН участника должен содержать 10 или 12 цифр")
    return participant_inn


def _normalize_kitu(code, field_name="КИТУ"):
    """Return the GS1 AI 00 representation required by True API documents."""
    clean_code = str(code or "").strip()
    if len(clean_code) == 18 and clean_code.isdigit():
        return f"00{clean_code}"
    if len(clean_code) == 20 and clean_code.startswith("00") and clean_code.isdigit():
        return clean_code
    raise ValueError(
        f"{field_name} должен содержать 18 цифр SSCC или 20 цифр с префиксом AI 00"
    )


def _validate_aggregate_codes(codes, field_name="codes", allow_group_separator=False):
    if isinstance(codes, (str, bytes)) or not isinstance(codes, (list, tuple)):
        raise ValueError(f"{field_name} должен быть списком кодов")
    if not codes:
        raise ValueError(f"{field_name} не содержит кодов")
    if len(codes) > AGGREGATE_OPERATION_MAX_CODES:
        raise ValueError(
            f"Количество кодов {len(codes)} превышает лимит "
            f"{AGGREGATE_OPERATION_MAX_CODES}"
        )

    clean_codes = []
    seen = set()
    for index, code in enumerate(codes, start=1):
        if not isinstance(code, str) or not code.strip():
            raise ValueError(f"Пустой или некорректный код в позиции {index}")
        clean_code = code.strip()
        if any(
            character.isspace()
            and not (allow_group_separator and character == "\u001d")
            for character in clean_code
        ):
            raise ValueError(f"Код в позиции {index} содержит пробельные символы")
        if clean_code in seen:
            raise ValueError(f"Коды должны быть уникальны: {clean_code}")
        seen.add(clean_code)
        clean_codes.append(clean_code)
    return clean_codes


def _read_aggregate_codes_source(source_path):
    """Read aggregate or child codes from a local/S3 JSON or LF-delimited TXT file."""
    if not source_path:
        raise ValueError("Путь к источнику кодов обязателен")

    config = load_config("suz_worker_config")
    s3_config = config.get("s3_config")
    storage = get_storage(source_path, s3_config)
    if not storage.exists(source_path):
        raise FileNotFoundError(f"Источник кодов не найден: {source_path}")
    content = storage.read_text(source_path)

    try:
        data = json.loads(content)
    except json.JSONDecodeError:
        return _validate_aggregate_codes(
            [line.rstrip("\r") for line in content.split("\n") if line.rstrip("\r")],
            allow_group_separator=True,
        )

    if isinstance(data, list):
        codes = data
    elif isinstance(data, dict) and isinstance(data.get("codes"), list):
        codes = data["codes"]
    elif isinstance(data, dict) and isinstance(data.get("uitus"), list):
        codes = data["uitus"]
    elif isinstance(data, dict) and isinstance(data.get("products_list"), list):
        codes = [
            item.get("uitu")
            for item in data["products_list"]
            if isinstance(item, dict) and item.get("uitu")
        ]
    else:
        raise ValueError(
            "Неподдерживаемый источник. Ожидается JSON-массив, объект с "
            "codes/uitus/products_list или TXT с одним кодом в строке"
        )
    return _validate_aggregate_codes(codes, allow_group_separator=True)


def _validate_disaggregation_payload(payload):
    return validate_disaggregation_payload(payload)


def _validate_reaggregation_removing_payload(payload):
    return validate_reaggregation_removing_payload(payload)


def _read_aggregate_operation_report(report_path):
    if not report_path:
        raise ValueError("Путь к отчету оборудования обязателен")
    config = load_config("suz_worker_config")
    storage = get_storage(report_path, config.get("s3_config"))
    if not storage.exists(report_path):
        raise FileNotFoundError(f"Отчет оборудования не найден: {report_path}")
    try:
        return json.loads(storage.read_text(report_path))
    except json.JSONDecodeError as error:
        raise ValueError(f"Отчет оборудования содержит некорректный JSON: {error}") from error


def _write_aggregate_operation_task(operation, task_id, payload):
    config = load_config("suz_worker_config")
    s3_config = config.get("s3_config")
    tasks_path, _, _ = _aggregate_operation_paths(config, operation)
    if not tasks_path:
        raise RuntimeError(f"[!] Не настроено хранилище задач {operation}")

    task_id = _validate_aggregate_operation_task_id(task_id)
    storage = get_storage(tasks_path, s3_config)
    task_path = f"{tasks_path.rstrip('/')}/{task_id}.json"
    if config.get('operation_state_path'):
        publish_once(storage, task_path, json.dumps(payload, ensure_ascii=True, separators=(",", ":")))
        return task_id
    if storage.exists(task_path):
        existing = json.loads(storage.read_text(task_path))
        if existing == payload:
            logger.info("[IDEMPOTENCY] Задача %s уже существует", task_id)
            return task_id
        raise RuntimeError(f"[!] Задача {task_id} уже существует с другим содержимым")
    storage.write_text(
        task_path,
        json.dumps(payload, ensure_ascii=True, separators=(",", ":")),
    )
    return task_id


def create_disaggregation_task(source_path, participant_inn, task_id=None):
    participant_inn = _validate_participant_inn(participant_inn)
    aggregate_codes = [
        _normalize_kitu(code, "products_list.uitu")
        for code in _validate_aggregate_codes(
            _read_aggregate_codes_source(source_path),
            "products_list",
        )
    ]
    task_id = task_id or f"{Path(str(source_path)).stem}-disaggregation"
    message = DisaggregationMessage(
        participant_inn=participant_inn,
        products_list=[DisaggregationProduct(uitu=code) for code in aggregate_codes],
    )
    payload = message.to_dict()
    _validate_disaggregation_payload(payload)
    result = _write_aggregate_operation_task("disaggregation", task_id, payload)
    logger.info("[+] Создано расформирование %s: агрегатов=%s", result, len(aggregate_codes))
    return result


def create_disaggregation_task_from_report(report_path, task_id=None):
    """Create a disaggregation task from a local or S3 equipment report."""
    payload = normalize_disaggregation_report(
        _read_aggregate_operation_report(report_path)
    )
    task_id = task_id or Path(str(report_path)).stem
    result = _write_aggregate_operation_task("disaggregation", task_id, payload)
    logger.info(
        "[+] Создано расформирование %s из отчета %s: агрегатов=%s",
        result,
        report_path,
        len(payload["products_list"]),
    )
    return result


def create_reaggregation_removing_task(
    aggregate_code,
    source_path,
    participant_inn,
    code_field="uit_uitu",
    task_id=None,
):
    participant_inn = _validate_participant_inn(participant_inn)
    aggregate_code = _normalize_kitu(
        _validate_aggregate_codes([aggregate_code], "uitu")[0],
        "uitu",
    )
    if code_field not in {"uit_uitu", "kitu"}:
        raise ValueError("Тип изымаемого кода должен быть uit_uitu или kitu")
    removed_codes = _read_aggregate_codes_source(source_path)
    if code_field == "uit_uitu":
        removed_codes = [cut_crypto_tail(code) for code in removed_codes]
        removed_codes = _validate_aggregate_codes(removed_codes, "uit_uitu_list")
    else:
        removed_codes = [
            _normalize_kitu(code, "uit_uitu_list.kitu") for code in removed_codes
        ]

    source_stem = Path(str(source_path)).stem
    target_suffix = "".join(character for character in aggregate_code if character.isalnum())[-12:]
    task_id = task_id or f"{source_stem}-remove-{target_suffix}"
    items = [ReaggregationItem(**{code_field: code}) for code in removed_codes]
    message = ReaggregationMessage(
        participant_inn=participant_inn,
        reaggregation_type="REMOVING",
        uitu=aggregate_code,
        uit_uitu_list=items,
    )
    payload = message.to_dict()
    _validate_reaggregation_removing_payload(payload)
    result = _write_aggregate_operation_task("reaggregation", task_id, payload)
    logger.info(
        "[+] Создано изъятие %s: агрегат=%s, кодов=%s, поле=%s",
        result,
        aggregate_code,
        len(removed_codes),
        code_field,
    )
    return result


def create_reaggregation_removing_task_from_report(report_path, task_id=None):
    """Create a REMOVING task from a local or S3 equipment report."""
    payload, code_field = normalize_reaggregation_removing_report(
        _read_aggregate_operation_report(report_path)
    )
    task_id = task_id or Path(str(report_path)).stem
    result = _write_aggregate_operation_task("reaggregation", task_id, payload)
    logger.info(
        "[+] Создано изъятие %s из отчета %s: агрегат=%s, кодов=%s, поле=%s",
        result,
        report_path,
        payload["uitu"],
        len(payload["uit_uitu_list"]),
        code_field,
    )
    return result


def _resolve_true_api_host(config, receipt=None):
    receipt = receipt or {}
    host = (
        receipt.get("apiHost")
        or os.getenv("TRUE_API_HOST")
        or config.get("TRUE_API_HOST")
        or config.get("true_api_host")
        or "https://markirovka.crpt.ru"
    ).rstrip("/")
    if host not in ALLOWED_TRUE_API_HOSTS:
        raise ValueError(
            "Недопустимый True API host. Разрешены только промышленный "
            "и официальный демонстрационный контуры Честного ЗНАКа"
        )
    return host


def _aggregate_operation_validator(operation):
    if operation == "disaggregation":
        return _validate_disaggregation_payload
    if operation == "reaggregation":
        return _validate_reaggregation_removing_payload
    raise ValueError(f"Неизвестная операция: {operation}")


def _sign_and_send_aggregate_operation(
    operation,
    task_id,
    group,
    signing_dir,
    timeout,
    refresh_token=False,
    *, document_signer=None,
):
    spec = AGGREGATE_OPERATION_SPECS[operation]
    submission_storage = None
    submission_lock_path = None
    submission_ambiguous = False
    accepted_not_persisted = False
    try:
        config = load_config("suz_worker_config")
        s3_config = config.get("s3_config")
        tasks_path, receipts_path, _ = _aggregate_operation_paths(config, operation)
        if not tasks_path or not receipts_path:
            raise RuntimeError(f"[!] Не настроены хранилища задач/чеков {operation}")

        task_id = _validate_aggregate_operation_task_id(task_id)
        (
            existing_receipt,
            submission_storage,
            receipt_path,
            submission_lock_path,
        ) = _claim_document_submission(receipts_path, s3_config, operation, task_id)
        if existing_receipt is not None:
            return existing_receipt

        task_storage = get_storage(tasks_path, s3_config)
        task_path = f"{tasks_path.rstrip('/')}/{task_id}.json"
        if not task_storage.exists(task_path):
            raise FileNotFoundError(f"Задача не найдена: {task_path}")
        task_content = task_storage.read_text(task_path)
        task_data = json.loads(task_content)
        _aggregate_operation_validator(operation)(task_data)
        participant_inn = str(task_data["participant_inn"])

        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, "my_orgs"))
        token_processor = TokenProcessor(org_manager=org_manager)
        if refresh_token:
            token_processor.refresh_from_source()
        token = token_processor.get_token_value_for(participant_inn, purpose="true_api")
        if not token:
            raise RuntimeError(f"[!] токен True API для ИНН {participant_inn} не найден")

        unique_id = uuid.uuid4()
        body_filename = f"{participant_inn}_{unique_id}_{operation}.json"
        body_bytes = task_content.encode("utf-8")
        signer = document_signer if document_signer is not None else DocumentSigner(config)
        with signer.prepare(participant_inn, body_bytes, body_filename, signing_dir, timeout) as signed:
            local_body_path = signed.body_path
            local_dir = local_body_path.parent
            doc_base64 = base64.b64encode(body_bytes).decode("utf-8")
            sig_base64 = signed.signature

            wrapper = DocumentWrapper(
                document_format="MANUAL",
                product_document=doc_base64,
                type=spec["document_type"],
                signature=sig_base64,
            )
            api_host = _resolve_true_api_host(config)
            api = HonestSignAPI(token=token, host=api_host)
            before_external_request()
            submission_ambiguous = True
            result = api.documents_create(wrapper.to_json(), pg=group)
            submission_ambiguous = False
            if not result or (isinstance(result, dict) and result.get("error")):
                raise RuntimeError(f"[!] Ошибка отправки {operation}: {result}")

            accepted_not_persisted = True
            if isinstance(result, str):
                result = {"document_id": result}
            elif isinstance(result, dict) and result.get("id") and not result.get("document_id"):
                result["document_id"] = result["id"]
            if not isinstance(result, dict) or not result.get("document_id"):
                raise RuntimeError(f"[!] True API не вернул document_id: {result}")
            result["taskId"] = task_id
            result["productGroup"] = group
            result["apiHost"] = api_host
            remember_external_result(result)
            receipt_json = json.dumps(result, ensure_ascii=False, indent=4)
            if config.get('operation_state_path'):
                publish_once(submission_storage, receipt_path, receipt_json)
            else:
                submission_storage.write_text(receipt_path, receipt_json)
            accepted_not_persisted = False
            _release_document_submission_lock(submission_storage, submission_lock_path)
            submission_lock_path = None
            logger.info("[+] %s отправлен: %s", spec["document_type"], result)
            return result

    except Exception:
        if submission_lock_path and not submission_ambiguous and not accepted_not_persisted:
            _release_document_submission_lock(submission_storage, submission_lock_path)
        logger.exception("[!] Ошибка отправки %s", operation)
        raise


def sign_and_send_disaggregation(task_id, group, signing_dir, timeout, refresh_token=False, *, document_signer=None):
    return _sign_and_send_aggregate_operation(
        "disaggregation", task_id, group, signing_dir, timeout, refresh_token,
        document_signer=document_signer,
    )


def sign_and_send_reaggregation(task_id, group, signing_dir, timeout, refresh_token=False, *, document_signer=None):
    return _sign_and_send_aggregate_operation(
        "reaggregation", task_id, group, signing_dir, timeout, refresh_token,
        document_signer=document_signer,
    )


def _update_aggregate_operation_status(operation, task_id, group=None):
    config = load_config("suz_worker_config")
    s3_config = config.get("s3_config")
    tasks_path, receipts_path, statuses_path = _aggregate_operation_paths(config, operation)
    if not tasks_path or not receipts_path or not statuses_path:
        raise RuntimeError(f"[!] Не настроены хранилища задач/чеков/статусов {operation}")

    task_id = _validate_aggregate_operation_task_id(task_id)
    receipt_storage = get_storage(receipts_path, s3_config)
    receipt_path = f"{receipts_path.rstrip('/')}/{task_id}.json"
    if not receipt_storage.exists(receipt_path):
        raise FileNotFoundError(f"Чек отправки не найден: {receipt_path}")
    receipt = json.loads(receipt_storage.read_text(receipt_path))
    document_id = receipt.get("document_id") or receipt.get("id")
    if not document_id:
        raise RuntimeError(f"[!] В чеке {task_id} отсутствует document_id")
    group = group or receipt.get("productGroup")
    if not group:
        raise ValueError("Товарная группа обязательна для запроса статуса")

    task_storage = get_storage(tasks_path, s3_config)
    task_path = f"{tasks_path.rstrip('/')}/{task_id}.json"
    if not task_storage.exists(task_path):
        raise FileNotFoundError(f"Задача не найдена: {task_path}")
    task = json.loads(task_storage.read_text(task_path))
    participant_inn = _validate_participant_inn(task.get("participant_inn"))

    base_path = os.path.dirname(os.path.abspath(__file__))
    org_manager = OrganizationManager(os.path.join(base_path, "my_orgs"))
    token_processor = TokenProcessor(org_manager=org_manager)
    token = token_processor.get_token_value_for(participant_inn, purpose="true_api")
    if not token:
        raise RuntimeError(f"[!] токен True API для ИНН {participant_inn} не найден")

    api_host = _resolve_true_api_host(config, receipt)
    status_result = HonestSignAPI(token=token, host=api_host).doc(document_id, pg=group)
    if not status_result:
        raise RuntimeError("[!] True API вернул пустой статус")
    if isinstance(status_result, dict) and status_result.get("error"):
        return status_result

    status_storage = get_storage(statuses_path, s3_config)
    status_path = f"{statuses_path.rstrip('/')}/{task_id}.json"
    status_storage.write_text(
        status_path,
        json.dumps(status_result, ensure_ascii=False, indent=4),
    )
    target = status_result[0] if isinstance(status_result, list) and status_result else status_result
    if isinstance(target, dict) and target.get("status"):
        status_storage.set_tags(status_path, {"status": target["status"]})
    logger.info("[+] Статус %s сохранён в %s", operation, status_path)
    return status_result


def update_disaggregation_status(task_id, group=None):
    return _update_aggregate_operation_status("disaggregation", task_id, group)


def update_reaggregation_status(task_id, group=None):
    return _update_aggregate_operation_status("reaggregation", task_id, group)


# --- Корректировка даты производства / срока годности (True API) ---

CIS_INFORMATION_CHANGE_MAX_CODES = 35000
CIS_INFORMATION_CHANGE_FIELDS = {
    "production": "productionDate",
    "production-date": "productionDate",
    "production_date": "productionDate",
    "productionDate": "productionDate",
    "expiration": "expirationDate",
    "expiration-date": "expirationDate",
    "expiration_date": "expirationDate",
    "expirationDate": "expirationDate",
}


def _cis_information_change_paths(config):
    """Возвращает пути операции, поддерживая kebab_case и snake_case."""
    return (
        config.get("cis-information-change-tasks")
        or config.get("cis_information_change_tasks"),
        config.get("cis-information-change-receipts")
        or config.get("cis_information_change_receipts"),
        config.get("cis-information-changes")
        or config.get("cis_information_changes"),
    )


def _normalise_cis_information_change_type(correction_type: str) -> str:
    field_name = CIS_INFORMATION_CHANGE_FIELDS.get(correction_type)
    if not field_name:
        allowed = "productionDate или expirationDate"
        raise ValueError(f"Неизвестный вид корректировки: {correction_type!r}; ожидается {allowed}")
    return field_name


def _normalise_cis_information_change_date(value: str, field_name: str) -> str:
    if not value or not isinstance(value, str):
        raise ValueError("Дата корректировки обязательна")

    raw_value = value.strip()
    parsed = None
    for date_format in ("%Y-%m-%d", "%d.%m.%Y", "%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z", "%d.%m.%Y %H:%M"):
        try:
            parsed = datetime.strptime(raw_value, date_format).date()
            break
        except ValueError:
            continue

    if parsed is None:
        raise ValueError(
            f"Некорректная дата {value!r}. Используйте yyyy-MM-dd или dd.MM.yyyy"
        )

    today = date.today()
    if field_name == "productionDate":
        try:
            earliest = today.replace(year=today.year - 20)
        except ValueError:  # 29 февраля
            earliest = today.replace(year=today.year - 20, day=28)
        latest = today + timedelta(days=1)
    else:
        earliest = date(1999, 1, 1)
        latest = date(2099, 12, 31)

    if not earliest <= parsed <= latest:
        raise ValueError(
            f"Дата {parsed.isoformat()} вне допустимого диапазона "
            f"{earliest.isoformat()}..{latest.isoformat()} для {field_name}"
        )
    return parsed.isoformat()


def _validate_cis_information_change_codes(codes):
    if isinstance(codes, (str, bytes)) or not isinstance(codes, (list, tuple)):
        raise ValueError("codes должен быть списком полных кодов маркировки")

    clean_codes = []
    seen = set()
    for index, code in enumerate(codes, start=1):
        if not isinstance(code, str) or not code.strip():
            raise ValueError(f"Пустой или некорректный код в позиции {index}")
        clean_code = cut_crypto_tail(code.strip())
        if any(char in clean_code for char in ("\r", "\n", "\t", " ")):
            raise ValueError(f"Код в позиции {index} содержит пробельные символы")
        if clean_code in seen:
            raise ValueError(f"Коды в документе должны быть уникальны: {clean_code}")
        seen.add(clean_code)
        clean_codes.append(clean_code)

    if not clean_codes:
        raise ValueError("Не указан ни один код маркировки")
    if len(clean_codes) > CIS_INFORMATION_CHANGE_MAX_CODES:
        raise ValueError(
            f"Количество кодов {len(clean_codes)} превышает лимит "
            f"{CIS_INFORMATION_CHANGE_MAX_CODES}"
        )
    return clean_codes


def _validate_cis_information_change_payload(payload):
    """Не допускает смешивание двух видов дат в одном документе."""
    if not isinstance(payload, dict):
        raise ValueError("Тело CIS_INFORMATION_CHANGE должно быть JSON-объектом")

    participant_inn = str(payload.get("participantInn") or "")
    if not participant_inn.isdigit() or len(participant_inn) not in (10, 12):
        raise ValueError("participantInn должен содержать 10 или 12 цифр")

    groups = payload.get("codes")
    if not isinstance(groups, list) or not groups:
        raise ValueError("В документе отсутствует массив codes")

    document_field = None
    all_codes = []
    for index, group in enumerate(groups, start=1):
        if not isinstance(group, dict):
            raise ValueError(f"Элемент codes[{index}] должен быть объектом")
        present_fields = [
            field for field in ("productionDate", "expirationDate")
            if group.get(field) is not None
        ]
        if len(present_fields) != 1:
            raise ValueError(
                "Каждая группа кодов должна изменять ровно один вид даты: "
                "productionDate или expirationDate"
            )
        field_name = present_fields[0]
        if document_field and document_field != field_name:
            raise ValueError(
                "Один документ не может одновременно изменять дату производства "
                "и дату окончания срока годности"
            )
        document_field = field_name

        unexpected = set(group) - {"code", field_name}
        if unexpected:
            raise ValueError(
                f"В codes[{index}] есть поля другого вида корректировки: "
                f"{', '.join(sorted(unexpected))}"
            )
        _normalise_cis_information_change_date(group[field_name], field_name)
        group_codes = group.get("code")
        if not isinstance(group_codes, list) or not group_codes:
            raise ValueError(f"В codes[{index}].code отсутствуют коды")
        all_codes.extend(group_codes)

    normalized_codes = _validate_cis_information_change_codes(all_codes)
    if normalized_codes != all_codes:
        raise ValueError(
            "В теле CIS_INFORMATION_CHANGE должны быть КИ без "
            "криптохвоста; создавайте задачу через библиотечную команду"
        )
    return document_field


def _validate_cis_information_change_task_id(task_id: str) -> str:
    task_id = str(task_id or "").strip()
    if not task_id or task_id in {".", ".."} or "/" in task_id or "\\" in task_id:
        raise ValueError("ID задачи не должен быть пустым или содержать разделители пути")
    return task_id


def _default_cis_information_change_task_id(source_id: str, correction_type: str) -> str:
    source_stem = Path(str(source_id)).stem
    suffix = "production-date" if correction_type == "productionDate" else "expiration-date"
    return _validate_cis_information_change_task_id(f"{source_stem}-{suffix}")


def create_cis_information_change_task(
    task_id: str,
    participant_inn: str,
    codes,
    correction_type: str,
    correction_date: str,
):
    """Создаёт отдельный документ на изменение одного вида даты у списка кодов."""
    config = load_config("suz_worker_config")
    s3_config = config.get("s3_config")
    tasks_path, _, _ = _cis_information_change_paths(config)
    if not tasks_path:
        raise RuntimeError(
            "[!] В конфигурации отсутствует cis-information-change-tasks"
        )

    task_id = _validate_cis_information_change_task_id(task_id)
    participant_inn = str(participant_inn or "").strip()
    field_name = _normalise_cis_information_change_type(correction_type)
    correction_date = _normalise_cis_information_change_date(correction_date, field_name)
    clean_codes = _validate_cis_information_change_codes(codes)

    group_args = {"code": clean_codes, field_name: correction_date}
    message = CisInformationChangeMessage(
        participantInn=participant_inn,
        codes=[CisInformationChangeCodeGroup(**group_args)],
    )
    payload = message.to_dict()
    _validate_cis_information_change_payload(payload)
    body_json = message.to_json()

    storage = get_storage(tasks_path, s3_config)
    task_path = f"{tasks_path.rstrip('/')}/{task_id}.json"
    if storage.exists(task_path):
        existing = json.loads(storage.read_text(task_path))
        if existing == payload:
            logger.info("[IDEMPOTENCY] Задача корректировки %s уже существует", task_id)
            return task_id
        raise RuntimeError(
            f"[!] Задача {task_id} уже существует с другим содержимым"
        )

    storage.write_text(task_path, body_json)
    logger.info(
        "[+] Создана задача %s: %s=%s, кодов=%s",
        task_id,
        field_name,
        correction_date,
        len(clean_codes),
    )
    return task_id


def _read_cis_information_change_codes_source(source_path: str):
    """Читает коды из S3/локального JSON или TXT через абстракцию storage."""
    if not source_path:
        raise ValueError("Путь к источнику кодов обязателен")

    config = load_config("suz_worker_config")
    s3_config = config.get("s3_config")
    storage = get_storage(source_path, s3_config)
    if not storage.exists(source_path):
        raise FileNotFoundError(f"Источник кодов не найден: {source_path}")
    content = storage.read_text(source_path)

    try:
        data = json.loads(content)
    except json.JSONDecodeError:
        # str.splitlines() treats the GS character (ASCII 29) inside a full
        # marking code as a line boundary. TXT sources are newline-delimited,
        # so split only on LF and let code normalization remove the GS tail.
        codes = [
            line.rstrip("\r")
            for line in content.split("\n")
            if line.rstrip("\r")
        ]
        return _validate_cis_information_change_codes(codes)

    if isinstance(data, list):
        codes = data
    elif isinstance(data, dict) and isinstance(data.get("codes"), list):
        codes = data["codes"]
    elif isinstance(data, dict) and isinstance(data.get("sntins"), list):
        codes = data["sntins"]
    elif isinstance(data, dict) and (
        isinstance(data.get("readyBox"), list)
        or isinstance(data.get("readyPallet"), list)
    ):
        codes = extract_full_product_codes(data)
    else:
        raise ValueError(
            "Неподдерживаемый источник кодов. Ожидается JSON-массив, "
            "объект с codes/sntins, отчёт оборудования readyBox или TXT"
        )
    return _validate_cis_information_change_codes(codes)


def create_cis_information_change_from_source(
    source_path: str,
    participant_inn: str,
    correction_type: str,
    correction_date: str,
    task_id: str = None,
):
    """Базовая команда: создаёт задачу по универсальному S3/локальному пути."""
    field_name = _normalise_cis_information_change_type(correction_type)
    task_id = task_id or _default_cis_information_change_task_id(
        source_path,
        field_name,
    )
    codes = _read_cis_information_change_codes_source(source_path)
    return create_cis_information_change_task(
        task_id,
        participant_inn,
        codes,
        field_name,
        correction_date,
    )


def _read_codes_from_equipment_report(report_id: str):
    config = load_config("suz_worker_config")
    s3_config = config.get("s3_config")
    reports_path = config.get("equipment-reports")
    if not reports_path:
        raise RuntimeError("[!] В конфигурации отсутствует equipment-reports")

    report_name = str(report_id)
    if not report_name.lower().endswith(".json"):
        report_name += ".json"
    report_path = f"{reports_path.rstrip('/')}/{report_name}"
    return _read_cis_information_change_codes_source(report_path)


def create_cis_information_change_from_equipment_report(
    report_id: str,
    participant_inn: str,
    correction_type: str,
    correction_date: str,
    task_id: str = None,
):
    """Создаёт задачу корректировки по полным кодам из отчёта оборудования."""
    field_name = _normalise_cis_information_change_type(correction_type)
    task_id = task_id or _default_cis_information_change_task_id(report_id, field_name)
    codes = _read_codes_from_equipment_report(report_id)
    return create_cis_information_change_task(
        task_id,
        participant_inn,
        codes,
        field_name,
        correction_date,
    )


def _read_emission_codes_for_production_order(production_order_id: str):
    order_id = _get_order_id_from_receipt(production_order_id)
    if not order_id:
        raise RuntimeError(
            f"[!] Не найден orderId эмиссии для задания {production_order_id}"
        )

    config = load_config("suz_worker_config")
    s3_config = config.get("s3_config")
    kodes_path = config.get("kodes")
    if not kodes_path:
        raise RuntimeError("[!] В конфигурации отсутствует kodes")

    storage = get_storage(kodes_path, s3_config)
    codes_path = f"{kodes_path.rstrip('/')}/{order_id}.json"
    codes_data = None
    if storage.exists(codes_path):
        codes_data = json.loads(storage.read_text(codes_path))
    else:
        codes_data = get_emission_kodes(order_id)

    codes = codes_data.get("codes") if isinstance(codes_data, dict) else None
    if not codes:
        raise RuntimeError(
            f"[!] Полные коды эмиссии для заказа {order_id} не найдены или уже исчерпаны"
        )
    return _validate_cis_information_change_codes(codes)


def _get_participant_inn_from_production_order(production_order_id: str):
    config = load_config("suz_worker_config")
    s3_config = config.get("s3_config")
    production_orders_path = config.get("production_orders_path")
    if not production_orders_path:
        return None

    filename = str(production_order_id)
    if not filename.lower().endswith(".json"):
        filename += ".json"
    order_path = f"{production_orders_path.rstrip('/')}/{filename}"
    storage = get_storage(production_orders_path, s3_config)
    if not storage.exists(order_path):
        return None
    order_data = json.loads(storage.read_text(order_path))
    return (
        order_data.get("Manufacturer_inn")
        or order_data.get("PasportData", {}).get("Manufacturer_inn")
    )


def create_cis_information_change_from_emission(
    production_order_id: str,
    correction_type: str,
    correction_date: str,
    participant_inn: str = None,
    task_id: str = None,
):
    """Создаёт задачу корректировки по кодам эмиссии производственного задания."""
    field_name = _normalise_cis_information_change_type(correction_type)
    task_id = task_id or _default_cis_information_change_task_id(
        production_order_id,
        field_name,
    )
    participant_inn = participant_inn or _get_participant_inn_from_production_order(
        production_order_id
    )
    if not participant_inn:
        raise RuntimeError(
            "[!] Не удалось определить Manufacturer_inn; передайте participant_inn явно"
        )
    codes = _read_emission_codes_for_production_order(production_order_id)
    return create_cis_information_change_task(
        task_id,
        participant_inn,
        codes,
        field_name,
        correction_date,
    )


def sign_and_send_cis_information_change(
    task_id: str,
    group: str,
    signing_dir: str,
    timeout: int,
    refresh_token: bool = False,
    *, document_signer=None,
):
    """Подписывает и отправляет CIS_INFORMATION_CHANGE через True API."""
    submission_storage = None
    submission_lock_path = None
    submission_ambiguous = False
    accepted_not_persisted = False
    try:
        config = load_config("suz_worker_config")
        s3_config = config.get("s3_config")
        tasks_path, receipts_path, _ = _cis_information_change_paths(config)
        if not tasks_path or not receipts_path:
            raise RuntimeError(
                "[!] В конфигурации отсутствуют cis-information-change-tasks "
                "или cis-information-change-receipts"
            )

        task_id = _validate_cis_information_change_task_id(task_id)
        (
            existing_receipt,
            submission_storage,
            receipt_path,
            submission_lock_path,
        ) = _claim_document_submission(
            receipts_path,
            s3_config,
            "cis-information-change",
            task_id,
        )
        if existing_receipt is not None:
            return existing_receipt

        task_storage = get_storage(tasks_path, s3_config)
        task_path = f"{tasks_path.rstrip('/')}/{task_id}.json"
        if not task_storage.exists(task_path):
            raise RuntimeError(f"[!] Задача корректировки не найдена: {task_path}")
        task_content = task_storage.read_text(task_path)
        task_data = json.loads(task_content)
        _validate_cis_information_change_payload(task_data)
        participant_inn = str(task_data["participantInn"])

        base_path = os.path.dirname(os.path.abspath(__file__))
        org_manager = OrganizationManager(os.path.join(base_path, "my_orgs"))
        token_processor = TokenProcessor(org_manager=org_manager)
        token = token_processor.get_token_value_for(
            participant_inn,
            purpose="true_api",
        )
        if not token:
            raise RuntimeError(
                f"[!] Не удалось получить токен True API для ИНН {participant_inn}"
            )

        unique_id = uuid.uuid4()
        body_filename = f"{participant_inn}_{unique_id}_cis_information_change.json"
        body_bytes = task_content.encode("utf-8")
        signer = document_signer if document_signer is not None else DocumentSigner(config)
        with signer.prepare(participant_inn, body_bytes, body_filename, signing_dir, timeout) as signed:
            local_body_path = signed.body_path
            local_dir = local_body_path.parent
            doc_base64 = base64.b64encode(body_bytes).decode("utf-8")
            sig_base64 = signed.signature

            wrapper = DocumentWrapper(
                document_format="MANUAL",
                product_document=doc_base64,
                type="CIS_INFORMATION_CHANGE",
                signature=sig_base64,
            )
            api = HonestSignAPI(token=token)
            before_external_request()
            submission_ambiguous = True
            result = api.documents_create(wrapper.to_json(), pg=group)
            submission_ambiguous = False
            if not result or (isinstance(result, dict) and result.get("error")):
                raise RuntimeError(f"[!] Ошибка отправки корректировки: {result}")

            accepted_not_persisted = True
            if isinstance(result, str):
                result = {"document_id": result}
            result["taskId"] = task_id
            result["productGroup"] = group
            receipt_json = json.dumps(result, ensure_ascii=False, indent=4)
            remember_external_result(result)
            if config.get("operation_state_path"):
                publish_once(submission_storage, receipt_path, receipt_json)
            else:
                submission_storage.write_text(receipt_path, receipt_json)
            accepted_not_persisted = False
            _release_document_submission_lock(submission_storage, submission_lock_path)
            submission_lock_path = None
            logger.info("[+] CIS_INFORMATION_CHANGE отправлен: %s", result)
            return result

    except Exception:
        if (
            submission_lock_path
            and not submission_ambiguous
            and not accepted_not_persisted
        ):
            _release_document_submission_lock(
                submission_storage,
                submission_lock_path,
            )
        logger.exception("[!] Ошибка в sign_and_send_cis_information_change")
        raise


def update_cis_information_change_status(task_id: str, group: str = None):
    """Получает и сохраняет статус CIS_INFORMATION_CHANGE."""
    config = load_config("suz_worker_config")
    s3_config = config.get("s3_config")
    tasks_path, receipts_path, statuses_path = _cis_information_change_paths(config)
    if not tasks_path or not receipts_path or not statuses_path:
        raise RuntimeError(
            "[!] В конфигурации отсутствуют пути задач, чеков или статусов "
            "CIS_INFORMATION_CHANGE"
        )

    task_id = _validate_cis_information_change_task_id(task_id)
    receipt_storage = get_storage(receipts_path, s3_config)
    receipt_path = f"{receipts_path.rstrip('/')}/{task_id}.json"
    if not receipt_storage.exists(receipt_path):
        raise FileNotFoundError(f"Чек отправки не найден: {receipt_path}")
    receipt = json.loads(receipt_storage.read_text(receipt_path))
    document_id = receipt.get("document_id")
    if not document_id:
        raise RuntimeError(f"[!] В чеке {task_id} отсутствует document_id")
    group = group or receipt.get("productGroup")
    if not group:
        raise ValueError("Товарная группа обязательна для запроса статуса")

    task_storage = get_storage(tasks_path, s3_config)
    task_path = f"{tasks_path.rstrip('/')}/{task_id}.json"
    if not task_storage.exists(task_path):
        raise FileNotFoundError(f"Задача корректировки не найдена: {task_path}")
    task = json.loads(task_storage.read_text(task_path))
    participant_inn = str(task.get("participantInn") or "")

    base_path = os.path.dirname(os.path.abspath(__file__))
    org_manager = OrganizationManager(os.path.join(base_path, "my_orgs"))
    token_processor = TokenProcessor(org_manager=org_manager)
    token = token_processor.get_token_value_for(participant_inn, purpose="true_api")
    if not token:
        raise RuntimeError(f"[!] токен True API для ИНН {participant_inn} не найден")

    status_result = HonestSignAPI(token=token).doc(document_id, pg=group)
    if not status_result:
        raise RuntimeError("[!] True API вернул пустой статус")
    if isinstance(status_result, dict) and status_result.get("error"):
        return status_result

    status_storage = get_storage(statuses_path, s3_config)
    status_path = f"{statuses_path.rstrip('/')}/{task_id}.json"
    status_storage.write_text(
        status_path,
        json.dumps(status_result, ensure_ascii=False, indent=4),
    )
    target = status_result[0] if isinstance(status_result, list) and status_result else status_result
    if isinstance(target, dict) and target.get("status"):
        status_storage.set_tags(status_path, {"status": target["status"]})
    logger.info("[+] Статус CIS_INFORMATION_CHANGE сохранён в %s", status_path)
    return status_result


def main():
    parser = argparse.ArgumentParser(description="Создание, подпись и отправка заказа на эмиссию КМ в СУЗ")
    parser.add_argument("--process-task", help="Обработать входящее задание на производство (S3 key)")
    parser.add_argument("--create-virtual-tasks", help="Создать виртуальные задания на производство по исходному заданию (productionOrderId)")
    parser.add_argument("--create-virtual-tasks-from-report", help="Создать виртуальные задания на производство по отчету оборудования (productionOrderId)")
    parser.add_argument("--create-equipment-set-report", help="Создать виртуальный отчет оборудования об агрегации в наборы SET по productionOrderId")
    parser.add_argument("--create-equipment-set-report-from-report", help="Создать отчет об агрегации наборов на основании отчета оборудования по productionOrderId")
    parser.add_argument("--create-equipment-task", help="Создать задание для оборудования на агрегацию по productionOrderId")
    parser.add_argument("--create-task", help="Создать задачу на эмиссию по productionOrderId")
    parser.add_argument("--send-task", help="Подписать и отправить задачу на эмиссию по productionOrderId")
    parser.add_argument("--create-utilisation", help="Создать задачу на отчет о нанесении по orderId (UUID)")
    parser.add_argument("--create-utilisation-from-report", help="Создать задачу на отчет о нанесении на основе отчета оборудования по productionOrderId")
    parser.add_argument("--send-utilisation", help="Подписать и отправить отчет о нанесении по orderId (UUID)")
    parser.add_argument("--utilisation-status", help="Получить статус отчета о нанесении по orderId (UUID)")
    parser.add_argument("--create-aggregation", help="Создать отчет об агрегации для ЛК по UUID задания оборудования")
    parser.add_argument("--send-aggregation", help="Отправить отчет об агрегации в ЛК по UUID задания оборудования")
    parser.add_argument("--aggregation-status", help="Получить статус отчета об агрегации по UUID задания оборудования")
    parser.add_argument("--create-aggregation-set", help="Создать отчет об агрегации наборов для ЛК по UUID отчета оборудования")
    parser.add_argument("--send-aggregation-set", help="Отправить отчет об агрегации наборов в ЛК по UUID отчета оборудования")
    parser.add_argument("--aggregation-set-status", help="Получить статус отчета об агрегации наборов по UUID отчета оборудования")
    parser.add_argument("--create-introduce", help="Создать задачу на ввод в оборот по orderId (UUID)")
    parser.add_argument("--create-introduce-from-report", help="Создать задачу на ввод в оборот на основании отчета оборудования по productionOrderId")
    parser.add_argument("--send-introduce", help="Подписать и отправить отчет о вводе в оборот по orderId (UUID)")
    parser.add_argument("-is", "--introduce-status", help="Получить статус отчета о вводе в оборот по orderId (UUID)")
    parser.add_argument(
        "--create-disaggregation",
        metavar="SOURCE",
        help="Создать DISAGGREGATION_DOCUMENT по локальному или s3:// источнику кодов агрегатов",
    )
    parser.add_argument(
        "--send-disaggregation",
        metavar="TASK_ID",
        help="Подписать и отправить DISAGGREGATION_DOCUMENT",
    )
    parser.add_argument(
        "--disaggregation-status",
        metavar="TASK_ID",
        help="Получить статус DISAGGREGATION_DOCUMENT",
    )
    parser.add_argument(
        "--create-reaggregation-removing",
        metavar="AGGREGATE_CODE",
        help="Создать REAGGREGATION_DOCUMENT/REMOVING для указанного агрегата",
    )
    parser.add_argument(
        "--reaggregation-codes",
        metavar="SOURCE",
        help="Локальный или s3:// источник изымаемых кодов",
    )
    parser.add_argument(
        "--reaggregation-code-field",
        choices=("uit_uitu", "kitu"),
        default="uit_uitu",
        help="Поле изымаемых кодов: uit_uitu (по умолчанию) или kitu для вложенных КИТУ",
    )
    parser.add_argument(
        "--send-reaggregation",
        metavar="TASK_ID",
        help="Подписать и отправить REAGGREGATION_DOCUMENT",
    )
    parser.add_argument(
        "--reaggregation-status",
        metavar="TASK_ID",
        help="Получить статус REAGGREGATION_DOCUMENT",
    )
    parser.add_argument(
        "--operation-task-id",
        help="Явный ID задачи расформирования/трансформации",
    )
    parser.add_argument(
        "--create-cis-information-change",
        metavar="SOURCE",
        help="Создать корректировку даты по локальному или s3:// пути с кодами",
    )
    parser.add_argument(
        "--create-cis-information-change-from-report",
        metavar="REPORT_ID",
        help="Создать корректировку даты по ID отчета оборудования",
    )
    parser.add_argument(
        "--create-cis-information-change-from-emission",
        metavar="PRODUCTION_ORDER_ID",
        help="Создать корректировку даты по кодам эмиссии производственного задания",
    )
    parser.add_argument(
        "--send-cis-information-change",
        metavar="TASK_ID",
        help="Подписать и отправить CIS_INFORMATION_CHANGE",
    )
    parser.add_argument(
        "--cis-information-change-status",
        metavar="TASK_ID",
        help="Получить статус CIS_INFORMATION_CHANGE",
    )
    parser.add_argument(
        "--cis-task-id",
        help="Явный ID задачи корректировки (иначе формируется из источника и вида даты)",
    )

    parser.add_argument("--qty", default=0, type=int, help="Количество для создания виртуальных заданий (переопределяет количество в исходном задании)")
    parser.add_argument("--group", default="chemistry", help="Товарная группа (например: chemistry, perfumes, clothes...)")
    parser.add_argument("--contact", default="хТрек 2.5.11.6", help="Контактное лицо в заказе")
    parser.add_argument("--oms_id", help="OMS ID (если не задан, будет найден в my_orgs по ИНН)")
    parser.add_argument("--inn", help="ИНН участника (переопределяет автоматическое определение)")
    parser.add_argument("--refresh-token", action="store_true", help="Принудительно получить новый токен")
    parser.add_argument(
        "--true-api-host",
        choices=tuple(sorted(ALLOWED_TRUE_API_HOSTS)),
        help="Корневой адрес True API; для теста: https://markirovka.sandbox.crptech.ru",
    )
    parser.add_argument("--suz_worker_config", help="Путь к конфигурационному файлу")
    parser.add_argument("--debug", action="store_true", help="Выводить отладочную информацию (текст запроса)")
    parser.add_argument("--client_token", help="Client Token / Connection ID")
    parser.add_argument("--signing_dir", default=DEFAULT_SIGNING_DIR, help="Директория для обмена с демоном подписи")
    parser.add_argument("--timeout", type=int, default=DEFAULT_SIGNING_TIMEOUT, help="Тайм-аут ожидания подписи (сек)")
    parser.add_argument("--status", help="Получить статус заказа по productionOrderId")
    parser.add_argument("--production-date", help="Дата производства для отчета (yyyy-MM-dd)")
    parser.add_argument("--expiration-date", help="Дата истечения срока годности для отчета (yyyy-MM-dd)")
    parser.add_argument("--get-codes", help="Получить коды для заказа по orderId (UUID)")
    parser.add_argument("--vbg-gtin-info", nargs="+", help="Диагностика GTIN через GS1 Russia VbG API")
    parser.add_argument("--vbg-diagnostics", action="store_true", help="При --process-task логировать VbG владельца/ИНН для пропущенных UNIT")

    args = parser.parse_args()

    if args.suz_worker_config:
        os.environ['suz_worker_config'] = args.suz_worker_config
        logger.info(f"[*] Переопределен путь к конфигу: {args.suz_worker_config}")

    if args.true_api_host:
        os.environ["TRUE_API_HOST"] = args.true_api_host.rstrip("/")
        logger.info("[*] True API host: %s", os.environ["TRUE_API_HOST"])

    if args.debug:
        logger.setLevel(logging.DEBUG)
        logging.getLogger('trueapi').setLevel(logging.DEBUG)
        logging.getLogger('suz').setLevel(logging.DEBUG)

    if args.vbg_diagnostics:
        os.environ["XTREK_VBG_DIAGNOSTICS"] = "1"

    if args.vbg_gtin_info:
        from .vbg import format_summary, diagnose_gtins
        for index, summary in enumerate(diagnose_gtins(args.vbg_gtin_info)):
            if index:
                print()
            print(format_summary(summary))
        return

    if args.status:
        result = update_emission_order_status(args.status)
        if isinstance(result, EmissionOrderStatus):
            print(json.dumps(result.to_dict(), indent=2, ensure_ascii=False))
        else:
            print(f"Результат: {result}")
        return

    if args.get_codes:
        result = get_emission_kodes(args.get_codes)
        if result:
            print(f"Успешно получено кодов: {len(result.get('codes', []))}")
        else:
            print("Не удалось получить коды.")
        return

    if args.create_disaggregation:
        if not args.inn:
            parser.error("Для --create-disaggregation укажите --inn")
        result = create_disaggregation_task(
            args.create_disaggregation,
            args.inn,
            task_id=args.operation_task_id,
        )
        print(result)
        return

    if args.send_disaggregation:
        result = sign_and_send_disaggregation(
            args.send_disaggregation,
            args.group,
            args.signing_dir,
            args.timeout,
            refresh_token=args.refresh_token,
        )
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return

    if args.disaggregation_status:
        result = update_disaggregation_status(args.disaggregation_status, args.group)
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return

    if args.create_reaggregation_removing:
        if not args.inn:
            parser.error("Для --create-reaggregation-removing укажите --inn")
        if not args.reaggregation_codes:
            parser.error(
                "Для --create-reaggregation-removing укажите --reaggregation-codes"
            )
        result = create_reaggregation_removing_task(
            args.create_reaggregation_removing,
            args.reaggregation_codes,
            args.inn,
            code_field=args.reaggregation_code_field,
            task_id=args.operation_task_id,
        )
        print(result)
        return

    if args.send_reaggregation:
        result = sign_and_send_reaggregation(
            args.send_reaggregation,
            args.group,
            args.signing_dir,
            args.timeout,
            refresh_token=args.refresh_token,
        )
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return

    if args.reaggregation_status:
        result = update_reaggregation_status(args.reaggregation_status, args.group)
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return

    cis_create_source = (
        args.create_cis_information_change
        or args.create_cis_information_change_from_report
        or args.create_cis_information_change_from_emission
    )
    if cis_create_source:
        selected_dates = [
            ("productionDate", args.production_date),
            ("expirationDate", args.expiration_date),
        ]
        selected_dates = [(kind, value) for kind, value in selected_dates if value]
        if len(selected_dates) != 1:
            parser.error(
                "Для CIS_INFORMATION_CHANGE укажите ровно одну опцию: "
                "--production-date или --expiration-date"
            )
        correction_type, correction_date = selected_dates[0]

        if args.create_cis_information_change:
            if not args.inn:
                parser.error("Для универсального источника укажите --inn")
            result = create_cis_information_change_from_source(
                args.create_cis_information_change,
                args.inn,
                correction_type,
                correction_date,
                task_id=args.cis_task_id,
            )
        elif args.create_cis_information_change_from_report:
            if not args.inn:
                parser.error("Для отчета оборудования укажите --inn")
            result = create_cis_information_change_from_equipment_report(
                args.create_cis_information_change_from_report,
                args.inn,
                correction_type,
                correction_date,
                task_id=args.cis_task_id,
            )
        else:
            result = create_cis_information_change_from_emission(
                args.create_cis_information_change_from_emission,
                correction_type,
                correction_date,
                participant_inn=args.inn,
                task_id=args.cis_task_id,
            )
        logger.info("[+++] Задача корректировки сведений создана: %s", result)
        print(result)
        return

    if args.send_cis_information_change:
        result = sign_and_send_cis_information_change(
            args.send_cis_information_change,
            args.group,
            args.signing_dir,
            args.timeout,
            refresh_token=args.refresh_token,
        )
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return

    if args.cis_information_change_status:
        result = update_cis_information_change_status(
            args.cis_information_change_status,
            args.group,
        )
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return

    if args.process_task:
        result = process_incoming_task(args.process_task)
        if result:
            print(result)
        return

    if args.create_equipment_task:
        result = create_equipment_aggregation_task(args.create_equipment_task)
        if result:
            logger.info(f"[+++] Задание для оборудования успешно создано: {result}")
        else:
            logger.error(f"[!] Не удалось создать задание для оборудования для {args.create_equipment_task}")
        return

    if args.create_equipment_set_report:
        result = create_equipment_set_report(args.create_equipment_set_report)
        if result:
            logger.info(f"[+++] Виртуальный отчет оборудования успешно создан: {result}")
        else:
            logger.error(f"[!] Не удалось создать виртуальный отчет оборудования для {args.create_equipment_set_report}")
        return

    if args.create_equipment_set_report_from_report:
        result = create_equipment_set_report_from_report(args.create_equipment_set_report_from_report)
        if result:
            logger.info(f"[+++] Отчет об агрегации наборов успешно создан: {result}")
        else:
            logger.error(f"[!] Не удалось создать отчет об агрегации наборов для {args.create_equipment_set_report_from_report}")
        return

    if args.create_virtual_tasks:
        create_virtual_production_tasks(args.create_virtual_tasks, qty=args.qty)
        return

    if args.create_virtual_tasks_from_report:
        create_virtual_tasks_from_equipment_report(args.create_virtual_tasks_from_report)
        return

    if args.create_task:
        result = create_emission_task(args.create_task, args.group, args.contact)
        if result:
            logger.info(f"[+++] Задача на эмиссию успешно создана для {result}")
        else:
            logger.error(f"[!] Не удалось создать задачу на эмиссию для {args.create_task}")
        return

    if args.send_task:
        result = sign_and_send_emission(args.send_task, args.signing_dir, args.timeout,
                                     oms_id=args.oms_id, client_token=args.client_token)
        if isinstance(result, EmissionOrderreceipts):
            logger.info("[+++] Заказ успешно отправлен в СУЗ!")
            print(json.dumps(result.to_dict(), indent=2, ensure_ascii=False))
        elif result:
            logger.error(f"[!] Не удалось отправить заказ. Ответ СУЗ: {result}")
        else:
            logger.error("[!] Не удалось отправить заказ (см. логи выше).")
        return

    if args.create_utilisation:
        result = create_utilisation_task(args.create_utilisation, args.group,
                                       production_date=args.production_date,
                                       expiration_date=args.expiration_date)
        if result:
            logger.info(f"[+++] Задача на отчет о нанесении успешно создана для {result}")
        else:
            logger.error(f"[!] Не удалось создать задачу для {args.create_utilisation}")
        return

    if args.create_utilisation_from_report:
        result = create_utilisation_task_from_report(args.create_utilisation_from_report, args.group)
        if result:
            logger.info(f"[+++] Задача на отчет о нанесении успешно создана для {result}")
        else:
            logger.error(f"[!] Не удалось создать задачу для {args.create_utilisation_from_report}")
        return

    if args.send_utilisation:
        result = sign_and_send_utilisation(args.send_utilisation, args.signing_dir, args.timeout,
                                         oms_id=args.oms_id, client_token=args.client_token)
        if result and not str(result).startswith('{') and 'error' not in str(result).lower():
             logger.info(f"[+++] Отчет о нанесении успешно отправлен! ID: {result}")
        elif result:
            logger.error(f"[!] Ошибка отправки: {result}")
        return

    if args.utilisation_status:
        result = update_utilisation_report_status(args.utilisation_status)
        if isinstance(result, UtilisationReportStatus):
            print(json.dumps(result.to_dict(), indent=2, ensure_ascii=False))
        else:
            print(f"Результат: {result}")
        return

    if args.create_aggregation:
        result = create_aggregation_report(args.create_aggregation, inn_override=args.inn)
        if result:
            logger.info(f"[+++] Отчет об агрегации успешно создан для {result}")
        else:
            logger.error(f"[!] Не удалось создать отчет об агрегации для {args.create_aggregation}")
        return

    if args.send_aggregation:
        result = sign_and_send_aggregation(args.send_aggregation, args.group, args.signing_dir, args.timeout,
                                          refresh_token=args.refresh_token)
        if result and "error" not in str(result).lower():
            logger.info(f"[+++] Отчет об агрегации успешно отправлен!")
            print(json.dumps(result, indent=2, ensure_ascii=False))
        else:
            logger.error(f"[!] Не удалось отправить отчет об агрегации.")
        return

    if args.aggregation_status:
        result = update_aggregation_status(args.aggregation_status, args.group)
        if result and "error" not in str(result).lower():
            print(json.dumps(result, indent=2, ensure_ascii=False))
        else:
            print(f"Результат: {result}")
        return

    if args.create_aggregation_set:
        result = create_aggregation_set_report(args.create_aggregation_set, args.group, inn_override=args.inn)
        if result:
            logger.info(f"[+++] Отчет об агрегации наборов успешно создан для {result}")
        else:
            logger.error(f"[!] Не удалось создать отчет об агрегации наборов для {args.create_aggregation_set}")
        return

    if args.send_aggregation_set:
        result = sign_and_send_aggregation_set(args.send_aggregation_set, args.group, args.signing_dir, args.timeout,
                                            refresh_token=args.refresh_token)
        if result and "error" not in str(result).lower():
            logger.info(f"[+++] Отчет об агрегации наборов успешно отправлен!")
            print(json.dumps(result, indent=2, ensure_ascii=False))
        else:
            logger.error(f"[!] Не удалось отправить отчет об агрегации наборов.")
        return

    if args.aggregation_set_status:
        result = update_aggregation_set_status(args.aggregation_set_status, args.group)
        if result and "error" not in str(result).lower():
            print(json.dumps(result, indent=2, ensure_ascii=False))
        else:
            print(f"Результат: {result}")
        return

    if args.create_introduce:
        result = create_introduce_task(args.create_introduce, args.group,
                                     production_date=args.production_date)
        if result:
            logger.info(f"[+++] Задача на ввод в оборот успешно создана для {result}")
        else:
            logger.error(f"[!] Не удалось создать задачу для {args.create_introduce}")
        return

    if args.create_introduce_from_report:
        result = create_introduce_task_from_report(args.create_introduce_from_report, args.group)
        if result:
            logger.info(f"[+++] Задача на ввод в оборот успешно создана для {result}")
        else:
            logger.error(f"[!] Не удалось создать задачу для {args.create_introduce_from_report}")
        return

    if args.send_introduce:
        result = sign_and_send_introduce(args.send_introduce, args.group, args.signing_dir, args.timeout,
                                        refresh_token=args.refresh_token)
        if result and "error" not in str(result).lower():
            logger.info(f"[+++] Отчет о вводе в оборот успешно отправлен!")
            print(json.dumps(result, indent=2, ensure_ascii=False))
        else:
            logger.error(f"[!] Не удалось отправить отчет о вводе в оборот.")
        return

    if args.introduce_status:
        result = update_introduce_status(args.introduce_status, args.group)
        if result and "error" not in str(result).lower():
            print(json.dumps(result, indent=2, ensure_ascii=False))
        else:
            print(f"Результат: {result}")
        return

    parser.print_help()



def _record_terminal_emission(config, key, status):
    if config.get('operation_state_path'):
        import hashlib
        root = config['operation_state_path']
        path = root.rstrip('/') + '/terminal-emission/' + hashlib.sha256(str(key).encode()).hexdigest() + '.json'
        publish_once(get_storage(root, config.get('s3_config')), path,
                     json.dumps({'business_key': key, 'status': status}))

def _task_input(config_key):
    def source(config, key):
        filename = str(key) if str(key).endswith('.json') else str(key) + '.json'
        return config[config_key].rstrip('/') + '/' + filename
    return source


def _incoming_input(config, key):
    return str(key) if str(key).startswith('s3://') or str(key).startswith('/') else 's3://' + str(key)


def _receipt_resume(config_key, id_field):
    def resume(config, key, result):
        receipt = result.to_dict() if hasattr(result, 'to_dict') else result
        if not isinstance(receipt, dict) or not receipt.get(id_field):
            raise ReconciliationRequired('Saved external receipt is malformed')
        root = config[config_key]
        storage = get_storage(root, config.get('s3_config'))
        publish_once(storage, root.rstrip('/') + '/' + str(key) + '.json', json.dumps(receipt))
        if id_field == 'reportId':
            return receipt['reportId']
        if id_field == 'orderId' and not isinstance(result, EmissionOrderreceipts):
            return EmissionOrderreceipts(**receipt)
        return result
    return resume


def _validate_codes_result(result, expected=None):
    codes = result.get('codes') if isinstance(result, dict) else None
    if (not isinstance(codes, list) or not codes or any(not isinstance(x, str) or not x for x in codes)
            or len(codes) != len(set(codes)) or (expected is not None and len(codes) != expected)):
        raise ReconciliationRequired('Downloaded codes missing/duplicated/incomplete; never issue another order')


def _recover_codes_blocks(api, order_id, gtin, status):
    # Read-only replay: NEVER call the consuming /codes endpoint on this path.
    blocks = api.order_codes_blocks(order_id, gtin)
    if isinstance(blocks, dict):
        if blocks.get('orderId') != order_id or blocks.get('gtin') != gtin:
            raise ReconciliationRequired('SUZ blocks belong to a different order/product')
        blocks = blocks.get('blocks')
    if not isinstance(blocks, list) or not blocks:
        raise ReconciliationRequired('SUZ blocks unavailable or unknown schema; manual reconciliation required')
    identifiers = [block.get('blockId') for block in blocks if isinstance(block, dict)]
    if len(identifiers) != len(blocks) or not all(identifiers) or len(set(identifiers)) != len(identifiers):
        raise ReconciliationRequired('SUZ blocks have invalid/duplicate identifiers')
    result = {'orderId': order_id, 'codes': []}
    for identifier in identifiers:
        block = api.order_codes_retry(identifier)
        _validate_codes_result(block)
        result['codes'].extend(block['codes'])
    expected = status.get('totalCodes')
    if not isinstance(expected, int) or expected <= 0:
        raise ReconciliationRequired('SUZ does not provide expected code count; manual reconciliation required')
    _validate_codes_result(result, expected)
    return result


def _resume_codes(config, key, result):
    _validate_codes_result(result)
    root = config['kodes']
    storage = get_storage(root, config.get('s3_config'))
    output = root.rstrip('/') + '/' + str(key) + '.json'
    status_root = config['emissions_path']
    source = status_root.rstrip('/') + '/' + str(key) + '.json'
    status = json.loads(get_storage(source, config.get('s3_config')).read_text(source))
    tags = {'print-status': 'not-printed'}
    if status.get('productionOrderId'):
        tags['productionOrderId'] = status['productionOrderId']
    publish_once(storage, output, json.dumps(result), tags)
    return result


# The config loader is looked up at invocation time (including process tests).
_GUARDED_WORKFLOWS = {
    'process_incoming_task': ('normalize-task', _incoming_input, None),
    'create_virtual_production_tasks': ('prepare-components', _task_input('production_orders_path'), None),
    'create_virtual_utilisation_task': ('prepare-virtual-utilisation', _task_input('kodes'), None),
    'create_utilisation_task': ('prepare-utilisation', _task_input('kodes'), None),
    'create_utilisation_task_from_report': ('prepare-equipment-utilisation', _task_input('equipment-reports'), None),
    'create_introduce_task': ('prepare-introduce', _task_input('kodes'), None),
    'create_introduce_task_from_report': ('prepare-equipment-introduce', _task_input('equipment-reports'), None),
    'create_virtual_introduce_task': ('prepare-virtual-introduce', _task_input('kodes'), None),
    'create_aggregation_report': ('prepare-aggregation', _task_input('equipment-reports'), None),
    'create_aggregation_set_report': ('prepare-aggregation-set', _task_input('equipment_set_reports'), None),
    'create_equipment_set_report': ('prepare-virtual-set-report', _task_input('production_orders_path'), None),
    'create_equipment_set_report_from_report': ('prepare-equipment-set-report', _task_input('equipment-reports'), None),

    'create_equipment_aggregation_task': ('equipment-sscc', _task_input('production_orders_path'), None),
    '_allocate_task_pallets': ('allocate-pallet-sscc', _task_input('production_orders_path'), None),
    'create_emission_task': ('prepare-emission', _task_input('production_orders_path'), None),
    'sign_and_send_emission': ('send-emission', _task_input('emission_orders_path'), _receipt_resume('emission_receipts', 'orderId')),
    'sign_and_send_utilisation': ('send-utilisation', _task_input('utilisation_tasks_path'), _receipt_resume('utilisation_receipts', 'reportId')),
    'get_emission_kodes': ('download-codes', None, _resume_codes),
    'sign_and_send_introduce': ('send-introduce', _task_input('introduce-tasks'), _receipt_resume('introduce-receipts', 'document_id')),
    'sign_and_send_aggregation': ('send-aggregation', _task_input('agg-tasks'), _receipt_resume('agg-receipts', 'document_id')),
    'sign_and_send_aggregation_set': ('send-aggregation-set', _task_input('agg_set_tasks'), _receipt_resume('agg_set_receipts', 'document_id')),
    'sign_and_send_disaggregation': ('send-disaggregation', _task_input('disaggregation-tasks'), _receipt_resume('disaggregation-receipts', 'document_id')),
    'sign_and_send_reaggregation': ('send-reaggregation', _task_input('reaggregation-tasks'), _receipt_resume('reaggregation-receipts', 'document_id')),
    'sign_and_send_cis_information_change': ('send-cis-information-change', _task_input('cis-information-change-tasks'), _receipt_resume('cis-information-change-receipts', 'document_id')),
}
update_emission_order_status = guarded('poll-emission-status',
    input_path=_task_input('emission_receipts'),
    success=lambda result: isinstance(result, EmissionOrderStatus) and result.bufferStatus in {'ACTIVE', 'EXHAUSTED', 'REJECTED'},
    config_loader=lambda name: load_config(name))(update_emission_order_status)

for _name, (_operation, _input, _resume) in _GUARDED_WORKFLOWS.items():
    globals()[_name] = guarded(_operation, input_path=_input, resume=_resume,
                              retry_idempotent_external=_name == '_allocate_task_pallets',
                              cache_none=_name == 'create_virtual_production_tasks',
                              config_loader=lambda name: load_config(name))(globals()[_name])

if __name__ == "__main__":
    main()
