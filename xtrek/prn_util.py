import os
import re
import json
import logging
import argparse
import tempfile
from pathlib import Path
from datetime import datetime, timezone

from botocore.exceptions import ClientError

from .storage import get_storage
from .prnsrv_generator_runtime.job_pages import FOOTER, HEADER
from .solmark_pages import load_pages, prepare_pages, validate_output
from .print_filename import short_operator
from .operation_state import (
    OperationBusy, OperationConflict, PrintHistoryConflict, ReconciliationRequired,
    current_operation, guarded,
)
from .config_loader import load_config
from .create_emission_task_sample import _find_production_order_id_by_suz_order_id
import amica.amica_generator as amica_generator

generate_amica_vdf = amica_generator.generate_amica_vdf

# Настройка логирования
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def convert_json_to_raw_csv(input_path, output_path=None):
    """
    Конвертация JSON Честный Знак в RAW CSV (без экранирования),
    аналогично логике из emission_to_csv.py.
    """
    if not output_path:
        base, _ = os.path.splitext(input_path)
        output_path = f"{base}.csv"

    try:
        with open(input_path, 'r', encoding='utf-8') as j_file:
            data = json.load(j_file)

        codes = data.get("codes", [])

        if not codes:
            logger.warning(f"В файле {input_path} не найдено поле 'codes'.")
            return None

        if not isinstance(codes, list) or any(
                not isinstance(code, str) or not code.strip() or any(ch in code for ch in "\r\n\t")
                or code in (FOOTER, HEADER) for code in codes):
            raise ValueError("Invalid product code record")

        # Открываем файл для прямой записи текста
        with open(output_path, 'w', encoding='utf-8', newline='') as f:
            # Записываем заголовок
            f.write("C1\n")

            # Записываем каждый код "как есть" без обработчиков CSV
            for code in codes:
                f.write(f"{code}\n")

        logger.info(f"CSV файл успешно создан: {output_path}")
        return output_path

    except Exception as e:
        logger.error(f"Ошибка при конвертации JSON в CSV: {e}")
        return None


def _print_destination(config, storage, key, order, print_status, guard):
    """Resolve both supported keys under the emission lock, before publishing CSV."""
    root = config['prn_tasks'].rstrip('/')
    enabled = config.get('solmark_operator_filenames', False)
    if not isinstance(enabled, bool):
        raise ValueError('solmark_operator_filenames must be a boolean')
    if (enabled or config.get('operation_state_path')) and not guard:
        raise ReconciliationRequired('Operator filenames require operation_state_path')
    if guard and (guard.operation != 'prepare-code-print' or guard.business_key != key):
        raise OperationConflict('Wrong print operation owner')
    operator = short_operator((order.get('PasportData') or {}).get('operator'))
    legacy = f'{key}.vdf'
    named = f'{operator}_{legacy}'
    saved = guard.value.get('vdf_name') if guard else None
    if saved is not None and saved not in (legacy, named):
        raise OperationConflict(f'Unexpected saved VDF name for {key}')
    csv = f'{root}/{key}.csv'
    # Under the immutable-passport contract there are only two possible keys.
    candidates = [legacy]
    if len(named) <= 255:
        candidates.append(named)
    existing = [name for name in candidates if storage.exists(f'{root}/{name}')]
    if len(existing) > 1 or bool(existing) != storage.exists(csv):
        raise PrintHistoryConflict(f'Incomplete or conflicting print pair for {key}')
    if existing and saved and saved != existing[0]:
        raise OperationConflict(f'Published VDF differs from reservation for {key}')
    uncertain = guard and ('vdf_name' not in guard.value or guard.value.get('print_pending'))
    if not existing and (uncertain or (print_status == 'processing' and not saved)):
        raise PrintHistoryConflict(f'Cannot establish previous print destination for {key}')
    name = saved or (named if enabled else legacy)
    if existing:
        name = existing[0]
    # Allow space for a nested RIP file with the same stem on Windows.
    stem = name[:-4]
    if len(fr'C:\tmp\{stem}\{stem}.vdfpr') >= 260:
        raise ReconciliationRequired(f'Print path too long for {key}')
    return csv, f'{root}/{name}', bool(existing)


def _verify_pair(storage, files):
    for local, remote in files:
        check = local.with_suffix(local.suffix + '.existing')
        storage.download(remote, str(check))
        with local.open('rb') as left, check.open('rb') as right:
            while True:
                chunk = left.read(65536)
                if chunk != right.read(65536):
                    raise OperationConflict(f'Existing print file differs: {remote}')
                if not chunk:
                    break


def _generate_prn_files(key: str, vdf_template_name: str = "32x32_20x20.VDF", ignore_duplicate: bool = False):
    """
    Основная процедура создания файлов задания на печать.
    key: имя файла эмиссии без расширения .json
    ignore_duplicate=False входит в контрольную сумму ранее созданных операций.
    Удаление параметра нарушит совместимость с журналом. Публичная функция
    отклоняет True до захвата операции.
    """
    lock_path = None
    local_lock = False
    try:
        config = load_config('suz_worker_config')
        s3_config = config.get('s3_config')

        # Пути из конфигурации
        kodes_path = config.get('kodes')
        prn_tasks_path = config.get('prn_tasks')
        prn_templates_path = config.get('prn_templates')

        if not all([kodes_path, prn_tasks_path, prn_templates_path]):
            logger.error("[!] В конфигурации отсутствуют необходимые пути (kodes, prn_tasks, prn_templates)")
            return None

        # Инициализация хранилищ
        storage_kodes = get_storage(kodes_path, s3_config)
        storage_templates = get_storage(prn_templates_path, s3_config)
        storage_tasks = get_storage(prn_tasks_path, s3_config)

        # Пути к файлам в S3
        json_s3_path = f"{kodes_path.rstrip('/')}/{key}.json"
        coordinated = bool(config.get('operation_state_path'))
        guard = current_operation() if coordinated else None
        if not coordinated:
            lock_path = f"{prn_tasks_path.rstrip('/')}/.locks/{key}.lock"
            lock_content = json.dumps({"key": key, "created_at": datetime.now(timezone.utc).isoformat()})
            local_lock = storage_tasks.acquire_lock(lock_path, lock_content)
            if not local_lock:
                return None

        # 0. Проверка тегов управления печатью
        tags = storage_kodes.get_tags(json_s3_path)
        print_status = tags.get('print-status')
        production_order_id = tags.get('productionOrderId')

        if print_status == 'print-conflict':
            raise ReconciliationRequired(f'Print history requires review for {key}')
        if print_status == 'processing' and not coordinated:
            logger.info(f"[*] Файл {key} уже в обработке (print-status:processing). Пропуск.")
            return None

        if print_status not in ({None, 'not-printed', 'processing'} if coordinated else {'not-printed'}):
            logger.error(f"Попытка повторной печати. Задание {key} проигнорировано.")
            return key

        if not production_order_id:
            production_order_id = _find_production_order_id_by_suz_order_id(key)

        # The same production order provides the virtual flag and footer fields.
        prod_data = {}
        prod_orders_path = config.get('production_orders_path')
        if production_order_id and prod_orders_path:
            storage_prod = get_storage(prod_orders_path, s3_config)
            filename = production_order_id
            if not filename.lower().endswith('.json'):
                filename += ".json"
            prod_path = f"{prod_orders_path.rstrip('/')}/{filename}"
            try:
                prod_data = json.loads(storage_prod.read_text(prod_path))
            except (FileNotFoundError, ClientError) as exc:
                if isinstance(exc, ClientError) and exc.response['Error']['Code'] not in ('404', 'NoSuchKey'):
                    raise
                logger.warning("Файл производственного заказа не найден: %s", prod_path)
            if str(prod_data.get('virtual')).lower() == 'true':
                logger.info("Виртуальный заказ пропущен: %s", production_order_id)
                return key

        dest_csv_s3, dest_vdf_s3, existing = _print_destination(
            config, storage_tasks, key, prod_data, print_status, guard)
        vdf_name = Path(dest_vdf_s3).name
        if existing and guard and not guard.value.get('print_pending'):
            # Cleanup after a failed template read must not turn a known pair into a new job.
            guard.update('held', vdf_name=vdf_name, print_pending=True)

        pages = load_pages(storage_templates, prn_templates_path)

        vdf_template_s3_path = f"{prn_templates_path.rstrip('/')}/{vdf_template_name}"
        amica_json_s3_path = f"{prn_templates_path.rstrip('/')}/amica.json"
        mapping_json_s3_path = f"{prn_templates_path.rstrip('/')}/mapping-empty.json"

        # Создаем временную директорию
        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = Path(temp_dir)

            # 1. Скачиваем исходный JSON
            logger.info(f"[*] Скачивание {json_s3_path}...")
            local_json = temp_path / f"{key}.json"
            storage_kodes.download(json_s3_path, str(local_json))

            # 2. Скачиваем шаблоны и конфиги
            local_template = temp_path / vdf_template_name
            local_amica_json = temp_path / "amica.json"
            local_mapping = temp_path / "mapping.json"

            logger.info(f"[*] Скачивание шаблона {vdf_template_s3_path}...")
            storage_templates.download(vdf_template_s3_path, str(local_template))

            logger.info(f"[*] Скачивание конфигурации {amica_json_s3_path}...")
            storage_templates.download(amica_json_s3_path, str(local_amica_json))

            logger.info(f"[*] Скачивание маппинга {mapping_json_s3_path}...")
            if not storage_templates.exists(mapping_json_s3_path):
                # Если mapping-empty.json не найден, создаем пустой маппинг
                logger.warning(f"[*] Файл маппинга {mapping_json_s3_path} не найден. Используем пустой маппинг.")
                with open(local_mapping, 'w', encoding='utf-8') as f:
                    json.dump([], f)
            else:
                storage_templates.download(mapping_json_s3_path, str(local_mapping))

            # 3. Конвертируем JSON -> CSV
            logger.info("[*] Конвертация JSON в CSV...")
            local_csv = temp_path / f"{key}.csv"
            if not convert_json_to_raw_csv(str(local_json), str(local_csv)):
                raise ValueError("Не удалось сформировать CSV")

            if pages.footer or pages.header:
                prepare_pages(local_template, local_csv, pages, production_order_id, prod_data)

            # 4. Генерация VDF
            logger.info("[*] Генерация VDF файла...")
            local_vdf = temp_path / f"{key}.vdf"
            generate_amica_vdf(
                base_template_path=str(local_template),
                new_csv_path=str(local_csv),
                static_json_path=str(local_amica_json),
                mapping_json_path=str(local_mapping),
                output_vdf_path=str(local_vdf),
                csv_source_path="C:\\tmp\\" + local_csv.name,
            )

            if not local_vdf.is_file():
                raise FileNotFoundError("Не создан VDF задания")
            if pages.footer or pages.header:
                validate_output(local_vdf, local_csv, pages)

            if existing:
                _verify_pair(storage_tasks, ((local_csv, dest_csv_s3), (local_vdf, dest_vdf_s3)))
            else:
                if guard:
                    guard.update('held', vdf_name=vdf_name, print_pending=True)
                upload = storage_tasks.upload_once if coordinated else storage_tasks.upload
                storage_kodes.set_tags(json_s3_path, {'print-status': 'processing'})
                try:
                    upload(str(local_csv), dest_csv_s3)
                except (OperationBusy, OperationConflict, ReconciliationRequired):
                    raise
                except Exception:
                    # Only a failed CSV upload can be safe to retry. A partial pair still blocks it.
                    if guard:
                        guard.update('held', vdf_name=guard.value['vdf_name'], print_pending=False)
                    storage_kodes.set_tags(json_s3_path, {'print-status': 'not-printed'})
                    raise
                # Never clear processing after a possibly successful VDF upload.
                upload(str(local_vdf), dest_vdf_s3)

            # 6. Устанавливаем статус printed
            logger.info(f"[*] Установка статуса print-status:printed для {key}")
            storage_kodes.set_tags(json_s3_path, {'print-status': 'printed'})

            logger.info(f"[+++] Процедура успешно завершена для {key}")
            return key

    except (PrintHistoryConflict, OperationConflict):
        if local_lock:
            # Legacy mode has no operation journal. Keep the hold on the source.
            storage_kodes.set_tags(json_s3_path, {'print-status': 'print-conflict'})
        raise
    except (OperationBusy, ReconciliationRequired):
        raise
    except Exception:
        logger.exception('Ошибка подготовки задания печати %s', key)
        return None
    finally:
        if local_lock:
            try:
                storage_tasks.release_lock(lock_path)
            except Exception:
                logger.exception('Не удалось снять блокировку печати %s', lock_path)


_prepare_print = guarded('prepare-code-print',
    input_path=lambda config, key: config['kodes'].rstrip('/') + '/' + key + '.json',
    config_loader=lambda name: load_config(name))(_generate_prn_files)


def generate_prn_files(key: str, vdf_template_name: str = "32x32_20x20.VDF", ignore_duplicate: bool = False):
    # Reject before claiming an operation. Keep False in the historical input fingerprint.
    if not re.fullmatch(r'[A-Za-z0-9_-]+', key):
        raise OperationConflict('Invalid emission ID')
    if ignore_duplicate:
        raise OperationConflict('Повторная печать через --ignore-duplicate запрещена')
    return _prepare_print(key, vdf_template_name)


def main():
    parser = argparse.ArgumentParser(description="Генерация файлов задания на печать (PRN) на основе кодов эмиссии")
    parser.add_argument("key", help="Ключ объекта эмиссии (имя файла без .json)")
    parser.add_argument("--template", default="32x32_20x20.VDF", help="Имя файла шаблона VDF")
    parser.add_argument("--config", help="Путь к файлу конфигурации suz_worker_config")
    parser.add_argument("--ignore-duplicate", action="store_true", help="Устаревший параметр, повторная печать запрещена")

    args = parser.parse_args()

    if args.ignore_duplicate:
        parser.error('Повторная печать через --ignore-duplicate запрещена')
    if args.config:
        os.environ['suz_worker_config'] = args.config

    result = generate_prn_files(args.key, args.template)
    if result:
        print(f"Success: {result}")
    else:
        print("Failed")
        exit(1)

if __name__ == "__main__":
    main()
