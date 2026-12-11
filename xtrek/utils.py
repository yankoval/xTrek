import os
import json
import logging
import argparse
import tempfile
from typing import List, Dict, Any, Optional, Set
from collections import Counter, defaultdict

from .storage import get_storage, save_report_progress
from .trueapi import HonestSignAPI
from .nkapi import NK
from .tokens import TokenProcessor
from .gs1_processor import get_inn_by_gtin
from .config_loader import load_config
from .terminal_feedback_facts import ReportValidationResult, report_facts, STATE_LABELS
from .operation_state import ReconciliationRequired
from .aggregation_builder import (
    AggregationBuildError,
    iter_equipment_report_boxes,
    iter_equipment_report_pallets,
)
from .aggregate_operation_reports import (
    normalize_disaggregation_report,
    normalize_reaggregation_removing_report,
)

# Setup logging
logger = logging.getLogger("xtrek.utils")
if not logger.handlers:
    handler = logging.StreamHandler()
    formatter = logging.Formatter('%(asctime)s [%(levelname)s] %(name)s: %(message)s')
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)

def _environment_true_api_token(config=None):
    # Versioned selection must not be bypassed by a stale shell JWT.
    if (config or {}).get('tokens_registry_path') or load_config().get('tokens_registry_path'):
        return None
    return os.getenv('TRUE_API_TOKEN')


def cut_crypto_tail(code: str) -> str:
    """Обрезает криптохвост кода (разделитель \u001d)."""
    return code.split('\u001d')[0]

def normalize_sscc(code: str) -> str:
    """Добавляет префикс 00 к 18-значным SSCC кодам."""
    if len(code) == 18 and code.isdigit():
        return '00' + code
    return code

def get_gtin_from_code(code: str) -> Optional[str]:
    """Извлекает GTIN из кода (01 + 14 цифр)."""
    if code.startswith('01') and len(code) >= 16:
        return code[2:16]
    return None

MIN_SSCC_IN_AGG_REP_DEFAULT = 0

class AggregationAnalyzer:
    def __init__(self, api: HonestSignAPI, nk: NK, config: Optional[Dict] = None):
        self.api = api
        self.nk = nk
        self.config = config or {}
        self.gtin_cache = {}
        self.min_sscc = self.config.get('MIN_SSCC_IN_AGG_REP', MIN_SSCC_IN_AGG_REP_DEFAULT)

    def is_set(self, gtin: str) -> Optional[bool]:
        if gtin in self.gtin_cache:
            return self.gtin_cache[gtin]

        # Пытаемся получить через product_info (True API)
        product = self.nk.product_info(gtin)
        if product:
            is_set = product.get('isSet')
            if is_set is None:
                is_set = product.get('isKit')

            if is_set is not None:
                is_set = bool(is_set)
                self.gtin_cache[gtin] = is_set
                return is_set

        # Fallback to feedProduct (National Catalog)
        res = self.nk.feedProduct(gtin)
        if not res:
            res = self.nk.get_set_by_gtin(gtin)

        if res and res.get('result'):
            items = res['result']
            if isinstance(items, list) and len(items) > 0:
                is_set = items[0].get('is_set')
                if is_set is not None:
                    is_set = bool(is_set)
                    self.gtin_cache[gtin] = is_set
                    return is_set

        logger.error(f"GTIN {gtin} не найден ни в True API, ни в Национальном Каталоге")
        return None

    def check_statuses(self, codes: List[str]) -> List[Dict[str, Any]]:
        """Проверка статусов кодов пачками по 1000. Возвращает список результатов или словарь с ошибкой."""
        results = []
        for i in range(0, len(codes), 1000):
            batch = codes[i:i+1000]
            try:
                batch_results = self.api.get_list_cis_info(batch)
                if isinstance(batch_results, list):
                    results.extend(batch_results)
                else:
                    # Если вернулся словарь с ошибкой от API
                    return batch_results
            except Exception as e:
                logger.error(f"Исключение при проверке пачки: {e}")
                return {"error": str(e)}
        return results

    def check_report(self, path: str, s3_config: Optional[Dict] = None,
                     *, strict_prerequisites=False, final=False) -> Optional[Dict[str, List[str]]]:
        """Проверяет один отчет об агрегации и устанавливает тег check."""
        errors = defaultdict(list)
        storage = get_storage(path, s3_config or self.config.get('s3_config'))

        # A redelivered accepted receipt may outlive the original CIS statuses.
        if final and storage.get_tags(path).get('check') == 'finished':
            return {'finished': ['Confirmed stored check=finished']}

        try:
            content = storage.read_text(path)
            data = json.loads(content)
        except Exception as e:
            if strict_prerequisites:
                if isinstance(e, json.JSONDecodeError):
                    raise EquipmentReportValidationError("Equipment report is not valid JSON") from e
                raise EquipmentReportResourceError("Equipment report read failed") from e
            logger.error(f"Ошибка чтения файла {path}: {e}")
            return {'filereaderror': [str(e)]}

        if strict_prerequisites:
            # Recheck the exact snapshot used below if the report changed since
            # resource selection. No API status request or business POST follows
            # an empty or malformed replacement snapshot.
            _validate_equipment_report_input(data)

        try:
            ready_boxes = iter_equipment_report_boxes(data)
            ready_pallets = iter_equipment_report_pallets(data)
        except AggregationBuildError as e:
            errors['invalidreport'].append(str(e))
            ready_boxes = ()
            ready_pallets = ()

        # 1. Проверка на минимальное количество коробок
        if len(ready_boxes) < self.min_sscc:
            errors['minssccinaggrep'].append(f"Количество коробок {len(ready_boxes)} меньше {self.min_sscc}")

        # 2. Сбор кодов и проверка уникальности внутри файла
        aggregate_codes = []
        child_codes = []

        aggregate_counter = Counter()
        child_counter = Counter()

        for pallet in ready_pallets:
            pallet_code = pallet.get('palletNumber')
            if pallet_code:
                clean_pallet = normalize_sscc(cut_crypto_tail(pallet_code))
                aggregate_codes.append(clean_pallet)
                aggregate_counter[clean_pallet] += 1

        for box in ready_boxes:
            box_code = box.get('boxNumber')
            if box_code:
                clean_box = normalize_sscc(cut_crypto_tail(box_code))
                aggregate_codes.append(clean_box)
                aggregate_counter[clean_box] += 1

            children = box.get('productNumbersFull') or []
            for child in children:
                clean_child = cut_crypto_tail(child)
                child_codes.append(clean_child)
                child_counter[clean_child] += 1

        for code, count in aggregate_counter.items():
            if count > 1: errors['duplicateaggregation'].append(code)
        for code, count in child_counter.items():
            if count > 1: errors['duplicateattachment'].append(code)

        if strict_prerequisites and errors:
            # A proven source defect needs no external status/composition check.
            return ReportValidationResult(dict(errors), report_facts(
                errors, ready_boxes, ready_pallets, {}, child_counter, aggregate_counter, content))

        # 3. Запрос статусов в ГИС МТ
        queried_codes = set(aggregate_codes + child_codes)
        all_codes = list(queried_codes)
        status_map = {}
        inconsistent_statuses = set()

        if all_codes:
            status_results = self.check_statuses(all_codes)
            if isinstance(status_results, dict) and "error" in status_results:
                logger.error(f"Ошибка API при проверке статусов: {status_results['error']}")
                return {"api_error": [status_results["error"]]}

            for res in status_results:
                cis_info = res.get('cisInfo', {})
                code = cis_info.get('cis') or res.get('requestedCis') or cis_info.get('requestedCis')
                if code:
                    requested = [value for value in (res.get('requestedCis'), cis_info.get('requestedCis')) if value]
                    identity_mismatch = any(value != code for value in requested)
                    if str(res.get('errorCode')) == '404':
                        # True API reports a missing code as an item-level 404,
                        # without status. Normalize only a matching queried identity;
                        # conflicting status/identity remains unknown.
                        if (code in queried_codes and requested and not identity_mismatch
                                and cis_info.get('status') in (None, '', 'NOT_FOUND')):
                            cis_info = dict(cis_info, status='NOT_FOUND')
                        else:
                            inconsistent_statuses.add(code)
                    if (identity_mismatch or
                            (code in status_map and status_map[code] != cis_info)):
                        inconsistent_statuses.add(code)
                        inconsistent_statuses.update(requested)
                    status_map[code] = cis_info

        # Discard only the contradictory identities. Other codes' confirmed
        # violations must not disappear because one response is unreliable.
        for code in inconsistent_statuses:
            status_map.pop(code, None)

        from .terminal_feedback_scan import diagnose_scan
        own_progress = False
        # These states cannot be explained by this report's own progress.
        # Do not let an unavailable progress source delay their terminal stop.
        rejected = any(status_map.get(c, {}).get('status') in {'WRITTEN_OFF', 'RETIRED', 'DISAGGREGATED'}
                       for c in all_codes)
        rejected = rejected or any(
            status_map.get(c, {}).get('status') == 'NOT_FOUND'
            or (status_map.get(c, {}).get('status') == 'EMITTED' and status_map[c].get('parent'))
            for c in child_codes)
        rejected = rejected or any(status_map.get(c, {}).get('status') == 'EMITTED' for c in aggregate_codes)
        contents_ready = bool(child_codes) and all(
            status_map.get(c, {}).get('status') == 'EMITTED' and not status_map[c].get('parent')
            for c in child_codes)
        # Ready contents cannot be this report's APPLIED/INTRODUCED progress.
        # A used SSCC alone must stop without consulting progress storage.
        if strict_prerequisites and not rejected and not contents_ready and any(
                status_map.get(c, {}).get('status') in {'INTRODUCED', 'APPLIED'}
                for c in child_codes + aggregate_codes):
            from .equipment_progress import has_report_progress
            report_id = path.rsplit('/', 1)[-1].removesuffix('.json')
            own_progress = has_report_progress(report_id, self.config)
        scan = None if own_progress else diagnose_scan(
            ready_boxes, ready_pallets,
            status_map, errors, self.api)

        # 4. Проверка на финальное состояние (все товары INTRODUCED)
        # Мы проверяем только товары (child_codes), так как SSCC не всегда переходят в INTRODUCED
        all_introduced = False
        if child_codes:
            all_introduced = True
            for code in set(child_codes):
                info = status_map.get(code)
                if not info or info.get('status') != 'INTRODUCED':
                    all_introduced = False
                    break

        if all_introduced:
            result = ReportValidationResult({'finished': ['All codes are INTRODUCED']},
                report_facts(errors, ready_boxes, ready_pallets, status_map, child_counter, aggregate_counter, content, scan)
            )
        else:
            # 5. Проверка начального состояния (эквивалентно готовности к агрегации)

            # Проверка кодов агрегации (SSCC должны отсутствовать в системе)
            for aggregate_code in set(aggregate_codes):
                info = status_map.get(aggregate_code)
                status = info.get('status') if info else None
                # Only an explicit NOT_FOUND confirms that the SSCC is unused.
                if status not in STATE_LABELS:
                    errors['waitingaggregatestatus'].append(aggregate_code)
                elif status != 'NOT_FOUND':
                    errors['alreadyregistered'].append(
                        f"{aggregate_code} (Статус: {info.get('status')})"
                    )

            # Проверка кодов товаров (должны быть в статусе EMITTED)
            for child in set(child_codes):
                info = status_map.get(child)
                status = info.get('status') if info else None

                gtin = get_gtin_from_code(child)
                if not gtin:
                    continue

                is_set_flag = self.is_set(gtin)
                if is_set_flag is None:
                    errors['gtinnotfound'].append(gtin)
                    continue

                if status != 'EMITTED':
                    if status not in {'WRITTEN_OFF', 'RETIRED', 'DISAGGREGATED'}:
                        err_key = 'waitingstatus'
                    else:
                        err_key = 'wrongsetstatus' if is_set_flag else 'wrongunitstatus'
                    status_desc = status or "Не найден"
                    errors[err_key].append(f"{child} (Статус: {status_desc})")

            result = ReportValidationResult(dict(errors), report_facts(
                errors, ready_boxes, ready_pallets, status_map, child_counter, aggregate_counter, content, scan
            )) if errors or scan else None

        # Repeat-scan evidence belongs to the terminal outbox, not a premature
        # finished tag. The router will persist it (or wait for complete facts).
        if scan and strict_prerequisites:
            return result

        # 6. Установка тега check
        tag_value = ""
        if result:
            tag_value = "-".join(sorted(result.keys()))

        if final and tag_value != 'finished':
            return result
        try:
            if tag_value == 'finished':
                save_report_progress(storage, path, tag_value, self.config)
            else:
                storage.set_tags(path, {'check': tag_value})
        except Exception as e:
            if strict_prerequisites or final or tag_value == 'finished':
                raise EquipmentReportResourceError("Equipment report check tag not saved") from e
            logger.error(f"Не удалось установить тег check для {path}: {e}")

        return result


DISAGGREGATION_FINAL_STATUSES = {"DISAGGREGATION", "DISAGGREGATED"}
AGGREGATE_OPERATION_ACTIVE_STATUSES = {"APPLIED", "INTRODUCED"}


class AggregateOperationAnalyzer:
    """Validate disaggregation and REMOVING reports against current True API state."""

    def __init__(self, api: HonestSignAPI, config: Optional[Dict] = None):
        self.api = api
        self.config = config or {}

    def _check_statuses(self, codes: List[str]):
        results = []
        for index in range(0, len(codes), 1000):
            batch = codes[index:index + 1000]
            try:
                batch_results = self.api.get_list_cis_info(batch)
            except Exception as error:
                return {"error": str(error)}
            if not isinstance(batch_results, list):
                return batch_results
            results.extend(batch_results)
        return results

    def _check_composition(self, codes: List[str]):
        result = {}
        for index in range(0, len(codes), 1000):
            batch = codes[index:index + 1000]
            try:
                batch_result = self.api.get_aggregated_cis_list(batch)
            except Exception as error:
                return {"error": str(error)}
            if not isinstance(batch_result, dict) or "error" in batch_result:
                return batch_result
            result.update(batch_result)
        return result

    @staticmethod
    def _status_map(status_results):
        status_map = {}
        for item in status_results:
            if not isinstance(item, dict):
                continue
            info = item.get("cisInfo") or {}
            # Emptied aggregates may expose only cisInfo.requestedCis, without cis.
            requested_code = item.get("requestedCis") or info.get("requestedCis")
            code = info.get("cis") or requested_code
            if code:
                status_map[code] = info
                if requested_code:
                    status_map[requested_code] = info
        return status_map

    @staticmethod
    def _direct_children(composition, aggregate_code):
        value = composition.get(aggregate_code)
        if isinstance(value, dict):
            return set(value)
        if isinstance(value, list):
            return set(value)
        return set()

    @staticmethod
    def _package_type(info):
        """Return the business package type exposed by current True API."""
        return info.get("generalPackageType") or info.get("packageType")

    @staticmethod
    def _set_check(storage, path, result):
        if result and "api_error" in result:
            return
        try:
            current_check = storage.get_tags(path).get("check")
            if current_check == "finished" and not (
                result and set(result) == {"finished"}
            ):
                logger.info("Тег check=finished для %s сохранен", path)
                return
            tag_value = "-".join(sorted(result)) if result else ""
            storage.set_tags(path, {"check": tag_value})
        except Exception as error:
            logger.error("Не удалось установить тег check для %s: %s", path, error)

    def _read_report(self, path, normalizer):
        storage = get_storage(path, self.config.get("s3_config"))
        try:
            data = json.loads(storage.read_text(path))
        except Exception as error:
            logger.error("Ошибка чтения отчета %s: %s", path, error)
            result = {"filereaderror": [str(error)]}
            self._set_check(storage, path, result)
            return storage, None, result
        try:
            normalized = normalizer(data)
            return storage, normalized, None
        except Exception as error:
            logger.error("Некорректный отчет %s: %s", path, error)
            result = {"invalidreport": [str(error)]}
            self._set_check(storage, path, result)
            return storage, None, result

    def check_disaggregation_report(self, path: str, final: bool = False):
        storage, payload, error = self._read_report(
            path,
            normalize_disaggregation_report,
        )
        if error:
            return error

        aggregate_codes = [item["uitu"] for item in payload["products_list"]]
        status_results = self._check_statuses(aggregate_codes)
        if isinstance(status_results, dict):
            message = status_results.get("error") or str(status_results)
            logger.error("Ошибка True API при проверке %s: %s", path, message)
            return {"api_error": [message]}
        composition = self._check_composition(aggregate_codes)
        if not isinstance(composition, dict) or "error" in composition:
            message = composition.get("error") if isinstance(composition, dict) else str(composition)
            logger.error("Ошибка True API при проверке %s: %s", path, message)
            return {"api_error": [message]}

        status_map = self._status_map(status_results)
        missing_codes = {
            code
            for code in aggregate_codes
            if not (status_map.get(code) or {}).get("status")
            or (status_map.get(code) or {}).get("status") == "NOT_FOUND"
        }
        if final and len(missing_codes) == len(aggregate_codes):
            result = {"finished": ["All aggregates are disaggregated"]}
            self._set_check(storage, path, result)
            return result
        final_codes = {
            code
            for code in aggregate_codes
            if (status_map.get(code) or {}).get("status")
            in DISAGGREGATION_FINAL_STATUSES
        }
        if len(final_codes) == len(aggregate_codes):
            result = {"finished": ["All aggregates are disaggregated"]}
            self._set_check(storage, path, result)
            return result
        if final_codes:
            result = {"partialdisaggregation": sorted(final_codes)}
            self._set_check(storage, path, result)
            return result

        errors = defaultdict(list)
        for code in aggregate_codes:
            info = status_map.get(code) or {}
            status = info.get("status")
            package_type = self._package_type(info)
            if not status or status == "NOT_FOUND":
                errors["aggregatenotfound"].append(code)
                continue
            if package_type not in {"BOX", "SET", "GROUP"}:
                errors["wrongpackagetype"].append(
                    f"{code} (Тип: {package_type or 'Не указан'})"
                )
            if status not in AGGREGATE_OPERATION_ACTIVE_STATUSES:
                errors["wrongstatus"].append(f"{code} (Статус: {status})")
            if not self._direct_children(composition, code):
                errors["emptyaggregate"].append(code)

        result = dict(errors) if errors else None
        self._set_check(storage, path, result)
        return result

    def check_reaggregation_removing_report(self, path: str):
        storage, normalized, error = self._read_report(
            path,
            normalize_reaggregation_removing_report,
        )
        if error:
            return error
        payload, code_field = normalized
        aggregate_code = payload["uitu"]
        removed_codes = [item[code_field] for item in payload["uit_uitu_list"]]
        all_codes = [aggregate_code] + removed_codes

        status_results = self._check_statuses(all_codes)
        if isinstance(status_results, dict):
            message = status_results.get("error") or str(status_results)
            logger.error("Ошибка True API при проверке %s: %s", path, message)
            return {"api_error": [message]}
        composition = self._check_composition([aggregate_code])
        if not isinstance(composition, dict) or "error" in composition:
            message = composition.get("error") if isinstance(composition, dict) else str(composition)
            logger.error("Ошибка True API при проверке %s: %s", path, message)
            return {"api_error": [message]}

        status_map = self._status_map(status_results)
        target_info = status_map.get(aggregate_code) or {}
        target_status = target_info.get("status")
        if not target_status or target_status == "NOT_FOUND":
            result = {"aggregatenotfound": [aggregate_code]}
            self._set_check(storage, path, result)
            return result

        direct_children = self._direct_children(composition, aggregate_code)
        present_codes = set(removed_codes) & direct_children
        # A disaggregated parent may retain its historical composition. Only
        # disregard it when every requested code is known and no longer points
        # to that parent; a missing/error response must never imply success.
        if target_status in DISAGGREGATION_FINAL_STATUSES and all(
            (status_map.get(code) or {}).get("status")
            in AGGREGATE_OPERATION_ACTIVE_STATUSES | DISAGGREGATION_FINAL_STATUSES
            and (status_map.get(code) or {}).get("parent") != aggregate_code
            for code in removed_codes
        ):
            present_codes = set()
        if not present_codes:
            result = {"finished": ["All requested codes are removed"]}
            self._set_check(storage, path, result)
            return result
        if len(present_codes) != len(removed_codes):
            result = {"partialremoving": sorted(set(removed_codes) - present_codes)}
            self._set_check(storage, path, result)
            return result

        errors = defaultdict(list)
        participant_inn = payload["participant_inn"]
        target_package_type = self._package_type(target_info)
        if target_package_type not in {"BOX", "SET"}:
            errors["wrongpackagetype"].append(
                f"{aggregate_code} (Тип: {target_package_type or 'Не указан'})"
            )
        if target_status not in AGGREGATE_OPERATION_ACTIVE_STATUSES:
            errors["wrongstatus"].append(
                f"{aggregate_code} (Статус: {target_status})"
            )

        allowed_child_types = (
            {"BOX"} if code_field == "kitu" else {"UNIT", "GROUP", "BUNDLE", "SET"}
        )
        for code in removed_codes:
            info = status_map.get(code) or {}
            status = info.get("status")
            owner_inn = info.get("ownerInn")
            if not status or status == "NOT_FOUND":
                errors["codenotfound"].append(code)
                continue
            package_type = self._package_type(info)
            if package_type not in allowed_child_types:
                errors["wrongpackagetype"].append(
                    f"{code} (Тип: {package_type or 'Не указан'})"
                )
            if status not in AGGREGATE_OPERATION_ACTIVE_STATUSES:
                errors["wrongstatus"].append(f"{code} (Статус: {status})")
            if target_status and status != target_status:
                errors["statusmismatch"].append(
                    f"{code} ({status}) != {aggregate_code} ({target_status})"
                )
            if owner_inn and owner_inn != participant_inn:
                errors["wrongowner"].append(
                    f"{code} (Владелец: {owner_inn})"
                )
            parent = info.get("parent")
            if parent and parent != aggregate_code:
                errors["wrongparent"].append(
                    f"{code} (Родитель: {parent})"
                )

        target_owner = target_info.get("ownerInn")
        if target_owner and target_owner != participant_inn:
            errors["wrongowner"].append(
                f"{aggregate_code} (Владелец: {target_owner})"
            )

        result = dict(errors) if errors else None
        self._set_check(storage, path, result)
        return result

# Кэшируем только конфигурацию. Токены и клиенты не переносятся между отчётами;
# повторные чтения tokens.json ограничивает снимок задачи в TokenProcessor.
_RESOURCES_CACHE = {
    'config': None,
}

from .terminal_feedback import TerminalBusinessError


class EquipmentReportValidationError(TerminalBusinessError):
    """Invalid report input requires correction, not a business POST or retry."""
    category = "invalid_report"


class EmptyEquipmentReportError(EquipmentReportValidationError):
    """A report without scanned boxes or full marking codes needs a fresh scan."""
    category = "empty_report"


class EquipmentReportResourceError(RuntimeError):
    """An unverified prerequisite must remain retryable, never a successful skip."""


def _validate_equipment_report_input(data):
    try:
        pallets = iter_equipment_report_pallets(data)
        boxes = iter_equipment_report_boxes(data)
    except AggregationBuildError:
        raise EquipmentReportValidationError("Invalid equipment report structure") from None
    if not boxes:
        raise EmptyEquipmentReportError("Equipment report has no ready boxes")
    if any(not pallet.get("readyBox") for pallet in pallets):
        raise EmptyEquipmentReportError("Equipment report has an empty pallet")
    for box in boxes:
        codes = box.get("productNumbersFull")
        if codes is None or codes == []:
            raise EmptyEquipmentReportError("Equipment report has empty or invalid full codes")
        if (not isinstance(codes, list)
                or any(not isinstance(code, str) or not code.strip() for code in codes)):
            raise EquipmentReportValidationError("Equipment report has invalid full codes")


def _ensure_resources(path: str, api: Optional[HonestSignAPI] = None, nk: Optional[NK] = None,
                      config: Optional[Dict] = None, *, validate_report=False):
    """Обеспечивает наличие API, NK и конфига, выполняя автодетекцию если нужно."""
    if config is None:
        if _RESOURCES_CACHE['config'] is None:
            _RESOURCES_CACHE['config'] = load_config('suz_worker_config')
        config = _RESOURCES_CACHE['config']

    resolved_path = resolve_file_path(path, config)
    data = None
    if validate_report:
        # Validate source structure before selecting a token or constructing
        # external clients, including when callers supply their own clients.
        storage = get_storage(resolved_path, config.get('s3_config'))
        if not storage.exists(resolved_path):
            raise EquipmentReportResourceError("Equipment report is not available")
        try:
            data = json.loads(storage.read_text(resolved_path))
        except json.JSONDecodeError as exc:
            raise EquipmentReportValidationError("Equipment report is not valid JSON") from exc
        _validate_equipment_report_input(data)

    # Если переданы и API и NK, просто возвращаем их
    if api and nk:
        return resolved_path, api, nk, config

    # Попытка найти токен
    token = None
    if api:
        token = api.token
    elif nk:
        token = nk.token # У NK тоже есть атрибут token

    if not token:
        token = _environment_true_api_token(config)

    if not token:
        # Автодетекция ИНН по файлу
        detected_inn = None
        s3_config = config.get('s3_config')
        try:
            storage = get_storage(resolved_path, s3_config)
            if not storage.exists(resolved_path):
                 logger.warning(f"Файл {resolved_path} не найден для автодетекции ИНН")
            else:
                if data is None:
                    content = storage.read_text(resolved_path)
                    data = json.loads(content)
                ready_boxes = iter_equipment_report_boxes(data)
                detected_inn = None
                if isinstance(data, dict) and data.get('directMode') is True and data.get('Gtin'):
                    detected_inn = data.get('PasportData', {}).get('Manufacturer_inn')
                for box in ready_boxes:
                    codes_to_check = box.get('productNumbersFull') or []
                    for code in codes_to_check:
                        if code:
                            gtin = get_gtin_from_code(cut_crypto_tail(code))
                            if gtin:
                                detected_inn = get_inn_by_gtin(gtin)
                                if detected_inn:
                                    logger.info(f"Автоматически определен ИНН {detected_inn} по GTIN {gtin} из файла {resolved_path}")
                                    break
                    if detected_inn: break

                if not detected_inn:
                    logger.warning(f"Не удалось извлечь GTIN или сопоставить ИНН для файла {resolved_path}")
        except json.JSONDecodeError as e:
            logger.error(f"Ошибка парсинга JSON в файле {resolved_path} при автодетекции: {e}")
        except Exception as e:
            logger.error(f"Ошибка при чтении файла для автодетекции ИНН {resolved_path}: {e}")
            detected_inn = None

        if detected_inn:
            base_path = os.path.dirname(os.path.abspath(__file__))
            orgs_dir = os.path.join(base_path, 'my_orgs')
            tp = TokenProcessor(orgs_dir=orgs_dir)
            token_data = tp.get_token_for(detected_inn, purpose="true_api")
            if token_data:
                token = token_data.get('Токен')

    if not token:
        raise ValueError(f"Не удалось определить токен для проверки {resolved_path}. "
                         f"Укажите токен явно или обеспечьте наличие ИНН в базе для GTIN из файла.")

    if not api:
        api = HonestSignAPI(token=token, host=config.get('true_api_host'))

    if not nk:
        nk = NK(token=token, host=config.get('nk_api_host'))

    return resolved_path, api, nk, config


def _resolve_aggregate_operation_report_path(path: str, config: Dict, path_key: str):
    if (
        not path.startswith("s3://")
        and not path.lower().endswith(".json")
        and "/" not in path
        and "\\" not in path
    ):
        reports_path = config.get(path_key)
        if reports_path:
            if reports_path.startswith("s3://"):
                return f"{reports_path.rstrip('/')}/{path}.json"
            bucket = config.get("s3_config", {}).get("bucket")
            if bucket:
                return f"s3://{bucket}/{reports_path.strip('/')}/{path}.json"
    return path


def _ensure_aggregate_operation_api(
    path: str,
    path_key: str,
    api: Optional[HonestSignAPI] = None,
    config: Optional[Dict] = None,
):
    if config is None:
        if _RESOURCES_CACHE["config"] is None:
            _RESOURCES_CACHE["config"] = load_config("suz_worker_config")
        config = _RESOURCES_CACHE["config"]
    resolved_path = _resolve_aggregate_operation_report_path(path, config, path_key)
    if api:
        return resolved_path, api, config

    token = _environment_true_api_token(config)
    participant_inn = None
    if not token:
        storage = get_storage(resolved_path, config.get("s3_config"))
        data = json.loads(storage.read_text(resolved_path))
        participant_inn = data.get("participant_inn") if isinstance(data, dict) else None
        if participant_inn:
            base_path = os.path.dirname(os.path.abspath(__file__))
            processor = TokenProcessor(orgs_dir=os.path.join(base_path, "my_orgs"))
            token_data = processor.get_token_for(str(participant_inn), purpose="true_api")
            if token_data:
                token = token_data.get("Токен")
    if not token:
        raise ValueError(
            f"Не удалось определить True API токен для {resolved_path}"
            + (f" и ИНН {participant_inn}" if participant_inn else "")
        )

    return resolved_path, HonestSignAPI(token=token, host=config.get("true_api_host")), config

def check_aggregation_report(
    path: str, api: Optional[HonestSignAPI] = None, nk: Optional[NK] = None,
    config: Optional[Dict] = None, *, final: bool = False,
) -> Optional[Dict[str, List[str]]]:
    """Функция для проверки одного отчета об агрегации."""
    resolved_path, api, nk, config = _ensure_resources(path, api, nk, config)
    analyzer = AggregationAnalyzer(api, nk, config)
    return analyzer.check_report(resolved_path, final=final)


def check_disaggregation_report(
    path: str,
    api: Optional[HonestSignAPI] = None,
    config: Optional[Dict] = None,
    final: bool = False,
) -> Optional[Dict[str, List[str]]]:
    """Check one equipment report for a DISAGGREGATION_DOCUMENT task."""
    resolved_path, api, config = _ensure_aggregate_operation_api(
        path,
        "equipment-reports-disaggregation",
        api,
        config,
    )
    return AggregateOperationAnalyzer(api, config).check_disaggregation_report(
        resolved_path,
        final=final,
    )


def check_reaggregation_removing_report(
    path: str,
    api: Optional[HonestSignAPI] = None,
    config: Optional[Dict] = None,
) -> Optional[Dict[str, List[str]]]:
    """Check one equipment report for a REAGGREGATION REMOVING task."""
    resolved_path, api, config = _ensure_aggregate_operation_api(
        path,
        "equipment-reports-reaggregation-removing",
        api,
        config,
    )
    return AggregateOperationAnalyzer(
        api,
        config,
    ).check_reaggregation_removing_report(resolved_path)

def set_ready_check(path: str, api: Optional[HonestSignAPI] = None, nk: Optional[NK] = None, config: Optional[Dict] = None) -> Optional[str]:
    """
    Проверяет готовность связанных документов для агрегации в набор.
    Возвращает "setReady" в случае успеха и устанавливает тег check: "setReady".
    Возвращает None в случае неудачи.
    """
    try:
        resolved_path, api, nk, config = _ensure_resources(path, api, nk, config)
    except Exception as e:
        logger.error(f"Ошибка инициализации ресурсов для {path}: {e}")
        return None

    # Идентификатор заказа - имя файла без расширения
    production_order_id = os.path.splitext(os.path.basename(resolved_path))[0]
    s3_config = config.get('s3_config')

    # Состояние проверки монотонно: успешную финальную проверку нельзя
    # понижать обратно до setReady при повторной доставке старого события.
    storage_rep = get_storage(resolved_path, s3_config)
    try:
        current_check = storage_rep.get_tags(resolved_path).get('check')
    except Exception as e:
        logger.warning(
            f"Не удалось прочитать тег check для {resolved_path}: {e}"
        )
        current_check = None

    if current_check == 'finished':
        logger.info(
            f"Отчет {production_order_id} уже имеет check=finished. "
            "Повторная проверка setReady пропущена"
        )
        return "finished"

    # 1. Проверка типа GTIN в производственном заказе
    production_orders_path = config.get('production_orders_path')
    if not production_orders_path:
        logger.error("В конфигурации отсутствует production_orders_path")
        return None

    storage_prod = get_storage(production_orders_path, s3_config)
    prod_file = f"{production_orders_path.rstrip('/')}/{production_order_id}.json"
    if not storage_prod.exists(prod_file):
        logger.error(f"Производственный заказ {prod_file} не найден")
        return None

    try:
        prod_data = json.loads(storage_prod.read_text(prod_file))
    except Exception as e:
        logger.error(f"Ошибка чтения заказа {prod_file}: {e}")
        return None

    gtin = prod_data.get('Gtin')
    if not gtin:
        logger.error(f"В заказе {production_order_id} не найден GTIN")
        return None

    # Проверка типа SET
    gtin_type = prod_data.get('GtinType')
    is_set_flag = None

    if gtin_type:
        is_set_flag = (gtin_type == 'SET')
        logger.info(f"[*] Используется тип GTIN из задания: {gtin_type} (is_set={is_set_flag})")
    else:
        # Проверка через NK если в задании нет метаданных
        analyzer = AggregationAnalyzer(api, nk, config)
        is_set_flag = analyzer.is_set(gtin)

    if not is_set_flag:
        logger.error(f"GTIN {gtin} не является набором (is_set={is_set_flag})")
        return None

    # 2. Проверка статуса utilisation для кодов набора
    utilisation_reports_path = config.get('utilisation_reports')

    if not utilisation_reports_path:
        logger.error("В конфигурации отсутствует путь для отчетов об утилизации")
        return None

    # Проверяем статус утилизации
    storage_util = get_storage(utilisation_reports_path, s3_config)
    utilisation_id = (prod_data['emissionDocumentId'] if prod_data.get('directMode') is True
                      else production_order_id)
    util_file = f"{utilisation_reports_path.rstrip('/')}/{utilisation_id}.json"
    if not storage_util.exists(util_file):
        logger.error(f"Отчет об утилизации {util_file} не найден")
        return None

    try:
        util_data = json.loads(storage_util.read_text(util_file))
        if not isinstance(util_data, dict) or 'error' in util_data:
            return None
        if util_data.get('reportStatus') in {'FAILED', 'REJECTED'}:
            error = TerminalBusinessError('Set utilisation rejected')
            error.category = 'utilisation_rejected'
            raise error
        if util_data.get('reportStatus') != 'SUCCESS':
            logger.error(f"Статус утилизации для {production_order_id}: {util_data.get('reportStatus')} (ожидалось SUCCESS)")
            return None
    except TerminalBusinessError:
        raise
    except Exception as e:
        logger.error(f"Ошибка чтения отчета об утилизации {util_file}: {e}")
        return None

    # 3. Проверка ввода в оборот для вложений
    emission_receipts_path = config.get('emission_receipts')
    introduces_path = config.get('introduces')
    if not introduces_path or not emission_receipts_path:
        logger.error("В конфигурации отсутствуют пути emission_receipts или introduces")
        return None

    storage_receipts = get_storage(emission_receipts_path, s3_config)

    # Получаем состав набора
    set_feed = nk.get_set_by_gtin(gtin)
    if not set_feed or not set_feed.get('result'):
        logger.error(f"Не удалось получить состав набора для {gtin}")
        return None

    set_gtins = set_feed['result'][0].get('set_gtins', [])
    if not set_gtins:
        logger.warning(f"Набор {gtin} не содержит вложений")
        return None

    storage_intro = get_storage(introduces_path, s3_config)

    for s in set_gtins:
        comp_gtin = str(s['gtin']).strip().zfill(14)
        comp_prod_id = f"V-{production_order_id}-{comp_gtin}"

        # Получаем orderId компонента
        comp_receipt_file = f"{emission_receipts_path.rstrip('/')}/{comp_prod_id}.json"
        if not storage_receipts.exists(comp_receipt_file):
            logger.error(f"Квитанция об эмиссии для компонента {comp_prod_id} не найдена")
            return None

        try:
            comp_receipt_data = json.loads(storage_receipts.read_text(comp_receipt_file))
            comp_order_id = comp_receipt_data.get('orderId')
        except Exception as e:
            logger.error(f"Ошибка чтения квитанции компонента {comp_receipt_file}: {e}")
            return None

        if not comp_order_id:
            logger.error(f"В квитанции компонента {comp_prod_id} не найден orderId")
            return None

        # Проверяем статус ввода в оборот
        intro_file = f"{introduces_path.rstrip('/')}/{comp_order_id}.json"
        if not storage_intro.exists(intro_file):
            logger.error(f"Документ ввода в оборот {intro_file} не найден")
            return None

        try:
            intro_data = json.loads(storage_intro.read_text(intro_file))
            target_obj = intro_data[0] if isinstance(intro_data, list) and len(intro_data) == 1 else intro_data
            if not isinstance(target_obj, dict) or 'error' in target_obj:
                return None
            if target_obj.get('status') == 'CHECKED_NOT_OK':
                error = TerminalBusinessError('Set component introduction rejected')
                error.category = 'introduction_rejected'
                raise error
            if target_obj.get('status') != 'CHECKED_OK':
                logger.error(f"Статус ввода в оборот для компонента {comp_order_id}: {target_obj.get('status')} (ожидалось CHECKED_OK)")
                return None
        except TerminalBusinessError:
            raise
        except Exception as e:
            logger.error(f"Ошибка чтения документа ввода в оборот {intro_file}: {e}")
            return None

    # Успех
    try:
        saved = save_report_progress(storage_rep, resolved_path, 'setReady', config)
        logger.info("Проверка готовности %s завершена, сохранённый тег check=%s", production_order_id, saved)
        return saved
    except Exception as e:
        logger.error(f"Не удалось установить тег check для {resolved_path}: {e}")
        return None

def check_aggregation_reports(paths: List[str], api: Optional[HonestSignAPI] = None, nk: Optional[NK] = None, config: Optional[Dict] = None) -> Dict[str, Optional[Dict[str, List[str]]]]:
    """Функция-обертка для проверки списка отчетов."""
    results = {}
    for path in paths:
        try:
            resolved_path, current_api, current_nk, current_config = _ensure_resources(
                path, api, nk, config, validate_report=True)
            analyzer = AggregationAnalyzer(current_api, current_nk, current_config)
            results[resolved_path] = analyzer.check_report(resolved_path, strict_prerequisites=True)
        except EquipmentReportValidationError:
            raise
        except Exception as exc:
            # A missing token, registry/S3 outage or failed precheck is not a
            # verified business result. Propagate failure so Celery retries;
            # do not cache a successful skip in the route guard.
            raise EquipmentReportResourceError(
                f"Equipment report prerequisites not verified: {type(exc).__name__}"
            ) from exc
    return results


def check_disaggregation_reports(
    paths: List[str],
    api: Optional[HonestSignAPI] = None,
    config: Optional[Dict] = None,
) -> Dict[str, Optional[Dict[str, List[str]]]]:
    results = {}
    for path in paths:
        try:
            resolved_path, current_api, current_config = _ensure_aggregate_operation_api(
                path,
                "equipment-reports-disaggregation",
                api,
                config,
            )
            results[resolved_path] = AggregateOperationAnalyzer(
                current_api,
                current_config,
            ).check_disaggregation_report(resolved_path)
        except Exception as error:
            logger.error("Ошибка при проверке %s: %s", path, error)
            results[path] = {"error": [str(error)]}
    return results


def check_reaggregation_removing_reports(
    paths: List[str],
    api: Optional[HonestSignAPI] = None,
    config: Optional[Dict] = None,
) -> Dict[str, Optional[Dict[str, List[str]]]]:
    results = {}
    for path in paths:
        try:
            resolved_path, current_api, current_config = _ensure_aggregate_operation_api(
                path,
                "equipment-reports-reaggregation-removing",
                api,
                config,
            )
            results[resolved_path] = AggregateOperationAnalyzer(
                current_api,
                current_config,
            ).check_reaggregation_removing_report(resolved_path)
        except Exception as error:
            logger.error("Ошибка при проверке %s: %s", path, error)
            results[path] = {"error": [str(error)]}
    return results

def resolve_file_path(path: str, config: Dict) -> str:
    """Разрешает путь к файлу, добавляя префикс из конфига если нужно."""
    if not config:
        return path

    # Если путь не содержит s3://, не заканчивается на .json и не содержит разделителей папок
    if not path.startswith('s3://') and not path.lower().endswith('.json') and '/' not in path and '\\' not in path:
        reports_path = config.get('equipment-reports')
        if reports_path:
            if reports_path.startswith('s3://'):
                return f"{reports_path.rstrip('/')}/{path}.json"

            s3_config = config.get('s3_config', {})
            bucket = s3_config.get('bucket')
            if bucket:
                return f"s3://{bucket}/{reports_path.lstrip('/')}/{path}.json"

    return path

def main():
    parser = argparse.ArgumentParser(description="Анализ отчетов оборудования об агрегации")
    parser.add_argument('files', nargs='+', help="Список JSON файлов (локальных или S3)")
    parser.add_argument('--inn', help="ИНН организации для авторизации")
    parser.add_argument('--token', help="Прямая передача токена True API")
    parser.add_argument('--suz_worker_config', type=str, help='Путь к конфигурационному файлу suz_worker (для S3)')
    parser.add_argument('--debug', action='store_true', help="Включить DEBUG логирование")
    parser.add_argument('--full', action='store_true', help="Выводить полный список проблемных кодов на экран")
    parser.add_argument('--set-ready', action='store_true', help="Проверить готовность к агрегации в набор")

    args = parser.parse_args()

    if args.debug:
        logger.setLevel(logging.DEBUG)

    if args.suz_worker_config:
        os.environ['suz_worker_config'] = args.suz_worker_config

    # Подготовка API и NK если переданы токен или ИНН
    api = None
    nk = None
    token = args.token or _environment_true_api_token()

    if not token and args.inn:
        base_path = os.path.dirname(os.path.abspath(__file__))
        orgs_dir = os.path.join(base_path, 'my_orgs')
        tp = TokenProcessor(orgs_dir=orgs_dir)
        token_data = tp.get_token_for(args.inn, purpose="true_api")
        if token_data:
            token = token_data.get('Токен')
            logger.info(f"Получен токен для ИНН {args.inn}")

    if token:
        api = HonestSignAPI(token=token)
        nk = NK(token=token)

    if args.set_ready:
        for file_path in args.files:
            res = set_ready_check(file_path, api, nk)
            if len(args.files) > 1:
                print(f"{file_path}: {res}")
            else:
                print(res or "")
        return

    results = check_aggregation_reports(args.files, api, nk)

    all_errors_details = {}

    for path, errors in results.items():
        tag_value = "-".join(sorted(errors.keys())) if errors else ""

        if len(results) > 1:
            print(f"{path}: {tag_value}")
        else:
            print(tag_value)

        if errors:
            all_errors_details[path] = errors

    if all_errors_details:
        # Сохранение во временный файл
        try:
            with tempfile.NamedTemporaryFile(mode='w', prefix='agg_errors_', suffix='.json', delete=False, encoding='utf-8') as tf:
                json.dump(all_errors_details, tf, ensure_ascii=False, indent=2)
                temp_path = tf.name

            logger.info(f"Полный список проблем сохранен в: {temp_path}")
        except Exception as e:
            logger.error(f"Не удалось создать временный файл: {e}")

        if args.full:
            print("\n--- ДЕТАЛЬНЫЙ ОТЧЕТ ОБ ОШИБКАХ ---")
            print(json.dumps(all_errors_details, ensure_ascii=False, indent=2))

if __name__ == "__main__":
    main()
