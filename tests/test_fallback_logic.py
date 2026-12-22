import json
import pytest
from unittest.mock import MagicMock, patch
from xtrek.nkapi import NK
from xtrek.suz_api_models import GtinDocument

def published(gtin, is_set=False):
    return {"result": [{"is_set": is_set, "good_status": "published", "good_signed": True,
                        "identified_by": [{"type": "gtin", "value": gtin}]}]}


@patch("xtrek.create_emission_task_sample.load_config")
@patch("xtrek.create_emission_task_sample.get_storage")
@patch("xtrek.create_emission_task_sample.get_inn_by_gtin")
@patch("xtrek.create_emission_task_sample.NK")
@patch("xtrek.create_emission_task_sample.OrganizationManager")
@patch("xtrek.create_emission_task_sample.TokenProcessor")
def test_process_incoming_task_fallback_to_product_info(mock_token_proc, mock_org_man, mock_nk, mock_get_inn, mock_get_storage, mock_load_config):
    from xtrek.create_emission_task_sample import process_incoming_task

    mock_load_config.return_value = {
        "production_orders_path": "s3://bucket/prod",
        "allowed_gtins": ["04680328040887"]
    }

    mock_storage = MagicMock()
    mock_get_storage.return_value = mock_storage
    mock_storage.get_tags.return_value = {}
    mock_storage.read_text.return_value = json.dumps({
        "Gtin": "04680328040887",
        "Quantity": "10",
        "PasportData": {"Batch_number": "BATCH1"},
        "Article": "ART1"
    })

    mock_get_inn.return_value = "7733154124"
    mock_nk_inst = mock_nk.return_value

    # 1. Both feed lookups returned empty 404s.
    mock_nk_inst.feedProduct.return_value = None
    mock_nk_inst.feed_404_gtin = "04680328040887"

    # 2. product_info returns valid data
    mock_nk_inst.product_info.return_value = {
        "gtin": "04680328040887",
        "name": "Fallback Product", "goodStatus": "published", "goodSignedFlag": True,
        "inn": "7733154124",
        "isSet": False,
        "tnVedCode10": "3305900009"
    }

    mock_token_proc.return_value.get_token_value_for.return_value = "fake_token"

    result = process_incoming_task("s3://bucket/tasks/task1.json")

    assert result is not None
    assert mock_nk_inst.product_info.called

    # Verify that the normalized task was uploaded
    mock_storage.upload.assert_called()


@pytest.mark.parametrize("quantity_state", ["missing", "null", "empty"])
def test_process_incoming_task_preserves_unlimited_quantity(quantity_state, monkeypatch):
    import xtrek.create_emission_task_sample as module

    source = {"Gtin": "04680328040887", "PasportData": {"Batch_number": "BATCH1"}, "Article": "ART1"}
    if quantity_state == "null":
        source["Quantity"] = None
    elif quantity_state == "empty":
        source["Quantity"] = ""
    storage = MagicMock()
    storage.get_tags.return_value = {}
    storage.read_text.return_value = json.dumps(source)
    saved = {}
    monkeypatch.setattr(module, "load_config", lambda *_: {"production_orders_path": "s3://bucket/prod", "s3_config": {}, "allowed_gtins": ["04680328040887"]})
    monkeypatch.setattr(module, "get_storage", lambda *_: storage)
    monkeypatch.setattr(module, "get_inn_by_gtin", lambda *_, **__: "7733154124")
    monkeypatch.setattr(module, "OrganizationManager", lambda *_args, **_kwargs: object())
    monkeypatch.setattr(module, "TokenProcessor", lambda *_args, **_kwargs: MagicMock(get_token_value_for=MagicMock(return_value="token")))
    nk = MagicMock()
    nk.return_value.feedProduct.return_value = published(source["Gtin"], True)
    monkeypatch.setattr(module, "NK", nk)
    monkeypatch.setattr(module, "_publish_json_result", lambda _storage, path, _target: saved.update(json.loads(open(path, encoding="utf-8").read())))

    assert module.process_incoming_task("s3://bucket/tasks/task1.json")
    assert ("Quantity" in saved) == (quantity_state != "missing")
    if quantity_state == "null":
        assert saved["Quantity"] is None
    elif quantity_state == "empty":
        assert saved["Quantity"] == ""

@patch("xtrek.create_emission_task_sample.load_config")
@patch("xtrek.create_emission_task_sample.get_storage")
@patch("xtrek.create_emission_task_sample.get_inn_by_gtin")
@patch("xtrek.create_emission_task_sample.NK")
@patch("xtrek.create_emission_task_sample.OrganizationManager")
@patch("xtrek.create_emission_task_sample.TokenProcessor")
@patch("xtrek.create_emission_task_sample._get_participant_token")
def test_process_incoming_task_inn_fallback(mock_get_part_token, mock_token_proc, mock_org_man, mock_nk, mock_get_inn, mock_get_storage, mock_load_config):
    from xtrek.create_emission_task_sample import process_incoming_task
    mock_get_part_token.return_value = "fake_token"

    mock_load_config.return_value = {
        "production_orders_path": "s3://bucket/prod",
        "allowed_gtins": ["04680328040887"]
    }

    mock_storage = MagicMock()
    mock_get_storage.return_value = mock_storage
    mock_storage.get_tags.return_value = {}
    mock_storage.read_text.return_value = json.dumps({
        "Gtin": "04680328040887",
        "Quantity": "10",
        "PasportData": {"Batch_number": "BATCH1"},
        "Article": "ART1"
    })

    # 1. get_inn_by_gtin returns None
    mock_get_inn.return_value = None

    mock_nk_inst = mock_nk.return_value

    # 2. product_info returns valid data (including INN)
    mock_nk_inst.product_info.return_value = {
        "gtin": "04680328040887",
        "name": "Fallback Product", "goodStatus": "published", "goodSignedFlag": True,
        "inn": "7733154124",
        "isSet": False,
        "tnVedCode10": "3305900009"
    }

    mock_token_proc.return_value.get_token_value_for.return_value = "fake_token"

    mock_nk_inst.feedProduct.return_value = published("04680328040887")

    result = process_incoming_task("s3://bucket/tasks/task1.json")

    assert result is not None
    # INN discovery only. The feed provided the full card.
    assert mock_nk_inst.product_info.call_count >= 1

    mock_storage.upload.assert_called()

@patch("xtrek.create_emission_task_sample.load_config")
@patch("xtrek.create_emission_task_sample.get_storage")
@patch("xtrek.create_emission_task_sample.get_inn_by_gtin")
@patch("xtrek.create_emission_task_sample.NK")
@patch("xtrek.create_emission_task_sample.OrganizationManager")
@patch("xtrek.create_emission_task_sample.TokenProcessor")
def test_process_incoming_task_skips_unit_not_in_allowed_gtins(mock_token_proc, mock_org_man, mock_nk, mock_get_inn, mock_get_storage, mock_load_config):
    from xtrek.create_emission_task_sample import process_incoming_task

    mock_load_config.return_value = {
        "production_orders_path": "s3://bucket/prod",
        "allowed_gtins": ["04680328040887"]
    }

    task_storage = MagicMock()
    prod_storage = MagicMock()
    mock_get_storage.side_effect = lambda path, config: prod_storage if path == "s3://bucket/prod" else task_storage
    task_storage.get_tags.return_value = {}
    task_storage.read_text.return_value = json.dumps({
        "Gtin": "04660205470129",
        "Quantity": "10",
        "PasportData": {"Batch_number": "BATCH1"},
        "Article": "ART1"
    })

    mock_get_inn.return_value = "9718180660"
    mock_token_proc.return_value.get_token_value_for.return_value = "fake_token"

    mock_nk_inst = mock_nk.return_value
    mock_nk_inst.feedProduct.return_value = published("04660205470129")

    result = process_incoming_task("s3://bucket/tasks/task1.json")

    assert result is None
    prod_storage.upload.assert_not_called()

@patch("xtrek.create_emission_task_sample.load_config")
@patch("xtrek.create_emission_task_sample.get_storage")
@patch("xtrek.create_emission_task_sample.get_inn_by_gtin")
@patch("xtrek.create_emission_task_sample.NK")
@patch("xtrek.create_emission_task_sample.OrganizationManager")
@patch("xtrek.create_emission_task_sample.TokenProcessor")
def test_process_incoming_task_allows_unit_by_manufacturer_inn(mock_token_proc, mock_org_man, mock_nk, mock_get_inn, mock_get_storage, mock_load_config):
    from xtrek.create_emission_task_sample import process_incoming_task

    mock_load_config.return_value = {
        "production_orders_path": "s3://bucket/prod",
        "allowed_gtins": [],
        "unit_enabled_inns": ["9718180660"],
    }

    task_storage = MagicMock()
    prod_storage = MagicMock()
    mock_get_storage.side_effect = lambda path, config: prod_storage if path == "s3://bucket/prod" else task_storage
    task_storage.get_tags.return_value = {}
    task_storage.read_text.return_value = json.dumps({
        "Gtin": "04660205470129",
        "Quantity": "10",
        "PasportData": {
            "Batch_number": "BATCH1",
            "Manufacturer_inn": "9718180660",
        },
        "Article": "ART1"
    })

    mock_get_inn.return_value = "9718180660"
    mock_token_proc.return_value.get_token_value_for.return_value = "fake_token"
    mock_nk.return_value.feedProduct.return_value = published("04660205470129")

    result = process_incoming_task("s3://bucket/tasks/task1.json")

    assert result is not None
    prod_storage.upload.assert_called_once()

@patch("xtrek.create_emission_task_sample._log_vbg_gtin_diagnostics")
@patch.dict("os.environ", {"XTREK_VBG_DIAGNOSTICS": "1"})
@patch("xtrek.create_emission_task_sample.load_config")
@patch("xtrek.create_emission_task_sample.get_storage")
@patch("xtrek.create_emission_task_sample.get_inn_by_gtin")
@patch("xtrek.create_emission_task_sample.NK")
@patch("xtrek.create_emission_task_sample.OrganizationManager")
@patch("xtrek.create_emission_task_sample.TokenProcessor")
def test_process_incoming_task_logs_vbg_for_skipped_unit(mock_token_proc, mock_org_man, mock_nk, mock_get_inn, mock_get_storage, mock_load_config, mock_vbg_diag):
    from xtrek.create_emission_task_sample import process_incoming_task

    mock_load_config.return_value = {
        "production_orders_path": "s3://bucket/prod",
        "allowed_gtins": []
    }

    task_storage = MagicMock()
    prod_storage = MagicMock()
    mock_get_storage.side_effect = lambda path, config: prod_storage if path == "s3://bucket/prod" else task_storage
    task_storage.get_tags.return_value = {}
    task_storage.read_text.return_value = json.dumps({
        "Gtin": "04660205470129",
        "Quantity": "10",
        "PasportData": {"Batch_number": "BATCH1"},
        "Article": "ART1"
    })

    mock_get_inn.return_value = "9718180660"
    mock_token_proc.return_value.get_token_value_for.return_value = "fake_token"
    mock_nk.return_value.feedProduct.return_value = published("04660205470129")

    result = process_incoming_task("s3://bucket/tasks/task1.json")

    assert result is None
    mock_vbg_diag.assert_called_once_with("04660205470129")

@patch("xtrek.create_emission_task_sample.load_config")
@patch("xtrek.create_emission_task_sample.get_storage")
@patch("xtrek.create_emission_task_sample.get_inn_by_gtin")
@patch("xtrek.create_emission_task_sample.NK")
@patch("xtrek.create_emission_task_sample.OrganizationManager")
@patch("xtrek.create_emission_task_sample.TokenProcessor")
def test_create_introduce_task_with_fallback(mock_token_proc, mock_org_man, mock_nk, mock_get_inn, mock_get_storage, mock_load_config):
    from xtrek.create_emission_task_sample import create_introduce_task

    mock_load_config.return_value = {
        "kodes": "s3://bucket/kodes",
        "introduce-tasks": "s3://bucket/intro",
        "emission_receipts": "s3://bucket/receipts",
        "production_orders_path": "s3://bucket/prod",
        "emission_orders_path": "s3://bucket/em_orders"
    }

    mock_storage = MagicMock()
    mock_get_storage.return_value = mock_storage
    mock_storage.exists.return_value = True
    mock_storage.read_text.return_value = json.dumps({"codes": ["01046803280408871726070810BATCH1\u001d"]})

    mock_get_inn.return_value = "7733154124"
    mock_nk_inst = mock_nk.return_value

    # Fallback logic
    mock_nk_inst.feedProduct.return_value = None
    mock_nk_inst.product_info.return_value = {
        "gtin": "04680328040887",
        "name": "Fallback Product",
        "inn": "7733154124",
        "isSet": False,
        "tnVedCode10": "3305900009"
    }

    # get_active_permit_documents_by_gtin should use the passed product info
    mock_nk_inst.get_active_permit_documents_by_gtin.return_value = [
        {"number": "CERT123", "date": "2024-09-27", "type": "CONFORMITY_DECLARATION"}
    ]

    mock_token_proc.return_value.get_token_value_for.return_value = "fake_token"

    res = create_introduce_task("uuid", production_date="2026-04-01")

    assert res == "uuid"
    assert mock_nk_inst.product_info.called
    # Check that product info was passed to avoid redundant call
    args, kwargs = mock_nk_inst.get_active_permit_documents_by_gtin.call_args
    assert kwargs.get('product') is not None
    assert kwargs['product']['name'] == "Fallback Product"
