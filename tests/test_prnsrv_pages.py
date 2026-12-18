import json
from xml.etree import ElementTree as ET

import pytest

from test_prnsrv_local import BUCKET, UUID, make_local_function
from xtrek.prnsrv_generator_runtime.job_pages import (
    CONFIG_KEY, FOOTER, HEADER, JobPages, add_page_records, prepare_job_template,
)


TEMPLATE = b"""<File><VDPPage Elements="2">
<VariableExpression FullName="Amica.Vdp.Common.Element.VdpExpression">
<Alias>JOB</Alias><DisplayType>Text</DisplayType>
<IsDisplayBorder>false</IsDisplayBorder><Visible>true</Visible>
<IsAutoSize>false</IsAutoSize><IsAutoWrap>false</IsAutoWrap>
<IsTransparent>false</IsTransparent><IsFilled>true</IsFilled><ZOrder>3</ZOrder>
<Rect Width="1.26" Height="1.26"/>
<Text><TextFont><Size>7</Size></TextFont><Alignment_H>Center</Alignment_H></Text>
<ExpressionProperty><Tag>JOB</Tag>
<VariableSet><Variable><VarField><FieldName>C1</FieldName></VarField></Variable></VariableSet>
<ExpressionSet><Expression FullName="Amica.Vdp.Common.Element.Equal">
<UserDeclare><VarField><FieldName>C1</FieldName><FieldIndex>0</FieldIndex></VarField></UserDeclare>
<Symbol>==</Symbol><Operand><Const>DO_NOT_PRINT__STOP!_</Const></Operand>
<Result><Const>fallback</Const></Result>
</Expression></ExpressionSet></ExpressionProperty>
</VariableExpression>
<Page><RipParam><BeginNo>1</BeginNo><IsReverse>false</IsReverse></RipParam>
<Template><PanelCount>1</PanelCount></Template></Page>
</VDPPage></File>"""
SOURCE = {"Article": "7146-77-002", "PasportData": {"operator": "Кладовщик маркетплейса",
                                                   "Batch_number": "01"}}
CSV = b"C1\r\n00099999999987012344\r\n00099999999987678908\r\n"


@pytest.mark.parametrize("header,footer", [(False, False), (False, True), (True, False), (True, True)])
def test_page_order_and_conditions(header, footer):
    cfg = JobPages(header=header, footer=footer)
    csv = add_page_records(CSV, cfg)
    rows = (["DO_NOT_PRINT__HEAD!_"] if header else []) + CSV.decode().splitlines()[1:]
    if footer:
        rows.append("DO_NOT_PRINT__STOP!_")
    assert csv == ("C1\r\n" + "\r\n".join(rows) + "\r\n").encode()
    xml = prepare_job_template(TEMPLATE, SOURCE, UUID, 2, cfg)
    if not header and not footer:
        assert xml == TEMPLATE and csv == CSV
    page = ET.fromstring(xml).find("VDPPage")
    assert page[-1].tag == "Page" and int(page.get("Elements")) == len(page) == 2 + header
    job = page.find("VariableExpression[Alias='JOB']")
    assert job.findtext(".//Operand/Const") == FOOTER
    if footer:
        assert job.findtext(".//Result/Const") == f"KladoMa\nT-7146-77-002-01-{UUID}\n01\n2"
        assert job.findtext("Text/Alignment_H") == "Left"
        assert job.findtext("IsAutoWrap") == "false"
    if header:
        outline = page.find("VariableExpression[Alias='HEADER']")
        assert outline.findtext("IsDisplayBorder") == "true"
        assert outline.findtext(".//Result/Const").strip() == ""
        assert outline.findtext(".//Operand/Const") == HEADER


def test_default_and_explicit_flags():
    assert JobPages.from_config(None) == JobPages(footer=True, header=False)
    assert JobPages.from_config({"footer": 0, "header": 1}) == JobPages(False, True)


@pytest.mark.parametrize("config", [
    {}, {"footer": 1}, {"footer": 2, "header": 0}, {"footer": "0", "header": 1},
    {"footer": True, "header": 0}, {"footer": 0, "header": 0, "typo": 1},
])
def test_bad_s3_config_stops_before_allocation(monkeypatch, config):
    fn, storage, alloc, key, _ = make_local_function(monkeypatch)
    storage.objects[BUCKET, CONFIG_KEY] = json.dumps(config).encode()
    before = storage.objects.copy()
    with pytest.raises(ValueError, match="config/prnsrv.json"):
        fn.process_object(bucket=BUCKET, key=key)
    assert not alloc.calls and storage.objects == before


@pytest.mark.parametrize("template", [
    b"<File><VDPPage><Page/></VDPPage></File>",
    TEMPLATE.replace(FOOTER.encode(), b"0"),
    TEMPLATE.replace(b">C1<", b">C2<"),
    TEMPLATE.replace(b"IsTransparent>false", b"IsTransparent>true"),
    TEMPLATE.replace(b"Visible>true", b"Visible>false"),
    TEMPLATE.replace(b"IsReverse>false", b"IsReverse>true"),
])
def test_incompatible_template_stops_before_allocation(monkeypatch, template):
    fn, storage, alloc, key, _ = make_local_function(monkeypatch)
    del storage.objects[BUCKET, CONFIG_KEY]
    storage.objects[BUCKET, "templates/fixture.vdf"] = template
    before = storage.objects.copy()
    with pytest.raises(ValueError, match="JOB"):
        fn.process_object(bucket=BUCKET, key=key)
    assert not alloc.calls and storage.objects == before


def test_service_page_does_not_consume_sscc_or_change_retry(monkeypatch):
    fn, storage, alloc, key, _ = make_local_function(monkeypatch)
    del storage.objects[BUCKET, CONFIG_KEY]
    storage.objects[BUCKET, "templates/fixture.vdf"] = TEMPLATE
    app = "xtrek.prnsrv_generator_runtime.app"
    monkeypatch.setattr(app + ".build_csv", lambda ssccs, count, column_name: CSV)
    monkeypatch.setattr(app + ".build_vdf", lambda template, *a, **kw: template)
    fn.process_object(bucket=BUCKET, key=key)
    assert storage.get_bytes(BUCKET, f"printer-tasks/{UUID}.csv") == CSV + FOOTER.encode() + b"\r\n"
    vdf = storage.get_bytes(BUCKET, f"printer-tasks/7733154124_{UUID}.vdf")
    assert ET.fromstring(vdf).findtext(".//Result/Const").splitlines()[0] == "NA"
    storage.objects[BUCKET, CONFIG_KEY] = b'{"footer":0,"header":1}'
    before = storage.objects.copy()
    assert fn.process_object(bucket=BUCKET, key=key)["duplicate"]
    assert storage.objects == before and [a["count"] for a in alloc.calls] == [2]


def test_missing_quantity_never_adds_pages(monkeypatch):
    fn, storage, alloc, key, _ = make_local_function(monkeypatch, count=0)
    storage.objects[BUCKET, CONFIG_KEY] = b'{"footer":1,"header":1}'
    assert fn.process_object(bucket=BUCKET, key=key)["result"] == "NO_PRINT"
    assert not alloc.calls and not any(k.startswith("printer-tasks/") for _, k in storage.objects)


def test_order_identifier_and_one_line_per_field():
    cfg = JobPages()
    data = {"Article": "A/B", "PasportData": {"Batch_number": "01\n02", "operator": None}}
    xml = prepare_job_template(TEMPLATE, data, UUID, 15, cfg)
    assert ET.fromstring(xml).findtext(".//Result/Const") == f"NA\nT-A_B-01_02-{UUID}\n01 02\n15"
    data["directMode"] = True
    xml = prepare_job_template(TEMPLATE, data, UUID, 15, cfg)
    assert ET.fromstring(xml).findtext(".//Result/Const").splitlines()[1] == f"T-direct-{UUID}"


def test_tiny_footer_clips_only_id_and_keeps_plain_numeric_count():
    cfg = JobPages()
    tiny = TEMPLATE.replace(b'1.26', b'0.393701')
    data = {"Article": "A" * 100, "PasportData": {"operator": "Кладовщик маркетплейса"}}
    xml = prepare_job_template(tiny, data, UUID, 1300, cfg)
    job = ET.fromstring(xml).find(".//VariableExpression")
    lines = job.findtext(".//Result/Const").splitlines()
    assert len(lines) == 3 and lines[0] == "KladoMa" and lines[2] == "1300"
    assert lines[1].endswith(UUID)
    assert 4 <= float(job.findtext("Text/TextFont/Size")) < 7


def test_reject_bad_column_or_line_ending():
    with pytest.raises(ValueError, match="C1"):
        add_page_records(b"C1,C2\r\n1,2\r\n", JobPages())
    with pytest.raises(ValueError, match="C1"):
        add_page_records(b"C1\n123\n", JobPages())


def test_next_job_rereads_s3_config_without_restart(monkeypatch):
    fn, storage, alloc, key, _ = make_local_function(monkeypatch)
    storage.objects[BUCKET, "templates/fixture.vdf"] = TEMPLATE
    app = "xtrek.prnsrv_generator_runtime.app"
    monkeypatch.setattr(app + ".build_csv", lambda ssccs, count, column_name: CSV)
    monkeypatch.setattr(app + ".build_vdf", lambda template, *a, **kw: template)
    fn.process_object(bucket=BUCKET, key=key)
    uid = "da573c06-59c4-4322-b908-2726206887b9"
    new_key = key.replace(UUID, uid)
    storage.objects[BUCKET, new_key] = storage.objects[BUCKET, key]
    storage.objects[BUCKET, CONFIG_KEY] = b'{"footer":1,"header":0}'
    fn.process_object(bucket=BUCKET, key=new_key)
    assert storage.get_bytes(BUCKET, f"printer-tasks/{UUID}.csv") == CSV
    assert storage.get_bytes(BUCKET, f"printer-tasks/{uid}.csv") == CSV + FOOTER.encode() + b"\r\n"
    assert [call["count"] for call in alloc.calls] == [2, 2]


def test_supervisor_snapshot_used_without_second_read(monkeypatch):
    fn, storage, alloc, key, _ = make_local_function(monkeypatch)
    storage.objects[BUCKET, CONFIG_KEY] = b'{"footer":1,"header":1}'
    fn._pages = JobPages(footer=False, header=False)
    assert fn.process_object(bucket=BUCKET, key=key)["result"] == "GENERATED"
    csv = storage.get_bytes(BUCKET, f"printer-tasks/{UUID}.csv")
    assert len(alloc.calls) == 1 and len(csv.splitlines()) == 3


@pytest.mark.parametrize("value, expected", [
    ("12.2029-C-02-14", ["12.2029-C-02-14"]),
    (" 07/2029-C-01-20 ", ["07/2029-C-01-20"]),
    ("001\r\n02", ["001 02"]), ("01&<2>", ["01&<2>"]),
    (0, ["0"]), (None, []), ("   ", []),
])
def test_series_from_passport_even_for_direct_order(value, expected):
    source = {"directMode": True, "PasportData": {"Batch_number": value}}
    xml = prepare_job_template(TEMPLATE, source, UUID, 33, JobPages())
    result = ET.fromstring(xml).findtext(".//Result/Const")
    assert result.splitlines() == ["NA", f"T-direct-{UUID}", *expected, "33"]


def test_series_fits_small_footer_without_wrapping_id():
    tiny = TEMPLATE.replace(b"1.26", b"0.393701")
    source = {"Article": "A" * 100, "PasportData": {"Batch_number": "12.2029-C-02-14"}}
    xml = prepare_job_template(tiny, source, UUID, 1300, JobPages())
    job = ET.fromstring(xml).find(".//VariableExpression")
    assert job.findtext(".//Result/Const").splitlines()[2:] == ["12.2029-C-02-14", "1300"]
    assert 3 <= float(job.findtext("Text/TextFont/Size")) <= 4
    assert job.findtext("IsAutoWrap") == "false"
