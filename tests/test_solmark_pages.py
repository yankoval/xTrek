import hashlib
import json
from pathlib import Path
from xml.etree import ElementTree as ET

import pytest

from xtrek import prn_util
from xtrek.prnsrv_generator_runtime.job_pages import FOOTER, HEADER
from xtrek.storage import LocalStorage

ORDER = "T-7425-77-001-12.2028-01-848627cb-82a8-439b-99a2-f0b824eac26f"
CODES = ["010123456789012321ABC\x1d93XYZ", "010123456789012321DEF\x1d93X;Z"]
TEMPLATE = """<File><VDPPage Elements="2">
<VariableText><DisplayType>Barcode</DisplayType>
<Rect X="0.274551" Y="0.04842405" Width="0.5905512" Height="0.5905512"/>
<TBarcode><BarcodeType>DataMatrix</BarcodeType><DataMatrix><DMFormat>UccEanGs1</DMFormat></DataMatrix></TBarcode>
<VarFieldManager><VarFields><VarField><FieldName>C1</FieldName><FieldIndex>0</FieldIndex></VarField></VarFields></VarFieldManager>
<TextTemplate>3C3C43313E3E</TextTemplate><ZOrder>1</ZOrder><RotateAngle>0</RotateAngle><Visible>true</Visible>
</VariableText>
<Page><IsNotAllowRepeatPrint>true</IsNotAllowRepeatPrint>
<RipParam><BeginNo>1</BeginNo><IsReverse>false</IsReverse><EndNo>1</EndNo><OutputRecords>0-0</OutputRecords>
<PageRotateAngle>0</PageRotateAngle></RipParam>
<DataSourceSet><DataSource><SourcePath/><DataMd5/></DataSource></DataSourceSet>
<Template><PageSize Width="1.259843" Height="0.7874016"/><PanelCount>1</PanelCount></Template>
<ConsumeRecordsPerPanel>1</ConsumeRecordsPerPanel></Page></VDPPage></File>"""


@pytest.fixture
def job(tmp_path, monkeypatch):
    cfg = {key: str(tmp_path / subdir) for key, subdir in [
        ("kodes", "codes"), ("prn_tasks", "jobs"), ("prn_templates", "config/templates"),
        ("production_orders_path", "orders")]}
    for folder in cfg.values():
        Path(folder).mkdir(parents=True)
    storage = LocalStorage()
    storage.tags = {"productionOrderId": ORDER + ".json", "print-status": "not-printed"}
    storage.get_tags = lambda path: storage.tags.copy()
    storage.set_tags = lambda path, tags: storage.tags.update(tags)
    uploads = []
    def upload(path, dest):
        uploads.append(Path(dest).name)
        LocalStorage.upload(storage, path, dest)
    storage.upload = upload
    monkeypatch.setattr(prn_util, "get_storage", lambda *args: storage)
    monkeypatch.setattr(prn_util, "load_config", lambda *args: cfg)
    monkeypatch.setattr(prn_util, "_find_production_order_id_by_suz_order_id", lambda key: None)
    (tmp_path / "config/templates/32x32_20x20.VDF").write_text(TEMPLATE)
    (tmp_path / "config/templates/amica.json").write_text("{}")
    (tmp_path / "codes/E.json").write_text(json.dumps({"codes": CODES}))
    (tmp_path / "orders" / (ORDER + ".json")).write_text(json.dumps({
        "PasportData": {"operator": "Горбачева Алина Николаевна",
                        "Batch_number": "12.2028/01"}, "Quantity": "999"}))
    return storage.tags, uploads


@pytest.mark.parametrize("footer,header", [(0, 0), (1, 0), (0, 1), (1, 1)])
def test_shared_flags(tmp_path, job, footer, header):
    tags, uploads = job
    config = tmp_path / "config/prnsrv.json"
    config.write_text(json.dumps({"footer": footer, "header": header}))
    assert prn_util.generate_prn_files("E") == "E"
    assert uploads == ["E.csv", "E.vdf"]
    assert tags["print-status"] == "printed"
    raw = (tmp_path / "jobs/E.csv").read_bytes()
    rows = ["C1"] + [HEADER] * header + CODES + [FOOTER] * footer
    assert raw == ("\n".join(rows) + "\n").encode()
    xml = ET.parse(tmp_path / "jobs/E.vdf")
    assert xml.findtext(".//DataMd5") == hashlib.md5(raw).hexdigest().upper()
    assert xml.findtext(".//OutputRecords") == f"0-{len(rows)-2}"
    assert xml.findtext(".//EndNo") == str(len(rows)-1)
    assert xml.findtext(".//IsNotAllowRepeatPrint") == "true"
    page = xml.find("VDPPage")
    assert int(page.get("Elements")) == len(page)
    assert ET.tostring(page[0]) == ET.tostring(ET.fromstring(TEMPLATE).find("VDPPage")[0])
    if footer or header:
        assert xml.findtext(".//SourcePath") == r"C:\tmp\E.csv"
    else:
        assert not page.findall("VariableExpression")
    if footer:
        obj = page.find("VariableExpression[Alias='JOB']")
        assert obj.findtext(".//Result/Const") == f"GorbaAN\n{ORDER}\n12.2028/01\n2"
        assert obj.findtext("IsTransparent") == "false"
        assert obj.findtext("IsAutoWrap") == "false"
        assert obj.findtext("Text/Alignment_H") == "Left"
    if header:
        assert page.findtext("VariableExpression[Alias='HEADER']/IsDisplayBorder") == "true"
    assert (tmp_path / "config/templates/32x32_20x20.VDF").read_text() == TEMPLATE
    config.write_text("invalid")
    assert prn_util.generate_prn_files("E") == "E"
    assert uploads == ["E.csv", "E.vdf"]


@pytest.mark.parametrize("failure", ["flags", "null", "unknown", "position", "no-id", "marker", "line", "vdf"])
def test_fail_before_publish(tmp_path, job, failure, monkeypatch):
    tags, uploads = job
    if failure in ("flags", "null"):
        (tmp_path / "config/prnsrv.json").write_text("null" if failure == "null" else '{"footer":true,"header":0}')
    elif failure in ("unknown", "position"):
        bad = TEMPLATE.replace("C1", "C2") if failure == "unknown" else TEMPLATE.replace("0.274551", "0.12")
        (tmp_path / "config/templates/32x32_20x20.VDF").write_text(bad)
    elif failure == "no-id":
        del tags["productionOrderId"]
    elif failure in ("marker", "line"):
        (tmp_path / "codes/E.json").write_text(json.dumps({"codes": [FOOTER if failure == "marker" else "x\ny"]}))
    else:
        monkeypatch.setattr(prn_util, "generate_amica_vdf", lambda **kw: Path(kw["output_vdf_path"]).write_text(TEMPLATE))
    assert prn_util.generate_prn_files("E") is None
    assert not uploads and tags["print-status"] == "not-printed"


def test_default_and_retry(tmp_path, job):
    tags, uploads = job
    assert prn_util.generate_prn_files("E")
    vdf = tmp_path / "jobs/E.vdf"
    before = vdf.read_bytes()
    assert (tmp_path / "jobs/E.csv").read_bytes().endswith(FOOTER.encode() + b"\n")
    tags["print-status"] = "not-printed"
    assert prn_util.generate_prn_files("E")
    assert vdf.read_bytes() == before


def test_settings_read_failure_can_retry(tmp_path, job, monkeypatch):
    tags, uploads = job
    config = tmp_path / "config/prnsrv.json"
    config.write_text('{"footer":1,"header":0}')
    original = LocalStorage.read_text
    def fail_read(self, path):
        if path == str(config):
            raise OSError("Temporary storage failure")
        return original(self, path)
    with monkeypatch.context() as m:
        m.setattr(LocalStorage, "read_text", fail_read)
        assert not prn_util.generate_prn_files("E")
    assert tags["print-status"] == "not-printed" and not uploads
    assert prn_util.generate_prn_files("E") == "E"
    assert uploads == ["E.csv", "E.vdf"]


def test_virtual_job_no_service_pages(tmp_path, job):
    tags, uploads = job
    (tmp_path / "orders" / (ORDER + ".json")).write_text('{"virtual":true}')
    assert prn_util.generate_prn_files("E") == "E"
    assert not uploads and tags["print-status"] == "not-printed"


def test_missing_series_keeps_three_lines(tmp_path, job):
    (tmp_path / "orders" / (ORDER + ".json")).write_text('{"PasportData": {}}')
    assert prn_util.generate_prn_files("E") == "E"
    xml = ET.parse(tmp_path / "jobs/E.vdf")
    assert xml.findtext(".//Result/Const") == f"NA\n{ORDER}\n2"
