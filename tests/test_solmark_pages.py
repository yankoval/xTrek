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


@pytest.fixture
def coordinated(tmp_path, job, monkeypatch):
    from xtrek import operation_state

    cfg = prn_util.load_config('suz_worker_config')
    cfg.update(operation_state_path=str(tmp_path / 'state'), solmark_operator_filenames=True)
    store = prn_util.get_storage(None)
    monkeypatch.setattr(operation_state, 'get_storage', lambda *args: store)
    checkpoint = tmp_path / 'state/prepare-code-print' / (hashlib.sha256(b'E').hexdigest() + '.json')

    def upload_once(source, target):
        record = json.loads(checkpoint.read_text())
        assert record['phase'] == 'held' and record['vdf_name']
        assert record['version'] == 2 and record['print_pending'] is True
        assert not Path(target).exists()
        store.upload(source, target)

    monkeypatch.setattr(store, 'upload_once', upload_once, raising=False)
    return cfg, store, checkpoint


@pytest.mark.parametrize('operator,expected', [
    ('Горбачева Алина Николаевна', 'GorbaAN'), ('', 'NA'), ('Оператор машины 3', 'OperaMa3')])
@pytest.mark.parametrize('footer', [0, 1])
def test_operator_filename(tmp_path, coordinated, job, operator, expected, footer):
    cfg, store, checkpoint = coordinated
    (tmp_path / 'orders' / (ORDER + '.json')).write_text(json.dumps({'PasportData': {'operator': operator}}))
    (tmp_path / 'config/prnsrv.json').write_text(json.dumps({'header': 0, 'footer': footer}))
    assert prn_util.generate_prn_files('E') == 'E'
    dest = expected + '_E.vdf'
    assert job[1] == ['E.csv', dest]
    assert json.loads(checkpoint.read_text())['vdf_name'] == dest
    xml = ET.parse(tmp_path / 'jobs' / dest)
    if footer:
        assert xml.findtext(".//VariableExpression[Alias='JOB']//Result/Const").splitlines()[0] == expected
        assert xml.findtext('.//SourcePath') == r'C:\tmp\E.csv'
    cfg['solmark_operator_filenames'] = False
    assert prn_util.generate_prn_files('E') == 'E'
    assert job[1] == ['E.csv', dest]


def test_only_published_filename_changes(tmp_path, coordinated, job):
    cfg, store, checkpoint = coordinated
    # Separate output and operation roots simulate two independent installations.
    assert prn_util.generate_prn_files('E')
    cfg.update(operation_state_path=str(tmp_path / 'legacy-state'),
               prn_tasks=str(tmp_path / 'legacy'), solmark_operator_filenames=False)
    store.upload_once = store.upload
    job[0]['print-status'] = 'not-printed'
    assert prn_util.generate_prn_files('E')
    for new, old in [('GorbaAN_E.vdf', 'E.vdf'), ('E.csv', 'E.csv')]:
        assert (tmp_path / 'jobs' / new).read_bytes() == (tmp_path / 'legacy' / old).read_bytes()


@pytest.mark.parametrize('enabled', [True, False])
def test_reservation_survives_mode_change_before_csv(coordinated, job, monkeypatch, enabled):
    cfg, store, checkpoint = coordinated
    cfg['solmark_operator_filenames'] = enabled
    name = 'GorbaAN_E.vdf' if enabled else 'E.vdf'
    with monkeypatch.context() as m:
        def fail(*args):
            raise OSError('CSV unavailable')
        m.setattr(store, 'upload_once', fail)
        assert prn_util.generate_prn_files('E') is None
    assert json.loads(checkpoint.read_text())['vdf_name'] == name
    cfg['solmark_operator_filenames'] = not enabled
    assert prn_util.generate_prn_files('E') == 'E'
    assert job[1] == ['E.csv', name]


@pytest.mark.parametrize('after_vdf', [False, True])
def test_lost_upload_ack(tmp_path, coordinated, job, monkeypatch, after_vdf):
    cfg, store, checkpoint = coordinated
    upload = store.upload_once
    with monkeypatch.context() as m:
        def lose_ack(src, dest):
            upload(src, dest)
            if dest.endswith('.vdf') == after_vdf:
                raise OSError('lost acknowledgement')
        m.setattr(store, 'upload_once', lose_ack)
        assert prn_util.generate_prn_files('E') is None
    cfg['solmark_operator_filenames'] = False
    if after_vdf:
        assert prn_util.generate_prn_files('E') == 'E'
        assert json.loads(checkpoint.read_text())['phase'] == 'complete'
        assert job[1] == ['E.csv', 'GorbaAN_E.vdf']
    else:
        with pytest.raises(prn_util.ReconciliationRequired):
            prn_util.generate_prn_files('E')
        (tmp_path / 'jobs/E.csv').unlink()
        with pytest.raises(prn_util.ReconciliationRequired):
            prn_util.generate_prn_files('E')
        assert job[1] == ['E.csv']


@pytest.mark.parametrize('names', [('E.vdf',), ('E.csv',), ('E.csv', 'E.vdf', 'GorbaAN_E.vdf'),
                                   ('E.csv', 'E.vdf')])
def test_conflicting_history(tmp_path, coordinated, job, names):
    for name in names:
        (tmp_path / 'jobs' / name).write_bytes(b'conflicting data')
    with pytest.raises((prn_util.OperationConflict, prn_util.ReconciliationRequired)):
        prn_util.generate_prn_files('E')
    assert job[1] == []

    # Removing the evidence (including by lifecycle cleanup) is not reconciliation.
    cfg, _, checkpoint = coordinated
    for name in names:
        (tmp_path / 'jobs' / name).unlink()
    blocked = checkpoint.read_bytes()
    assert json.loads(blocked)['phase'] == 'uncertain'
    for enabled in (False, True):
        cfg['solmark_operator_filenames'] = enabled
        with pytest.raises(prn_util.ReconciliationRequired):
            prn_util.generate_prn_files('E')
        assert checkpoint.read_bytes() == blocked
    assert not job[1]


def test_pre_upgrade_pair(tmp_path, coordinated, job):
    cfg, store, checkpoint = coordinated
    cfg['solmark_operator_filenames'] = False
    assert prn_util.generate_prn_files('E')
    record = json.loads(checkpoint.read_text())
    record['version'] = 1
    del record['vdf_name']
    record['phase'] = 'ready'
    checkpoint.write_text(json.dumps(record))
    cfg['solmark_operator_filenames'] = True
    job[0]['print-status'] = 'processing'
    assert prn_util.generate_prn_files('E')
    assert job[1] == ['E.csv', 'E.vdf']
    assert json.loads(checkpoint.read_text())['vdf_name'] == 'E.vdf'


def test_no_shared_journal(tmp_path, job):
    cfg = prn_util.load_config('suz_worker_config')
    cfg['solmark_operator_filenames'] = True
    with pytest.raises(prn_util.ReconciliationRequired):
        prn_util.generate_prn_files('E')
    assert not (tmp_path / 'jobs/.locks/E.lock').exists()
    assert not job[1]
    cfg['solmark_operator_filenames'] = False
    with pytest.raises(prn_util.OperationConflict):
        prn_util.generate_prn_files('E', ignore_duplicate=True)
    assert not job[1]


def test_long_operator_before_publication(tmp_path, coordinated, job):
    (tmp_path / 'orders' / (ORDER + '.json')).write_text(json.dumps({'PasportData': {'operator': '3' * 300}}))
    with pytest.raises(prn_util.ReconciliationRequired):
        prn_util.generate_prn_files('E')
    assert not job[1]


def test_legacy_attempt_without_evidence(coordinated, job, monkeypatch):
    cfg, store, checkpoint = coordinated
    with monkeypatch.context() as m:
        m.setattr(prn_util, 'load_pages', lambda *_: None)
        assert prn_util.generate_prn_files('E') is None
    record = json.loads(checkpoint.read_text())
    record['version'] = 1
    del record['vdf_name']
    checkpoint.write_text(json.dumps(record))
    with pytest.raises(prn_util.ReconciliationRequired):
        prn_util.generate_prn_files('E')
    assert not job[1]


def test_emission_uuid_and_override(tmp_path, coordinated, job):
    key = '00000000-0000-4000-8000-000000000003'
    cfg, store, checkpoint = coordinated
    store.upload_once = store.upload
    (tmp_path / 'codes/E.json').rename(tmp_path / 'codes' / (key + '.json'))
    assert prn_util.generate_prn_files(key) == key
    with pytest.raises(prn_util.OperationConflict):
        prn_util.generate_prn_files(key, ignore_duplicate=True)
    assert job[1] == [key + '.csv', 'GorbaAN_' + key + '.vdf']
    assert ET.parse(tmp_path / 'jobs' / job[1][-1]).findtext('.//SourcePath') == 'C:\\tmp\\' + key + '.csv'


def test_rejected_override_does_not_claim_operation(coordinated, job):
    cfg, store, checkpoint = coordinated
    with pytest.raises(prn_util.OperationConflict):
        prn_util.generate_prn_files('E', ignore_duplicate=True)
    assert not checkpoint.exists()
    assert prn_util.generate_prn_files('E') == 'E'
    assert job[1] == ['E.csv', 'GorbaAN_E.vdf']


@pytest.mark.parametrize('expired', [True, False])
@pytest.mark.parametrize('footer', [0, 1])
def test_unconfirmed_vdf_after_rollback(tmp_path, coordinated, job, monkeypatch, expired, footer):
    cfg, store, checkpoint = coordinated
    (tmp_path / 'config/prnsrv.json').write_text(json.dumps({'header': 0, 'footer': footer}))
    upload = store.upload_once

    def lose_ack(source, target):
        upload(source, target)
        if target.endswith('.vdf'):
            raise OSError('timed out after VDF')

    with monkeypatch.context() as m:
        m.setattr(store, 'upload_once', lose_ack)
        assert prn_util.generate_prn_files('E') is None
    record = json.loads(checkpoint.read_text())
    # Older workers reject any version other than 1 before looking at the phase.
    assert record['version'] == 2 and record['phase'] == 'ready'
    assert record['print_pending'] is True
    assert job[0]['print-status'] == 'processing'
    cfg['solmark_operator_filenames'] = False
    xml = ET.parse(tmp_path / 'jobs/GorbaAN_E.vdf')
    assert xml.findtext('.//SourcePath') == r'C:\tmp\E.csv'
    if expired:
        for name in job[1]:
            (tmp_path / 'jobs' / name).unlink()
        job[0]['print-status'] = 'not-printed'
        for _ in range(2):
            with pytest.raises(prn_util.ReconciliationRequired):
                prn_util.generate_prn_files('E')
            assert json.loads(checkpoint.read_text())['version'] == 2
    else:
        assert prn_util.generate_prn_files('E') == 'E'
        record = json.loads(checkpoint.read_text())
        assert record['version'] == 1 and record['phase'] == 'complete'
    assert job[1] == ['E.csv', 'GorbaAN_E.vdf']


@pytest.mark.parametrize('enabled', [True, False])
def test_storage_budget(coordinated, monkeypatch, enabled):
    cfg, store, checkpoint = coordinated
    cfg['solmark_operator_filenames'] = enabled
    heads, writes = [], []
    exists = store.exists
    write = store.write_lock_object

    def head(path):
        heads.append(Path(path).name)
        return exists(path)

    def put(path, text, etag):
        writes.append(json.loads(text)['phase'])
        return write(path, text, etag)

    monkeypatch.setattr(store, 'exists', head)
    monkeypatch.setattr(store, 'write_lock_object', put)
    assert prn_util.generate_prn_files('E')
    assert sorted(heads) == sorted(['prnsrv.json', 'E.vdf', 'GorbaAN_E.vdf', 'E.csv', 'mapping-empty.json'])
    assert writes == ['held', 'held', 'complete']
    heads.clear()
    writes.clear()
    assert prn_util.generate_prn_files('E')
    assert not heads and not writes


@pytest.mark.parametrize('missing', ['codes/E.json', 'config/templates/32x32_20x20.VDF',
                                    'config/templates/amica.json'])
def test_missing_required_download(tmp_path, coordinated, job, monkeypatch, missing):
    cfg, store, checkpoint = coordinated
    download = store.download
    def disappear(source, target):
        if Path(source) == tmp_path / missing:
            Path(source).unlink()
        return download(source, target)
    monkeypatch.setattr(store, 'download', disappear)
    assert prn_util.generate_prn_files('E') is None
    assert not (tmp_path / missing).exists()
    assert not job[1] and job[0]['print-status'] == 'not-printed'


def test_legacy_lock_keeps_conflict_after_cleanup(tmp_path, job):
    orphan = tmp_path / 'jobs/E.vdf'
    orphan.write_bytes(b'previous')
    with pytest.raises(prn_util.ReconciliationRequired):
        prn_util.generate_prn_files('E')
    orphan.unlink()
    with pytest.raises(prn_util.ReconciliationRequired):
        prn_util.generate_prn_files('E')
    assert not (tmp_path / 'jobs/.locks/E.lock').exists()
    assert not job[1]


def test_conflict_does_not_add_writes_on_retry(tmp_path, coordinated, monkeypatch, job):
    cfg, store, checkpoint = coordinated
    orphan = tmp_path / 'jobs/E.vdf'
    orphan.write_bytes(b'previous')
    phases = []
    write = store.write_lock_object

    def observe(path, text, etag):
        phases.append(json.loads(text)['phase'])
        return write(path, text, etag)

    monkeypatch.setattr(store, 'write_lock_object', observe)
    with pytest.raises(prn_util.ReconciliationRequired):
        prn_util.generate_prn_files('E')
    orphan.unlink()
    monkeypatch.setattr(store, 'exists', lambda *_: pytest.fail('unexpected HEAD'))
    with pytest.raises(prn_util.ReconciliationRequired):
        prn_util.generate_prn_files('E')
    assert phases == ['held', 'uncertain']
    assert not job[1]


def test_temporary_history_read_failure_is_not_a_conflict(coordinated, monkeypatch, job):
    _, store, checkpoint = coordinated
    exists = store.exists

    def timeout(path):
        if path.endswith('/E.vdf'):
            raise TimeoutError('temporary HEAD failure')
        return exists(path)

    with monkeypatch.context() as m:
        m.setattr(store, 'exists', timeout)
        assert prn_util.generate_prn_files('E') is None
    assert json.loads(checkpoint.read_text())['phase'] == 'ready'
    assert not job[1]
    assert prn_util.generate_prn_files('E') == 'E'
    assert job[1] == ['E.csv', 'GorbaAN_E.vdf']


def test_existing_pair_survives_template_timeout_and_cleanup(tmp_path, coordinated, job, monkeypatch):
    cfg, store, checkpoint = coordinated
    tags, uploads = job
    # Simulate an old delivery made before shared operation tracking.
    with monkeypatch.context() as m:
        m.delitem(cfg, 'operation_state_path')
        m.setitem(cfg, 'solmark_operator_filenames', False)
        assert prn_util.generate_prn_files('E') == 'E'
    assert uploads == ['E.csv', 'E.vdf'] and not checkpoint.exists()
    tags['print-status'] = 'not-printed'
    download = store.download
    observed = []

    def timeout(source, target):
        if source.endswith('32x32_20x20.VDF'):
            observed.append(json.loads(checkpoint.read_text()))
            raise TimeoutError('template unavailable')
        return download(source, target)

    with monkeypatch.context() as m:
        m.setattr(store, 'download', timeout)
        assert prn_util.generate_prn_files('E') is None
    assert len(observed) == 1
    for name in uploads:
        (tmp_path / 'jobs' / name).unlink()
    with pytest.raises(prn_util.ReconciliationRequired):
        prn_util.generate_prn_files('E')
    assert uploads == ['E.csv', 'E.vdf']
    assert observed[0]['vdf_name'] == 'E.vdf' and observed[0]['print_pending'] is True
    assert json.loads(checkpoint.read_text())['phase'] == 'uncertain'
