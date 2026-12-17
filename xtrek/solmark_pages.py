"""Insert the approved MagicPage overlay only in the product print job copy."""
import hashlib
import json
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree as ET

from .prnsrv_generator_runtime.job_pages import (
    CONFIG_KEY, FOOTER, HEADER, JobPages, add_page_records, apply_pages,
)


def load_pages(storage, templates):
    location = urlsplit(templates)
    if location.scheme == "s3":
        path = f"s3://{location.netloc}/{CONFIG_KEY}"
    else:
        path = str(Path(templates).parent / "prnsrv.json")
    if not storage.exists(path):
        return JobPages()
    config = json.loads(storage.read_text(path))
    if not isinstance(config, dict):
        raise ValueError(f"{CONFIG_KEY} must contain a JSON object")
    return JobPages.from_config(config)


def _check_layout(page, overlay):
    """Both the code and the overlay must fit the approved 32 × 20 mm page."""
    size = page.find("Page/Template/PageSize")
    barcode = page.find("VariableText")
    if (size is None or barcode is None or len(page) != 2 or page[-1].tag != "Page"
            or barcode.findtext("DisplayType") != "Barcode"
            or barcode.findtext("TBarcode/BarcodeType") != "DataMatrix"
            or barcode.findtext("TBarcode/DataMatrix/DMFormat") != "UccEanGs1"
            or barcode.findtext("TextTemplate") != "3C3C43313E3E"
            or barcode.findtext(".//FieldName") != "C1"
            or barcode.findtext(".//FieldIndex") != "0"
            or barcode.findtext("RotateAngle") != "0"
            or barcode.findtext("Visible") != "true"
            or page.findtext("Page/RipParam/PageRotateAngle") != "0"
            or page.findtext("Page/ConsumeRecordsPerPanel") != "1"
            or len(page.findall("Page/DataSourceSet/DataSource")) != 1
            or any(abs(float(size.attrib[k]) * 25.4 - mm) > 0.01
                   for k, mm in (("Width", 32), ("Height", 20)))):
        raise ValueError("Expected the 32 × 20 mm C1 Data Matrix template")
    rect = barcode.find("Rect")
    for start, length in (("X", "Width"), ("Y", "Height")):
        x = float(rect.attrib[start])
        left = float(overlay.attrib[start])
        if not left <= x < x + float(rect.attrib[length]) <= left + float(overlay.attrib[length]):
            raise ValueError("JOB does not cover the Data Matrix")


def prepare_pages(template, csv, settings, order_id, production_order):
    raw = csv.read_bytes()
    # str.splitlines would split inside a code on the GS separator.
    count = raw.count(b"\n") - 1
    if count <= 0:
        raise ValueError("No product codes")
    order = order_id or ""
    if order.lower().endswith(".json"):
        order = order[:-5]
    if settings.footer and (not order.strip() or "\n" in order or "\r" in order):
        raise ValueError("Missing or invalid productionOrderId for product code footer")
    root = ET.parse(template).getroot()
    pages = root.findall("VDPPage")
    if len(pages) != 1:
        raise ValueError("Expected a single product label page")
    page = pages[0]
    job = ET.parse(Path(__file__).with_name("solmark_job.xml")).getroot()
    _check_layout(page, job.find("Rect"))
    page.insert(1, job)
    page.set("Elements", str(len(page)))
    operator = (production_order.get("PasportData") or {}).get("operator")
    template.write_bytes(apply_pages(root, page, settings, column="C1", count=count,
                                     operator=operator, order=order))
    csv.write_bytes(add_page_records(raw, settings, newline=b"\n"))


def validate_output(vdf, csv, settings):
    """Check the final pair before publishing even the first file."""
    raw = csv.read_bytes()
    n = raw.count(b"\n") - 1
    xml = ET.parse(vdf)
    if (xml.findtext(".//SourcePath") != "C:\\tmp\\" + csv.name
            or xml.findtext(".//DataMd5") != hashlib.md5(raw).hexdigest().upper()
            or xml.findtext(".//OutputRecords") != f"0-{n - 1}"
            or xml.findtext(".//EndNo") != str(n)):
        raise ValueError("Inconsistent product print job")
    for enabled, alias, marker in ((settings.footer, "JOB", FOOTER),
                                   (settings.header, "HEADER", HEADER)):
        if enabled and xml.findtext(f".//VariableExpression[Alias='{alias}']//Operand/Const") != marker:
            raise ValueError(f"Missing conditional {alias} in product print job")
