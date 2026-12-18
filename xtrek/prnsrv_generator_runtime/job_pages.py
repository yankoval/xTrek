"""Optional first and last pages for one-column MagicPage jobs."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from typing import Any, Mapping
from xml.etree import ElementTree as ET

from ..print_filename import short_operator
from ..production_order_identity import make_production_order_id

CONFIG_KEY = "config/prnsrv.json"
FOOTER = "DO_NOT_PRINT__STOP!_"
HEADER = "DO_NOT_PRINT__HEAD!_"


@dataclass(frozen=True)
class JobPages:
    footer: bool = True
    header: bool = False

    @classmethod
    def from_config(cls, config: Mapping[str, Any] | None) -> JobPages:
        if config is None:
            return cls()
        if not isinstance(config, Mapping) or set(config) != {"footer", "header"} or any(
            type(flag) is not int or flag not in (0, 1) for flag in config.values()
        ):
            raise ValueError(f"{CONFIG_KEY} requires footer and header as integer 0 or 1")
        return cls(footer=bool(config["footer"]), header=bool(config["header"]))


def add_page_records(csv: bytes, settings: JobPages, *, newline: bytes = b"\r\n") -> bytes:
    """Only print records change. Never request an SSCC for a service page."""
    if not (settings.header or settings.footer):
        return csv
    title, separator, records = csv.partition(newline)
    if title != b"C1" or not separator or not records.endswith(separator):
        raise ValueError("Expected a single C1 column with terminated records")
    if settings.header:
        records = HEADER.encode() + separator + records
    if settings.footer:
        records += FOOTER.encode() + separator
    return title + separator + records


def _overlay(page: ET.Element, column: str) -> ET.Element:
    jobs = page.findall("VariableExpression[Alias='JOB']")
    if column != "C1" or len(jobs) != 1 or page[-1].tag != "Page":
        raise ValueError("Service pages require a compatible C1/JOB template")
    job = jobs[0]
    expressions = job.findall("ExpressionProperty/ExpressionSet/Expression")
    if len(expressions) != 1:
        raise ValueError("Expected a single JOB expression")
    expr = expressions[0]
    if not (
        job.get("FullName") == "Amica.Vdp.Common.Element.VdpExpression"
        and job.findtext("DisplayType") == "Text"
        and expr.findtext("Symbol") == "=="
        and expr.findtext("UserDeclare/VarField/FieldIndex") == "0"
        and job.findtext("ExpressionProperty/VariableSet/Variable/VarField/FieldName") == column
        and expr.get("FullName") == "Amica.Vdp.Common.Element.Equal"
        and expr.findtext("UserDeclare/VarField/FieldName") == column
        and expr.findtext("Operand/Const") == FOOTER
        and expr.find("Result/Const") is not None
        and job.find("Rect") is not None
        and job.find("Text/TextFont/Size") is not None
        and job.find("Text/Alignment_H") is not None
        and job.find("IsAutoWrap") is not None
        and job.findtext("ZOrder") is not None
        and page.findtext("Page/RipParam/IsReverse") == "false"
        and page.findtext("Page/RipParam/BeginNo") == "1"
        and page.findtext("Page/Template/PanelCount") == "1"
        and job.findtext("IsAutoSize") == "false"
        and job.findtext("Visible") == "true"
        and job.findtext("IsTransparent") == "false"
        and job.findtext("IsFilled") == "true"
        and int(page.get("Elements", "0")) == len(page)
        and all(int(e.findtext("ZOrder", "0")) < int(job.findtext("ZOrder", "0"))
                for e in page[:-1] if e is not job)
    ):
        raise ValueError("Invalid JOB condition or overlay in template")
    return job


def prepare_job_template(template: bytes, source: Mapping[str, Any], job_uuid: str,
                         count: int, settings: JobPages, column: str = "C1") -> bytes:
    """Validate before allocation. Only the in-memory job copy is modified."""
    if not (settings.footer or settings.header):
        return template
    root = ET.fromstring(template)
    pages = root.findall("VDPPage")
    if len(pages) != 1:
        raise ValueError("Expected one VDPPage for box labels")
    page = pages[0]
    return apply_pages(root, page, settings, column=column, count=count,
                       passport=source.get("PasportData") or {},
                       order=make_production_order_id(source, job_uuid) if settings.footer else "")


def _batch_line(value: Any) -> str:
    """Use the passport value, preserving leading zeros and original separators."""
    if not isinstance(value, (str, int)) or isinstance(value, bool):
        return ""
    printable = "".join(c if c.isprintable() else " " for c in str(value))
    return " ".join(printable.split())


def _batch_width(text: str) -> float:
    # Approximate Arial Bold advances in em, including a small printing margin.
    return sum(0.58 if c in "0123456789" else 0.36 if c in ".-/ " else 0.85 for c in text)


def apply_pages(root, page, settings, *, column, count, passport, order):
    """Render the same conditional objects for box labels and product codes."""
    job = _overlay(page, column)
    if settings.header:
        outline = deepcopy(job)
        outline.find("Alias").text = "HEADER"
        outline.find("ExpressionProperty/Tag").text = "HEADER"
        outline.find(".//Operand/Const").text = HEADER
        # A non-breaking space makes MagicPage draw just the opaque panel and border.
        outline.find(".//Result/Const").text = "\u00a0"
        outline.find("IsDisplayBorder").text = "true"
        outline.find("ZOrder").text = str(int(job.findtext("ZOrder")) + 1)
        page.insert(len(page) - 1, outline)
        page.set("Elements", str(len(page)))
    if settings.footer:
        operator = short_operator(passport.get("operator"))
        batch = _batch_line(passport.get("Batch_number"))
        quantity = str(count)
        lines = [operator, order]
        if batch:
            lines.append(batch)
        lines.append(quantity)
        job.find(".//Result/Const").text = "\n".join(lines)
        # Keep the operator, series and count visible. Only the ID may clip.
        rect = job.find("Rect")
        font = job.find("Text/TextFont/Size")
        width_pt = 72 * float(rect.attrib["Width"])
        height_pt = 72 * float(rect.attrib["Height"])
        width_em = max(0.72 * max(len(operator), len(quantity)), _batch_width(batch))
        fit = min(width_pt / width_em, height_pt / (len(lines) + 1))
        if fit < float(font.text):
            # Retain whole-point sizing for legacy three-line jobs.
            steps = 2 if batch else 1
            font.text = f"{max(1, int(fit * steps) / steps):g}"
        # Clip the right edge of long IDs without wrapping the count off the label.
        job.find("Text/Alignment_H").text = "Left"
        job.find("IsAutoWrap").text = "false"
    return ET.tostring(root, encoding="utf-8", short_empty_elements=False)
