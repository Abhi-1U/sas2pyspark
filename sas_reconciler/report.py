"""Stream a reconciliation workbook to a staging file, one result row at a time."""

from __future__ import annotations

import re
from decimal import Decimal
from math import isfinite

from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.styles import Alignment, Font, NamedStyle, PatternFill
from openpyxl.utils import get_column_letter

_MAX_ROWS = 1_048_576
_MAX_COLUMNS = 16_384
_MAX_TEXT = 32_767
_ILLEGAL_XML = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")
_NAVY = "153650"
_TEAL = "087D7A"


def _styles(book):
    def add(name, foreground, background, *, bold=False, size=11, align="general", wrap=False):
        book.add_named_style(
            NamedStyle(
                name=name,
                font=Font(name="Calibri", color=foreground, bold=bold, size=size),
                fill=PatternFill("solid", fgColor=background),
                alignment=Alignment(
                    horizontal=align, vertical="center", wrap_text=wrap, indent=1 if wrap else 0
                ),
            )
        )

    add("report", "FFFFFF", _NAVY, bold=True, size=15, align="left")
    add("heading", "FFFFFF", _NAVY, bold=True, align="left")
    add("label", _NAVY, "E0EEF2", bold=True, align="left", wrap=True)
    add("metric", _NAVY, "F3F8FA", align="left", wrap=True)
    add("stripe", _NAVY, "F3F8FA")
    add("pass", "065F51", "D5F4E7", bold=True, align="center")
    add("fail", "9F2537", "FFE2E3", bold=True, align="center")
    add("review", "875205", "FFF0CC", bold=True, align="center")


def _excel_value(value):
    # Excel only retains 15 significant digits. Store wider IDs and precise
    # decimals as literal text rather than letting the workbook round them.
    if isinstance(value, Decimal):
        if not value.is_finite() or len(value.as_tuple().digits) > 15 or abs(value.adjusted()) > 307:
            return str(value)
    elif isinstance(value, int) and abs(value) >= 10**15:
        return str(value)
    elif isinstance(value, float):
        if value.is_integer() and abs(value) >= 10**15:
            return str(int(value))
        if not isfinite(value) or 0 < abs(value) < 1e-307 or float(format(value, ".15g")) != value:
            return str(value)
    elif isinstance(value, str):
        value = _ILLEGAL_XML.sub(lambda m: ascii(m.group())[1:-1], value)
        # Astral characters such as emoji occupy two UTF-16 code units.
        if len(value) > _MAX_TEXT // 2:
            encoded = value[: _MAX_TEXT + 1].encode("utf-16-le")
            if len(encoded) > 2 * _MAX_TEXT:
                suffix = " … [truncated]"
                prefix = encoded[: 2 * (_MAX_TEXT - len(suffix))]
                return prefix.decode("utf-16-le", errors="ignore") + suffix
    return value


def _cell(sheet, value, style=None):
    value = _excel_value(value)
    cell = WriteOnlyCell(sheet, value=value)
    if isinstance(value, str):
        # Force inline text even when openpyxl infers an Excel formula or error.
        cell.data_type = "s"
    if style:
        cell.style = style
    return cell


def _status(value):
    return {"PASS": "pass", "FAIL": "fail"}.get(str(value).upper(), "review")


def _summary(book, summary):
    sheet = book.create_sheet("Summary")
    sheet.sheet_view.showGridLines = False
    sheet.sheet_properties.tabColor = _TEAL
    sheet.freeze_panes = "A3"
    sheet.column_dimensions["A"].width = 36
    sheet.column_dimensions["B"].width = 84
    sheet.row_dimensions[1].height = 34
    sheet.append(
        [_cell(sheet, "  SAS  /  TRINO", "heading"), _cell(sheet, "  Reconciliation report", "report")]
    )
    for index, (label, value) in enumerate(summary.items(), start=2):
        if index > _MAX_ROWS:
            raise ValueError("Excel summary exceeds worksheet row limit")
        status = label in ("Status", "Total row count")
        height = 30 if status else 22
        if isinstance(value, str):
            lines = sum(1 + len(line) // 76 for line in value.split("\n"))
            height = min(400, max(height, 16 * lines))
        sheet.row_dimensions[index].height = height
        sheet.append(
            [_cell(sheet, label, "label"), _cell(sheet, value, _status(value) if status else "metric")]
        )


def _detail(book, title, headers, rows):
    if not 1 <= len(headers) <= _MAX_COLUMNS:
        raise ValueError(f"{title} must have 1 to {_MAX_COLUMNS} columns")
    if not title or len(title) > 31 or title.casefold() in {s.casefold() for s in book.sheetnames}:
        raise ValueError(f"Invalid or duplicate worksheet name {title!r}")
    sheet = book.create_sheet(title)
    sheet.sheet_view.showGridLines = False
    sheet.sheet_properties.tabColor = _NAVY if title.startswith("Column") else _TEAL
    sheet.freeze_panes = "B2"
    sheet.row_dimensions[1].height = 26
    sheet.sheet_format.defaultRowHeight = 17
    for i, name in enumerate(headers, start=1):
        width = 32 if name in ("SAS column", "Trino column", "Value") else 22
        sheet.column_dimensions[get_column_letter(i)].width = max(width, min(60, len(name) + 6))
    sheet.append([_cell(sheet, name, "heading") for name in headers])
    status = headers.index("Status") if "Status" in headers else None
    end = 1
    for end, row in enumerate(rows, start=2):
        if end > _MAX_ROWS:
            raise ValueError(f"{title} exceeds Excel's row limit including the header")
        if len(row) != len(headers):
            raise ValueError(f"{title} row {end} does not match the headers")
        stripe = "stripe" if end % 2 else None
        sheet.append(
            [_cell(sheet, value, _status(value) if i == status else stripe) for i, value in enumerate(row)]
        )
    sheet.auto_filter.ref = f"A1:{get_column_letter(len(headers))}{end}"


def write_report(path, summary, sheets):
    """Write a Summary mapping followed by (title, headers, rows) result sets."""
    book = Workbook(write_only=True)
    book.properties.creator = "sas_reconciler"
    book.properties.title = "SAS and Trino reconciliation"
    try:
        _styles(book)
        _summary(book, summary)
        for title, headers, rows in sheets:
            _detail(book, title, headers, rows)
        book.save(path)
    finally:
        # A failed database iterator can leave raw worksheet data on disk.
        # openpyxl normally removes these files only on save or process exit.
        for sheet in book:
            if not sheet.closed:
                sheet.close()
                sheet._writer.cleanup()
        book.close()
