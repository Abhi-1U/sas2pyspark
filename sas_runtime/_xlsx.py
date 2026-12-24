# MIT License
#
# Copyright (c) 2026 Abhishek Ulayil
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

"""Excel worksheet writer for jobs using the installed runtime."""

from datetime import datetime, timedelta

from .export import _value


def _excel_value(value, kind):
    value = _value(value)
    if value is None or not kind or not isinstance(value, (float, int)):
        return value
    epoch = datetime(1960, 1, 1)
    if kind == "date":
        return (epoch + timedelta(days=value)).date()
    if kind == "datetime":
        return epoch + timedelta(seconds=value)
    if kind == "time":
        return (epoch + timedelta(seconds=value)).time()
    return value


def write_workbook(frame, target, existing, headers, sheet, replace, temporal):
    from openpyxl import Workbook, load_workbook
    from openpyxl.cell import WriteOnlyCell

    if len(frame.columns) > 16384:
        raise ValueError("Excel worksheets support at most 16,384 columns")
    # New workbooks stream rows. Editing an existing workbook needs its
    # other sheets, formatting and formulas in memory.
    book = load_workbook(existing) if existing else Workbook(write_only=True)
    try:
        old = next((s for s in book.sheetnames if s.casefold() == sheet.casefold()), None)
        index = None
        if old is not None:
            if not replace:
                raise FileExistsError(f"Worksheet {old!r} already exists. Specify REPLACE.")
            index = book.sheetnames.index(old)
            del book[old]
        ws = book.create_sheet(sheet, index)

        def cell(value):
            if not isinstance(value, str):
                return value
            if len(value) > 32767:
                raise ValueError("Excel cell exceeds 32,767 characters")
            # Preserve literal text, including strings starting with '='.
            result = WriteOnlyCell(ws, value=value)
            result.data_type = "s"
            return result

        if headers:
            ws.append([cell(name) for name in headers])
        types = [temporal.get(name) for name in frame.columns]
        for i, row in enumerate(frame.toLocalIterator(), start=2 if headers else 1):
            if i > 1048576:
                raise ValueError("Excel worksheet exceeds 1,048,576 rows including headers")
            ws.append([cell(_excel_value(v, kind)) for v, kind in zip(row, types)])
        book.save(target)
    finally:
        book.close()
