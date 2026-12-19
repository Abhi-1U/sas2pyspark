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

"""Publish a single CSV file or Excel worksheet from a Spark DataFrame."""

import csv
from datetime import datetime, timedelta
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit


def _value(value):
    if isinstance(value, str):
        return value.rstrip(" ")
    if isinstance(value, (bytes, bytearray)):
        return value.hex().upper()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def _csv(frame, target, headers, delimiter, formats):
    if formats:
        from pyspark.sql import functions as F
        from .formats import put

        columns = []
        for name in frame.columns:
            col = F.col("`" + name.replace("`", "``") + "`")
            fmt = formats.get(name)
            if fmt:
                formatted = put(col, fmt)
                if not fmt.startswith("$"):
                    formatted = F.trim(formatted)
                col = F.when(col.isNotNull(), formatted)
            columns.append(col.alias(name))
        frame = frame.select(*columns)
    with target.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, delimiter=delimiter)
        if headers:
            writer.writerow(headers)
        for row in frame.toLocalIterator():
            values = map(_value, row)
            writer.writerow(int(v) if isinstance(v, float) and v.is_integer() else v for v in values)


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


def _xlsx(frame, target, existing, headers, sheet, replace, temporal):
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


def export_file(frame, outfile, *, dbms, replace=False, header=True, labels=None,
                delimiter=",", sheet="Sheet1", formats=None, temporal=None):
    """Stage on the driver, then publish one local file or S3A object."""
    if dbms not in ("csv", "xlsx"):
        raise ValueError("Expected dbms='csv' or 'xlsx'")
    headers = [(labels or {}).get(name, name) for name in frame.columns] if header else []
    uri = urlsplit(outfile)
    remote = uri.scheme == "s3a"
    if remote:
        if not uri.netloc or not uri.path.strip("/") or uri.path.endswith("/") or uri.query or uri.fragment:
            raise ValueError("Expected an s3a://bucket/path/filename destination")
        spark = frame.sparkSession
        path = spark._jvm.org.apache.hadoop.fs.Path
        dest = path(outfile)
        fs = dest.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        exists = fs.exists(dest)
        if exists and fs.getFileStatus(dest).isDirectory():
            raise IsADirectoryError(outfile)
        directory = None
    else:
        if uri.scheme not in ("", "file") or uri.netloc not in ("", "localhost") or outfile.endswith("/"):
            raise ValueError("OUTFILE must be a local filename, file: URI or s3a:// object")
        dest = Path(unquote(uri.path) if uri.scheme else outfile).absolute()
        if dest.is_dir():
            raise IsADirectoryError(outfile)
        directory = dest.parent
        directory.mkdir(parents=True, exist_ok=True)
        exists = dest.exists()
    if exists and dbms == "csv" and not replace:
        raise FileExistsError(f"{outfile} already exists. Specify REPLACE.")
    with TemporaryDirectory(dir=directory) as temp:
        target = Path(temp) / ("output." + dbms)
        if dbms == "csv":
            _csv(frame, target, headers, delimiter, formats)
        else:
            existing = dest if exists else None
            if remote and exists:
                existing = Path(temp) / "existing.xlsx"
                fs.copyToLocalFile(False, dest, path(existing.as_uri()), True)
            _xlsx(frame, target, existing, headers, sheet, replace, temporal or {})
        if remote:
            fs.copyFromLocalFile(False, replace or (exists and dbms == "xlsx"), path(target.as_uri()), dest)
        elif replace or (exists and dbms == "xlsx"):
            os.replace(target, dest)
        else:
            # Atomic create without clobbering a file opened by another writer.
            os.link(target, dest)
