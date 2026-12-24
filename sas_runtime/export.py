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


def export_file(frame, outfile, *, dbms, replace=False, header=True, labels=None,
                delimiter=",", sheet="Sheet1", formats=None, temporal=None):
    """Stage on the driver, then publish one local file or S3A object."""
    if dbms not in ("csv", "xlsx"):
        raise ValueError("Expected dbms='csv' or 'xlsx'")
    if dbms == "xlsx":
        # The standalone bundle omits the Excel writer. Guard direct calls
        # before inspecting the input or touching the destination.
        try:
            from ._xlsx import write_workbook
        except ModuleNotFoundError as error:
            if error.name != __package__ + "._xlsx":
                raise
            import warnings
            warnings.warn("Skipped XLSX export because the Excel writer is unavailable.", RuntimeWarning)
            return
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
            write_workbook(frame, target, existing, headers, sheet, replace, temporal or {})
        if remote:
            fs.copyFromLocalFile(False, replace or (exists and dbms == "xlsx"), path(target.as_uri()), dest)
        elif replace or (exists and dbms == "xlsx"):
            os.replace(target, dest)
        else:
            # Atomic create without clobbering a file opened by another writer.
            os.link(target, dest)
