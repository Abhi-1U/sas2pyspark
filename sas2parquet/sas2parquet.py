"""Stream SAS7BDAT or CSV to a new local or S3-compatible Parquet dataset."""

import argparse
import csv
import os
import posixpath
import tempfile
import warnings
from pathlib import Path
from urllib.parse import urlsplit

import pandas as pd
import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq
import pyreadstat
from pyreadstat._readstat_parser import PyreadstatError

DEFAULT_ROWS = 100_000


def _schema(names, strings):
    """Match the compiler's SAS character -> STRING, numeric -> DOUBLE contract."""
    names = list(names)
    if not names or any(not isinstance(n, str) or not n.strip() for n in names):
        raise ValueError("Column names must be nonempty strings")
    if len({n.casefold() for n in names}) != len(names):
        raise ValueError("Duplicate column names (case insensitive)")
    invalid = [n for n in names if any(c in n for c in " ,;{}()\n\t\r=")]
    if invalid:
        raise ValueError(f"Rename columns incompatible with default Delta tables: {invalid}")
    unknown = set(strings).difference(names)
    if unknown:
        raise ValueError(f"Unknown string columns: {sorted(unknown)}")
    return pa.schema([(n, pa.string() if n in strings else pa.float64()) for n in names])


def _sas_source(path, rows, encoding):
    # SAS dates, times and datetimes are numeric offsets in generated jobs.
    options = dict(encoding=encoding, disable_datetime_conversion=True)
    _, meta = pyreadstat.read_sas7bdat(str(path), metadataonly=True, **options)
    strings = {k for k, v in meta.readstat_variable_types.items() if v == "string"}
    schema = _schema(meta.column_names, strings)
    chunks = pyreadstat.read_file_in_chunks(
        pyreadstat.read_sas7bdat, str(path), chunksize=rows, **options
    )
    return schema, (frame for frame, _ in chunks)


def _csv_source(path, rows, encoding, string_columns):
    encoding = encoding or "utf-8-sig"
    with path.open(encoding=encoding, newline="") as stream:
        names = next(csv.reader(stream), [])
    strings = set(string_columns)
    _schema(names, strings)

    def frames():
        with warnings.catch_warnings():
            warnings.simplefilter("error", pd.errors.ParserWarning)
            with pd.read_csv(path, encoding=encoding, dtype="string", chunksize=rows,
                             keep_default_na=False, na_values=[""], index_col=False,
                             engine="python") as reader:
                yield from reader

    # Inspect every chunk before writing so a late text value cannot change a
    # column's type. An empty column defaults to string.
    seen = set()
    for frame in frames():
        for name in frame.columns:
            if name in strings:
                continue
            values = frame[name].dropna()
            if values.empty:
                continue
            seen.add(name)
            if (values.str.fullmatch(r"[+-]?0\d+").any()
                    or pd.to_numeric(values, errors="coerce").isna().any()):
                strings.add(name)
    strings.update(set(names) - seen)
    return _schema(names, strings), frames()


def _table(frame, schema):
    if list(frame.columns) != schema.names:
        raise ValueError("Input columns changed during conversion")
    arrays = []
    for field in schema:
        series = frame[field.name]
        if pa.types.is_string(field.type):
            series = series.astype("string")
        else:
            series = pd.to_numeric(series, errors="raise")
        arrays.append(pa.array(series, type=field.type, from_pandas=True))
    return pa.Table.from_arrays(arrays, schema=schema)


def _write_parts(frames, schema, filesystem, root, compression):
    total = count = 0

    def write_part(table, index):
        name = posixpath.join(root, f"part-{index:06d}.parquet")
        pq.write_table(table, name, filesystem=filesystem, compression=compression,
                       version="1.0", write_statistics=True)

    for frame in frames:
        if len(frame):
            write_part(_table(frame, schema), count)
            count += 1
            total += len(frame)
    if not count:
        write_part(schema.empty_table(), 0)
        count = 1
    with filesystem.open_output_stream(posixpath.join(root, "_SUCCESS")):
        pass
    return total, count


def _publish(frames, schema, output, compression, endpoint):
    uri = urlsplit(str(output))
    if uri.scheme in ("s3", "s3a"):
        prefix = uri.path.strip("/")
        if not uri.netloc or not prefix or uri.query or uri.fragment or "@" in uri.netloc:
            raise ValueError("Expected s3://bucket/new-prefix without credentials or query")
        options = {"region": os.getenv("AWS_REGION", "us-east-1")}
        endpoint = endpoint or os.getenv("MINIO_ENDPOINT")
        if endpoint:
            address = urlsplit(endpoint)
            if (address.scheme not in ("http", "https") or not address.netloc
                    or address.path not in ("", "/") or "@" in address.netloc
                    or address.query or address.fragment):
                raise ValueError("Expected an endpoint like http://localhost:19000")
            options.update(scheme=address.scheme, endpoint_override=address.netloc)
        filesystem = fs.S3FileSystem(**options)
        root = f"{uri.netloc}/{prefix}"
        if filesystem.get_file_info(root).type != fs.FileType.NotFound:
            raise FileExistsError(f"Output already exists: {output}")
        return _write_parts(frames, schema, filesystem, root, compression)

    if uri.scheme or endpoint:
        raise ValueError("Use a local directory or s3://bucket/prefix (endpoint only for S3)")
    dest = Path(output)
    if dest.exists() or dest.is_symlink():
        raise FileExistsError(f"Output already exists: {dest}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent, prefix=".sas2parquet-") as stage:
        result = _write_parts(frames, schema, fs.LocalFileSystem(), stage, compression)
        Path(stage).rename(dest)
    return result


def _validate_size(chunk_size):
    if type(chunk_size) is not int or chunk_size < 1:
        raise ValueError("chunk_size must be a positive integer")


def convert(source, output, *, chunk_size=DEFAULT_ROWS, compression="snappy",
            encoding=None, string_columns=(), endpoint=None):
    """Convert a local input file. Return (row count, Parquet file count)."""
    _validate_size(chunk_size)
    path = Path(source)
    if path.suffix.lower() == ".sas7bdat":
        if string_columns:
            raise ValueError("SAS types come from metadata; --string-column is CSV-only")
        schema, frames = _sas_source(path, chunk_size, encoding)
    elif path.suffix.lower() == ".csv":
        schema, frames = _csv_source(path, chunk_size, encoding, string_columns)
    else:
        raise ValueError("Input must end in .sas7bdat or .csv")
    return _publish(frames, schema, output, compression, endpoint)


def write_dataframe(frame, output, *, chunk_size=DEFAULT_ROWS, compression="snappy",
                    endpoint=None):
    """Write an existing pandas DataFrame using the same SAS-compatible types."""
    _validate_size(chunk_size)
    strings = {name for name, dtype in frame.dtypes.items()
               if not pd.api.types.is_numeric_dtype(dtype)}
    schema = _schema(frame.columns, strings)
    frames = (frame.iloc[i:i + chunk_size] for i in range(0, len(frame), chunk_size))
    return _publish(frames, schema, output, compression, endpoint)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", help="Local .sas7bdat or .csv file")
    parser.add_argument("output", help="New directory or s3://bucket/prefix")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_ROWS, metavar="ROWS",
                        help="Rows per Parquet file (default: %(default)s)")
    parser.add_argument("--compression", choices=["snappy", "zstd", "gzip", "none"],
                        default="snappy")
    parser.add_argument("--encoding", help="Override SAS encoding or CSV UTF-8 default")
    parser.add_argument("--string-column", action="append", default=[], metavar="NAME",
                        help="Force a CSV column to string; repeat for more columns")
    parser.add_argument("--endpoint", help="S3-compatible endpoint (default: MINIO_ENDPOINT)")
    args = parser.parse_args(argv)
    try:
        rows, parts = convert(args.source, args.output, chunk_size=args.chunk_size,
                              encoding=args.encoding, compression=args.compression,
                              string_columns=args.string_column, endpoint=args.endpoint)
    except (OSError, ValueError, LookupError, pd.errors.ParserWarning, pyreadstat.ReadstatError,
            PyreadstatError) as exc:
        parser.error(str(exc))
    print(f"Wrote {rows:,} rows in {parts:,} Parquet file(s) to {args.output}")


if __name__ == "__main__":
    main()
