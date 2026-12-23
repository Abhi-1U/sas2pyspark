"""Chunked SAS ingestion and read-only Trino aggregation."""

from __future__ import annotations

import os
from contextlib import closing

import pyarrow as pa
import pyreadstat

from .mapping import quote


def connect():
    """Use the official client. Other authentication is available via connection injection."""
    from trino.auth import BasicAuthentication, JWTAuthentication
    from trino.dbapi import connect as open_connection

    host, user = os.getenv("TRINO_HOST"), os.getenv("TRINO_USER")
    if not host or not user:
        raise ValueError("Set TRINO_HOST and TRINO_USER to connect to Trino")
    scheme = os.getenv("TRINO_HTTP_SCHEME", "https").lower()
    password, token = os.getenv("TRINO_PASSWORD"), os.getenv("TRINO_ACCESS_TOKEN")
    if password and token:
        raise ValueError("Choose one of TRINO_PASSWORD or TRINO_ACCESS_TOKEN")
    if scheme not in ("http", "https") or (scheme == "http" and (password or token)):
        raise ValueError("Use HTTPS for authenticated Trino connections")
    if "://" in host or "/" in host or "@" in host:
        raise ValueError("TRINO_HOST must be a hostname without a URL scheme, credentials or path")
    auth = BasicAuthentication(user, password) if password else JWTAuthentication(token) if token else None
    return open_connection(
        host=host,
        user=user,
        auth=auth,
        http_scheme=scheme,
        port=int(os.getenv("TRINO_PORT", "443" if scheme == "https" else "8080")),
        verify=os.getenv("TRINO_CA_BUNDLE") or True,
        source="sas_reconciler",
    )


def describe(connection, table):
    with closing(connection.cursor()) as cursor:
        cursor.execute(f"DESCRIBE {table}")
        return [(row[0], row[1]) for row in cursor.fetchall()]


def _insert(db, table, batch):
    db.register("input_batch", batch)
    try:
        db.execute(f"INSERT INTO {table} SELECT * FROM input_batch")
    finally:
        db.unregister("input_batch")


def sas_reader(path, encoding):
    reader = {".sas7bdat": pyreadstat.read_sas7bdat, ".xpt": pyreadstat.read_xport}.get(path.suffix.lower())
    if not reader:
        raise ValueError("The SAS input must be a .sas7bdat or .xpt file")
    options = {"output_format": "dict", "disable_datetime_conversion": True, "encoding": encoding}
    _, metadata = reader(str(path), metadataonly=True, **options)
    return reader, metadata, options


def load_sas(db, path, reader, metadata, options, columns, batch_size):
    # Keep native SAS numeric values (including date/time offsets) and read
    # only the requested variables. An explicit schema covers all-null chunks.
    types = [pa.string() if col.kind == "character" else pa.float64() for col in columns]
    fields = [f"{col.alias} " + ("VARCHAR" if col.kind == "character" else "DOUBLE") for col in columns]
    db.execute("CREATE TEMP TABLE sas_input (" + ", ".join(fields) + ")")
    total = 0
    while metadata.number_rows is None or total < metadata.number_rows:
        data, _ = reader(
            str(path), row_limit=batch_size, row_offset=total, usecols=[c.sas for c in columns], **options
        )
        if not len(data[columns[0].sas]):
            break
        batch = pa.Table.from_arrays(
            [pa.array(data[c.sas], type=t, from_pandas=True) for c, t in zip(columns, types)],
            names=[c.alias for c in columns],
        )
        _insert(db, "sas_input", batch)
        total += batch.num_rows
    if metadata.number_rows is not None and total != metadata.number_rows:
        raise ValueError(f"SAS reader returned {total} rows, expected {metadata.number_rows}")
    return total


def _arrow_type(sql_type):
    if sql_type.startswith("DECIMAL"):
        return pa.decimal128(38, int(sql_type.split(",")[1][:-1]))
    return {"VARCHAR": pa.string(), "DOUBLE": pa.float64(), "BIGINT": pa.int64()}[sql_type]


def fetch_groups(db, connection, table, sql, fields, batch_size):
    """Stream only aggregate results. Never infer types from the first batch."""
    db.execute(f"CREATE TEMP TABLE {table} (" + ", ".join(f"{n} {t}" for n, t in fields) + ")")
    types = [_arrow_type(t) for _, t in fields]
    with closing(connection.cursor()) as cursor:
        cursor.execute(sql)
        while rows := cursor.fetchmany(batch_size):
            arrays = [pa.array(values, type=t) for values, t in zip(zip(*rows), types)]
            _insert(db, table, pa.Table.from_arrays(arrays, names=[n for n, _ in fields]))


def as_decimal(value, sql_type):
    # For large integral doubles even a round-tripping string can be off
    # by several units (e.g. 2**60). Preserve their exact integer value.
    return (
        f"TRY_CAST(CASE WHEN abs({value}) >= 9007199254740992 THEN printf('%.0f', {value}) "
        f"ELSE CAST({value} AS VARCHAR) END AS {sql_type})"
    )


def _expression(col, remote):
    value = "src." + (quote(col.trino) if remote else col.alias)
    if col.kind == "character":
        # Match SAS blank-padding semantics while preserving leading spaces.
        return f"NULLIF(TRIM(TRAILING ' ' FROM CAST({value} AS VARCHAR)), '')"
    if col.alias.startswith("K") and not remote and col.sql_type != "DOUBLE":
        # Cast the shortest round-tripping SAS decimal representation. Never
        # collapse two distinct keys by rounding or via a DOUBLE join cast.
        cast = as_decimal(value, col.sql_type)
        return (
            f"CASE WHEN CAST(CAST({cast} AS VARCHAR) AS DOUBLE) IS DISTINCT FROM {value} "
            f"THEN error('SAS key {col.alias} loses precision in target type') ELSE {cast} END"
        )
    return value


def aggregates(table, keys, numbers, *, remote):
    """One grouped scan for all row counts, sums and nonmissing counts."""
    fields = [(c.alias, c.sql_type) for c in keys] + [("n_rows", "BIGINT")]
    expressions = [_expression(c, remote) for c in keys] + ["COUNT(*)"]
    for c in numbers:
        value = _expression(c, remote)
        total = value
        if remote and c.trino_type != "double":
            total = f"CAST({value} AS {c.sql_type})"
        fields.extend([(c.alias, c.sql_type if remote else "DOUBLE"), ("valid_" + c.alias, "BIGINT")])
        expressions.extend([f"SUM({total})", f"COUNT({value})"])
    select = ", ".join(f"{expr} AS {name}" for expr, (name, _) in zip(expressions, fields))
    group = ", ".join(str(i + 1) for i in range(len(keys)))
    return f"SELECT {select} FROM {table} AS src GROUP BY {group}", fields


def frequencies(table, keys, chars, *, remote):
    """Unpivot a bounded batch of columns on the server, retaining nulls."""
    fields = [(c.alias, c.sql_type) for c in keys] + [
        ("idx", "BIGINT"),
        ("val", "VARCHAR"),
        ("freq", "BIGINT"),
    ]
    select = ", ".join(f"{_expression(c, remote)} AS {c.alias}" for c in keys)
    values = ", ".join(_expression(c, remote) for c in chars)
    group = ", ".join(str(i + 1) for i in range(len(keys) + 2))
    sql = (
        f"SELECT {select}, u.idx, u.val, COUNT(*) AS freq FROM {table} AS src "
        f"CROSS JOIN UNNEST(ARRAY[{values}]) WITH ORDINALITY AS u(val, idx) GROUP BY {group}"
    )
    return sql, fields
