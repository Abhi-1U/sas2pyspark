"""Public reconciliation API. Each run owns a new database and workbook."""

from __future__ import annotations

import os
from contextlib import ExitStack, closing
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from . import inputs
from .engine import Options, compare
from .mapping import quote, resolve
from .report import write_report


def _validate(config):
    def fields(section, obj, required, optional=()):
        if not isinstance(obj, dict):
            raise TypeError(f"{section} must be an object")
        missing = set(required) - obj.keys()
        extra = obj.keys() - set(required) - set(optional)
        if missing:
            raise ValueError(f"Missing {section} settings: {sorted(missing)}")
        if extra:
            raise ValueError(f"Unknown {section} settings: {sorted(extra)}")

    fields(
        "config",
        config,
        ["source", "target", "output"],
        ["numeric_columns", "character_columns", "comparison"],
    )
    fields("source", config["source"], ["file", "keys"], ["encoding"])
    fields("target", config["target"], ["catalog", "schema", "table", "keys"])
    fields("output", config["output"], ["report"], ["database"])
    comparison = config.get("comparison", {})
    fields("comparison", comparison, [], Options.__dataclass_fields__)
    return Options(**comparison)


def _summary(db, source, table, keys, options):
    sas_rows, trino_rows, groups, failed = db.execute("""
        SELECT coalesce(sum(sas_rows),0), coalesce(sum(trino_rows),0), count(*),
               countif(status <> 'PASS') FROM row_counts""").fetchone()
    stats = {}
    for title, name in [("Numeric", "numeric_sums"), ("Character", "character_frequencies")]:
        rows, bad = db.execute(f"SELECT count(*), countif(status <> 'PASS') FROM {name}").fetchone()
        stats[title + " comparisons"] = rows
        stats[title + " mismatches"] = bad
    passed = not (failed or stats["Numeric mismatches"] or stats["Character mismatches"])
    return {
        "Status": "PASS" if passed else "FAIL",
        "Total row count": "PASS" if sas_rows == trino_rows else "FAIL",
        "SAS rows": sas_rows,
        "Trino rows": trino_rows,
        "Difference": sas_rows - trino_rows,
        "Distinct keys across both sides": groups,
        "Key row-count mismatches": failed,
        **stats,
        "SAS file": source.name,
        "Trino table": table,
        "Keys (SAS → Trino)": ", ".join(f"{c.sas} → {c.trino}" for c in keys),
        "Absolute tolerance": options.absolute_tolerance,
        "Relative tolerance": options.relative_tolerance,
        "Detail rows per sheet": options.max_report_rows,
        "Details truncated": "Yes"
        if max(groups, stats["Numeric comparisons"], stats["Character comparisons"]) > options.max_report_rows
        else "No",
        "Report scope": "Selected aggregates only. Differences are SAS minus Trino. Exceptions appear first.",
        "Missing values": "Blank cells represent missing values. Trailing spaces are ignored.",
        "Completed (UTC)": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def _rows(db, query, *, decimal_index=None):
    result = db.execute(query)
    while batch := result.fetchmany(2048):
        for row in batch:
            if decimal_index is not None and row[decimal_index] is not None:
                row = list(row)
                row[decimal_index] = Decimal(row[decimal_index])
            yield row


def _sheets(db, keys, options):
    ids = [c.alias for c in keys]
    key_labels = [f"{c.alias} · {c.sas}" for c in keys]
    names = ", ".join(ids)
    yield (
        "Column Mapping",
        ["Column", "Role", "SAS column", "Trino column", "SAS type", "Trino type"],
        _rows(db, "SELECT * FROM column_mapping ORDER BY column_id"),
    )
    yield (
        "Column Summary",
        ["Column", "Role", "SAS column", "Trino column", "Compared", "Mismatches", "Status"],
        _rows(db, "SELECT * FROM column_summary ORDER BY column_id"),
    )
    limit = options.max_report_rows
    order = f"ORDER BY status = 'PASS', {names}"
    yield (
        "Row Counts",
        key_labels + ["SAS rows", "Trino rows", "Difference", "Status"],
        _rows(db, f"SELECT * FROM row_counts {order} LIMIT {limit}"),
    )
    labels = key_labels + ["Column", "SAS column", "Trino column"]
    yield (
        "Numeric Sums",
        labels + ["SAS sum", "Trino sum", "Difference", "SAS nonmissing", "Trino nonmissing", "Status"],
        _rows(
            db,
            f"""SELECT {names}, column_id, sas_column, trino_column,
                         sas_sum, trino_sum, difference, sas_valid, trino_valid, status
                         FROM numeric_sums JOIN column_mapping USING(column_id)
                         {order}, column_id LIMIT {limit}""",
            decimal_index=len(labels) + 1,
        ),
    )
    yield (
        "Character Frequencies",
        labels + ["Value", "SAS frequency", "Trino frequency", "Difference", "Status"],
        _rows(
            db,
            f"""SELECT {names}, column_id, sas_column, trino_column,
                         val, sas_frequency, trino_frequency, difference, status
                         FROM character_frequencies JOIN column_mapping USING(column_id)
                         {order}, column_id, val LIMIT {limit}""",
        ),
    )


def reconcile(config: dict, *, connection=None) -> dict:
    """Compare a SAS file against a Trino table. A supplied connection stays open."""
    options = _validate(config)
    source = Path(config["source"]["file"])
    target = config["target"]
    table = ".".join(quote(target[k]) for k in ("catalog", "schema", "table"))
    output = config["output"]
    report = Path(output["report"])
    database = Path(output["database"]) if "database" in output else None
    if report.suffix.lower() != ".xlsx" or (database and database.suffix.lower() != ".duckdb"):
        raise ValueError("Use .xlsx for the report and .duckdb for the optional database")
    for path in (report, database):
        if path and (path.exists() or path.is_symlink()):
            raise FileExistsError(f"Refusing to replace an existing file: {path}")
    if not source.is_file():
        raise FileNotFoundError(f"SAS file does not exist: {source}")
    reader, metadata, settings = inputs.sas_reader(source, config["source"].get("encoding"))
    with ExitStack() as stack:
        # Stage alongside each destination. No partial file or stale data from
        # a previous run can affect a new comparison.
        def stage(dest):
            folder = stack.enter_context(TemporaryDirectory(dir=dest.parent if dest else None))
            return Path(folder) / (dest.name if dest else "run.duckdb")

        db_file, workbook = stage(database), stage(report)
        if connection is None:
            connection = stack.enter_context(closing(inputs.connect()))
        keys, numbers, chars = resolve(
            config, metadata.readstat_variable_types, inputs.describe(connection, table)
        )
        with duckdb.connect(str(db_file)) as db:
            total = inputs.load_sas(
                db, source, reader, metadata, settings, keys + numbers + chars, options.batch_size
            )
            compare(db, connection, table, keys, numbers, chars, options)
            summary = _summary(db, source, table, keys, options)
            if total != summary["SAS rows"]:
                raise ValueError("Grouped source counts disagree with the SAS row count")
            db.execute("CREATE TABLE run_summary (metric VARCHAR, result VARCHAR)")
            db.executemany("INSERT INTO run_summary VALUES (?, ?)", [(k, str(v)) for k, v in summary.items()])
            write_report(workbook, summary, _sheets(db, keys, options))
        # Hard links publish complete files without overwriting concurrent runs.
        if database:
            os.link(db_file, database)
        try:
            os.link(workbook, report)
        except OSError:
            if database:
                database.unlink()
            raise
        return summary
