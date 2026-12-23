"""Compare independent source and target aggregates in a local DuckDB file."""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal, localcontext

from .inputs import aggregates, as_decimal, fetch_groups, frequencies


@dataclass(frozen=True)
class Options:
    batch_size: int = 50_000
    character_batch_size: int = 8
    absolute_tolerance: float = 0.0
    relative_tolerance: float = 0.0
    max_report_rows: int = 50_000

    def __post_init__(self):
        for name in ("batch_size", "character_batch_size", "max_report_rows"):
            n = getattr(self, name)
            if type(n) is not int or n < 1:
                raise ValueError(f"{name} must be a positive integer")
        if self.max_report_rows > 1_048_575:
            raise ValueError("max_report_rows exceeds the Excel worksheet limit")
        for name in ("absolute_tolerance", "relative_tolerance"):
            n = getattr(self, name)
            if type(n) not in (float, int) or not math.isfinite(n) or n < 0:
                raise ValueError(f"{name} must be a finite nonnegative number")


def _match(names):
    return " AND ".join(f"s.{n} IS NOT DISTINCT FROM t.{n}" for n in names)


def _keys(names):
    return ", ".join(f"coalesce(s.{n}, t.{n}) AS {n}" for n in names)


def _groups(db, connection, table, keys, numbers, options):
    source_sql, _ = aggregates("sas_input", keys, numbers, remote=False)
    target_sql, fields = aggregates(table, keys, numbers, remote=True)
    db.execute(f"CREATE TEMP TABLE sas_groups AS {source_sql}")
    fetch_groups(db, connection, "trino_groups", target_sql, fields, options.batch_size)
    names = [c.alias for c in keys]
    # Protect against nonfinite values, including the case where a connector
    # maps NaN to NULL. Null keys themselves form valid groups.
    for side in ("sas", "trino"):
        checks = [
            f"NOT isfinite({c.alias})"
            for c in keys + numbers
            if c.sql_type == "DOUBLE" or (side == "sas" and c in numbers)
        ]
        checks += [f"({c.alias} IS NULL) <> (valid_{c.alias} = 0)" for c in numbers]
        if (
            checks
            and db.execute(
                f"SELECT 1 FROM {side}_groups WHERE " + " OR ".join(checks) + " LIMIT 1"
            ).fetchone()
        ):
            raise ValueError(f"Invalid numeric aggregate or nonfinite key on {side} side")
    select = [_keys(names), "s.n_rows AS sas_rows", "t.n_rows AS trino_rows"]
    for c in numbers:
        for side, prefix in (("s", "sas"), ("t", "trino")):
            select += [
                f"{side}.{c.alias} AS {prefix}_{c.alias}",
                f"{side}.valid_{c.alias} AS {prefix}_valid_{c.alias}",
            ]
    db.execute(f"""CREATE TEMP TABLE paired AS
        SELECT {", ".join(select)}
        FROM sas_groups s FULL OUTER JOIN trino_groups t ON {_match(names)}""")
    db.execute(f"""CREATE TABLE row_counts AS
        SELECT {", ".join(names)}, coalesce(sas_rows, 0) AS sas_rows,
               coalesce(trino_rows, 0) AS trino_rows,
               coalesce(sas_rows, 0) - coalesce(trino_rows, 0) AS difference,
               CASE WHEN sas_rows IS NULL THEN 'MISSING SAS'
                    WHEN trino_rows IS NULL THEN 'MISSING TRINO'
                    WHEN sas_rows <> trino_rows THEN 'FAIL' ELSE 'PASS' END AS status
        FROM paired""")
    db.execute("DROP TABLE sas_groups")
    db.execute("DROP TABLE trino_groups")


def _wide_difference(a, b):
    """Fallback for sums or differences outside DuckDB's 38-digit decimal range."""
    with localcontext() as ctx:
        ctx.prec = 80
        source = Decimal(int(a)) if a.is_integer() else Decimal(str(a))
        return float(source - Decimal(b))


def _numbers(db, names, numbers, options):
    # A long-form result mixes different DECIMAL scales. Keep exact target
    # sums as text in DuckDB and convert them back to numbers for Excel.
    keys = ", ".join(names)
    db.execute(f"""CREATE TABLE numeric_sums AS
        SELECT {keys}, NULL::VARCHAR AS column_id, NULL::DOUBLE AS sas_sum,
               NULL::VARCHAR AS trino_sum, NULL::DOUBLE AS difference,
               NULL::BIGINT AS sas_valid, NULL::BIGINT AS trino_valid,
               NULL::VARCHAR AS status FROM paired WHERE false""")
    db.create_function("wide_difference", _wide_difference, ["DOUBLE", "VARCHAR"], "DOUBLE")
    for col in numbers:
        n = col.alias
        delta = "a - b"
        if col.sql_type != "DOUBLE":
            # Subtract in decimal space when the SAS sum fits the target
            # scale. Converting both sums to double first loses low bits.
            # Use text for the round trip because DECIMAL -> DOUBLE casts
            # can introduce extra rounding at high scales.
            exact = as_decimal("a", col.sql_type)
            delta = (
                f"CASE WHEN CAST(CAST({exact} AS VARCHAR) AS DOUBLE) = a "
                f"THEN TRY(CAST({exact} - b AS DOUBLE)) END"
            )
            delta = f"coalesce({delta}, wide_difference(a, CAST(b AS VARCHAR)))"
        db.execute(
            f"""INSERT INTO numeric_sums
            WITH measures AS (
                SELECT {keys}, sas_rows, trino_rows, sas_{n} AS a, trino_{n} AS b,
                       sas_valid_{n} AS va, trino_valid_{n} AS vb FROM paired
            ), differences AS (SELECT *, {delta} AS d FROM measures)
            SELECT {keys}, ?, a, CAST(b AS VARCHAR), d, va, vb,
                CASE WHEN sas_rows IS NULL THEN 'MISSING SAS'
                     WHEN trino_rows IS NULL THEN 'MISSING TRINO'
                     WHEN va <> vb OR sas_rows <> trino_rows THEN 'FAIL'
                     WHEN a IS NULL AND b IS NULL THEN 'PASS'
                     WHEN abs(d) <= greatest(?, ? * greatest(abs(a), abs(CAST(b AS DOUBLE))))
                         THEN 'PASS'
                     ELSE 'FAIL' END
            FROM differences""",
            [n, float(options.absolute_tolerance), float(options.relative_tolerance)],
        )
    db.execute("DROP TABLE paired")


def _characters(db, connection, table, keys, chars, options):
    names = [c.alias for c in keys]
    db.execute(f"""CREATE TABLE character_frequencies AS
        SELECT {", ".join(names)}, NULL::VARCHAR AS column_id, NULL::VARCHAR AS val,
               NULL::BIGINT AS sas_frequency, NULL::BIGINT AS trino_frequency,
               NULL::BIGINT AS difference, NULL::VARCHAR AS status
        FROM row_counts WHERE false""")
    size = options.character_batch_size
    target_rows = db.execute("SELECT coalesce(sum(trino_rows),0) FROM row_counts").fetchone()[0]
    for start in range(0, len(chars), size):
        batch = chars[start : start + size]
        local, _ = frequencies("sas_input", keys, batch, remote=False)
        remote, fields = frequencies(table, keys, batch, remote=True)
        fetch_groups(db, connection, "trino_freq", remote, fields, options.batch_size)
        # Every row contributes once to every column, even when its value is
        # missing. A changed total means these queries cannot be reconciled.
        totals = dict(db.execute("SELECT idx, sum(freq) FROM trino_freq GROUP BY idx").fetchall())
        if any(totals.get(i, 0) != target_rows for i in range(1, len(batch) + 1)):
            raise ValueError("Trino row count changed between queries. Compare a stable snapshot.")
        # Ordinals are batch-local and 1-based, so names never enter SQL literals.
        labels = ", ".join(f"'{c.alias}'" for c in batch)
        db.execute(f"""INSERT INTO character_frequencies
            SELECT {_keys(names)}, list_extract([{labels}], coalesce(s.idx,t.idx)),
                   coalesce(s.val,t.val), coalesce(s.freq,0), coalesce(t.freq,0),
                   coalesce(s.freq,0) - coalesce(t.freq,0),
                   CASE WHEN s.freq = t.freq THEN 'PASS' ELSE 'FAIL' END
            FROM ({local}) s FULL OUTER JOIN trino_freq t
            ON {_match(names + ["idx", "val"])}""")
        db.execute("DROP TABLE trino_freq")


def compare(db, connection, table, keys, numbers, chars, options):
    db.execute("""CREATE TABLE column_mapping (
        column_id VARCHAR, role VARCHAR, sas_column VARCHAR, trino_column VARCHAR,
        sas_type VARCHAR, trino_type VARCHAR)""")
    db.executemany(
        "INSERT INTO column_mapping VALUES (?,?,?,?,?,?)",
        [
            (c.alias, "Key" if c in keys else c.kind.title(), c.sas, c.trino, c.kind, c.trino_type)
            for c in keys + numbers + chars
        ],
    )
    _groups(db, connection, table, keys, numbers, options)
    _numbers(db, [c.alias for c in keys], numbers, options)
    _characters(db, connection, table, keys, chars, options)
    db.execute("DROP TABLE sas_input")
    db.execute("""CREATE TABLE column_summary AS
        WITH results AS (
            SELECT column_id, status FROM numeric_sums
            UNION ALL SELECT column_id, status FROM character_frequencies
        )
        SELECT m.column_id, m.role, m.sas_column, m.trino_column,
               count(r.status) AS compared,
               countif(r.status <> 'PASS') AS mismatches,
               CASE WHEN countif(r.status <> 'PASS') > 0 THEN 'FAIL' ELSE 'PASS' END AS status
        FROM column_mapping m LEFT JOIN results r USING (column_id)
        WHERE m.role <> 'Key' GROUP BY ALL""")
