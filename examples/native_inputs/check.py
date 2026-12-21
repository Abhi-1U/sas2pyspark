"""Run in a fresh local Spark process with an isolated in-memory catalog."""
import csv
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

import joins
import macro_types
import macros
import native
import standard


def check(spark):
    with Path(__file__).with_name("inputs.csv").open() as source:
        fields = [r for r in csv.DictReader(source) if r["memname"] == "ORDERS"]
    types = {"numeric": "double", "character": "string"}
    schema = [(f["name"], types[f["type"]]) for f in fields]
    assert len(schema) == 25
    ddl = ", ".join(f"{name} {kind}" for name, kind in schema)
    rows = []
    expected = []
    for i, (price, net, priority) in enumerate([
        (250.0, 490.0, "BASE"),
        (255.0, 500.0, "HIGH"),
        (300.0, 590.0, "HIGH"),
        (None, None, "BASE"),
    ], 1):
        values = {name: float(i * 100 + j) if kind == "double" else f"{name}-{i}"
                  for j, (name, kind) in enumerate(schema)}
        values.update(order_id=float(i), quantity=2.0, unit_price=price, discount_amount=10.0)
        rows.append(tuple(values.values()))
        expected.append(rows[-1] + (net, priority))

    spark.sql("CREATE DATABASE work")
    spark.createDataFrame(rows, ddl).write.saveAsTable("work.orders")
    assert spark.table("work.orders").dtypes == schema
    lookup = "id double, col string"
    spark.createDataFrame([(101., "A"), (101., "A"), (201., "B")], lookup).write.saveAsTable("work.customers")
    spark.createDataFrame([(103., "East"), (303., "West")], lookup).write.saveAsTable("work.stores")
    joins.run(spark)
    extra = [("A", "East"), ("B", None), (None, "West"), (None, None)]
    # The second PROC SQL uses T3 for orders and swaps the lookup aliases.
    reordered = spark.table("work.reordered")
    assert reordered.dtypes == schema + [("customer_name", "string"), ("store_name", "string")]
    joined = [row + fields for row, fields in zip(rows, extra)]
    assert reordered.orderBy("order_id").collect() == [joined[0], *joined]
    print("reordered PASS 5 rows 27 columns")
    for table, last in [("enriched", ("gross", "double")), ("formatted", ("quantity_code", "string"))]:
        result = spark.table("work." + table)
        assert result.dtypes == schema + [("customer_name", "string"), ("store_name", "string"), last]
        gross = [500., 510., 600., None]
        wanted = [row + extra[i] + (gross[i] if table == "enriched" else "00002",)
                  for i, row in enumerate(rows)]
        if table == "enriched":
            # DISTINCT normalizes character missings to blanks, including unmatched lookups.
            wanted = [row[:25] + tuple(value or "" for value in row[25:27]) + row[27:] for row in wanted]
        else:
            wanted.insert(0, wanted[0])  # Only the first SELECT is DISTINCT.
        actual = result.orderBy("order_id").collect()
        assert actual == wanted, (table, actual, wanted)
        print(table, "PASS", len(wanted), "rows", len(result.columns), "columns")
    assert (macros.SAS_NOTE, macros.SAS_NOTE_2) == ("first", "second")
    assert macros.SAS_ENABLED == "1" and macros.SAS_CUTOFF == 500
    assert macros.SAS_FUTURE_RATE == 0.075 and macros.SAS_FUTURE_START == date(2026, 1, 1)
    assert not hasattr(macros, "SAS_SKIPPED")
    unused = dict(sas_future_rate=0.12, sas_future_start=date(2026, 1, 2), sas_note_2="later")
    for job, options in [(standard, {}), (native, {}), (macros, {}), (macros, unused),
                         (macros, {"sas_cutoff": 550})]:
        job.run(spark, **options)
        # Raising the cutoff changes only the row with net_amount = 500.
        wanted = expected.copy()
        if "sas_cutoff" in options:
            wanted[1] = wanted[1][:-1] + ("BASE",)
        result = spark.table("work.priced_orders")
        assert result.dtypes == schema + [("net_amount", "double"), ("priority", "string")]
        assert result.orderBy("order_id").collect() == wanted
        print(job.__name__, options, spark.version, "PASS", len(expected), "rows", len(result.columns), "columns")
        spark.sql("DROP TABLE work.priced_orders")

    day = (date(2026, 1, 1) - date(1960, 1, 1)).days
    assert macro_types.SAS_START_DAY == day
    assert macro_types.SAS_MIXED == "0.0750"
    overrides = dict(sas_rate=0.1, sas_mixed="0.1200", sas_start_day=day + 1,
                     sas_start_expr=date(2026, 1, 2), sas_fixed_expr=date(2028, 2, 29))
    for options in ({}, overrides):
        macro_types.run(spark, **options)
        result = spark.table("work.macro_types").orderBy("order_id")
        row = result.select("fee", "mixed_fee", "rate_label", "from_expr", "from_day",
                            "calendar_year", "expr_text").first()
        print("Macro types", options, row)
        expected_fees = (25.0, 30.0, "rate=0.1200") if options else (18.75, 18.75, "rate=0.0750")
        assert row[:3] == expected_fees
        assert row.from_expr == row.from_day == day + bool(options)
        assert row.calendar_year == (2028 if options else 2026)
        assert row.expr_text == ("mdy(01,02,2026)" if options else "mdy(01,01,2026)")
        spark.sql("DROP TABLE work.macro_types")


if __name__ == "__main__":
    with TemporaryDirectory() as warehouse:
        spark = (SparkSession.builder.master("local[2]").appName("native-inputs")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", warehouse)
                 .config("spark.ui.enabled", "false").getOrCreate())
        try:
            check(spark)
        finally:
            spark.stop()
