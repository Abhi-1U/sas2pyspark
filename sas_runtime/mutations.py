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

"""Catalog operations for compiled PySpark jobs. WORK stays in the generated job."""

from .session import _identifier


def snapshot(frame):
    """Cut the lazy lineage before a catalog change can invalidate its files."""
    context = frame.sparkSession.sparkContext
    if context.getCheckpointDir():
        return frame.checkpoint(eager=True)
    # A local session has only the driver. On a cluster the snapshot must
    # survive loss of executor storage after the original table is dropped.
    if context.master == "local" or context.master.startswith("local["):
        return frame.localCheckpoint(eager=True)
    raise ValueError(
        "Lazy reads before catalog changes require a shared checkpoint directory. "
        "Set spark.sparkContext.setCheckpointDir(...) before run()."
    )


def _name(dataset):
    parts = dataset.split(".")
    if len(parts) not in (1, 2):
        raise ValueError(f"Invalid catalog dataset {dataset!r}")
    return ".".join(map(_identifier, parts))


def drop(spark, dataset):
    spark.sql(f"DROP TABLE IF EXISTS {_name(dataset)}")


def rename(spark, dataset, to):
    spark.sql(f"ALTER TABLE {_name(dataset)} RENAME TO {_name(to)}")
    return spark.table(_name(to))


def insert(spark, dataset, rows, txn_id):
    name = _name(dataset)
    detail = spark.sql(f"DESCRIBE DETAIL {name}").first()
    if detail["format"] != "delta" or spark.table(name).dtypes != rows.dtypes:
        raise ValueError(f"Expected a matching Delta target for INSERT INTO {dataset}")
    (rows.write.format("delta").mode("append").option("txnAppId", txn_id)
        .option("txnVersion", 0).save(detail["location"]))
    spark.catalog.refreshTable(name)
    return spark.table(name)


def _delta_table(spark, name):
    """Resolve the table and indicate when its methods need JVM Columns."""
    try:
        from delta.tables import DeltaTable
    except ModuleNotFoundError as error:
        if error.name != "delta":
            raise
        # Some Spark installations provide only the Delta JARs.
        return spark._jvm.io.delta.tables.DeltaTable.forName(spark._jsparkSession, name), True
    return DeltaTable.forName(spark, name), False


def update(spark, dataset, condition, assignments):
    name = _name(dataset)
    table, jvm = _delta_table(spark, name)
    if jvm:
        condition = condition._jc
        assignments = {key: value._jc for key, value in assignments.items()}
    table.update(condition, assignments)
    return spark.table(name)


def delete(spark, dataset, condition):
    name = _name(dataset)
    table, jvm = _delta_table(spark, name)
    table.delete(condition._jc if jvm else condition)
    return spark.table(name)


def add(spark, dataset, fields):
    name = _name(dataset)
    if not all(t in ("STRING", "DOUBLE") for t in fields.values()):
        raise ValueError("Unsupported column type")
    columns = ", ".join(f"{_identifier(col)} {kind}" for col, kind in fields.items())
    spark.sql(f"ALTER TABLE {name} ADD COLUMNS ({columns})")
    return spark.table(name)


def drop_columns(spark, dataset, fields):
    name = _name(dataset)
    columns = ", ".join(map(_identifier, fields))
    spark.sql(f"ALTER TABLE {name} DROP COLUMNS ({columns})")
    return spark.table(name)


def rename_columns(spark, dataset, changes):
    name = _name(dataset)
    for old, new in changes.items():
        spark.sql(f"ALTER TABLE {name} RENAME COLUMN {_identifier(old)} TO {_identifier(new)}")
    return spark.table(name)
