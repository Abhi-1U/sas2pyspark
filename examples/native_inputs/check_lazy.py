"""Exercise a real Delta boundary in a fresh local Spark warehouse."""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

import lazy


def check(spark):
    with Path(__file__).with_name("inputs.csv").open() as source:
        fields = [row for row in csv.DictReader(source) if row["memname"] == "ORDERS"]
    ddl = ", ".join(f"{f['name']} {'double' if f['type'] == 'numeric' else 'string'}" for f in fields)
    rows = [dict(order_id=float(i), customer_id=float(i), quantity=2., unit_price=price,
                 discount_amount=10.) for i, price in enumerate((250., 255., 300.), 1)]
    orders = spark.createDataFrame(rows, ddl)
    customers = spark.createDataFrame([(2., "Asha")], "id double, col string")
    spark.sparkContext.setJobGroup("work-only", "Verify that building WORK starts no Spark jobs")
    temporary, _ = lazy.run(spark, inputs={"orders": orders, "customers": customers},
                            sas_destination="WORK.preview")
    assert not spark.sparkContext.statusTracker().getJobIdsForGroup("work-only")
    assert temporary["preview"].count() == 2
    print("PASS: WORK-only run launched zero Spark jobs before count()")
    orders.write.format("delta").saveAsTable("default.raw_orders")
    work, queries = lazy.run(
        spark,
        inputs={"ORDERS": "default.raw_orders", "work.customers": customers},
        outputs={"reports.sales": "default.published_sales"},
    )
    assert not queries and set(work) == {"priced", "enriched", "formatted"}
    assert work["formatted"].count() == 3
    tables = {table.name for table in spark.catalog.listTables()}
    assert tables == {"raw_orders", "published_sales"}, tables
    assert not spark.catalog.databaseExists("work") and not spark.catalog.databaseExists("reports")
    for name in tables:
        assert spark.sql(f"DESCRIBE DETAIL default.{name}").first().format == "delta"
    result = spark.table("default.published_sales").orderBy("order_id")
    assert result.select("net", "customer_name", "quantity_code").collect() == [
        (500., "Asha", "00002"), (590., None, "00002")]
    print("PASS: three lazy WORK frames, one input and one output Delta table")


if __name__ == "__main__":
    with TemporaryDirectory() as warehouse:
        spark = (SparkSession.builder.master("local[2]").appName("lazy-work")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", warehouse)
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.databricks.delta.snapshotPartitions", "1")
                 .config("spark.sql.shuffle.partitions", "2")
                 .config("spark.ui.enabled", "false").getOrCreate())
        try:
            check(spark)
        finally:
            spark.stop()
