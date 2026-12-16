from sas_runtime import functions as SAS
from pyspark.sql import Window
from pyspark.sql import functions as F


def run(spark):
    """Execute the SAS program and return query DataFrames in order."""
    queries = []
    # SAS line 1: DATA step -> work.priced_orders
    rows = spark.table("`work`.`orders`")
    col_net_amount = ((F.col("quantity") * F.col("unit_price")) - F.col("discount_amount"))
    col_priority = F.when(F.coalesce(col_net_amount >= F.lit(500.0), F.lit(False)), F.lit("HIGH")).otherwise(F.lit("BASE"))
    df_work_priced_orders = rows.withColumns({
        "net_amount": col_net_amount.cast("double"),
        "priority": col_priority.cast("string"),
    })
    df_work_priced_orders.write.format("parquet").mode("error").saveAsTable("`work`.`priced_orders`")
    return queries
