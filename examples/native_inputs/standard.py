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
    df_work_priced_orders = rows.select(
        F.col("order_id").cast("double").alias("order_id"),
        F.col("customer_id").cast("double").alias("customer_id"),
        F.col("product_id").cast("double").alias("product_id"),
        F.col("store_id").cast("double").alias("store_id"),
        F.col("sales_rep_id").cast("double").alias("sales_rep_id"),
        F.col("order_date").cast("string").alias("order_date"),
        F.col("ship_date").cast("string").alias("ship_date"),
        F.col("channel").cast("string").alias("channel"),
        F.col("region").cast("string").alias("region"),
        F.col("country").cast("string").alias("country"),
        F.col("city").cast("string").alias("city"),
        F.col("postal_code").cast("string").alias("postal_code"),
        F.col("currency").cast("string").alias("currency"),
        F.col("category").cast("string").alias("category"),
        F.col("brand").cast("string").alias("brand"),
        F.col("payment_method").cast("string").alias("payment_method"),
        F.col("shipping_method").cast("string").alias("shipping_method"),
        F.col("status").cast("string").alias("status"),
        F.col("coupon_code").cast("string").alias("coupon_code"),
        F.col("quantity").cast("double").alias("quantity"),
        F.col("unit_price").cast("double").alias("unit_price"),
        F.col("discount_amount").cast("double").alias("discount_amount"),
        F.col("tax_amount").cast("double").alias("tax_amount"),
        F.col("shipping_fee").cast("double").alias("shipping_fee"),
        F.col("unit_cost").cast("double").alias("unit_cost"),
        col_net_amount.cast("double").alias("net_amount"),
        col_priority.cast("string").alias("priority"),
    )
    df_work_priced_orders.write.format("parquet").mode("error").saveAsTable("`work`.`priced_orders`")
    return queries
