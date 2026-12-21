from sas_runtime import functions as SAS
from pyspark.sql import Window
from pyspark.sql import functions as F


def run(spark):
    """Execute the SAS program and return query DataFrames in order."""
    queries = []
    # SAS line 1: DATA step -> work.priced_orders
    rows = spark.table("`work`.`orders`").transform(SAS.declared_input, [
        "order_id", "customer_id", "product_id", "store_id", "sales_rep_id",
        "order_date", "ship_date", "channel", "region", "country", "city",
        "postal_code", "currency", "category", "brand", "payment_method",
        "shipping_method", "status", "coupon_code", "quantity", "unit_price",
        "discount_amount", "tax_amount", "shipping_fee", "unit_cost",
    ], "orders")
    col_net_amount = SAS.finite(SAS.finite(F.col("quantity") * F.col("unit_price")) - F.col("discount_amount"))
    col_priority = F.when(F.coalesce(col_net_amount >= F.lit(500.0), F.lit(False)), "HIGH").otherwise("BASE")
    df_work_priced_orders = rows.withColumns({
        "net_amount": col_net_amount.cast("double"),
        "priority": col_priority,
    })
    df_work_priced_orders.write.format("parquet").mode("error").saveAsTable("`work`.`priced_orders`")
    return queries
