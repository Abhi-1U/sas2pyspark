from sas_runtime import functions as SAS
from pyspark.sql import Window
from pyspark.sql import functions as F


def run(spark):
    """Execute the SAS program and return query DataFrames in order."""
    queries = []
    df_work_customers = spark.table("`work`.`customers`").transform(SAS.declared_input, ["id", "col"], "customers")
    df_work_orders = spark.table("`work`.`orders`").transform(SAS.declared_input, [
        "order_id", "customer_id", "product_id", "store_id", "sales_rep_id",
        "order_date", "ship_date", "channel", "region", "country", "city",
        "postal_code", "currency", "category", "brand", "payment_method",
        "shipping_method", "status", "coupon_code", "quantity", "unit_price",
        "discount_amount", "tax_amount", "shipping_fee", "unit_cost",
    ], "orders")
    df_work_stores = spark.table("`work`.`stores`").transform(SAS.declared_input, ["id", "col"], "stores")

    # SAS line 2: PROC SQL -> work.enriched
    joined_1 = df_work_orders.join(df_work_customers, F.col("orders.customer_id").eqNullSafe(F.col("customers.id")), "left")
    joined_2 = joined_1.join(df_work_stores, F.col("orders.store_id").eqNullSafe(F.col("stores.id")), "left")
    selected_3 = joined_2.select(
        "orders.*",
        F.col("customers.col").alias("customer_name"),
        F.col("stores.col").alias("store_name"),
        (SAS.finite(F.col("orders.quantity") * F.col("orders.unit_price"))).alias("gross"),
    )
    normalized_4 = selected_3.withColumns(
        {"order_date": F.rtrim(F.coalesce(F.col("order_date"), F.lit(""))), "ship_date": F.rtrim(F.coalesce(F.col("ship_date"), F.lit(""))), "channel": F.rtrim(F.coalesce(F.col("channel"), F.lit(""))), "region": F.rtrim(F.coalesce(F.col("region"), F.lit(""))), "country": F.rtrim(F.coalesce(F.col("country"), F.lit(""))), "city": F.rtrim(F.coalesce(F.col("city"), F.lit(""))), "postal_code": F.rtrim(F.coalesce(F.col("postal_code"), F.lit(""))), "currency": F.rtrim(F.coalesce(F.col("currency"), F.lit(""))), "category": F.rtrim(F.coalesce(F.col("category"), F.lit(""))), "brand": F.rtrim(F.coalesce(F.col("brand"), F.lit(""))), "payment_method": F.rtrim(F.coalesce(F.col("payment_method"), F.lit(""))), "shipping_method": F.rtrim(F.coalesce(F.col("shipping_method"), F.lit(""))), "status": F.rtrim(F.coalesce(F.col("status"), F.lit(""))), "coupon_code": F.rtrim(F.coalesce(F.col("coupon_code"), F.lit(""))), "customer_name": F.rtrim(F.coalesce(F.col("customer_name"), F.lit(""))), "store_name": F.rtrim(F.coalesce(F.col("store_name"), F.lit("")))},
    )
    distinct_rows_5 = normalized_4.distinct()
    result_6 = distinct_rows_5.withColumns({"gross": F.col("gross").cast("DOUBLE")})
    result_6.write.format("parquet").mode("error").saveAsTable("`work`.`enriched`")

    # SAS line 12: PROC SQL -> work.reordered
    joined_1 = df_work_orders.join(df_work_customers, F.col("orders.customer_id").eqNullSafe(F.col("customers.id")), "left")
    joined_2 = joined_1.join(df_work_stores, F.col("orders.store_id").eqNullSafe(F.col("stores.id")), "left")
    selected_3 = joined_2.select(
        "orders.*",
        F.col("customers.col").alias("customer_name"),
        F.col("stores.col").alias("store_name"),
    )
    selected_3.write.format("parquet").mode("error").saveAsTable("`work`.`reordered`")

    # SAS line 18: PROC SQL -> work.formatted
    joined_1 = df_work_orders.join(df_work_customers, F.col("orders.customer_id").eqNullSafe(F.col("customers.id")), "left")
    joined_2 = joined_1.join(df_work_stores, F.col("orders.store_id").eqNullSafe(F.col("stores.id")), "left")
    selected_3 = joined_2.select(
        "orders.*",
        F.col("customers.col").alias("customer_name"),
        F.col("stores.col").alias("store_name"),
        SAS.put(F.col("orders.quantity"), "Z5.").alias("quantity_code"),
    )
    selected_3.write.format("parquet").mode("error").saveAsTable("`work`.`formatted`")
    return queries
