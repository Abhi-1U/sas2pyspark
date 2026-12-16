from sas_runtime import functions as SAS
from pyspark.sql import Window
from pyspark.sql import functions as F


def run(spark):
    """Execute the SAS program and return query DataFrames in order."""
    queries = []
    df_work_customers = spark.table("`work`.`customers`")
    df_work_orders = spark.table("`work`.`orders`")
    df_work_stores = spark.table("`work`.`stores`")

    # SAS line 2: PROC SQL -> work.enriched
    joined_1 = df_work_orders.join(df_work_customers, F.col("orders.customer_id").eqNullSafe(F.col("customers.id")), "left")
    joined_2 = joined_1.join(df_work_stores, F.col("orders.store_id").eqNullSafe(F.col("stores.id")), "left")
    selected_3 = joined_2.select(
        "orders.*",
        F.col("customers.col").alias("customer_name"),
        F.col("stores.col").alias("store_name"),
        ((F.col("orders.quantity") * F.col("orders.unit_price"))).alias("gross"),
    )
    distinct_rows_4 = selected_3.distinct()
    result_5 = distinct_rows_4.withColumns({"gross": F.col("gross").cast("DOUBLE")})
    result_5.write.format("parquet").mode("error").saveAsTable("`work`.`enriched`")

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
    # Spark SQL fallback for this SAS plan.
    spark.sql(
        """
        CREATE TABLE `work`.`formatted` USING PARQUET AS
        SELECT
          `orders`.*,
          `customers`.`col` AS `customer_name`,
          `stores`.`col` AS `store_name`,
          CAST((CASE
              WHEN `orders`.`quantity` IS NULL THEN LPAD('.', 5, ' ')
              WHEN LENGTH(FORMAT_STRING('%05.0f', CAST(`orders`.`quantity` AS DOUBLE))) <= 5 THEN LPAD(FORMAT_STRING('%05.0f',
                  CAST(`orders`.`quantity` AS DOUBLE)), 5, ' ')
              ELSE REPEAT('*', 5)
            END) AS STRING) AS `quantity_code`
        FROM `work`.`orders`
        LEFT JOIN `work`.`customers` ON (`orders`.`customer_id` <=> `customers`.`id`)
        LEFT JOIN `work`.`stores` ON (`orders`.`store_id` <=> `stores`.`id`);
        """,
    )
    return queries
