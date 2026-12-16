import json
import argparse
import re
from pyspark.sql import Window, functions as F
from sas_runtime import create_delta_session as create_session
from sas_runtime import functions as SAS
from sas_runtime.session import JobIO

# %% SAS macro defaults
SAS_DESTINATION: str = "reports.sales"

# %% SAS job
def run(
    spark, inputs=None, outputs=None, partitions=None,
    *,
    sas_destination: str = SAS_DESTINATION,
):
    """Build lazy WORK DataFrames and return (work, query_results)."""
    io = JobIO(spark, inputs, outputs, partitions)
    queries = []
    if not isinstance(sas_destination, str) or not re.fullmatch("[A-Za-z_][A-Za-z_0-9]*[.][A-Za-z_][A-Za-z_0-9]*", sas_destination):
        raise ValueError("Invalid SAS identifier for sas_destination")

    df_orders = io.read("orders")
    df_customers = io.read("customers")

    # SAS line 2: DATA step -> priced
    col_net = ((F.col("quantity") * F.col("unit_price")) - F.col("discount_amount"))
    df_priced = df_orders.withColumn("net", col_net.cast("double"))

    # SAS line 8: PROC SQL -> work.enriched
    df_enriched = (
        df_priced.alias("priced")
        .join(
            df_customers.alias("customers"),
            F.col("priced.customer_id").eqNullSafe(F.col("customers.id")),
            "left",
        )
        .select("priced.*", F.col("customers.col").alias("customer_name"))
    )

    # SAS line 13: PROC SQL -> work.formatted
    # Spark SQL fallback for this SAS plan.
    df_formatted = spark.sql(
        """
        SELECT
          `T1`.*,
          CAST((CASE
              WHEN `T1`.`quantity` IS NULL THEN LPAD('.', 5, ' ')
              WHEN LENGTH(FORMAT_STRING('%05.0f', CAST(`T1`.`quantity` AS DOUBLE))) <= 5 THEN LPAD(FORMAT_STRING('%05.0f',
                  CAST(`T1`.`quantity` AS DOUBLE)), 5, ' ')
              ELSE REPEAT('*', 5)
            END) AS STRING) AS `quantity_code`
        FROM {df_enriched} AS `T1`;
        """,
        df_enriched=df_enriched,
    )

    # SAS line 18: DATA step -> reports.sales
    df_reports_sales = df_formatted.filter(F.coalesce(F.col("net") >= F.lit(500.0), F.lit(False)))
    io.write(df_reports_sales, sas_destination)
    return {
        "enriched": df_enriched,
        "formatted": df_formatted,
        "priced": df_priced,
        **io.work,
    }, queries


# %% Command-line entry point (skip this cell in notebooks)
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the generated SAS job")
    parser.add_argument("--inputs", type=json.loads, help="JSON mapping of SAS inputs to Delta tables")
    parser.add_argument("--outputs", type=json.loads, help="JSON mapping of permanent outputs to Delta tables")
    parser.add_argument("--sas-destination", type=str, default=argparse.SUPPRESS)
    overrides = vars(parser.parse_args())
    session = create_session()
    try:
        run(session, **overrides)
    finally:
        session.stop()
