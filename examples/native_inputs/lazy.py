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

    df_orders = io.read("orders").transform(SAS.declared_input, [
        "order_id", "customer_id", "product_id", "store_id", "sales_rep_id",
        "order_date", "ship_date", "channel", "region", "country", "city",
        "postal_code", "currency", "category", "brand", "payment_method",
        "shipping_method", "status", "coupon_code", "quantity", "unit_price",
        "discount_amount", "tax_amount", "shipping_fee", "unit_cost",
    ])
    df_customers = io.read("customers").transform(SAS.declared_input, ["id", "col"])

    # SAS line 2: DATA step -> priced
    col_net = SAS.finite(SAS.finite(F.col("quantity") * F.col("unit_price")) - F.col("discount_amount"))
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
    df_formatted = (
        df_enriched.alias("T1")
        .select("T1.*", SAS.put(F.col("T1.quantity"), "Z5.").alias("quantity_code"))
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
