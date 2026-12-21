from sas_runtime import functions as SAS
from pyspark.sql import Window
from datetime import date
from pyspark.sql import functions as F

# %% SAS macro defaults
SAS_ENABLED: str = "1"  # Compiled into the plan. Recompile to change.
SAS_CUTOFF: int = 500
SAS_FUTURE_RATE: float = 0.0750
SAS_FUTURE_START: date = date(2026, 1, 1)
SAS_NOTE: str = "first"
SAS_NOTE_2: str = "second"

def run(
    spark,
    *,
    sas_cutoff: int = SAS_CUTOFF,
    sas_future_rate: float = SAS_FUTURE_RATE,
    sas_future_start: date = SAS_FUTURE_START,
    sas_note: str = SAS_NOTE,
    sas_note_2: str = SAS_NOTE_2,
):
    """Execute the SAS program and return query DataFrames in order."""
    queries = []
    if SAS_ENABLED != "1":
        raise ValueError("Recompile SAS after changing SAS_ENABLED")
    sql_parameters = {
        "sas_cutoff": float(sas_cutoff),
    }
    # SAS line 9: DATA step -> work.priced_orders
    rows = spark.table("`work`.`orders`").transform(SAS.declared_input, [
        "order_id", "customer_id", "product_id", "store_id", "sales_rep_id",
        "order_date", "ship_date", "channel", "region", "country", "city",
        "postal_code", "currency", "category", "brand", "payment_method",
        "shipping_method", "status", "coupon_code", "quantity", "unit_price",
        "discount_amount", "tax_amount", "shipping_fee", "unit_cost",
    ], "orders")
    col_net_amount = SAS.finite(SAS.finite(F.col("quantity") * F.col("unit_price")) - F.col("discount_amount"))
    col_priority = F.when(
        F.coalesce(col_net_amount >= F.lit(sql_parameters["sas_cutoff"]), F.lit(False)),
        "HIGH",
    ).otherwise("BASE")
    df_work_priced_orders = rows.withColumns({
        "net_amount": col_net_amount.cast("double"),
        "priority": col_priority,
    })
    df_work_priced_orders.write.format("parquet").mode("error").saveAsTable("`work`.`priced_orders`")
    return queries
