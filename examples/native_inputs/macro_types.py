from sas_runtime import functions as SAS
from pyspark.sql import Window
from datetime import date
from pyspark.sql import functions as F

# %% SAS macro defaults
SAS_RATE: float = 0.0750
SAS_MIXED: str = "0.0750"
SAS_START_EXPR: date = date(2026, 1, 1)
SAS_START_DAY: int = (date(2026, 1, 1) - date(1960, 1, 1)).days
SAS_FIXED_EXPR: date = date(2026, 1, 1)
def fit_sas_text(text: str, width: int) -> str:
    """Truncate at a complete UTF-8 character and pad to the SAS byte width."""
    fitted = text.encode("utf-8")[:width].decode("utf-8", errors="ignore")
    return fitted + " " * (width - len(fitted.encode("utf-8")))




def run(
    spark,
    *,
    sas_rate: float = SAS_RATE,
    sas_mixed: str = SAS_MIXED,
    sas_start_expr: date = SAS_START_EXPR,
    sas_start_day: int = SAS_START_DAY,
    sas_fixed_expr: date = SAS_FIXED_EXPR,
):
    """Execute the SAS program and return query DataFrames in order."""
    queries = []
    sql_parameters = {
        "sas_mixed": float(sas_mixed),
        "sas_mixed_text": fit_sas_text("rate=" + str(sas_mixed), 11),
        "sas_rate": float(sas_rate),
        "sas_start_day": float(sas_start_day),
        "sas_start_expr_text": fit_sas_text("mdy({0.month:02d},{0.day:02d},{0.year:04d})".format(sas_start_expr), 15),
    }
    # SAS line 6: DATA step -> work.macro_types
    rows = spark.table("`work`.`orders`").transform(SAS.declared_input, [
        "order_id", "customer_id", "product_id", "store_id", "sales_rep_id",
        "order_date", "ship_date", "channel", "region", "country", "city",
        "postal_code", "currency", "category", "brand", "payment_method",
        "shipping_method", "status", "coupon_code", "quantity", "unit_price",
        "discount_amount", "tax_amount", "shipping_fee", "unit_cost",
    ], "orders")
    col_fee = SAS.finite(F.col("unit_price") * F.lit(sql_parameters["sas_rate"]))
    col_mixed_fee = SAS.finite(F.col("unit_price") * F.lit(sql_parameters["sas_mixed"]))
    col_rate_label = F.lit(sql_parameters["sas_mixed_text"])
    col_from_expr = SAS.mdy(sas_start_expr.month, sas_start_expr.day, sas_start_expr.year)
    col_from_day = F.lit(sql_parameters["sas_start_day"])
    col_calendar_year = SAS.year(SAS.mdy(sas_fixed_expr.month, sas_fixed_expr.day, sas_fixed_expr.year))
    col_expr_text = F.lit(sql_parameters["sas_start_expr_text"])
    df_work_macro_types = rows.withColumns({
        "fee": col_fee.cast("double"),
        "mixed_fee": col_mixed_fee.cast("double"),
        "rate_label": col_rate_label.cast("string"),
        "from_expr": col_from_expr.cast("double"),
        "from_day": col_from_day.cast("double"),
        "calendar_year": col_calendar_year.cast("double"),
        "expr_text": col_expr_text.cast("string"),
    })
    df_work_macro_types.write.format("parquet").mode("error").saveAsTable("`work`.`macro_types`")
    return queries
