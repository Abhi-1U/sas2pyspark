# SHOP conversion benchmark

The supplied compiler and LLM translations produced identical schemas and row values for all 21 output tables on the supplied data. The LLM's optional SQL engines in jobs 01, 02, and 04 also matched. A second compiler-versus-LLM DataFrame run with `sas_unit=0.03` wherever the job exposes that parameter matched on all tables again.

| Job | Tables | Rows | Checks covered |
| --- | ---: | ---: | --- |
| 00 Make inputs | 3 | 23 | Customers, orders, tax rates |
| 01 Pricing | 4 | 35 | Intermediate sorted tables, 10 accepted orders, 5 rejected orders |
| 02 Tax due | 1 | 10 | Rounded tax and totals, due dates |
| 03 Installments | 2 | 50 | Two- and three-payment plans |
| 04 Region tables | 5 | 4 | Four populated regions, empty Central table with matching schema |
| 05 BY processing | 3 | 25 | Sequence, running totals, previous dates, deduplication |
| 06 Runtime macros | 3 | 24 | Cutoff labels, captured maximum date, stacked regions |

I ran the supplied Python files in order on Spark 3.5.1. Each variant started with an empty catalog namespace and its own temporary local Parquet location. Both sets of jobs used the same test writer in place of their deployment writers. I compared column names, types and order, then compared row multisets with duplicate counts, exact values, whitespace and nulls. This checks generated business logic and table contents. Physical row order, Hive registration, partition overwrite behavior, MinIO connectivity and SAS execution were outside the comparison.

## Compiler changes worth making

1. **Make the generated file easy to divide into notebook cells.** Keep the Spark/MinIO configuration, macro defaults, local helpers and runtime macro captures in each file. Group them into distinct sections ahead of the transformations and writes. Keep `run(spark, ...)` for automation. Add a notebook-oriented layout with explicit connection and write cells so a notebook can reuse an active session. Leave authentication to the configured S3A credential provider.
2. **Shorten expressions using the typed IR.** Give repeated `ROUND`, date and conditional expressions names. Use an existing SAS runtime expression or a small local helper in DataFrame code. For SQL, bind repeated subexpressions in a named CTE. Fold guarded assignment chains into `CASE` and remove unused projections where the IR proves this preserves behavior. Label stages with the SAS step, output table and source line or macro call site.
3. **Share computation before duplicating output branches.** In `01_pricing`, evaluate validation once and split the resulting frame into accepted and rejected rows. In `04_region_tables`, emit a single compatible aggregation and a loop over explicit region and target pairs. Keep empty outputs and make it clear which runtime inputs can affect a table name. In `06_probe_macro_runtime`, emit a list-driven `unionByName` and keep the eager `SELECT INTO` capture visible with its macro name.
4. **Apply compact loop and BY-group patterns when the compiler can prove equivalence.** For installments, retain sequential rounding of the running balance. For BY processing, use partitioned windows when group order and state are local, and respect the explicit observation order when selecting a `NODUPKEY` survivor. A general SAS `LAG` queue can cross BY groups. This example explicitly clears the first row's previous date, so a partitioned lag works here.

The current clean mode already emits source-line comments, some named projections and grouped assignments. The largest remaining readability issues in this sample are repeated calculation plans and deeply nested expressions. The compiler scripts use 3,052 lines. The LLM version uses 984 lines including its shared module. Some of that reduction comes from centralizing deployment code, which the notebook-oriented output should keep local.

Two observations in the attached notes need qualification. Pricing explicitly uses `if has_order`, so orders are the preserved side of this particular merge. The running total is assigned with `Running_Total = round(Running_Total + Total_Amount, &unit)`. The separate `Order_Seq + 1` is the SAS sum statement. A rewrite should preserve this distinction when `Total_Amount` is missing.
