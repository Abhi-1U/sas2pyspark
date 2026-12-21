# Reading a 25-column DATA step in PySpark

[orders.sas](orders.sas) keeps all 25 WORK.ORDERS fields from [inputs.csv](inputs.csv), subtracts
the discount from quantity times unit price, and assigns HIGH priority at 500
or more. Dates are character fields in this example.

Both jobs use the generic profile and idiomatic fidelity. The native job uses
the default settings. The standard job adds `--no-spark-native-inputs`.

| Generated file | Lines including blanks | Casts | Aliases |
| --- | ---: | ---: | ---: |
| [standard.py](standard.py) | 43 | 26 | 27 |
| [native.py](native.py) | 24 | 1 | 0 |

Both files use the same net amount and priority calculations. To review the output in
standard.py, scan the select list for the two new fields among 25 repeated
column names. In native.py, withColumns lists only the two additions.
The explicit select makes the output schema easier to audit when upstream
tables can change.

The current compiler adds `SAS.declared_input` at the DataFrame read. It
discards extra fields and restores the declared order, preserving physical
types. Upstream jobs must supply the declared names and compatible types.

## Three-table PROC SQL joins

[joins.sas](joins.sas) selects `T1.*` from orders and one column from each
of two lookup tables. Both lookup fields are named `col`, so the query
aliases them as `customer_name` and `store_name`. Output names must be unique.

In [joins.py](joins.py), all three DataFrame queries use `orders.*` even though
the first PROC SQL step calls orders `T1` and the next calls it `T3`.
They share three named inputs, one for each table. The first applies
DISTINCT, normalizes missing lookup names to blanks and casts only the
computed gross amount. The second preserves duplicate matches. The third
uses `SAS.put` for the Z5. format.

The Docker check verifies the original 25 fields, the two lookup fields,
the computed fields where present, unmatched keys and duplicate rows.

## Lazy DATA steps and SQL

[lazy.sas](lazy.sas) computes net amounts, enriches orders with customer
names, formats quantities with `SAS.put` and selects sales of at least
500. [lazy.py](lazy.py) accepts physical input and output mappings at runtime.
The generated job resolves external inputs once and uses ordinary Python
variables throughout the transformations. Follow `df_orders` through
`df_priced`, `df_enriched`, `df_formatted` and `df_reports_sales`.
Both `priced` and `work.priced` refer to `df_priced`. Other libraries
keep their prefix, and colliding variable names get a numeric suffix.

[check_lazy.py](check_lazy.py) first runs the entire job with DataFrame
inputs and `sas_destination="WORK.preview"`. It checks that no Spark job
started before the first action. The second run reads a Delta table and
a customer DataFrame, then maps `reports.sales` to `default.published_sales`.
Only the initial and final Delta tables should exist in the isolated warehouse.

## Reproduce from the repository root

With Lua and the local Docker image sas-delta-lakehouse-spark:3.5.1 available, run

```sh
sh examples/native_inputs/generate.sh
sh examples/native_inputs/test.sh
```

The test runs both generated jobs in a disposable container. It checks
column names, order, types and every value against expected results for
net amounts of 490, 500, 590 and null. Expected priorities are BASE, HIGH,
HIGH and BASE respectively. This compares PySpark outputs without running SAS.

## Where %LET values appear

[macros.sas](macros.sas) adds macro variables to the same DATA step.
[macros.py](macros.py) uses both --retain-macros and --spark-native-inputs.
Look for the SAS macro defaults section above run().

| Assignment | Generated Python | Reason |
| --- | --- | --- |
| cutoff | SAS_CUTOFF and sas_cutoff | A numeric comparison can use a runtime parameter. |
| enabled | SAS_ENABLED | The compiler already selected the branch. Recompile to change it. |
| note, twice | SAS_NOTE and SAS_NOTE_2 | Both are unused string arguments. |
| future_rate | SAS_FUTURE_RATE | The unused decimal becomes a float argument. |
| future_start | SAS_FUTURE_START | The unused MDY date becomes a Python date argument. |
| skipped | Absent | The false branch never executed. |

The Docker test also calls run(spark, sas_cutoff=550) and verifies that the
order worth 500 moves from HIGH to BASE. Avoid storing secrets in retained
macros because even unused assignments appear in the file.

## Decimal and date macro values

[macro_types.sas](macro_types.sas) and [macro_types.py](macro_types.py)
show how the use of a value affects its Python default. For a unit price
of 250, the Docker check on Spark 3.5.1 produced these results.

| Input | Default | Override | Observed result |
| --- | --- | --- | --- |
| Numeric rate | 0.0750 | 0.1 | Fee changed from 18.75 to 25 |
| Rate used in text and arithmetic | "0.0750" | "0.1200" | Fee changed from 18.75 to 30 and the label preserved trailing zeros |
| %sysfunc(mdy(01,01,2026)) | 24107 | 24108 | Date changed from January 1 to January 2, 2026 |
| mdy(01,01,2026) used in text and arithmetic | date(2026, 1, 1) | date(2026, 1, 2) | Both the text and the calculated date moved to January 2 |

The idiomatic job calls SAS.mdy inside run, after Spark starts. One date
argument drives the calculation and the quoted MDY text. The test also
overrides the date passed to YEAR with February 29, 2028 and checks for 2028.
The %sysfunc variant keeps the numeric argument expected by SAS macro
expansion. Its default shows the calendar date and the SAS epoch explicitly.
