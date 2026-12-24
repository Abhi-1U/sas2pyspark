# PROC FREQ in standalone PySpark

Use one or more `TABLES` statements to calculate frequency counts and
percentages. Put the most detailed request last when several requests
share one `OUT=`. The result data set describes that last request.

```sas
proc freq data=events order=freq;
  by month;
  weight visits;
  tables channel status / out=by_status outcum;
  tables territory*channel*status / out=detail outpct outexpect chisq;
  output out=tests pchi;
run;
```

With `--spark-lazy-work`, `work, queries = run(spark, inputs=...)` returns
the one-way channel report in `queries[0]`. The three named outputs in
`work` have different purposes.

| Output | Contents |
| --- | --- |
| `by_status` | One row per status in each month, including cumulative totals |
| `detail` | Cell counts and percentages for each observed territory, channel and status combination in each month |
| `tests` | One Pearson test per month and territory |

Use `NOPRINT` to suppress unnamed reports. Give each output a unique name.
Both `TABLES` and `OUTPUT` support `KEEP=`, `DROP=` and `RENAME=` on
the output data set. For example, use
`output out=tests(keep=month territory p_pchi rename=(p_pchi=p)) pchi;`
to retain just the keys and probability. The projection runs after the
statistics have been calculated. Apply an explicit sort after a
write and read if downstream code needs the same order.

## Counts, levels and percentages

- `BY` partitions the calculation by key values. It accepts ordinary keys
  and `DESCENDING`. Repeated keys count together regardless of input order.
  `NOTSORTED` groups based on runs are unsupported.
- `WEIGHT` takes one numeric variable and includes fractional counts.
  Rows with missing or zero weights are skipped. A negative weight leaves
  the weighted counts in the affected BY group, makes percentages and
  expected counts missing, and suppresses its test results.
- By default, an incomplete observation contributes to one missing-count
  row per BY group. Its percentage is null. `MISSING` includes missing
  levels as categories, with blanks and null strings grouped together.
- `ORDER=INTERNAL` uses ascending normalized keys. `ORDER=FREQ` orders
  each variable by descending marginal frequency within a BY group.
  Missing levels come first, with ties broken by internal key values.
- `COUNT` gives the cell frequency. `PERCENT` divides by the valid total
  across the BY group. In a one-way result, `OUTCUM` adds `CUM_FREQ`
  and `CUM_PCT` in the selected order.
- For two or more dimensions, the final two variables define the row and
  column. Earlier variables define the stratum. `OUTPCT` adds `PCT_ROW`,
  `PCT_COL` and `PCT_TABL`, each relative to its own total. The compiler
  retains `PCT_TABL` for two-way tables for compatibility, where it equals
  `PERCENT`. `OUTEXPECT` adds the expected count under independence.
  The output contains observed cells only.

## Chi-square tests

`CHISQ` computes the Pearson goodness-of-fit test against equal frequencies
for one variable and the Pearson independence test for a cross-tabulation.
In the latter case, the calculation accounts for unobserved cells without
materializing every combination. It returns `N`, `NMISS`, `_PCHI_`,
`DF_PCHI` and `P_PCHI`. Test fields are null when the degrees of freedom
are zero. A stratum with no valid observation has no test row.

With `OUTPUT OUT=tests PCHI`, the final request writes the Pearson result
to `tests`. Otherwise, the report appears as a separate DataFrame in
`queries` and the compiler emits `SAS-FREQ-CHISQ` to identify the supported
subset. The broader `OUTPUT ... CHISQ` collection, exact tests, measures
of association, formatted grouping, `SPARSE` and `WEIGHT ... / ZEROS`
receive diagnostics. Report layout and printed formatting are outside
the conversion.

Both fidelity modes use Spark SQL for the statistical calculations.
The upper-tail probability uses Apache Commons Math on Spark's existing
JVM classpath through `java_method`. A cluster that disables this SQL
function cannot run the Pearson test. No extra Python packages are needed.

See the SAS documentation on [output data sets](https://support.sas.com/documentation/cdl/en/statug/63962/HTML/default/statug_freq_sect020.htm),
[weight rules](https://support.sas.com/documentation/cdl/en/procstat/70116/HTML/default/procstat_freq_syntax13.htm)
and [level ordering](https://support.sas.com/documentation/cdl/en/procstat/67528/HTML/default/procstat_freq_syntax01.htm).

## Regression checks

From the compiler checkout, run the Lua checks and the Spark fixture
on a machine with local PySpark available.

```sh
LUA_PATH='./src/?.lua;./src/?/init.lua;;' busted tests/integration/freq_p2_spec.lua
env -u PYTHONPATH python3 -I tests/integration/spark_freq_p2.py
```
