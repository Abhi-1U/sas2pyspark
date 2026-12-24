# PROC MEANS and PROC SUMMARY in Spark

A weighted monthly summary can keep its keys and selected measures while
dropping bookkeeping fields. This example treats each input row as
`copies` observations that each carry the same `exposure`.

```sas
proc summary data=transactions nway exclnpwgt vardef=wgt qmethod=os;
  class month region;
  var amount cost;
  freq copies;
  weight exposure;
  output out=metrics(drop=_type_ rename=(_freq_=observations))
    n(amount)=valid_amounts sumwgt(amount)=total_exposure
    mean= p90= std= / autoname;
run;
```

The output contains the two class columns, `observations`, `valid_amounts`,
`total_exposure`, and one column per analysis variable and unnamed statistic
such as `amount_Mean` and `cost_P90`. A separate subsequent DATA step can
read the result with `set metrics;`.

## Weighting and missing values

* `FREQ` uses the integer part of a numeric count. Missing counts and values
  below one exclude the entire row. The plan multiplies the contribution
  by this count without copying the row.
* `WEIGHT` accepts fractional weights. Missing weights exclude the row.
  Nonpositive weights contribute zero mass but the observations still
  count toward N, NMISS and the extrema. Use `EXCLNPWGT` to exclude them.
  [SAS WEIGHT statement](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a000146736.htm)
* `_FREQ_` counts accepted observations including repetitions. A missing
  analysis value contributes to NMISS and drops out of that variable's
  N, SUMWGT, SUM, MEAN, variance and quantiles. SUMWGT adds the effective
  weights, including repetitions. MEAN divides the weighted sum by
  SUMWGT. If no positive mass remains, the mean and quantiles are missing.
* VAR and STD use a weighted central moment. The default `VARDEF=DF`
  divisor is N − 1. `N` uses N, `WDF` uses SUMWGT − 1, and `WGT` or
  `WEIGHT` uses SUMWGT. A nonpositive divisor produces a missing value.
  [SAS summary statistics](https://support.sas.com/documentation/cdl/en/proc/65145/HTML/default/p0v0y1on1hbxukn0zqgsp5ky8hc0.htm)

## Percentiles and memory

Use P1, P5, P10, P25, P50, P75, P90, P95, P99, Q1, MEDIAN, Q3 or QRANGE.
The implementation supports exact order statistics with the default
`QNTLDEF=5` (`PCTLDEF=5`) and `QMETHOD=OS`. Other definitions and
approximate methods produce diagnostics. For each percentile the plan
orders eligible observations and accumulates their positive weights.
When the threshold falls on an exact boundary the result is the midpoint
between adjacent observations. For example, the 90th percentile of the
ten values 1 through 10 is 9.5.
[SAS quantile definitions](https://support.sas.com/documentation/cdl/en/procstat/66703/HTML/default/procstat_univariate_details13.htm)

Exact percentiles and weighted variance or standard deviation use Spark
arrays within each aggregation group. Size executor memory for the largest
group. The aggregate keeps one entry per contributing source row regardless
of the FREQ value. Basic counts, weighted sums and means do not collect
these arrays. Spark evaluates the expressions on executors without Python
UDFs or a driver-side data collection.

## Group selection and output

```sas
proc means data=transactions;
  class month region channel;
  types () region region*channel;
  var amount;
  output out=groups n=valid mean=average p95=tail;
run;
```

This example requests the grand total, regions and region-by-channel
groups. The corresponding `_TYPE_` values are 0, 2 and 3. The leftmost
CLASS column uses the highest bit. To select every single-column and
two-column grouping, replace TYPES with `ways 1 2;`. WAYS and TYPES take
precedence over NWAY. Specify one of the two statements. The compiler
supports explicit interactions, up to 31 CLASS keys and 1,024 requested
combinations. Missing CLASS keys exclude the observation unless MISSING
is set, including when the key is inactive in a selected grouping.
[SAS class combinations](https://support.sas.com/documentation/cdl/en/proc/65145/HTML/default/p0oufi1pwdkqxun1a0myma8mn0a7.htm)

* Omit VAR to analyze all numeric columns outside CLASS, BY, WEIGHT
  and FREQ. Explicit VAR and statistic-specific lists such as
  `mean(amount cost)=avg_amount avg_cost` use named columns.
* A single `OUTPUT OUT=` accepts KEEP, DROP and RENAME on its dataset.
  Supply an alias per selected analysis column, or leave the list
  after `=` empty to use input names. With `/ AUTONAME` empty lists
  generate names from the variable and statistic. With no statistic
  specifications, the five default statistics are separate `_STAT_` rows.
  [SAS OUTPUT statement](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a000146734.htm)
* Without OUTPUT, PROC MEANS and `PROC SUMMARY PRINT` return a report
  DataFrame in the job's query results. The default report uses N, MEAN,
  STD, MIN and MAX at the full CLASS level. Explicit procedure-header
  statistics customize report fields. With OUTPUT, the dataset is the
  result and the job does not render a separate printed report.
* The subset requires an explicit DATA= source. It does not support
  formatted CLASS grouping, ID selection, grouped TYPES shorthand or
  simultaneous WAYS and TYPES. Use an upstream DATA step to filter rows.

## Verification

From the repository root, run the regression tests and the two local
Spark checks with Lua, LPeg and PySpark available.

```sh
LUA_PATH='./src/?.lua;./src/?/init.lua;;' busted tests/integration/summary_p2_spec.lua
python3 -I tests/integration/spark_summary_p2.py
```

The integration test compiles with `--standalone --fail-on-incomplete`,
then verifies strict and idiomatic Spark results. To separate compilation
from execution, use `--generate directory` on the compiler host and
`--jobs directory` on the Spark host.
