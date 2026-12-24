# Statistical procedures on PySpark

Both Spark fidelity modes support the procedures below. Every step needs
`DATA=` and a known input schema. Use ordinary names in variable lists.
Without `VAR`, analysis defaults to numeric columns other than the grouping,
weight and `WITH` columns. Specify a separate target for transformed datasets.

A report becomes one DataFrame in the generated program's query results.
A step with a named output produces that table instead. Reports contain
computed values and do not reproduce ODS layout or plots. In `--standalone`
mode, Python includes the selected procedure functions and their dependencies
directly. They use PySpark and the Python standard library.

## Descriptive statistics

```sas
proc univariate data=observations noprint;
  var x y;
  output out=summary n=nx ny median=mx my p95=highx highy;
run;

proc corr data=observations nomiss;
  var x y;
  with cost;
run;
```

* **UNIVARIATE** returns one row per variable. `OUTPUT OUT=` returns one
  wide row, with a name for each analysis variable after every statistic.
  Supported statistics are `N NMISS MEAN STD VAR SUM MIN MAX RANGE QRANGE`
  and `P1 P5 P10 P25 P50 P75 P90 P95 P99`. Aliases include `STDDEV`,
  `VARIANCE`, `Q1`, `MEDIAN` and `Q3`. The only supported percentile
  definition is [SAS definition 5](https://support.sas.com/documentation/cdl/en/statug/65328/HTML/default/statug_boxplot_details10.htm).
  For example, the first quartile of 1 through 6 is 2. Exact percentiles
  require sorted arrays of nonmissing values on a Spark executor.
* **CORR** returns `Variable WithVariable N Pearson Prob` with two-sided
  Pearson significance for distinct variables. The default uses pairwise
  complete observations. `NOMISS` uses rows complete across all selected
  variables. [`WITH` restricts the second list](https://support.sas.com/documentation/cdl/en/procstat/63963/HTML/default/corr_toc.htm).
  `OUTP=` supports square
  matrices without `WITH` and includes `_TYPE_` and `_NAME_` with mean,
  standard deviation, count and correlation rows. The limit is 1,024 ordered
  pairs per step, including diagonal entries for square matrices. Specify
  an output dataset when using `NOPRINT` in either procedure.

## Scaling and sampling

```sas
proc stdize data=observations out=scaled method=std;
  by region;
  var x y;
run;

proc surveyselect data=scaled method=srs out=sample samprate=.25 seed=42 stats;
  strata region;
run;
```

* **STANDARD** accepts optional `MEAN=` and `STD=` targets. Omitted
  targets preserve the original mean or spread. `REPLACE` substitutes
  the target mean for missing observations. See the
  [SAS STANDARD options](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a000146749.htm).
* **STDIZE** supports `METHOD=STD` (default z-scores), `MEAN` and
  `MEDIAN` (subtract the location), and `RANGE` (subtract the minimum,
  divide by the range). `MULT=` and `ADD=` apply after standardization.
  `REPLACE` assigns the transformed location to missing observations.
  `REPONLY` replaces them with the original location and leaves observed
  values unchanged. See the [SAS STDIZE methods](https://support.sas.com/documentation/cdl/en/statug/63962/HTML/default/statug_stdize_sect012.htm).
* Both scaling procedures require `OUT=`, accept `BY` groups, and
  support `VARDEF=DF` (sample) or `VARDEF=N` (population). A requested
  rescaling with zero or undefined spread maps observed values to the
  target location. A global Spark window without `BY` can be expensive.
* **SURVEYSELECT** requires `OUT=` and supports simple random sampling
  without replacement (`METHOD=SRS`). Supply one of `SAMPSIZE=` (`N=`)
  or `SAMPRATE=` (`RATE=`). Rates above 1 through 100 are percentages.
  Sampling rounds fractional counts up separately in each `STRATA` group.
  A requested size larger than a group raises a Spark execution error
  unless `SELECTALL` is present. `OUTALL` adds a numeric `Selected` flag
  and retains unselected rows. `STATS` adds `SelectionProb` and
  `SamplingWeight`. The compiler warns with `SAS-SAMPLE-RNG` because Spark
  uses its own random priorities. The same positive `SEED=` can yield
  different rows across SAS and Spark, or after repartitioning. See the
  [SAS sampling options](https://support.sas.com/documentation/cdl/en/statug/68162/HTML/default/statug_surveyselect_syntax01.htm).

## Inference

```sas
proc surveymeans data=observations mean stderr clm;
  var x;
  weight wt;
run;
proc ttest data=observations alpha=.05;
  class arm;
  var x;
run;
proc npar1way data=observations wilcoxon;
  class arm;
  var x;
run;
proc anova data=observations;
  class arm;
  model x y = arm;
run;
```

| Procedure | Report | Scope |
| --- | --- | --- |
| SURVEYMEANS | N, weight sum, weighted total, mean, standard error and confidence bounds | Independent sampling units, optional positive `WEIGHT`, no stratification, clustering or finite population correction. `N SUM MEAN STDERR CLM` all produce this full report. |
| TTEST | Mean or mean difference, standard error, degrees of freedom, t statistic, two-sided probability and confidence bounds | One sample with optional `H0=`. A single `CLASS` selects independent two-sample pooled and Satterthwaite tests, with at least two observations per group. The difference uses ascending class order. |
| NPAR1WAY | Class rank sums and expected scores, two-sample Wilcoxon Z and two-sided normal probability, Kruskal-Wallis statistic and chi-square probability | Requires `WILCOXON` and one `CLASS`. Ties use midranks. `CORRECT=NO` disables the two-sample continuity correction. No exact tests. |
| ANOVA | Model, error and corrected total rows, sums and means of squares, degrees of freedom, F statistic and upper-tail probability | One-way `MODEL` with one `CLASS` factor and one or more numeric responses. |

Each response uses its own nonmissing observations. Character groups ignore
trailing blanks. Class tests exclude missing levels and use the underlying
values without display formats. The two-sample Wilcoxon test uses the smaller
sample as the reference. For equal sizes the compiler warns with
`SAS-NPAR-ORDER` because Spark uses the lowest class while
[SAS uses input order](https://support.sas.com/documentation/onlinedoc/stat/930/npar1way.pdf#page=28).
The sign of Z can change, with the same two-sided probability.

SURVEYMEANS excludes missing or nonpositive weights. Its Taylor standard error uses the sum of
squared weighted residuals times `n / (n - 1)`, square-rooted and divided
by the sum of weights. Confidence bounds in SURVEYMEANS and TTEST use
Student quantiles with `ALPHA=.05` by default. See the SAS
[SURVEYMEANS](https://support.sas.com/documentation/onlinedoc/stat/123/surveymeans.pdf#page=35)
and [NPAR1WAY](https://support.sas.com/documentation/onlinedoc/stat/142/npar1way.pdf#page=66)
procedure guides.

Spark computes aggregates and ranks. The Python driver evaluates tail
probabilities and confidence intervals on the summaries. ANOVA and
NPAR1WAY accept 2 through 4,096 nonempty classes. Rank calculations need
a global sort. Undefined statistics, such as a t ratio with zero standard
error, are returned as null. Unsupported designs and options produce
diagnostics during conversion. Data-dependent class counts are checked
when the job runs.

## Tests

Run from the project root in an environment with Lua, Busted and PySpark.

```sh
LUA_PATH='./src/?.lua;./src/?/init.lua;;' busted tests/integration/statistics_p3_spec.lua
python3 -I tests/integration/spark_statistics_p3.py
```

The Spark fixture generates both standalone fidelity modes and checks report
values, grouped transformations, missing data, sampling counts, and named
outputs. The strict fixture captures writes in memory to avoid requiring a
Delta catalog.
