# Time series and forecasting in standalone PySpark

Use `PROC TIMESERIES` to aggregate transactions, `PROC EXPAND` to
transform an ordered series, `PROC ESM` for exponential smoothing and
`PROC ARIMA` to inspect autocorrelation or fit an autoregression. Both
PySpark fidelity settings support these procedures. Each `--standalone`
job includes only the routines it calls and their dependencies. No
statistical package installation is required.

## From transactions to forecasts

This example creates one monthly series per store. The business assumption
is that a missing month represents zero sales. Omit `SETMISSING=0` when
missing transactions mean the total is unknown.

```sas
proc timeseries data=sales out=monthly;
  by store;
  id txn_date interval=month accumulate=total setmissing=0;
  var amount;
run;
proc expand data=monthly out=rolling method=none;
  by store;
  id txn_date;
  convert amount=avg3 / transformout=(movave 3 trimleft 2);
run;
proc esm data=monthly out=projection lead=3;
  by store;
  id txn_date interval=month;
  forecast amount / model=simple;
run;
```

With lazy WORK, read `work["monthly"]`, `work["rolling"]` and
`work["projection"]` from `work, queries = run(spark, inputs={"sales": sales})`.
The projection includes all historical monthly totals and three future
months. Sort by store and date when reading results back from storage.

## Calendar and order

- Use a numeric SAS date (whole days since 1960-01-01) or a Spark date
  for calendar IDs. Timestamps are converted to dates in the session time
  zone. Output dates are numeric SAS days. Supported intervals are
  `DAY`, `WEEK` (Sunday start), `MONTH`, `QTR` and `YEAR`. TIMESERIES
  and ESM use `ALIGN=BEGINNING` by default, with `MIDDLE` and `END` available.
- Supply one `VAR` list for TIMESERIES or one `FORECAST` list for ESM.
  `ACCUMULATE=` on either list overrides the ID setting. Choose
  `TOTAL`/`SUM`, `MEAN`/`AVG`/`AVERAGE`, `MIN`, `MAX`, `MEDIAN`, `N`
  or `NMISS` to combine transactions and expand each group's calendar
  from the first through the last period. Gaps exceeding one million
  periods raise an error. Numeric `SETMISSING=` fills missing results
  after aggregation. The default `ACCUMULATE=NONE` expects exactly one
  observation per period and rejects duplicates and skipped periods.
  See [SAS TIMESERIES ID options](https://support.sas.com/documentation/cdl/en/etsug/63348/HTML/default/etsug_timeseries_sect010.htm).
- EXPAND and ARIMA use ascending ID order within each BY group. Without
  an ID, provide `--observation-order` with the original sequence. Strict
  fidelity requires known order. Idiomatic fidelity issues `SAS-ORDER-003`
  and sorts by input values if the sequence is missing. This can change
  estimates and lags. Ambiguous ordering within a group fails at execution.

## Transforming observations

EXPAND accepts one or more `CONVERT` statements. The supported
`TRANSFORMOUT=(...)` operations run in order. Trailing windows
`MOVAVE`, `MOVSUM`, `MOVMIN`, `MOVMAX` and `MOVSTD` use available
observations at the start of a series. `TRIMLEFT` and `TRIMRIGHT`
set endpoint values to missing. `LAG`, `LEAD`, `DIF` and `PCTDIF`
default to one period. A zero denominator gives a missing percent change.

By default, `METHOD=SPLINE` fills interior gaps before applying
`TRANSFORMOUT`. The cubic spline uses not-a-knot boundaries and the
actual ID distances. With three observed points it uses a quadratic,
and with two it uses a straight line. Leading and trailing missing values
stay missing. Use `METHOD=NONE` to operate on the original values and
omit the spline implementation from standalone code. Sample frequency
changes, extrapolation and weighted windows are unsupported. Additional
input fields are copied, and omitting the ID creates a zero-based `TIME`
field. See [SAS EXPAND interpolation](https://support.sas.com/documentation/cdl/en/etsug/63939/HTML/default/etsug_expand_sect025.htm)
and [SAS EXPAND output](https://support.sas.com/documentation/cdl/en/etsug/63348/HTML/default/etsug_expand_sect027.htm).

## Model estimates and limits

ESM handles `MODEL=SIMPLE` (default), `LINEAR` (Holt), `DOUBLE` (Brown)
and `NONE` (missing future values). `LEAD=` defaults to 12. The generated
code initializes the level from the first observed value and the Holt
trend from the first two observations. It minimizes one-step squared
errors by grid refinement over smoothing weights from zero through one.
Missing periods advance the trend without updating from an observation.
`SAS-ESM-FIT` warns that initialization and optimization can change the
result relative to SAS. Seasonal models and prediction interval tables
are unsupported. See [SAS ESM models](https://support.sas.com/documentation/cdl/en/etsug/63939/HTML/default/etsug_esm_sect007.htm).

```sas
proc arima data=monthly;
  by store;
  identify var=amount(1);
  estimate p=1 method=cls;
  forecast id=txn_date interval=month lead=3 out=projection;
run;
```

- A standalone `IDENTIFY VAR=amount NLAG=6` returns a query DataFrame
  with `LAG`, `COV`, `CORR` and `PARTCORR` per group. The lag range
  starts at zero and ends before the series length. The default maximum
  is the smaller of 24 and a quarter of the observation count.
- IDENTIFY preserves missing positions, including any first differences
  that span a gap. For incomplete series, each covariance is the average
  centered product of available pairs at that lag, using the overall
  nonmissing mean. With no pairs the covariance and correlation are
  missing. Complete series retain the full observation count as divisor.
  SAS can taper correlations before computing partial autocorrelations.
  Here `PARTCORR` becomes missing from the first undefined or non-positive
  definite step onward. See [SAS ARIMA missing values](https://support.sas.com/documentation/cdl/en/etsug/66840/HTML/default/etsug_arima_details11.htm).
- Pair `ESTIMATE` with `FORECAST` to fit ARIMA(p,d,0). Use up to 12
  autoregressive lags and optionally difference once via `VAR=amount(1)`.
  `NOINT` omits the constant. The response must be complete, finite
  and equally spaced. `LEAD=` defaults to 24. Both procedures accept
  horizons from 0 through 10,000 periods.
- Output includes historical observations, future rows, `FORECAST`,
  `STD`, `L95`, `U95` and `RESIDUAL`. Forecasts use conditional least
  squares on complete lag rows and recursive predictions on the original
  scale. Normal 95% limits use residual variance and impulse responses.
  `SAS-ARIMA-CLS` flags possible differences in initialization and limits.
  Unsupported forms include moving-average terms, seasonal differencing,
  external regressors, maximum likelihood and interactive model selection.
  See [SAS ARIMA](https://support.sas.com/documentation/onlinedoc/ets/142/arima.pdf).

Calendar aggregation and moving transforms use Spark expressions.
EXPAND spline interpolation, ESM and ARIMA collect each ordered series into an executor-side array
and apply a Python function. Size executor memory for the largest BY
group. Without BY, the whole series must fit on one worker. Validate model
forecasts against representative historical holdouts before deployment.
