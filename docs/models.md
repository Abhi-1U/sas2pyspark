# Models and scoring with standalone PySpark

Use `--target pyspark --output-format python --standalone`. Provide the
input metadata in `--schema` or an earlier step. The generated job uses
PySpark and Python's standard library. It includes only the selected
procedures and their dependencies. For example, a REG report includes
the linear solver and Student probability calculation. It omits the
logistic optimizer, clustering code and other procedures.

## Fit once and score another table

```sas
proc reg data=training outest=coefficients noprint;
  model cost = months units;
run;
proc score data=current score=coefficients out=scored type=parms predict;
  var months units;
run;
proc reg data=training;
  model cost = months units;
  output out=checked p=expected r=residual;
run;
```

With lazy WORK, call the generated job in the existing session.

```python
work, queries = run(spark, inputs={"training": history, "current": batch})
work["scored"].select("months", "units", "MODEL1").show()
work["checked"].select("cost", "expected", "residual").show()
```

The fitted table contains a PARMS row, labeled MODEL1, with the coefficients,
response coefficient −1 and root mean squared error. The compiler carries the
model label forward so that downstream steps can reference `MODEL1`.
`TYPE=PARMS PREDICT` treats coefficients equal to −1 as zero. List only
predictors in VAR and omit PREDICT if an actual predictor coefficient of
−1 must be retained. See the [SCORE options](https://support.sas.com/documentation/cdl/en/statug/68162/HTML/default/statug_score_syntax01.htm).

For an external `SCORE=weights` input, include the numeric coefficient
columns and character `_TYPE_` and `_NAME_` (or `_MODEL_`) in the schema.
Declare the expected output labels using `--transpose-domains scores.csv`.
For example, a weights table containing a SCORE row named F1 can add a
column named risk using the following CSV.

```csv
dataset,id,type,value,column_name
work.weights,_name_,character,F1,risk
```

The runtime accepts SCORE or USCORE rows by default and PARMS rows for
`TYPE=PARMS`. Standardization reads optional MEAN, STD or USTD rows.
Use `NOSTD` to score raw values. Names must match the declared labels
exactly. Missing or duplicated labels fail at execution. See the
[coefficient table layout](https://support.sas.com/documentation/cdl/en/statug/63347/HTML/default/statug_score_sect003.htm).

## Model scope and outputs

A named result is written as a table. Without a destination each procedure
adds a DataFrame to `queries` in source order. Fit reports contain the
measures below. They omit SAS's additional printed tables and ODS layout.

| Procedure | Accepted form and result |
| --- | --- |
| REG | One numeric response and numeric main effects. Optional `/ NOINT`. Choose a coefficient report, `OUTEST=` or `OUTPUT OUT=` with `P=` and/or `R=`. |
| GLM | Main effects, optional `CLASS`, optional `/ SOLUTION`. Uses the last sorted observed level as the reference. Supports prediction and residual outputs. |
| GENMOD | Only the normal distribution with identity link. Uses the same least-squares report and predictions as REG, including residual degrees of freedom. This differs from GENMOD likelihood-based inference. |
| LOGISTIC | Numeric predictors, binary LOGIT or multinomial `LINK=GLOGIT`. Binary models support `EVENT=`, `DESCENDING` and `OUTPUT OUT=... P=...`. Returns response, reference, parameter estimates, standard errors and Wald tests. |
| MIXED | REML with one `RANDOM INTERCEPT / SUBJECT=...` and optional CLASS. Returns fixed effects, standard errors, subject and residual variances and sample counts. |

For REG, GLM and the supported GENMOD form, reports include `Estimate`,
`StdErr`, `tValue`, `Probt`, `N`, `ErrorDF`, `RSquare` and `RootMSE`.
The solver uses centered Spark cross-products unless NOINT is requested.
Interpret CLASS coefficients relative to the reported reference convention.
The solver requires a full-rank design. Exclude redundant predictors.
Model fitting excludes observations missing required fields. Prediction
retains the input rows and returns null for missing predictors and unseen
class levels. Choose new output column names.

```sas
proc logistic data=applications;
  model approved(event='1') = income exposure;
  output out=probabilities p=approval;
run;
proc mixed data=observations;
  class customer;
  model amount = day / solution;
  random intercept / subject=customer;
run;
```

LOGISTIC sorts unformatted levels in ascending order unless DESCENDING
is specified. The default binary event is the first level. The last level
is the multinomial reference. Numerical optimization uses scaled predictors,
Newton steps and a line search. A separated sample can have no finite fit.
For example, if the outcome is always determined by the sign of amount,
the solver can reject the fit. Use representative training data with
overlap. MIXED profiles the restricted likelihood over the ratio of subject
to residual variance, including a possible zero subject variance. It requires
replication and positive residual variance.

## Survival and multivariate analysis

```sas
proc lifetest data=followup outsurv=curve;
  time days*status(0);
  strata treatment;
run;
proc phreg data=followup;
  model days*status(0) = age exposure / ties=breslow;
run;
proc princomp data=features out=components n=2 prefix=PC;
  var a b c;
run;
proc cluster data=features method=ward;
  var a b c;
  id customer;
run;
```

- **LIFETEST** uses Kaplan–Meier estimation and Greenwood standard
  errors. Each stratum has a baseline row and one row per observed time.
  `_AT_RISK_` is the size just before that time. `_EVENTS_` and
  `_CENSORED_` count ties. `_CENSOR_` marks censor-only times.
  `SURVIVAL` and `SDF_STDERR` are zero at a terminal failure.
- **PHREG** fits a Cox model with [Breslow ties](https://support.sas.com/documentation/cdl/en/statug/65328/HTML/default/statug_phreg_syntax17.htm).
  The report has one estimate, standard error, hazard ratio and Wald test
  per numeric predictor. Both survival procedures support right censoring
  by a numeric status field and a list of censor codes. Omit status to
  treat all rows as events. Negative times and incomplete cases are excluded.
- **PRINCOMP** fits on complete cases using the correlation matrix or
  `COV` for covariance. Its report contains unit eigenvectors, eigenvalues,
  proportions and cumulative proportions. `OUT=` adds scores for `N=`
  components (all by default). `STD` scales scores to unit sample variance
  and requires positive retained eigenvalues. Incomplete rows get null scores.
  The largest absolute loading is oriented positive. Eigenvector signs
  and bases within tied eigenspaces can differ between implementations.
  See [PRINCOMP](https://support.sas.com/documentation/onlinedoc/stat/930/princomp.pdf#page=16).
- **CLUSTER** returns the [Ward merge history](https://support.sas.com/documentation/cdl/en/statug/66859/HTML/default/statug_cluster_examples03.htm)
  on unscaled numeric variables. Delta is the increase in within-cluster
  squared error. RSquared uses the cumulative within-cluster error.
  IDs must be unique, nonmissing and distinct from generated CL names.
  Equal-cost merges can have a different order from SAS.

## Resource limits

| Calculation | Driver input or limit |
| --- | --- |
| Regression designs | Up to 16 effects after CLASS expansion and 2–17 observed levels per CLASS effect. REG, GLM and GENMOD transfer aggregate moments. |
| LOGISTIC | At most 25,000 distinct response and predictor patterns and 32 fitted parameters. |
| PHREG | At most 25,000 distinct time and predictor patterns. |
| MIXED | Aggregate moments for at most 5,000 subjects. |
| SCORE | Declared coefficient rows and up to three standardization rows. |
| PRINCOMP | Covariance summary for at most 16 variables. |
| CLUSTER | At most 512 complete observations and 32 variables. Pairwise costs require quadratic memory. |

The compiler warns about data-dependent fit limits. Oversized fits stop
before estimating a model on a truncated sample. Unsupported syntax such
as interaction terms, other GENMOD distributions, random slopes, other
ties methods or other clustering methods receives a diagnostic. Validate
numerical differences against representative reference results before
using fitted models for production decisions.
