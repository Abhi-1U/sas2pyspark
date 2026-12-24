# Reporting and charts with standalone PySpark

Use `--target pyspark --standalone` with an input schema. Each procedure
below returns one Spark DataFrame in the generated job’s `queries` list.
When REPORT or TABULATE specifies `OUT=`, the job sends the DataFrame to
that dataset instead. It uses the usual WORK, persistence and output
projection rules. No plotting package or SAS runtime installation is
required. Standalone generation includes only the helpers needed by the
source program.

## Inspect records and summarize sales

```sas
proc print data=events noobs;
  id seq;
  by region;
  var category amount;
  sum amount;
run;

proc report data=events nowd out=summary;
  column category amount;
  define category / group;
  define amount / analysis mean;
  rbreak after / summarize;
run;

proc tabulate data=events;
  class category;
  var amount;
  table category all,amount*(n sum mean);
run;

proc sgpanel data=events;
  panelby region;
  histogram amount / binwidth=2 scale=count;
run;
```

When running the generated job with native inputs and lazy WORK, inspect
the tables and save the charts as follows.

```python
import json
from pathlib import Path

work, queries = run(spark, inputs={"events": events})
listing, tabulation, charts = queries
listing.show(truncate=False)
work["summary"].show(truncate=False)
tabulation.show(truncate=False)
for i, row in enumerate(charts.collect()):
    print(json.loads(row.panel), json.loads(row.data))
    Path(f"region-{i}.svg").write_text(row.svg, encoding="utf-8")
```

Open each SVG in a browser. Each chart row contains the panel keys as a
JSON object, the ordered marks as a JSON array of `[x, y]` pairs, and a
self-contained SVG. Unpanelled charts use `{}` for the panel. Rendering
does not write files unless the caller saves the results.

## Tables

| Procedure | Supported syntax and result |
| --- | --- |
| [PRINT](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a000064114.htm) | `VAR` selects fields. `ID` puts identifiers first and suppresses observation numbers. `NOOBS` also suppresses numbers. `OBS="Row"` changes the number heading. `LABEL` uses available column labels. `BY` groups rows. `SUM` adds a subtotal for each distinct combination of BY values and a grand total. |
| [REPORT](https://support.sas.com/documentation/cdl/en/basess/58133/HTML/default/a001353244.htm) | `NOWD`, `NOWINDOWS`, `BY`, `COLUMN` or `COLUMNS`, `DEFINE`, `RBREAK AFTER / SUMMARIZE`, `MISSING`, `OUT=` and `NOPRINT` with `OUT=`. Analysis columns aggregate by GROUP and BY keys. Any DISPLAY or ORDER item produces detail rows. Character fields default to DISPLAY and numeric fields to ANALYSIS SUM. GROUP and ORDER accept DESCENDING. A quoted DEFINE heading is a display name or an output label. |
| [TABULATE](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a000146763.htm) | `CLASS`, `VAR`, `BY`, one `TABLE` or `TABLES`, `MISSING` and `OUT=`. Cross classes with `*`, or split two dimensions with a comma. Results use one row per observed class combination, including all declared classes. Use `table region,category;` for counts or `table region*category all,amount*sum;` for sums with a total. |

For PRINT, provide `--observation-order` to reproduce the original
observation numbers. Without an available order the compiler warns and
numbers observations by sorting the input values. This requires a global
window. With `NOOBS` or `ID`, rows within a group have no guaranteed order.

PRINT with SUM and REPORT with RBREAK include a `_BREAK_` field. An empty
string means a regular row, the final BY field name marks a PRINT
subtotal and `_RBREAK_` marks a grand total. REPORT also includes
`_BREAK_` in named outputs. RBREAK recomputes statistics over the
underlying records within each BY group. TABULATE uses columns such as
`amount_Sum`. Its `OUT=` and `ALL` results include `_TYPE_` (one bit per
class, all ones for groups and zeros for totals), `_PAGE_` and `_TABLE_`
(both 1).

Grouped statistics support SUM, N, NMISS, MEAN, MIN, MAX, STD, STDDEV and
VAR. STD and VAR use sample denominators. A bare N in TABULATE counts
rows. N on a variable counts nonmissing values. REPORT detail rows
support SUM, MEAN, MIN and MAX. Missing group keys are excluded from
REPORT and TABULATE unless `MISSING` is present. Derive explicit grouping
keys upstream when formats affect grouping.

## Charts

- [SGPLOT bars](https://support.sas.com/documentation/cdl/en/grstatproc/62603/HTML/default/vbar-stmt.htm)
  support `vbar category;` and `hbar category / response=amount stat=mean;`.
  The default is frequency without RESPONSE and sum with RESPONSE.
  GCHART uses `SUMVAR=` and `TYPE=` in place of RESPONSE and STAT.
  Numeric GCHART categories require `DISCRETE`. Missing categories are
  excluded unless the bar statement includes `MISSING`.
- SGPLOT and SGPANEL support numeric `scatter x=seq y=amount;` and
  `series x=seq y=amount;`. Points with missing coordinates are omitted.
  SERIES warns that points connect in ascending X order and rejects
  repeated X values within a panel.
- [Histograms](https://support.sas.com/documentation/cdl/en/grstatproc/65235/HTML/default/n0zkwgyzaqo9m3n1m4tltlbzn5xn.htm)
  omit missing values. Use `SCALE=COUNT`, `PERCENT` (default) or
  `PROPORTION`. Each panel uses the same left-closed bins starting at
  the overall minimum. Supply a positive `BINWIDTH=` for reproducibility.
  Otherwise a Sturges bin count includes the maximum in the last bin.
  The JSON x coordinate is the bin midpoint. Automatic bins may differ
  from SAS graphics defaults.
- SGPANEL requires `PANELBY` and returns one chart per observed nonmissing
  panel combination. Each procedure accepts one plot statement.
  Charts without usable inputs return no rows. Spark groups the bars
  and bins, then the driver renders at most 4,096 marks across at most
  128 panels. Larger requests fail explicitly. Aggregate or filter
  upstream to reduce chart size.

This subset preserves report values and plot data. It does not reproduce
ODS layouts, paginated listings, formatted display strings, interactivity
or graph styling. COMPUTE blocks, ACROSS columns, multiple plot layers,
PRINTTO stream redirection and TEMPLATE catalogs remain unsupported.

