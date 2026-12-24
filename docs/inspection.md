# Validate a SAS migration with standalone PySpark

Use `PROC CONTENTS` to check column descriptors. Use `PROC COMPARE` to
check the rows of two versions of a table. Both compile to Spark SQL and
run in the generated Python file without a SAS runtime. Supply the schema
for each external input, including the reference table.

## PROC COMPARE

This example compares a trusted reference with a converted result. It
keeps both sides of every changed pair, the differences, and any rows
found in only one input.

```sas
proc compare base=reference compare=converted
    out=discrepancies outbase outcomp outdif outnoequal
    method=absolute criterion=0.005 noprint;
  id customer_id month;
  var amount region;
run;
```

With lazy WORK, use the result to stop a deployment when the comparison
finds a discrepancy.

```python
work, queries = run(spark, inputs={"reference": baseline, "converted": candidate})
differences = work["discrepancies"]
if differences.take(1):
    differences.orderBy("customer_id", "month", "_TYPE_").show(20, truncate=False)
    raise ValueError("Review customer-month differences before publishing")
```

Use the check before a separate publishing job. A check after a write
cannot undo that write. The default form with just `OUT=` stores differences
for matched pairs, including equal pairs. Include `OUTBASE OUTCOMP` when
validating completeness, since unmatched rows have no paired difference.
Without `OUT=`, the procedure returns a discrepancy DataFrame in `queries`.
Spark evaluates the check when the caller reads the result.

### Matching and comparison

- `ID` aligns observations by one or more keys. With `BY`, IDs must be
  unique within each group. Spark rejects duplicates at execution.
  Without ID, declare an observation sequence for each input with
  `--observation-order`. Rows then match by position within each group.
  Blank-padded character keys compare without trailing spaces.
- `VAR` selects fields from the base dataset. `WITH` supplies a parallel
  list of comparison names, for example `var amount; with net_amount;`.
  Omit COMPARE= to compare VAR and WITH within the base dataset. Without
  VAR the compiler compares shared fields excluding keys, and warns about
  unmatched names. Compare descriptors separately to catch schema drift.
- Numeric comparison defaults to exact equality. With `METHOD=ABSOLUTE`,
  `RELATIVE` or `PERCENT`, use a nonnegative `CRITERION=` (default
  0.00001). Relative comparison uses the average of the magnitudes with
  zero offset. A criterion alone selects this relative rule with a warning
  about differences near zero. Prefer an explicit method. Incompatible
  column types, nonzero relative offsets and negative criteria are
  unsupported.
- PROC COMPARE uses Spark windows to number observations. A comparison
  without BY can require a global ordering. Compare large datasets
  in suitable BY groups when possible.

### Reading the output

`_TYPE_` identifies the row. `_OBS_` is the input observation number
for BASE and COMPARE, or the matching pair number within a BY group for
DIF and PERCENT. Numbers follow the declared order or the BY and ID sort
order. Use explicit ordering when displaying Spark results.

| Option | `_TYPE_` | Values |
| --- | --- | --- |
| OUTBASE | BASE | Reference values |
| OUTCOMP | COMPARE | Comparison values under the reference column names |
| OUTDIF | DIF | Comparison minus reference, with an X at each changed character and a dot at each matching position |
| OUTPERCENT | PERCENT | Numeric differences as a percentage of the reference, or the same character mask as DIF |
| OUTALL | All four | Requests all four types |

`OUTNOEQUAL` excludes wholly equal observations. For a changed row, equal
numeric fields in DIF and PERCENT use Spark NULL for the SAS special missing
marker. Differences involving missing numbers and percentages with zero
denominators also use NULL. Inspect the BASE and COMPARE records to
distinguish them. The converter does not set SAS session `SYSINFO` or
produce printed SAS report sections.

[SAS COMPARE procedure](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a000146741.htm)
and [output dataset semantics](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a000146743.htm).

## PROC CONTENTS

```sas
proc contents data=work.converted varnum noprint
  out=columns(keep=name type length varnum label format nobs);
run;
```

The result has one row per variable. The converter uses the supplied SAS
schema or the descriptor inferred for an earlier output in the program.
Spark calculates NOBS from the actual dataset. This is a logical SAS
descriptor. Use a Spark schema inspection separately to check physical
storage types and nullability.

| Fields | Meaning |
| --- | --- |
| LIBNAME, MEMNAME, MEMTYPE | Source library, member and DATA member type |
| NAME, TYPE, LENGTH, VARNUM | Column name, numeric (1) or character (2), storage length and one-based position |
| LABEL, FORMAT, FORMATL, FORMATD | Label and available format name, width and decimal places |
| INFORMAT, INFORML, INFORMD | Available informat name, width and decimal places |
| NOBS, NVAR | Number of observations and variables |

The default display order is alphabetical. VARNUM requests descriptor
order. Without OUT=, SHORT returns just the names in a report DataFrame.
Library-wide inventories, indexes, engine metadata and file timestamps
are outside this subset. Both procedures accept KEEP, DROP and RENAME
on named input and output datasets. Apply row filters in a preceding step.

[SAS CONTENTS procedure](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a000085768.htm).

## Tests

Run these checks from the repository root on a host with Lua, LPeg,
Python and local PySpark.

```sh
LUA_PATH='./src/?.lua;./src/?/init.lua;;' busted tests/integration/inspection_hash_spec.lua
python3 -I tests/integration/spark_inspection_p2.py
python3 -I tests/integration/spark_hash_p2.py
```

The second Spark test includes a pipeline that checks lookup data,
retained balances, weighted summaries, frequency tables and the final
comparison. It also expects two execution errors for ambiguous keys.
