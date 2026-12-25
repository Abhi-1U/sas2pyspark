# Standalone PySpark performance after native temporal optimizations

Native mode had a lower median time than SAS numeric mode on all 14 main
workloads and five individual expressions in this run. All
10,271,200 output rows per mode matched. The largest improvement came
from expanding independent DO loops directly. A loop producing 300,000 rows took **103 ms**
in native mode, down from **2,052 ms** in the earlier native run. The same
SAS program took **835 ms** in the current numeric run.

The other large gain was in retained increments. The compiler can now use
a single BY-group order for the first observation and running increments.
On 200,000 rows, the native median fell from 423 ms to 124 ms. The numeric
median was 386 ms.

## Main workloads

Times are medians in milliseconds. **Native change** compares the two
native runs. **vs. SAS** compares current native time with current numeric
time. In both columns a negative percentage means a reduction in time.
**Native faster** counts how often native mode finished first in eight
pairs of measurements.

| Workload | Output rows | Previous native | Current native | Native change | Current SAS | vs. SAS | Native faster |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Shifted quarter, two-month and eight-hour INTNX | 1,000,000 | 529.2 | 177.4 | -66.5% | 244.4 | -27.4% | 8/8 |
| Continuous INTCK on DATE and TIMESTAMP | 1,000,000 | 402.2 | 222.7 | -44.6% | 287.9 | -22.6% | 8/8 |
| Shifted semimonth INTNX and continuous ten-day INTCK | 500,000 | 190.9 | 197.6 | +3.5% | 322.2 | -38.7% | 8/8 |
| Custom weekday INTNX and continuous weekday INTCK | 500,000 | 150.9 | 88.8 | -41.2% | 145.8 | -39.1% | 8/8 |
| Shifted ISO year INTNX and retail 4-4-5 INTCK | 500,000 | 124.5 | 106.3 | -14.6% | 227.0 | -53.2% | 8/8 |
| Month INTNX and INTCK with per-row alignment and method | 50,000 | 256.9 | 222.6 | -13.4% | 788.0 | -71.8% | 8/8 |
| Lookup MERGE with date calculations | 400,000 | 151.6 | 141.5 | -6.7% | 153.0 | -7.5% | 6/8 |
| Repeated-key sequential MERGE with carry-forward | 120,000 | 304.6 | 307.1 | +0.8% | 331.2 | -7.3% | 7/8 |
| Grouped RETAIN, extrema, LAG and DIF | 200,000 | 269.4 | 195.9 | -27.3% | 242.5 | -19.2% | 8/8 |
| Retained day and half-second increments with BY resets | 200,000 | 423.0 | 123.6 | -70.8% | 386.2 | -68.0% | 8/8 |
| Dependent RETAIN chain | 1,200 | 163.9 | 164.4 | +0.3% | 427.9 | -61.6% | 8/8 |
| Three DO iterations with date, timestamp and month shifts | 300,000 | 2,051.7 | 102.8 | -95.0% | 835.3 | -87.7% | 8/8 |
| DO with a DATE index and YEAR | 300,000 | 857.5 | 113.9 | -86.7% | 362.8 | -68.6% | 8/8 |
| SQL UNION ALL and global PROC RANK | 200,000 | 217.9 | 216.5 | -0.6% | 241.2 | -10.2% | 8/8 |

## Individual interval expressions

| Workload | Output rows | Previous native | Current native | Native change | Current SAS | vs. SAS | Native faster |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| INTNX on DATE, `QTR2.3` middle | 1,000,000 | 141.0 | 124.5 | -11.7% | 174.5 | -28.7% | 8/8 |
| INTNX on TIMESTAMP, `DTMONTH2.2` same | 1,000,000 | 241.4 | 112.8 | -53.3% | 137.9 | -18.2% | 8/8 |
| INTNX on TIMESTAMP, `DTHOUR8.7` end | 1,000,000 | 263.0 | 94.3 | -64.1% | 98.1 | -3.9% | 3/8 |
| Continuous INTCK on DATE, `MONTH` | 1,000,000 | 115.6 | 111.9 | -3.2% | 130.4 | -14.2% | 8/8 |
| Continuous INTCK on TIMESTAMP, `DTMONTH2.2` | 1,000,000 | 286.8 | 155.3 | -45.8% | 190.7 | -18.6% | 8/8 |

The five individual expressions are components of the first two workloads.
Each measurement includes its own scan and checksum. Adding the individual
times would overstate the cost of the combined query.

The eight-hour boundary (`DTHOUR8.7`, END) improved from 263 ms to 94 ms
in native mode. The current numeric median was 98 ms, and native finished
sooner in only three of eight pairs. Treat the two modes as **roughly tied**
on that expression. The other four individual expressions finished sooner
in native mode on every pair.

The new loop results apply to independent iterations. The correctness
tests also exercise dependent loops, which keep their stateful execution.
A chain of dependent RETAIN assignments still replays the ordered prefix
at each observation. The 1,200-row timing for that case should not be
extrapolated to large tables.

All 19 numeric scripts were byte-for-byte identical to those in the earlier
run. Both MERGE cases, dependent RETAIN and UNION ALL with RANK also used
unchanged native scripts. Their between-run differences illustrate timing
variation. Neither MERGE input contained unmatched keys. Benchmark realistic
key distributions and production storage separately.

## What changed

| Area | When Spark uses the optimization | Behavior retained |
| --- | --- | --- |
| P0 timestamp arithmetic | In UTC, shifted clock buckets use whole Unix seconds and combine the shift and alignment in one expression. Calendar shifts apply the change in days to the original timestamp in microseconds. | Other session zones use local clock arithmetic. Invalid increments and overflowing timestamp shifts return null. |
| P0 DO loops | The compiler proves that a counted loop has independent iterations and a single final unconditional OUTPUT. Spark expands just the loop indices and projects the typed assignments. | Dependent loops and early exits keep the accumulator. Use `--spark-loop-strategy fold` to force it for a comparison. |
| P1 retained increments | When the BY order is known and FIRST.key seeds a calendar value from a matching field, a partitioned window reads the first observation and sums the increments. | Missing seeds remain missing for ordinary assignments. SAS sum statements keep their missing-as-zero behavior. Other reset predicates retain the general logic. |
| P1 continuous INTCK | In UTC, Spark compares the endpoint with an anniversary derived from the calendar date and original microseconds. | The local path compares wall-clock fields before resolving a time in a daylight-saving gap. |
| P2 weekdays | For consecutive workdays, arithmetic gives the day rank. SAME resolves partial-week shifts with one small lookup built when constructing the Spark plan. | Nonconsecutive workdays, signed shifts, pre-1960 dates and shorter destination weekends are covered by the tests. |

## How to read the measurements

The [benchmark](../tests/integration/spark_extended_temporal_benchmark.py)
uses the [same cases and commands](extended-temporal-benchmark.md#reproduce)
as the previous run. Both modes start with the same typed Parquet files and
must return equivalent DATE and TIMESTAMP fields. The numeric timing includes
lazy adapters for SAS days and seconds. Results will differ if a pipeline
already stores and consumes SAS numbers.

The two rounds ran on local PySpark 3.5.1 with two threads, a 2 GiB driver,
UTC, ANSI enabled, adaptive execution disabled and two shuffle partitions.
Each mode gets three warmups and eight timed actions with alternating order.
Each action scans the inputs and computes a checksum of every output column.
The timing excludes startup, compilation, fixture creation, DataFrame
construction, validation and Delta writes. The benchmark uses WORK tables.

The previous native results come from the [original measurements](extended-temporal-samples.csv).
Only the current native and numeric actions ran as interleaved pairs.
Small differences between separate runs may reflect JVM warmup, garbage
collection or system load. The [new paired measurements](optimized-temporal-samples.csv)
include row counts, execution order, milliseconds and checksums.

## Verification

Before timing, each pair must match on every output field and row multiplicity
after normalizing temporal types. Physical order is outside this comparison.
The reference for this check is the compiler's SAS numeric mode. The inputs
are synthetic and the tests do not require a SAS installation.

The [standalone integration tests](native-temporal-benchmark.md#standalone-regression-tests)
also cover ANSI on and off, missing values, backwards and empty loops, DST,
fractional timestamps, repeated MERGE keys, and writes to temporary Delta
tables. The isolated driver and workers ran without access to `sas_runtime`,
`mpmath` or `openpyxl`. The test runner blocked `addPyFile`.
