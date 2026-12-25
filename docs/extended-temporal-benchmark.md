# Standalone PySpark performance before the native optimizations

These measurements preserve the earlier baseline. See the
[new results for the same 19 workloads](optimized-temporal-benchmark.md)
for the current compiler.

For a lakehouse with DATE and TIMESTAMP inputs, **the workload determines
which mode is faster**. Native mode cut median time by 68% for month
calculations with per-row options and by 49% for the ISO and retail calendar
pair. Both DO workloads took about 2.37 times as long in native mode.
For a loop-heavy job, benchmark the whole job before switching modes.

Across 19 pairs of generated standalone jobs, all 10,271,200 output rows
per mode matched after conversion of the SAS numeric results. Both modes
ran as generated PySpark jobs on the same local machine.

## Main workloads

Times are medians in milliseconds. Negative changes mean less time in
native mode. The last column counts pairs where native finished sooner.

| Workload | Input rows | Output rows | SAS ms | Native ms | Time change | Native faster |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shifted quarter, two-month and eight-hour INTNX | 1,000,000 | 1,000,000 | 238.7 | 529.2 | +121.7% | 0/8 |
| Continuous INTCK on DATE and TIMESTAMP | 1,000,000 | 1,000,000 | 266.6 | 402.2 | +50.9% | 0/8 |
| Shifted semimonth INTNX and continuous ten-day INTCK | 500,000 | 500,000 | 314.4 | 190.9 | -39.3% | 8/8 |
| Custom weekday INTNX and continuous weekday INTCK | 500,000 | 500,000 | 142.6 | 150.9 | +5.8% | 2/8 |
| Shifted ISO year INTNX and retail 4-4-5 INTCK | 500,000 | 500,000 | 242.2 | 124.5 | -48.6% | 8/8 |
| Month INTNX and INTCK with per-row alignment and method | 50,000 | 50,000 | 790.8 | 256.9 | -67.5% | 8/8 |
| Lookup MERGE with date calculations | 400,000 + 100,000 | 400,000 | 161.2 | 151.6 | -6.0% | 6/8 |
| Repeated-key sequential MERGE with carry-forward | 120,000 + 60,000 | 120,000 | 335.8 | 304.6 | -9.3% | 8/8 |
| Grouped RETAIN, extrema, LAG and DIF | 200,000 | 200,000 | 244.2 | 269.4 | +10.3% | 2/8 |
| Retained day and half-second increments with BY resets | 200,000 | 200,000 | 376.5 | 423.0 | +12.3% | 0/8 |
| Dependent RETAIN chain | 1,200 | 1,200 | 572.5 | 163.9 | -71.4% | 8/8 |
| Three DO iterations with date, timestamp and month shifts | 100,000 | 300,000 | 866.1 | 2051.7 | +136.9% | 0/8 |
| DO with a DATE index and YEAR | 100,000 | 300,000 | 362.0 | 857.5 | +136.9% | 0/8 |
| SQL UNION ALL and global PROC RANK | 100,000 | 200,000 | 236.8 | 217.9 | -8.0% | 8/8 |

## Individual interval expressions

| Workload | Input rows | Output rows | SAS ms | Native ms | Time change | Native faster |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| INTNX on DATE, `QTR2.3` middle | 1,000,000 | 1,000,000 | 168.5 | 141.0 | -16.3% | 8/8 |
| INTNX on TIMESTAMP, `DTMONTH2.2` same | 1,000,000 | 1,000,000 | 132.8 | 241.4 | +81.8% | 0/8 |
| INTNX on TIMESTAMP, `DTHOUR8.7` end | 1,000,000 | 1,000,000 | 84.6 | 263.0 | +210.8% | 0/8 |
| Continuous INTCK on DATE, `MONTH` | 1,000,000 | 1,000,000 | 144.7 | 115.6 | -20.1% | 7/8 |
| Continuous INTCK on TIMESTAMP, `DTMONTH2.2` | 1,000,000 | 1,000,000 | 180.7 | 286.8 | +58.7% | 0/8 |

The five tests above isolate the expressions in the first two workloads.
Each one has its own Parquet scan and checksum, so their times do not
add up to the combined time. All five use a million input rows.

```sas
mid     = intnx('qtr2.3', d, inc, 'middle');
renewal = intnx('dtmonth2.2', ts, inc, 'same');
cutoff  = intnx('dthour8.7', ts, inc, 'end');
months  = intck('month', d, e, 'continuous');
periods = intck('dtmonth2.2', ts, te, 'continuous');
```

## Interpreting the results

* **Timestamp intervals.** The shifted eight-hour end boundary showed the
  largest slowdown at 3.11× the numeric time. Native mode computes local
  clock boundaries and adds Spark intervals. The numeric plan can do the
  clock arithmetic on seconds.
  This benchmark uses UTC. Recheck results in your session time zone,
  especially around daylight saving changes.
* **Per-row options.** Only the numeric plan sent these calculations to a
  Python UDF. The native plan used built-in Spark expressions. Its 3.08×
  speedup applies to varying alignment and method with a literal interval
  name. The tests did not vary the interval name by row.
* **MERGE.** The lookup median fell by 6%, with overlapping timings
  across runs. For repeated keys native mode took 9% less time and finished
  sooner in all eight pairs. Different key skew, unmatched rows
  or a different join strategy could change those results.
* **RETAIN.** A chain of dependent assignments took 71% less time in native
  mode. Its native expression updates a struct directly while the numeric
  version nests array transformations. Both still replay each ordered prefix
  and do quadratic work as the sequence grows. The small 1,200-row test does
  not establish scalability. Watch for `SAS-RETAIN-FOLD`. Grouped windows
  and retained counters showed smaller slowdowns in native mode.
* **DO loops.** Both native plans carried typed state and accumulated
  snapshots for OUTPUT. The numeric plans used the simpler `do_rows`
  helper. Both native loops were slower in all eight pairs. This is a
  useful place to profile if the job expands rows in a loop.

## What the benchmark measures

The [harness](../tests/integration/spark_extended_temporal_benchmark.py)
compiles the same SAS source twice with `--standalone` and the same schema,
observation order and compiler flags. Only `--spark-temporal-mode` changes.
The input is Parquet with Spark DATE and TIMESTAMP fields. Both jobs have
to deliver the same typed result to the next consumer.

* The SAS numeric plan includes lazy input projections to days and seconds
  since 1960 and converts temporal WORK outputs back to DATE and TIMESTAMP.
  This includes the explicit timestamp adapters needed by the numeric jobs.
  Spark can prune unused columns. A workflow that already stores SAS numbers
  and keeps numeric results would have different costs.
* The native plan receives the typed fields directly. The harness checks
  the generated scripts for runtime package references and the Spark plans
  for Python UDFs. Only the numeric job with per-row options uses a Python UDF.
* Before timing, the harness checks output types and compares the full
  rows in both directions by grouping on every output field and comparing
  multiplicities. This check includes nulls and duplicates and ignores
  physical row order. The numeric plan serves as the reference.
* Each timed action reads Parquet and sums a hash of all output columns
  so Spark must evaluate the calculations. Every action must match the same
  checksum for that case. Timing starts just before `collect()` and includes
  execution planning for the new aggregate. It excludes compilation, session
  startup, fixture generation, DataFrame construction, validation and Delta
  I/O. The jobs produce temporary WORK tables only.

## Run conditions

PySpark 3.5.1 ran offline on `local[2]` with a 2 GiB driver, UTC, ANSI
enabled, adaptive execution disabled, two partitions written per input table and
two shuffle partitions. The driver and workers ran without access to
`sas_runtime`, `mpmath` or `openpyxl`. The test blocked `addPyFile`.
Spark DataFrames were uncached. Repeated reads can use the filesystem cache.

The synthetic inputs have no nulls. They include dates across leap years,
timestamps with a .125 second fraction, positive and negative spans, and
increments from −2 to +2. Every MERGE key matches. Lookup MERGE has four
left rows and one right row per key. Sequential MERGE has four left and
two right rows, so it must carry earlier values.
The grouped cases use 16 observations per group. Each DO loop emits three
rows per input. UNION ALL doubles the input before the two global ranks.

Each mode gets three warmup actions and eight measured actions per case.
The mode running first alternates on each pair. The reported change is
`100 × (native median / SAS median − 1)`. Small differences are sensitive
to local scheduling, JVM warmup and garbage collection. Use the
[raw paired timings](extended-temporal-samples.csv) to check variability.
Compare the modes within a row. Different workloads use different sizes
and numbers of output columns.

## Reproduce

From the compiler repository root with Lua and PySpark 3.5, run the main
suite and the individual expression tests in separate Spark sessions.

```bash
python3 tests/integration/spark_extended_temporal_benchmark.py --cases \
  shifted continuous submonth weekday iso_retail per_row lookup sequential \
  grouped cursors dependent loop date_index union_rank

python3 tests/integration/spark_extended_temporal_benchmark.py --cases \
  quarter_mid month_same hour_end count_date count_stamp
```

To run everything in one session, omit `--cases`. To compile and run on
separate hosts, use `--generate DIR` on the compiler host. Transfer that
directory and the benchmark script to the Spark host and use `--jobs DIR`.
The script prints a JSON record prefixed with `RESULT` for each workload.
