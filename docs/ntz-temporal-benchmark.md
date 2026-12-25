# Standalone PySpark performance with timezone-free timestamps

Choose [native TIMESTAMP_NTZ](../README.md#choosing-how-to-represent-sas-datetimes)
when the source records a local clock reading and has no known timezone.
The compiler keeps the SAS schema unchanged. A Spark TIMESTAMP that already
represents an instant needs an explicit decision about which session zone
to use when extracting the clock fields.

On **NTZ Parquet**, native NTZ took less time than SAS numeric in five
of seven tests and less time than native LTZ in two. Retained increments
took 136.9 ms with NTZ, 149.1 ms with LTZ and 414.8 ms with numeric.
For the shifted eight-hour end boundary, NTZ took 166.1 ms, LTZ took
107.1 ms and numeric took 113.0 ms. Use LTZ for known instants when
its session-zone behavior is appropriate.

On **existing TIMESTAMP Parquet**, converting clock fields at the boundaries
can be expensive. Continuous timestamp interval counting took 279.3 ms
with NTZ and 142.4 ms with LTZ. With NTZ Parquet, the respective times
were 196.4 ms and 172.8 ms. The storage layouts ran in separate sessions,
so compare modes within a row. These runs do not isolate conversion cost.

All 26 comparisons matched across 15,771,200 output rows per mode. The
tables show median milliseconds per action. Negative percentages mean
NTZ took less time than the indicated baseline. Delta persistence was
tested separately and is excluded from these timings.

## Existing TIMESTAMP Parquet

| Workload | Output rows | SAS numeric | Native LTZ | Native NTZ | NTZ vs. SAS | NTZ vs. LTZ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shifted quarter, two-month and eight-hour INTNX | 1,000,000 | 206.9 | 166.5 | 454.2 | +119.5% | +172.8% |
| Continuous INTCK on DATE and TIMESTAMP | 1,000,000 | 261.5 | 200.1 | 350.7 | +34.1% | +75.3% |
| Shifted semimonth INTNX and continuous ten-day INTCK | 500,000 | 301.4 | 177.0 | 177.9 | -41.0% | +0.5% |
| Custom weekday INTNX and continuous weekday INTCK | 500,000 | 145.2 | 85.1 | 85.4 | -41.2% | +0.3% |
| Shifted ISO year INTNX and retail 4-4-5 INTCK | 500,000 | 227.7 | 111.1 | 106.6 | -53.2% | -4.1% |
| Month INTNX and INTCK with per-row alignment and method | 50,000 | 787.1 | 220.6 | 220.3 | -72.0% | -0.1% |
| Lookup MERGE with date calculations | 400,000 | 147.7 | 142.2 | 178.1 | +20.6% | +25.3% |
| Repeated-key sequential MERGE with carry-forward | 120,000 | 476.2 | 310.0 | 336.0 | -29.4% | +8.4% |
| Grouped RETAIN, extrema, LAG and DIF | 200,000 | 239.8 | 186.3 | 296.8 | +23.8% | +59.4% |
| Retained day and half-second increments with BY resets | 200,000 | 374.8 | 122.4 | 143.8 | -61.6% | +17.5% |
| Dependent RETAIN chain | 1,200 | 438.2 | 168.7 | 168.3 | -61.6% | -0.3% |
| Three DO iterations with date, timestamp and month shifts | 300,000 | 829.2 | 101.1 | 124.1 | -85.0% | +22.7% |
| DO with a DATE index and YEAR | 300,000 | 341.5 | 107.7 | 107.7 | -68.5% | 0.0% |
| SQL UNION ALL and global PROC RANK | 200,000 | 236.3 | 218.4 | 236.7 | +0.2% | +8.4% |

## Individual expressions on TIMESTAMP Parquet

| Workload | Output rows | SAS numeric | Native LTZ | Native NTZ | NTZ vs. SAS | NTZ vs. LTZ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| INTNX on DATE, `QTR2.3` middle | 1,000,000 | 150.3 | 110.3 | 114.7 | -23.7% | +4.0% |
| INTNX on TIMESTAMP, `DTMONTH2.2` same | 1,000,000 | 126.2 | 95.5 | 229.0 | +81.4% | +139.7% |
| INTNX on TIMESTAMP, `DTHOUR8.7` end | 1,000,000 | 75.4 | 73.1 | 235.8 | +212.5% | +222.6% |
| Continuous INTCK on DATE, `MONTH` | 1,000,000 | 126.7 | 96.9 | 97.3 | -23.2% | +0.5% |
| Continuous INTCK on TIMESTAMP, `DTMONTH2.2` | 1,000,000 | 173.6 | 142.4 | 279.3 | +60.9% | +96.1% |

## Timezone-free Parquet inputs and outputs

| Workload | Output rows | SAS numeric | Native LTZ | Native NTZ | NTZ vs. SAS | NTZ vs. LTZ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shifted quarter, two-month and eight-hour INTNX | 1,000,000 | 284.4 | 250.7 | 346.9 | +22.0% | +38.4% |
| Continuous INTCK on DATE and TIMESTAMP | 1,000,000 | 300.8 | 244.0 | 267.9 | -10.9% | +9.8% |
| Retained day and half-second increments with BY resets | 200,000 | 414.8 | 149.1 | 136.9 | -67.0% | -8.2% |
| Three DO iterations with date, timestamp and month shifts | 300,000 | 857.8 | 120.3 | 113.4 | -86.8% | -5.8% |
| INTNX on TIMESTAMP, `DTMONTH2.2` same | 1,000,000 | 163.7 | 130.7 | 142.9 | -12.7% | +9.3% |
| INTNX on TIMESTAMP, `DTHOUR8.7` end | 1,000,000 | 113.0 | 107.1 | 166.1 | +47.0% | +55.0% |
| Continuous INTCK on TIMESTAMP, `DTMONTH2.2` | 1,000,000 | 204.4 | 172.8 | 196.4 | -3.9% | +13.7% |

## What the timings include

Each number is the median time in **milliseconds** over 12 measured actions
after three warmups. The six execution orders each occur twice. The
[raw samples](ntz-temporal-samples.csv)
include execution order, input and output counts, all three timings and the
checksum. `native` in the order columns means native LTZ.

The [harness](../tests/integration/spark_extended_temporal_benchmark.py)
compiles each SAS program three times with `--standalone` and the same
schema and observation order. The modes are `--spark-temporal-mode sas`,
`--spark-temporal-mode native` and `--spark-temporal-mode native --spark-timestamp-mode ntz`.
The programs run without access to `sas_runtime`, `mpmath` or `openpyxl`.

* All three jobs read the same typed files within a test. With TIMESTAMP
  Parquet the NTZ job converts the input to clock fields. The benchmark
  converts its temporal outputs back to TIMESTAMP for the consumer. With
  NTZ Parquet, the LTZ job instead adapts the inputs and the harness delivers
  NTZ results. The NTZ job can keep the original type throughout.
* The numeric job receives SAS days and seconds via lazy conversions and
  returns equivalent calendar fields through output projections. This
  represents a lake with typed dates and timestamps. A source that already
  stores SAS numbers has different costs.
* Each timed action scans Parquet and sums a hash of **all** result fields.
  Boundary conversions are part of the measured plan. Spark can prune
  unused columns. The timer excludes job generation, building the input
  DataFrames, validation and Delta writes. DataFrames are uncached but
  repeated scans can use the filesystem cache.
* These are local PySpark 3.5.1 measurements on two threads with a 2 GiB
  driver, two input partitions per table, two shuffle partitions, ANSI on
  and adaptive execution off. UTC makes the conversions comparable across
  jobs. It does not assign a source timezone to the SAS data.
  Measurements from different Spark sessions also reflect JIT warmup and
  system load. Small differences may be noise.

## Correctness checks

Before timing, the harness asserts the physical WORK types, including
`timestamp_ntz` for NTZ outputs. It then compares every normalized row and
its multiplicity across the three jobs. This checks the values and duplicates
against the compiler's numeric mode, without relying on output order. It
does not use a SAS installation. Every timed action must return a matching
checksum.

The [separate Delta test](../tests/integration/spark_native_ntz.py)
covers timezone-free Parquet, strings and SAS seconds, including nulls and
fractions before 1960. It writes from New York and UTC sessions and verifies
the Delta log, catalog types and values from Kolkata. The spring-gap reading
`2024-03-10 02:30:00.125` and fall overlap `2024-11-03 01:30:00.123456`
retain their original fields. A clock reading alone cannot distinguish two
occurrences of the same local time.

## Reproduce

Run the three commands separately in a local Lua and PySpark 3.5
environment from the repository root.

```bash
python3 tests/integration/spark_extended_temporal_benchmark.py --include-ntz --cases \
  shifted continuous submonth weekday iso_retail per_row lookup sequential \
  grouped cursors dependent loop date_index union_rank

python3 tests/integration/spark_extended_temporal_benchmark.py --include-ntz --cases \
  quarter_mid month_same hour_end count_date count_stamp

python3 tests/integration/spark_extended_temporal_benchmark.py --include-ntz --ntz-parquet --cases \
  shifted continuous cursors loop month_same hour_end count_stamp
```

For separate compiler and Spark hosts, generate all jobs once with
`--generate DIR --include-ntz`. Copy that directory and the benchmark script
to the Spark host and add `--jobs DIR` to each measured command.
