# Native temporal mode in standalone PySpark

See the [three-mode benchmark](ntz-temporal-benchmark.md) for the comparison
of SAS numeric, native TIMESTAMP and native TIMESTAMP_NTZ.

For shifted and continuous intervals, weekday and retail calendars,
MERGE, retained state, loops and ranking, see the
[optimized standalone benchmarks](optimized-temporal-benchmark.md)
and the [earlier baseline](extended-temporal-benchmark.md).

## Simple month shifts and counts

The benchmark generates two standalone jobs per case. They run the same
SAS program, which shifts a value by one month with `INTNX(...,'same')`
and counts month boundaries with `INTCK`. The second date case also applies
`where began >= '01JAN2020'd`. The timestamp case uses `DTMONTH`.

| Workload | Default median | Native median | Speedup |
| --- | ---: | ---: | ---: |
| DATE | 265.3 ms | 228.5 ms | 1.16× |
| DATE with filter | 121.9 ms | 111.2 ms | 1.10× |
| TIMESTAMP with UTC adapters on the default job | 434.4 ms | 345.0 ms | 1.26× |

These are local measurements on Spark 3.5.1 with two worker threads,
UTC, ANSI enabled, adaptive execution disabled and four million Parquet
rows in two partitions. Each plan had three warmups and eight timed actions
in alternating order. The timed action reads Parquet and sums a hash of all
five output columns, forcing Spark to evaluate the projections. The job's
Delta write is intercepted to exclude transaction and storage costs.
Session startup, generation, planning the DataFrame transformations and
the validation queries are outside the timed loop.

Both plans matched an independently calculated Spark result on every
output row. The filter retained 500,435 rows. Only the native filter
exposed the date lower bound in the Parquet reader's `PushedFilters`.
For timestamps the default job expects SAS seconds. The measurement
includes explicit UTC conversions on both sides of that job to produce
equivalent typed results. Those adapters are unnecessary in native mode.
Production times will depend on the time zone, storage layout, cluster,
and how much work uses the native calendar expressions.

## Standalone regression tests

The timings above cover the simple month workload. The additional tests
below check correctness of the extended plans and their generated code.

| Test | Coverage |
| --- | --- |
| `spark_native_intervals.py` | Basic intervals, temporal literals, timestamp precision and time zones |
| `spark_extended_intervals.py` | Compound, shifted, weekday, ISO and retail calendars, continuous counts, per-row options and clock changes |
| `spark_fast_weekday.py` | Contiguous and split work weeks, signed shifts and weekend clamping |
| `spark_native_merge.py` | Lookup, anti and sequential merges, repeated keys, missing values and carried updates |
| `spark_native_state.py` | Grouped and dependent retention, LAG, DIF, DO snapshots and typed loop indices |
| `spark_native_cursor.py` | BY resets, missing inputs, fractional seconds, overflow and DST |
| `spark_native_flow.py` | Parquet reads, DATA and SQL, multi-input SET, UNION ALL, RANK, MEANS and real Delta overwrites |
| `spark_native_ntz.py` | Timezone-free Parquet, numeric and string inputs, DST gaps and overlaps, Delta reads in another session zone |

## Reproduce

From the repository root, use a local Spark 3.5 environment with Lua
and Python available. Run the flow test with compatible Delta jars in a
disposable local catalog. The tests create and replace `temporal_flow_ltz.timeline`,
`temporal_flow_ntz.timeline` and `ntz_flow.timeline`.

```bash
python3 tests/integration/spark_native_intervals.py
python3 tests/integration/spark_extended_intervals.py
python3 tests/integration/spark_fast_weekday.py
python3 tests/integration/spark_native_merge.py
python3 tests/integration/spark_native_state.py
python3 tests/integration/spark_native_cursor.py
python3 tests/integration/spark_native_flow.py
python3 tests/integration/spark_native_ntz.py
python3 tests/integration/spark_temporal_benchmark.py
```

To separate compilation and execution, run each script with
`--generate DIR` on the compiler host. Transfer the resulting directory
and the test scripts to the Spark host. The scripts
accept `--jobs DIR` and expose `verify(spark, directory)` for an
existing Spark session. Standalone jobs require PySpark and any configured
storage connectors. They do not install or distribute a Python package.
