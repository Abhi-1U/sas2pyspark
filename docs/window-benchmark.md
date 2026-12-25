# Standalone Spark window benchmarks

These measurements cover the original size-based automatic strategy.
See the [cardinality-aware ranking benchmark](rank-cardinality-benchmark.md)
for the subsequent comparison against that strategy.

The baseline compiler was copied from the working tree immediately before the
window changes. Compiling the claims example with that copy reproduced the
previous generated script byte for byte. The benchmark uses generated Python
for every variant. No SAS runtime package, Python UDF package delivery, or
external storage was needed.

## Synthetic workloads

The [benchmark harness](../tests/integration/spark_window_benchmark.py) uses
Spark 3.5.1 in local mode with four worker threads, a 4 GiB driver, eight
shuffle partitions and adaptive execution enabled. Input creation and module
loading are outside the timer. Each measurement starts before `run()` and
ends after Spark consumes the results, including range sampling, partition
totals, joins and cache cleanup. Each case has one warm-up per variant and
four timed runs in rotating order.

The input is a cached Spark range with eight partitions, a unique numeric
ID, an amount and a department. Every 31st amount is missing. In the main
test there are 4,096 possible nonmissing amounts. In the high-cardinality
case each nonmissing amount is unique. The counter orders by descending
amount and ascending ID. Ranking uses descending dense ranks or four
ascending groups with mean ties. The reuse case aggregates by department
and consumes the result in three separate actions. It replaces the three
writes with checksum actions to isolate computation from Delta I/O.

Every variant must match the baseline's row count, nonmissing count, sum
and checksum over the ID and computed value. Distributed variants must
also pass a physical-plan check for the absence of a single-partition
exchange in the result. Timing comparisons are local measurements.
Cluster scheduling, skew, memory and storage can change the tradeoff.

### Median seconds

| Input rows | Amount domain | Case | Before | Auto | Single | Optimized | Optimization | Time saved |
| --- | ---: | --- | ---: | ---: | ---: | ---: | --- | ---: |
| 3M | 4,096 | Sequence | 2.574 | 1.300 | 1.518 | 1.246 | Distributed | +51.6% |
| 3M | 4,096 | Dense rank | 1.123 | 0.590 | 1.116 | 0.569 | Distributed | +49.3% |
| 3M | 4,096 | Quartiles | 1.530 | 0.540 | 1.522 | 0.554 | Distributed | +63.8% |
| 3M | 4,096 | Three consumers | 0.671 | 0.634 | — | 0.361 | Persist | +46.3% |
| 1M | 4,096 | Sequence | 0.898 | 0.517 | 0.520 | 0.518 | Distributed | +42.3% |
| 1M | 4,096 | Dense rank | 0.411 | 0.422 | 0.415 | 0.330 | Distributed | +19.8% |
| 1M | 4,096 | Quartiles | 0.570 | 0.570 | 0.554 | 0.335 | Distributed | +41.3% |
| 1M | 4,096 | Three consumers | 0.460 | 0.457 | — | 0.271 | Persist | +41.2% |
| 1M | 1,000,000 | Dense rank | 0.387 | 0.387 | 0.381 | 1.045 | Distributed | -170.0% |
| 1M | 1,000,000 | Quartiles | 0.560 | 0.558 | 0.556 | 1.075 | Distributed | -91.9% |

[Timing samples](window-samples.csv) include warm-ups as round 0. The
percentage compares the indicated optimization to the original compiler.
It is the reduction in elapsed time, so a negative value is a slowdown.
The physical plans showed automatic selection using a single window at
one million rows and distributed windows at three million. The reuse
measurements compare opt-in persistence to the same three actions without
cache directives. Window strategy has no effect on that aggregation.

Equal values share a rank lookup entry. With many ties this shrinks the
ordered input substantially. With practically unique values the extra join
and offset calculation can make distributed ranking slower, particularly
when the original window fits comfortably on a single executor. Check both
the number of rows and the number of distinct values before forcing a mode.

## Claims job with real Delta writes

A separate Spark 3.5.1 run used two local worker threads, two shuffle
partitions and a temporary Delta warehouse. Each run wrote city rankings,
policy masters and claim details. The three variants ran in rotating order
after one warm-up each. Reads for validation were outside the timer.

| Variant | Median of three runs |
| --- | ---: |
| Original compiler | 4.731 s |
| Automatic windows | 4.853 s |
| Distributed windows with selective persistence | 4.743 s |

All 12 versions of each table matched on every field when read by their
logical keys. The tables had 3, 7 and 9 rows respectively. For such a
small job the Delta write overhead dominates. These times do not establish
a speedup. The tests used a local catalog and local files. They did not
measure a production MinIO deployment.

## Reproduction

Use the previous compiler checkout for `--baseline`, including its matching
`src`, `cli` and `sas_runtime` directories. Generate on a compiler host,
then copy the jobs directory and the benchmark harness to a clean PySpark
host. Run each workload with the same Spark settings.

```sh
bench=tests/integration/spark_window_benchmark.py
python3 "$bench" --generate /tmp/window-jobs --baseline /path/to/previous/compiler
export PYSPARK_SUBMIT_ARGS='--driver-memory 4g pyspark-shell'
python3 -I "$bench" --jobs /tmp/window-jobs --rows 3000000
python3 -I "$bench" --jobs /tmp/window-jobs --rows 1000000
python3 -I "$bench" --jobs /tmp/window-jobs --rows 1000000 --cardinality 1000000 --cases dense quartile
```

The independent standalone tests cover [row counters](../tests/integration/spark_global_counter.py),
[rank methods and missing values](../tests/integration/spark_global_rank.py)
and [cache ownership and cleanup](../tests/integration/spark_persist_reused.py).
The distributed tests include adaptive execution and exchange reuse disabled.
Use [the window strategy guide](../README.md#global-row-counters-and-ranking)
to choose a mode.
