# Cardinality-aware PROC RANK

The [automatic window planner](../README.md#global-row-counters-and-ranking)
now estimates the size of each global rank lookup before choosing a strategy.
The previous automatic planner used input size alone. These measurements
compare the two versions on the same cached input. The baseline was a copy
of the working compiler taken immediately before the cardinality change.

## Median elapsed time

Each case ranks 3 million rows. The previous automatic mode picked distributed
ranking for every case. Spark's physical plans confirmed the choices below.

| Distinct amounts | Operation | Previous auto | New auto | Change in elapsed time | New strategy |
| ---: | --- | ---: | ---: | ---: | --- |
| 2,903,226 | Dense rank | 3.035 s | 1.403 s | −53.8% | Single |
| 2,903,226 | Quartiles | 2.949 s | 1.721 s | −41.6% | Single |
| 4,096 | Dense rank | 0.641 s | 0.817 s | +27.6% | Distributed |
| 4,096 | Quartiles | 0.584 s | 0.689 s | +18.1% | Distributed |

Every 31st amount was missing. In the nearly unique case all present
values were distinct. With repeated values a small lookup was still faster
than a single window, which took 1.196 s for dense rank and 1.527 s for
quartiles. The input had row and byte estimates but no distinct counts.
The timed runs include the extra aggregate to estimate cardinality. When
the Spark optimizer supplies usable column statistics, that aggregate is
unnecessary. The standalone integration test checks that path separately.

These results are specific to local Spark 3.5.1 with four worker threads,
a 4 GiB driver, eight shuffle partitions and adaptive execution enabled.
Each variant had one warm-up followed by four timed runs in rotating order.
The timer covered `run()` through the final checksum action. Counts,
nonmissing counts, sums and checksums over IDs and ranks matched in all
variants. There were no Delta writes in this ranking benchmark.
Cluster costs can differ, especially when a scan must recompute earlier
transformations or a single executor must spill to disk.

## Reproduction

Use the size-only compiler for `--baseline` and the current compiler to
generate the other three standalone variants. Run the jobs in a local
PySpark environment with the same settings.

```sh
bench=tests/integration/spark_window_benchmark.py
python3 "$bench" --generate /tmp/rank-jobs --baseline /path/to/size-only-compiler
export PYSPARK_SUBMIT_ARGS='--driver-memory 4g pyspark-shell'
for domain in 4096 3000000
do
    python3 -I "$bench" --jobs /tmp/rank-jobs --rows 3000000 --cardinality "$domain" --cases dense quartile
done
```

The [raw measurements](rank-cardinality-samples.csv) include the previous
auto mode as `baseline`, the new `auto`, and both explicit strategies. Round
zero is the warm-up. The [integration tests](../tests/integration/spark_global_rank.py)
also exercise different strategies in one DataFrame and compare exact ranks.
