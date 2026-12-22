# SAS dataset versioner

This standalone Python script versions repeated writes and in-place rewrites
in WORK and permanent libraries. All inputs in a step use the most recent **completed** version,
including when a step has multiple outputs. The original file stays intact.

## Quick start

Use Python 3.10 or later. The script uses only the standard library. From
the directory containing `sas_versioner.py`, run

```sh
python3 sas_versioner.py orders.sas orders.versioned.sas --map orders.json --strict
```

To try the [included example](example/original.sas), run

```sh
python3 sas_versioner.py example/original.sas demo.sas --map demo.json --strict
```

The [rewritten file](example/versioned.sas) has this data flow.

| Step | Inputs | Output |
| --- | --- | --- |
| 1 | `LIB.ORDERS` | `WORK.ORDERS_step_1` |
| 2 | `WORK.ORDERS_step_1` | `WORK.ORDERS_step_2` |
| 3 | `WORK.ORDERS_step_2`, `LIB.PAYMENTS` | `WORK.ORDERS_step_3` |

A later `SET orders;` in this program reads `WORK.ORDERS_step_3`. If the
**first** step is already `DATA orders; SET orders; RUN;`, it reads the
pre-existing table and writes `WORK.ORDERS_step_1`. Supply the original
WORK input and schema to the compiler in that case.

## Permanent libraries

Run the [permanent library example](example/permanent.sas) with the same options.

```sh
python3 sas_versioner.py example/permanent.sas chain.sas --map chain.json --strict
```

The [rewritten program](example/permanent.versioned.sas) reads the original
`A.ORDERS` and writes `A.ORDERS_step_1`. The next step copies that version to
`B.ORDERS`. The final step reads `B.ORDERS` into `WORK.ORDERS`. The last two
destinations each have a single write from a different table, so they keep
their names. Only [A.ORDERS needs an input schema](example/permanent_inputs.csv).

**Permanent versions are separate tables.** The rewriter does not add a final
write back to `A.ORDERS`. If another job needs the new values, use the
[mapping](example/permanent.json) or publish the validated output separately.
Existing tables such as `B.ORDERS` and an earlier run's `A.ORDERS_step_1`
can be replaced when the generated job runs. Check the catalog before running.

Keep A and B in distinct Spark schemas. A shared `--spark-schema analytics`
would make both `A.ORDERS` and `B.ORDERS` refer to `analytics.orders`, so the
second step could overwrite the input. The versioner keys tables by libref
and member. It flags simple LIBNAME path aliases and changes for review.
Check any physical aliases introduced by macros, engines or runtime mappings.

## Options and review workflow

- Omit the destination to write `<stem>.versioned.sas`. Use `--force` to replace
  existing output files. The source, destination and map must be distinct.
- `--map FILE` writes a [JSON report](example/versions.json). `latest` gives
  the final name for each versioned table. `steps` lists affected statements
  with source lines, inputs and new versions. `warnings` lists review items.
- `--strict` stops before writing either file if a review warning occurs.
  Use it for batch conversion. Without it, check `REVIEW` messages on stderr
  and inspect the partial rewrite before compiling. This flag is independent
  of the compiler's Spark fidelity mode.
- `--work-only` restores the previous scope. Permanent destinations keep
  their names and repeated or in-place permanent writes get review warnings.
  Use `rewrite(source, work_only=True)` in Python.
- `--all-work` also versions single-write WORK tables. Run it on the original
  source once. It leaves one-off permanent outputs unchanged.
- `--encoding cp1252` overrides UTF-8 for SAS input and output. The JSON
  report always uses UTF-8.

You can also call the rewriter from Python.

```python
from sas_versioner import rewrite

converted, report = rewrite("data orders; set orders; run;")
assert report["latest"]["WORK.ORDERS"] == "WORK.ORDERS_step_1"
```

## Scope

- The tool follows static names in program order. It treats one-level names
  as WORK and matches case-insensitively. Members are limited to 32 characters.
  Long names get a shortened stem and a checksum. Numbering and collision
  checks are per library and member. For example, an existing `B.X_step_1`
  in the source leaves `A.X_step_1` available.
- It follows DATA destinations, SET, MERGE, UPDATE and named OUTPUT statements.
  It preserves dataset options, comments, quoted strings, inline data, BY
  clauses and assignment logic.
- It handles common PROC input and output options, including SORT without
  `OUT=` by adding a separate destination. It follows simple PROC SQL
  CREATE TABLE, LIKE, FROM and JOIN references, including subqueries.
- Expand macro-generated code and includes before running it where possible.
  Review dynamic names, dataset lists such as `orders:` or `a1-a5`, name
  literals, indirect reads, views, non-WORK default libraries, SQL mutations,
  PROC APPEND, DELETE and DATASETS. The scanner flags common cases and
  cannot validate arbitrary SAS, dynamic execution or every procedure option.
- Run once per complete, ordered program. Separate files, external jobs and
  quoted references do not inherit the bindings. Use `latest` to wire their
  inputs or explicitly publish the final version under the desired name.
  Check for existing tables outside the source when persisting versions.

## Compile and test in the sas2pyspark checkout

From the compiler root, run

```sh
lua cli/sas2pyspark -i sas_versioner/example/versioned.sas \
  -s sas_versioner/example/inputs.csv -t pyspark --spark-profile minio-delta \
  --spark-fidelity idiomatic --spark-lazy-work \
  --observation-order sas_versioner/example/order.csv -o orders_job.py

python3 -B -m unittest discover -s sas_versioner -v
```

For idiomatic jobs, `--spark-lazy-work` keeps the intermediate WORK tables as
DataFrames. After `work, queries = run(spark, inputs=inputs)`, use
`work["orders_step_3"]` for the final result. Persist the results that downstream
jobs need. Persistent WORK can create a separate Delta table for every version.

Versioning preserves the MERGE and its ordering requirements. The example's
order file describes **synthetic** sorted, unique inputs. For real data supply
verified sort keys, uniqueness and any required tiebreakers. Strict compilation
of this example still needs BY ordering information. The integration test
runs when Lua and the adjacent compiler are available.
