# sas2pyspark <img src="docs/assets/sas2pyspark-hex.png" align="right" width="160" alt="sas2pyspark hex sticker">

A Lua library for translating SAS DATA steps and procedures into SQL or a PySpark function. The public entry point is `require('sas2pyspark')`. A successful compilation returns ordered SQL statements and, for the PySpark target, Python source. Diagnostics carry original SAS byte spans.

[Step-by-step guide with a runnable local and Docker example](docs/getting-started.md)

For input data, the standalone [sas2parquet CLI and Python library](sas2parquet/README.md) converts SAS7BDAT files, CSVs and pandas DataFrames to chunked Parquet locally or on MinIO.

For independent validation, [sas_reconciler](sas_reconciler/README.md) compares a local SAS file with a Trino table using DuckDB. It reports keyed row counts, numeric sums and character frequencies in Excel without requiring Parquet access.

## Install and run

The compiler requires Lua 5.3 or 5.4 and LPeg 1.0 or later. Generating
[`--standalone` jobs](#standalone-pyspark-jobs) also requires Python 3.9 or
later on the compiler host. From the unpacked package directory, install with
LuaRocks.

```sh
luarocks make
```

The Lua API and both CLIs support compilation without LuaFileSystem. Use
`--output -` to write to standard output, for example

```sh
lua cli/sas2pyspark -i examples/getting_started/orders.sas \
  -s examples/getting_started/inputs.csv -t pyspark --spark-profile generic -o -
```

Install LuaFileSystem 1.7 or later with `luarocks install luafilesystem` if
the CLI should write files directly. This includes DATALINES CSV files and
the raw SQL file produced by `sas2sql --sql-optimizer sqlglot`, even when
the main output goes to standard output.

Run `./cli/sas2pyspark --help` from the source tree to see the CLI options. The
Python distribution is also named `sas2pyspark`. Generated jobs import the
runtime through `sas_runtime` by default. Use [`--standalone`](#standalone-pyspark-jobs)
to deploy one Python file without installing the runtime on the cluster.

To use the source tree directly, set the module path before starting Lua.

```sh
export LUA_PATH='./src/?.lua;./src/?/init.lua;;'
lua
```

```lua
local sas2pyspark = require('sas2pyspark')
local result = sas2pyspark.transpile([[
  data adjusted;
    set invoices;
    net = amount - discount;
    doubled = net * 2;
    net = net + 1;
    keep id net doubled;
  run;
]], {
  dialect = 'postgres',
  schema_provider = {
    ['work.invoices'] = {
      {name='id', type='numeric'},
      {name='amount', type='numeric'},
      {name='discount', type='numeric'},
    },
  },
})

if result.ok then
  for _, statement in ipairs(result.sql.statements) do
    print(statement.sql)
  end
else
  for _, d in ipairs(result.diagnostics) do
    local where = d.span and ('line %d, column %d'):format(d.span.start_line, d.span.start_col) or 'compiler'
    print(where, d.code, d.message)
  end
end
```

For an invoice with amount 10 and discount 3, the output has net 8 and doubled 14. Each assignment reads the variable version available at that point in the SAS step.

## Core language subset

| Area | Public compiler behavior |
| --- | --- |
| DATA input and output | One new output table and either one unconditional SET input or a single implicit observation. Earlier outputs supply their schemas to later steps in the same program. |
| Assignments | Numeric literals, parentheses, unary signs, addition, subtraction, multiplication and division. Zero divisors produce missing values. PostgreSQL and Spark also map overflowing binary arithmetic to ordinary missing. Spark DATA steps also convert between different character widths. |
| Filters | WHERE resolves input columns before DATA-step execution. Subsetting IF sees earlier assignments. Numeric comparisons involving SAS missing values use the explicit collapse policy. |
| Projection | KEEP or DROP with explicit variable names. The output retains PDV column order. SAS name literals are decoded and SQL identifiers are quoted per dialect. |
| DATA-step functions | Row-wise SUM and MEAN with numeric arguments and the collapse policy. A sum statement such as `total + amount;` needs retained state and receives a diagnostic. |
| PROC SORT | An explicitly named input and a new `OUT=` table with ordinary BY keys. Input and output KEEP, DROP, and RENAME projections are supported. |
| PROC SQL | Single-table SELECT and CREATE TABLE AS SELECT with named columns, aliases or `*`. The compiler expands the wildcard from the source schema. |
| Dialects | PostgreSQL (`postgres` or `postgresql`), SQL Server (`sqlserver`), Oracle (`oracle`) and Snowflake (`snowflake`). SQL Server materializes with SELECT INTO. |

The parser recognizes more syntax than the portable compiler can translate.
The Spark section covers the supported ordered DATA-step operations.

`PROC SORT` handles numeric BY keys on all targets and character BY keys on Spark.
The generated query orders by the requested keys with SAS ordinary missing
ordering. A consuming SQL query should use its own ORDER BY for row order.
Spark supports stable deduplication when the input observation order is declared.

## Spark SQL and PySpark 3.5

### PySpark procedure coverage

These are the supported data-processing forms. Unsupported options can
still produce a diagnostic even when the procedure itself is supported.

| Procedure | Supported scope |
| --- | --- |
| SQL | SELECT and CREATE TABLE AS SELECT, including supported joins, summaries and set operations. Delta and generic PySpark also support the [table changes](#table-changes) below. |
| SORT | BY ordering, deduplication and duplicate outputs. Review order warnings when the SAS sequence is unavailable. |
| MEANS and SUMMARY | [Weighted summaries and percentiles](docs/summary-enhancements.md), CLASS and BY groups, WAYS, TYPES, reports and named outputs. |
| FREQ | [Multiple and multiway tables](docs/freq-enhancements.md), BY, WEIGHT, cumulative and expected counts and Pearson chi-square. |
| CONTENTS | [Column descriptors](docs/inspection.md#proc-contents), position, storage widths, labels, formats and observation count. |
| COMPARE | [Row comparisons](docs/inspection.md#proc-compare) by ID or verified position, VAR/WITH pairs, tolerances and differences. |
| PRINT, REPORT, TABULATE | [Detail, grouping and totals](docs/reporting.md), including supported named REPORT and TABULATE outputs. |
| SGPLOT, SGPANEL, GCHART | [Charts](docs/reporting.md#charts) as SVG and JSON rows, with one plot statement per procedure. |
| UNIVARIATE, CORR, STDIZE, STANDARD | [Descriptive statistics](docs/statistics.md), Pearson correlation and standardization. |
| SURVEYSELECT, SURVEYMEANS, TTEST, NPAR1WAY, ANOVA | [Simple random sampling, means and tests](docs/statistics.md) for supported designs. |
| REG, GLM, GENMOD, LOGISTIC, MIXED, SCORE | [Regression and scoring](docs/models.md) with main effects, including binary and multinomial logits and a random intercept. |
| PHREG, LIFETEST, CLUSTER, PRINCOMP | [Survival and multivariate analysis](docs/models.md#survival-and-multivariate-analysis), including Breslow ties, Kaplan–Meier, Ward and PCA. |
| TIMESERIES, EXPAND, ESM, ARIMA | [Calendar aggregation, rolling transforms and forecasting](docs/forecast.md), including exponential smoothing and ARIMA(p,d,0). |
| RANK | Numeric rankings, GROUPS, PERCENT, FRACTION, NPLUS1 and supported tie policies. |
| TRANSPOSE | One ID with declared output domain, explicit compatible VAR columns and optional BY grouping. |
| FORMAT | Supported VALUE and INVALUE mappings used by the compiler. |
| EXPORT | DBMS=CSV and DBMS=XLSX with explicit DATA= and a quoted OUTFILE=. See [file exports](#file-exports). |
| APPEND | BASE= and DATA=, optional FORCE and automatic BASE creation in Delta or generic PySpark. |
| DELETE | DATA= followed by explicit dataset names. |
| DATASETS | LIBRARY= or LIB=, DELETE and CHANGE member lists, KILL for lazy WORK. |

A DATA step DELETE discards the current observation. It never removes a table.
PROC IMPORT, PRINTTO and TEMPLATE remain unsupported.

The reporting, statistics, model and time-series procedures above require
`--target pyspark` with Python or [interactive notebook](#interactive-jupyter-notebooks)
output. Use `--standalone` to inline the
selected implementations and their dependencies. A report adds a DataFrame
to `queries`. A named output goes through the usual table writer or lazy WORK
instead. For lazy WORK, use `work, queries = run(spark, inputs=inputs)`.
Otherwise use `queries = run(spark)`. See the linked guides for supported
options, memory limits and numerical differences.

Pass `dialect = 'spark'` or `dialect = 'pyspark'` to the same Lua API.
Both targets expose `result.sql.statements` for `SparkSession.sql(statement)`.
Execute each entry separately in order. The PySpark target additionally exposes
`result.sql.python`, which defines a callable `run(spark)`. Two-level SAS dataset names are rendered as Spark
namespace and table names in the active catalog. For example, `work.orders`
resolves to `work`.`orders`. Load the source `.sas7bdat` data into Spark tables
and pass their ordered SAS column metadata through `schema_provider`.

```sh
lua cli/sas2pyspark --input program.sas --schema inputs.csv --target pyspark --output generated.py
```

The CLI defaults PySpark jobs to the `minio-hive` profile. Pentaho can invoke the
generated file directly. Hive and Delta sessions inherit the deployment's
Hadoop S3A credential provider. Configure authentication in the production
environment before running the job. Generated jobs and the runtime leave
credential discovery and validation to S3A. The local Compose stack uses
its AWS environment provider.

Set the partition columns for **each output table**
using the names after lowercase normalization. For example, for a program
that writes only `curated.daily_region_sales`:

```sh
export SAS2SQL_PARTITIONS='{"curated.daily_region_sales":["order_date"]}'
spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 generated.py
```

The job configures Spark 3.5.1 with Hadoop AWS 3.3.4 and AWS SDK bundle
1.12.262, uses path-style S3A at `http://minio:9000`, and registers external
Hive Parquet tables at `s3a://warehouse/<database>/<table>` through
`thrift://hive-metastore:9083`. Unqualified names use Spark's current database
(initially `default`). Trino's Hive connector and Pentaho via Trino JDBC can
then query the registered tables. Spark writes timestamps in microseconds
and the standalone job uses UTC. The compiler retains SAS numeric dates and
times as described in the output manifest.

The writer checks the catalog location, storage format, schema and ordered
partition keys before inserting in catalog column order. Supply complete
contents for each partition represented in the input. An empty result leaves
existing partitions in place. Hive requires at least one data column in
addition to the partition columns. Each partition should have a single writer
at a time. Plain Parquet on S3A has no transaction spanning a partition
replacement or multiple output tables. The profile reports a compilation error for
PROC APPEND because its SAS semantics would duplicate rows on replay.

For Lua embedding, pass `spark_profile='minio-hive'` to generate the same
job. Call its `run` with an existing MinIO/Hive SparkSession and an optional
partition mapping:

```python
from generated import run

queries = run(spark, partitions={"curated.daily_region_sales": ["order_date"]})
```

The Lua API defaults to its existing embedded runner, available from the CLI
with `--spark-profile generic`. Explicit Iceberg, output-policy and persistent
staging options retain their existing generic behavior.

The function writes output tables and returns an ordered list of lazy query
DataFrames. Standalone PROC SQL SELECT and supported DATA _NULL_ PUT statements
produce entries. A program that only writes tables or captures macro variables
returns `[]`. A statement failure stops the function. Tables already written
remain visible to the caller.

Idiomatic mode uses PySpark Columns for supported DATA step expressions,
including character `COALESCE`, validated calendar intervals in `INTCK` and `INTNX`, and
`PUT(INTNX('year',amount,1),date9.)`. Omitted alignment defaults to BEGINNING.
DATALINES, aligned SET inputs, conditional output splits, numeric counted DO
loops and supported windows can run as native DataFrame transformations.
Simple index expansion uses `SAS.do_sequence`. Numeric state folds use
`SAS.do_rows` for a final OUTPUT per iteration or `SAS.do_final` for the
post-loop state. Use the matching `sas_runtime` package with generated jobs.
For conditional OUTPUT following FIRST./LAST., LAG or running totals, the
compiler computes windows before filtering the destination rows. Repeated
OUTPUT statements on one assignment chain expand the selected snapshots in
statement order for each observation. Each snapshot uses the values available
at its OUTPUT statement. Spark does not guarantee global row order on read.

The shared expression renderer uses the same runtime helpers in DATA steps
and PROC SQL. Literal SCAN and COUNTW delimiters, INDEX, common FIND forms,
byte-position searches and calendar intervals can use native Spark expressions.
In idiomatic mode, `PROPCASE`, `TRANSLATE`, their K variants, `REPEAT`,
`VERIFY`, `INDEXC` and common `INDEXW`, `FINDW`, `FINDC`, scalar `COUNT`
and `COUNTC` calls build Spark Columns. Byte searches count UTF-8 bytes.
Word searches with start offsets, backward searches or quoted-word rules
can still use Python. A literal `PRXPARSE` handle is validated on the driver.
Common literal `PRXMATCH` and `PRXCHANGE` patterns use Spark matching,
including first-match and replace-all substitutions. Keep patterns portable
between Java and Python. More complex patterns can require scalar evaluation.

Calendar Column builders cover `YYQ`, `DATEJUL`, `JULDATE`, `JULDATE7`, `WEEK`,
`NWKDOM`, `DATDIF`, literal-basis `YRDIF` and common named holidays. Dynamic
holiday names and Easter use the scalar calendar implementation.

Counted DO loops use the same function checks as the warning generator.
For example, `PROPCASE`, `COUNTC`, simple `FINDW`, `WEEK` and literal
`PRXMATCH` can run inside a Spark fold. Spark cannot evaluate a Python UDF
inside a higher-order lambda. For eligible deterministic calls such as
`gamma(amount)`, the compiler computes a temporary column before the loop
when the arguments are constant or unchanged input columns. If the call
needs Python and reads the index or a changing value, such as `gamma(i)`,
the compiler reports `SPARK-DO-UDF`. A macro supplying a literal interval
is a driver parameter, while an interval read from a column can require Python.

Raw digest keys stay binary through PROC FREQ, PROC SORT and positional
UNION operations. Grouped expressions that reuse a BY key name receive a
private aggregate name until the final projection restores the output alias.

Generated `# WARNING SAS-UDF-001` comments identify functions that may use
Python in a step. These comments are static hints. Check the resulting
DataFrame with `df.explain("formatted")` for `BatchEvalPython` or
`ArrowEvalPython` when reviewing performance. Deploy the matching
`sas_runtime` package with generated jobs.

Dynamic interval names, complex word modifiers, regex handles and other
specialized functions can use Python kernels. A generated DataFrame call
alone does not guarantee a JVM-only execution plan. Other plans can still use
SQL expressions or Spark SQL.

A final list PUT such as `data _null_; set orders; put 'order' id; run;`
returns one `line` column in the query list. The caller can display the
DataFrame or write it to a log. `SAS-PUT-001` flags the display and order
assumptions. This form separates trimmed items with spaces and uses BEST12.
for numeric variables. It does not implement arbitrary SAS log formatting.

Use `--output-format sql` to export SQL explicitly from either Spark target.

### Table changes

Use `--target pyspark --spark-profile minio-delta --spark-lazy-work` for
temporary WORK DataFrames and permanent Delta tables. Run the generated
Python job. The SQL statement list alone cannot execute these operations.
The MinIO/Hive partition replacement profile rejects these changes.

```sas
proc append base=work.orders data=mart.today; run;
proc datasets library=work nolist;
  change orders=staged;
  delete obsolete;
quit;
proc sql;
  alter table staged add reviewed num;
  update staged set reviewed=1 where amount > 100;
  delete from staged where id is missing;
  insert into mart.history (id, amount) select id, amount from staged;
  drop table staged;
quit;
```

- PROC DELETE DATA= and SQL DROP TABLE accept explicit names. PROC DATASETS
  accepts DELETE and CHANGE old=new within one library, including multiple
  RUN groups. KILL clears only the current job's lazy WORK members. Permanent
  library KILL, name ranges, wildcards and views are outside this subset.
  With lazy WORK disabled, one-level names resolve in Spark's current database.
  Review catalog names before running destructive statements.
- APPEND infers a new BASE descriptor from DATA when no BASE metadata exists.
  Supply ordered metadata for existing tables. BASE determines column order,
  types and widths. FORCE drops extra DATA columns, clips or pads character
  values at the BASE byte width and substitutes SAS missing values for type
  conflicts. Review the generated warnings before running the job.
- INSERT INTO accepts optional target columns with VALUES or SELECT, plus a
  single SET assignment list. Missing target fields receive SAS missing values.
  UPDATE SET and DELETE FROM support optional WHERE predicates using the
  compiler's SQL expression rules. Omitting WHERE affects **every row**.
  Use a preceding DATA step or SELECT for unsupported subqueries.
- ALTER TABLE supports ADD of numeric and CHAR(n) fields, MODIFY of character
  widths, DROP of columns and RENAME old=new. Supply updated SAS metadata
  to subsequent jobs. Spark strings do not encode SAS byte widths. Persistent
  DROP and RENAME of columns require [Delta column mapping](https://docs.delta.io/delta-column-mapping/).
  The compiler leaves table protocol upgrades to the operator. Constraint,
  index and format changes are unsupported.
- Permanent UPDATE, DELETE FROM and character-width changes require Delta.
  APPEND and INSERT use the run ID described below for persistent Delta
  writes. Other mutations can have different effects on retry, particularly
  arithmetic updates. Each catalog operation commits separately. A multi-step
  job has no automatic rollback. Use a single writer per target.
- Lazy WORK snapshots a catalog input if a later step drops, renames or
  changes that table. Supply the catalog name in `inputs` for a table that
  the job mutates. For distributed runs, configure a shared location with
  `spark.sparkContext.setCheckpointDir(...)` before calling `run`. In local
  mode, Spark can use an eager local checkpoint when no directory is set.

### File exports

Run the generated Python job to export a dataset. The SQL statement list
omits file writes. Each OUTFILE names a single file on the Spark driver
or an object in MinIO using the session's S3A configuration.

```sas
proc export data=work.orders outfile="s3a://reports/monthly/orders.csv" dbms=csv replace;
  putnames=yes;
run;

proc export data=work.orders outfile="s3a://reports/monthly/orders.xlsx" dbms=xlsx replace;
  sheet="Orders";
run;
```

- Both formats write column names by default. Use LABEL on the PROC line
  for available column labels or PUTNAMES=NO to omit the header.
- CSV uses UTF-8, commas and standard CSV quoting. A statement such as
  `delimiter="|";` selects another single character. REPLACE allows
  overwriting the file. CSV preserves literal text, including formula prefixes.
- XLSX defaults to "Sheet1". You can add a new sheet to an existing workbook.
  REPLACE permits replacing the named sheet while retaining the others.
  Use ordinary data workbooks. Advanced Excel features may not survive
  rewriting with openpyxl. Standalone jobs skip XLSX exports and warn at
  compilation and on the driver. CSV exports still run.
- Local paths and file:/// URIs refer to the driver. Use one writer per
  destination. The driver streams Spark partitions and stages the file
  on disk. Updating an existing workbook loads it into memory. Excel allows
  1,048,576 rows including headers, 16,384 columns and 32,767 characters
  per cell. Keep large datasets in Delta and export report-sized extracts.

### Local Docker lakehouse

The [Docker Compose stack](docker/lakehouse/compose.yaml) runs Spark 3.5.1
with Delta Lake 3.2.0, MinIO, Hive Metastore, PostgreSQL for metastore
persistence, Trino 474, JupyterLab and Airflow 3.3.2. Its named volumes and loopback ports are separate
from other Compose projects.

```sh
docker compose -f docker/lakehouse/compose.yaml build
docker compose -f docker/lakehouse/compose.yaml up -d --wait --wait-timeout 180
bash docker/lakehouse/smoke-test.sh
```

For [standalone jobs](#standalone-pyspark-jobs), recompile the script on the
host after editing the runtime. For jobs using the installed package,
refresh an idle Spark service and verify
its installed files. Recreating the container discards its temporary files.
The two checks below compare Python source hashes and open the Hive catalog
and S3A warehouse without creating tables. Compose sets
`SAS_RUNTIME_BUNDLED_JARS=1` because the image includes the S3A connectors.

```sh
docker compose -f docker/lakehouse/compose.yaml build spark
docker compose -f docker/lakehouse/compose.yaml up -d --no-deps spark
bash docker/lakehouse/check-runtime.sh
docker compose -f docker/lakehouse/compose.yaml exec -T spark python /workspace/docker/lakehouse/check-hive.py
```

| Local endpoint | Purpose |
| --- | --- |
| http://127.0.0.1:18081 | Airflow scheduler and DAG runs |
| http://127.0.0.1:18888/lab | JupyterLab |
| http://127.0.0.1:14040/jobs/ | Spark UI for the first active notebook Spark context |
| http://127.0.0.1:18080 | Trino SQL and web UI, with a catalog named `delta` |
| http://127.0.0.1:19000 | MinIO S3 API |
| http://127.0.0.1:19001 | MinIO console |

The default MinIO user is `lakehouse` and the local development password is
`local-lakehouse-dev`. Set `LAKEHOUSE_MINIO_USER` and
`LAKEHOUSE_MINIO_PASSWORD` before startup to override them. Port overrides
are `LAKEHOUSE_TRINO_PORT`, `LAKEHOUSE_S3_PORT`, and
`LAKEHOUSE_CONSOLE_PORT`.

**Run a generated example in JupyterLab**

The Jupyter service extends the Spark image with JupyterLab, ipykernel,
pandas, PyArrow, pyreadstat, boto3 and the Trino client. It uses the same
Hive metastore and MinIO warehouse as the batch service. If the stack is
already running, add just the notebook service with
`docker compose -f docker/lakehouse/compose.yaml up -d --build --no-deps --wait jupyter`.

Open [Sales orders](http://127.0.0.1:18888/lab/tree/Sales%20orders.ipynb).
For the login prompt, copy the value after `?token=` from the following
command. The server generates a fresh token each time it starts.

```sh
docker compose -f docker/lakehouse/compose.yaml exec jupyter jupyter server list
```

Choose **Run → Run All Cells**. The [notebook](notebooks/Sales%20orders.ipynb)
checks MinIO and Trino connectivity, builds a 25-column input and runs
[the generated sales job](examples/native_inputs/lazy.py). It directs the
result to a temporary DataFrame so reruns leave permanent tables untouched.
Expect two orders totaling 1,090.00. Notebook edits persist in `notebooks/`.

Open the [Spark UI](http://127.0.0.1:14040/jobs/) after starting Spark.
The **SQL / DataFrame** tab shows the query plans. Only the first driver
on container port 4040 is published. Calling `spark.stop()` or shutting down
that kernel closes its UI. Set `LAKEHOUSE_JUPYTER_PORT` and
`LAKEHOUSE_SPARK_UI_PORT` before startup to change the host ports.

**Orchestrate the sales example with Airflow**

The local stack runs Airflow standalone with a persistent SQLite database,
logs and generated credentials in the `airflow-data` volume. The scheduler
reads DAGs from [dags/](dags/). Tasks use the Spark image's Python and a
separate local Spark driver. The notebook kernel can stay open.

To add Airflow to an already running stack, run the first command below.
Use the second command to retrieve the password for user `admin`.

```sh
docker compose -f docker/lakehouse/compose.yaml up -d --build --no-deps --wait airflow
docker compose -f docker/lakehouse/compose.yaml exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Open [Airflow](http://127.0.0.1:18081), select **DAGs → sales_orders**,
unpause it if necessary and choose **Trigger**. The [DAG](dags/sales_orders.py)
runs only on demand. First, `check_warehouse` checks the MinIO warehouse
bucket and reads the Hive catalog. Then `verify_sales` runs the generated
sales example using [check_lazy.py](examples/native_inputs/check_lazy.py).
Its temporary Delta warehouse is removed after the run. Look for the two
`PASS` messages in the task log. Set `LAKEHOUSE_AIRFLOW_PORT` before
startup to override the default host port.

The smoke test compiles a SAS job, writes its Delta tables to MinIO through
Spark, then checks the results in Trino. To query that sample or open a
PySpark shell with the same catalog settings, run:

```sh
docker compose -f docker/lakehouse/compose.yaml exec trino trino --execute \
  'SELECT * FROM delta.lakehouse_smoke.totals'
docker compose -f docker/lakehouse/compose.yaml exec spark pyspark
```

Use `docker compose -f docker/lakehouse/compose.yaml down` to stop the
stack and retain its MinIO and PostgreSQL data.

### Standalone PySpark jobs

Use `--standalone` to run a converted program without installing
`sas_runtime` or rebuilding the Spark image. The compiler copies only the
runtime functions the job uses and the helpers, imports and constants they
depend on into the generated Python file. This includes functions called
indirectly through Spark SQL.

Compile from the full checkout, including `sas_runtime/`. In addition to Lua
and LPeg, the compiler host needs `python3` on `PATH` (Python 3.9 or later
for `ast.unparse`). This step uses only the Python standard library.
To generate a Delta job and submit it to a Spark installation with Delta
configured, run the following commands from the repository root.

```sh
lua cli/sas2pyspark -i examples/getting_started/orders.sas \
  -s examples/getting_started/inputs.csv -t pyspark \
  --spark-profile minio-delta --spark-fidelity idiomatic \
  --standalone -o orders_job.py
spark-submit orders_job.py
```

The example reads `orders` from Spark's current database and writes `scored`.
Supply the input table and review the output name before submitting.
For an existing session, import `run` from the generated file and call
`run(spark)` as usual. The Lua API option is `standalone=true` with
`dialect='pyspark'`. Both fidelity modes, all three profiles and lazy WORK
support it. SQL and manifest output do not.

#### Check a job before publishing

Add `--fail-on-incomplete` to a PySpark Python conversion to reject
unimplemented macro calls, ignored OPTIONS or LIBNAME settings, skipped
XLSX exports, math substitutions, collapsed special missing values and
lossy APPEND FORCE or SET width conversions. The CLI prints the source
diagnostics and `PY-INCOMPLETE`, exits with status 1 and leaves any previous
output file untouched. Check the exit status before submitting the script.

```sh
lua cli/sas2pyspark -i examples/getting_started/orders.sas \
  -s examples/getting_started/inputs.csv -t pyspark \
  --spark-profile minio-delta --spark-fidelity idiomatic \
  --standalone --fail-on-incomplete -o orders_job.py
```

The default still generates Python with warnings. Search its header for
`PY-INCOMPLETE`. The Lua `transpile` API returns the relevant diagnostic
codes in `result.metadata.incomplete_codes` and marks an affected SQL bundle
as non-authoritative. Use `fail_on_incomplete=true` to suppress that bundle.
Ordering and performance advisories and runtime uniqueness checks remain
separate. Review those diagnostics even if this check passes.

To permit just the two optional package fallbacks while keeping the other
checks enabled, use the following flags together.

```sh
--standalone --fail-on-incomplete --allow-incomplete mpmath,openpyxl
```

You can also specify only `mpmath` or only `openpyxl`. Calls requiring
`mpmath` still return numeric NULL and XLSX exports requiring `openpyxl`
are still skipped. Both emit warnings. The generated script keeps its
`PY-INCOMPLETE` warning header. If the job also ignores a SAS setting,
for example, conversion still fails and the error lists the remaining
blocking diagnostics. Omitting `--allow-incomplete` keeps all checks enabled
when using `--fail-on-incomplete`.

The Lua equivalents are `standalone=true`, `fail_on_incomplete=true` and
`allow_incomplete={'mpmath','openpyxl'}`. The full list of incomplete
diagnostics remains in `result.metadata.incomplete_codes`. When the check
blocks generation, `result.metadata.blocking_codes` lists the reasons.
Allowed incomplete output remains marked `authoritative=false`.

#### Standalone runtime behavior

* Deploy just the generated `.py` file. Regenerate it after changing a
  helper. DATALINES stay inline unless you explicitly request CSV files.
* Spark sends Python UDFs to workers through its usual serialization.
  The job never imports `sas_runtime`, creates a temporary runtime package
  or ZIP, or calls `SparkContext.addPyFile`.
* The cluster still supplies Spark, PySpark and the relevant Delta and
  storage connector JARs. Delta UPDATE and DELETE can use the JVM API
  directly when the Python `delta` package is absent.
* **Review any `SEM-STANDALONE-MPMATH` warnings before publishing results.**
  Standalone jobs omit `mpmath`. Calls to `AIRY`, `BETA`, `DAIRY`, `DIGAMMA`,
  `LBETA` and `TRIGAMMA` return a numeric NULL even if `mpmath` is installed.
  The compiler identifies the call site and the driver warns at run time.
  Use the installed runtime with `mpmath` when you need those values.
* **`SEM-STANDALONE-OPENPYXL`** identifies a skipped `PROC EXPORT DBMS=XLSX`
  by SAS line. The compiler and driver both warn. The step reads no data
  and leaves any existing workbook untouched, even with `REPLACE`. CSV
  exports and later steps continue. To produce a workbook, compile without
  `--standalone` and provide the installed runtime with `openpyxl`.

To test in an isolated PySpark environment, run
`env -u PYTHONPATH python -I tests/integration/spark_standalone.py`.
The [integration test](tests/integration/spark_standalone.py) checks that
the job omits unused functions and runs on the driver and workers without
`sas_runtime` or `addPyFile`. It also verifies skipped Excel exports and CSV
output. Use `--delta` to exercise Delta writes as well.

Run the standalone DATA step, SQL and macro checks from the repository
root on a host with Lua, LPeg, LuaFileSystem, Python and local PySpark. The
tests compile SAS fixtures and check the resulting Spark rows. The DATA
step tests cover both strict and idiomatic fidelity.

```sh
for suite in data_controls end_arrays sql_membership standalone_macros \
  sequential_p2 hash_p2 summary_p2 freq_p2 inspection_p2; do
  env -u PYTHONPATH python3 -I "tests/integration/spark_${suite}.py" || exit 1
done
```

For the generic Spark regression suite, generate the jobs from the checkout
and run them from a temporary directory so local workers cannot import the
checkout. Use a Python environment with PySpark available and no installed
`sas_runtime`.

```sh
suite="$PWD/tests/integration/spark_review_edges.py"
work=$(mktemp -d)
python3 "$suite" --generate "$work/jobs" --standalone
(cd "$work" && env -u PYTHONPATH python3 -I "$suite" --jobs "$work/jobs")
```

### PySpark 3.5.1 with Delta Lake on MinIO

Select the opt-in Delta profile to generate a job that imports the companion
Python package. The Lua API equivalent is
`dialect='pyspark', spark_profile='minio-delta'`.

```sh
python -m pip install '.[delta]'
lua cli/sas2pyspark --input program.sas --target pyspark \
  --spark-profile minio-delta --output generated.py
spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 generated.py
```

Both deployment modes accept these driver environment variables.

| Setting | Use |
| --- | --- |
| `SAS_RUNTIME_WAREHOUSE` | Spark warehouse URI, for example `s3a://warehouse/delta`. |
| `SAS_RUNTIME_METASTORE_URI` | Thrift URI of the Hive metastore used for persistent catalog registration. |
| `MINIO_ENDPOINT` | Spark-reachable MinIO S3 endpoint. The session enables S3 path-style access. |
| `SAS_RUNTIME_TIMEZONE` | Spark session time zone, defaulting to UTC. |
| `SAS2SQL_PARTITIONS` | Optional JSON object of physical `schema.table` names to ordered partition columns. |

You can also call `run(spark, partitions=...)` with an already configured
Delta SparkSession. The Python profile executes SELECTs and publishes their
outputs through `SasSession.write`. Generated output replaces the entire
target table, including when the result is empty. The writer checks the
existing Delta schema and any declared partition layout. Each commit covers
one table. Use a single writer per target with this profile. PROC APPEND creates
a missing Delta BASE or appends to an existing one. For persistent APPEND or INSERT,
pass `append_run_id` to the generated `run` function or use
`--append-run-id` when executing the generated Python file. Use a unique ID
for each new logical run and reuse that ID with the same inputs and job on
retry. Each append step uses a separate Delta transaction identifier.
When SQL INSERT and a replacement share a physical Delta target, the
replacement also has a transaction identifier. This lets a retry resume
after the replacement or skip both writes after a successful batch. Keep
the PROC APPEND BASE table outside the job's replacement outputs. With lazy WORK,
appending to a fixed WORK member uses a DataFrame union and needs no run ID.

For a DATA step with one output such as `data work.test; set work.test;`,
`--spark-lazy-work` reads the previous DataFrame and returns a new
`work["test"]`. The same rule applies to a single-output MERGE that reads
its destination and to `CREATE TABLE work.test AS SELECT ... FROM work.test`.
These replacements require fixed WORK names. The input table stays unchanged.
With persistent `--spark-profile minio-delta`, use a single SET input and
a fixed, fully qualified WORK name on both sides. This replaces the existing
Delta table and allows new columns at the end. Existing names, types and
order must match. Use a separate destination for other changes or storage
profiles.

On Trino 474, configure a catalog with `connector.name=delta_lake`,
`hive.metastore.uri`, `fs.native-s3.enabled=true`, and the S3 endpoint,
region, path-style access, and credentials for that catalog. The Trino endpoint
must be reachable from Trino. Shared Hive metastore registration and reading
existing Delta tables are covered by the [Trino 474 Delta connector
documentation](https://raw.githubusercontent.com/trinodb/trino/474/docs/src/main/sphinx/connector/delta-lake.md)
and [Trino 474 S3 configuration](https://raw.githubusercontent.com/trinodb/trino/474/docs/src/main/sphinx/object-storage/file-system-s3.md).

The runtime is also callable directly from PySpark.

```python
from pyspark.sql import functions as F
from sas_runtime import SasSession, functions as S

sas = SasSession(spark)
sas.libname("raw", "insurance")
policies = sas.read("raw.policies")
rated = policies.withColumn("premium", S.round(F.col("unrounded_premium"), 0.05))
rated = rated.withColumn("renewal", S.intnx("year", F.col("inception"), 1, "same"))
sas.write(rated, "insurance.rated_policies")
```

The initial Python function coverage includes numeric and rounding functions,
row-wise missing handling and statistics, character and word operations,
SAS numeric date/time functions, and date/datetime versions of DAY, WEEK,
MONTH, QTR, SEMIYEAR, and YEAR intervals. The interval implementation supports
multipliers, shifts, alignments, and discrete or continuous counts for these
families. Character modifiers have an ASCII subset. Ordinary numeric missing
uses Spark NULL. The Lua Spark SQL path still supplies the existing broader
interval and format support, including PUT and INPUT. Functions in this release
have Spark regression coverage for selected cases. SAS parity remains unverified.

Run the Delta regression with the Delta JAR on Spark's classpath.

```sh
PYTHONPATH=. SPARK_LOCAL_IP=127.0.0.1 spark-submit --master 'local[2]' \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  --conf spark.sql.shuffle.partitions=2 \
  --conf spark.databricks.delta.snapshotPartitions=2 \
  tests/integration/spark_delta_runtime.py
```

To run the same test on MinIO, add the matching S3A JARs and set
`SAS_RUNTIME_TEST_MINIO_ROOT` to a test bucket or prefix. The test creates
and removes its own unique subdirectory. Use an isolated Spark catalog for this
test.

### Hashes and row checksums

The Python runtime, DATA steps and PROC SQL support the following digest
functions on Spark. A digest is a Spark `BINARY` value. To persist a printable
uppercase string, use `PUT` with the corresponding character format.

| SAS | Python Column builder | Bytes | Full display format |
| --- | --- | ---: | --- |
| MD5 | `S.md5` | 16 | `$HEX32.` |
| SHA1 | `S.sha1` | 20 | `$HEX40.` |
| SHA224 | `S.sha224` | 28 | `$HEX56.` |
| SHA256 | `S.sha256` | 32 | `$HEX64.` |
| SHA384 | `S.sha384` | 48 | `$HEX96.` |
| SHA512 | `S.sha512` | 64 | `$HEX128.` |

For a SAS program that builds the message using `CATX`, preserve its column
order, delimiter and numeric conversion rules.

```sas
data checked;
  set orders;
  checksum = put(sha256(catx('|', customer_id, region, product_code)), $hex64.);
run;
```

```python
from pyspark.sql import functions as F
from sas_runtime import functions as S

message = S.catx("|", F.col("customer_id"), F.col("region"), F.col("product_code"))
checked = orders.withColumn("checksum", S.sha256_hex(message))
# Equivalent two-step expression
digest = S.sha256(message)
printable = S.put(digest, "$HEX64.")
```

- The runtime hashes UTF-8 text or binary data exactly as supplied, including
  trailing spaces. A null message gives a null digest. The compiler uses
  `S.fixed_bytes(value, width)` for SAS fixed-width source fields, padding
  with spaces, including for missing character fields. Specify identical
  encodings and field widths for cross-system comparisons.
- `S.hex(value, width)` and `S.put(value, "$HEXw.")` convert bytes to hex.
  The width counts output digits, with truncation or blank padding. Omitting
  the width in the runtime returns all digits. A SAS FORMAT declaration
  alone leaves the underlying digest binary.
- `S.hexw(number, width)` and `S.put(number, "HEXw.")` handle numeric values.
  Widths 1 through 15 truncate towards zero and retain the low hexadecimal
  digits of the Spark long. The default is 8. Width 16 uses the IEEE 754
  bits of a double via Spark SQL `java_method`. Numeric nulls remain null.
  The Python `S.put` helper currently handles these two hex format families.
  The compiler also supports the other formats described below.

Run `PYTHONPATH=. python3 tests/integration/spark_checksums.py` to compare
against Python's `hashlib` and `struct`. For a separate Spark environment,
compile with `--generate DIR` and then run with `--jobs DIR` there.

### Keeping missing fields in row checksums

For reconciliation, `S.row_checksum` keeps the given field order and returns
an uppercase SHA-256 digest. Inspect the exact message with `S.catx` and
the keyword argument `missing="<NULL>"`. Ordinary `S.catx` and unmodified
SAS CATX expressions keep their original behavior.

```python
from pyspark.sql import functions as F
from sas_runtime import functions as S

fields = [F.col("code"), F.col("city"), S.put(F.col("amount"), "HEX16.")]
checked = orders.withColumn("checksum", S.row_checksum(*fields))
message = S.catx("|", *fields, missing="<NULL>")
# S.sha256_hex(message) produces the same checksum.
```

The defaults are `delimiter="|"` and `missing="<NULL>"`. Both can be changed
using literal strings. Missing-aware CATX trims surrounding ASCII spaces
and uses one marker per null, empty string, all-space string or floating
NaN. It quotes literal markers and fields containing the delimiter, double
quotes or line breaks. Embedded double quotes are doubled.

| Ordered fields | Message before hashing |
| --- | --- |
| `"A", None, "B"` | `A\|<NULL>\|B` |
| `"A", "B", None` | `A\|B\|<NULL>` |
| `"A", "<NULL>", "B"` | `A\|"<NULL>"\|B` |
| `"A\|B", "C"` | `"A\|B"\|C` |

Unformatted numbers follow the runtime's CATX conversion (unpadded
BEST12. approximation). For exact finite SAS doubles, the example explicitly uses `HEX16.`
on both sides. It assumes ordinary numeric missing values arrive as Spark
nulls. Use the [matching SAS example](examples/row_checksum.sas) with the
[sample schema](examples/row_checksum_schema.csv) for the same escaping,
field widths and missing markers. Existing checksums created by skipping
missing fields must be recomputed on both sides before comparing.

### Choosing PySpark fidelity

`--spark-fidelity strict` is the default. It preserves the existing code
generator and profile defaults. Select `idiomatic` to generate native Spark
Columns for supported DATA steps, PROC SQL and PROC SORT. Install the current
runtime with `python3 -m pip install .` on the Spark environment or compile
with [`--standalone`](#standalone-pyspark-jobs).

In idiomatic mode, the transpiler accepts `QUIT;`, `RUN;` and `QUIT; RUN;`
at the end of PROC SQL. It treats a standalone `RUN;` as the end of the
SQL step, so start a new PROC SQL for any subsequent SQL statements.
Strict mode continues to require `QUIT;`.

```sh
lua cli/sas2pyspark --input program.sas --schema inputs.csv --target pyspark \
  --spark-profile minio-delta --spark-fidelity idiomatic --output generated.py
```

The Lua equivalent is `{dialect='pyspark', spark_profile='minio-delta',
spark_fidelity='idiomatic'}`. Use the option names below with underscores
instead of hyphens for Lua. The existing Lua `strict` boolean controls SAS
diagnostics independently. Fidelity options apply to PySpark Python jobs.
Idiomatic emission uses clean formatting and rejects explicit `raw` style.

| Option | Strict default | Idiomatic default | Effect |
| --- | --- | --- | --- |
| `--spark-rounding` | `strict` | `idiomatic` | Use SAS fuzzing or Spark half-up rounding for powers of ten from 1e-15 to 1e15. |
| `--spark-arithmetic` | `strict` | `idiomatic` | Strict keeps DATA-step sum statements in observation order. Idiomatic allows distributed SUM in eligible BY summaries. Both guard nonfinite binary results. |
| `--spark-write-order` | `preserve` | `skip` | Omit eligible final PROC SORT and PROC SQL write sorts. Keep survivor selection, window ordering and ordered result queries. |

For example, `--spark-fidelity idiomatic --spark-rounding strict` keeps SAS
ROUND for monetary calculations. These overrides are per construct across
the job. Decimal ties near a rounding boundary can differ. Both modes use
`SAS.finite` for addition, subtraction, multiplication and division, including
intermediate results. Overflow becomes NULL before a missing-value test or
another calculation can use it. Driver parameters are checked
at runtime so overrides such as `--sas-unit 0.03` use SAS rounding for an
arbitrary multiple. Column-valued units and retained rounded folds keep
their SAS helpers.

The compiler walks typed variable versions before generating Python. It
removes unused assignments, propagates copies, shares repeated expressions,
and folds recognized IF/ELSE chains into `F.when` ladders. Compatible outputs
share a persisted projection with cleanup in `finally`. MERGE uses null-safe
joins and checks undeclared lookup uniqueness. Other
shapes can use the existing DataFrame and Spark SQL paths. SQL fallbacks
retain their stricter expression semantics. See the [SHOP examples](examples/shop_idiomatic/README.md).

In idiomatic DATA steps, conditions such as
`UPCASE(status) NOT IN ("CANCELLED","FAILED")` use `SAS.upcase`,
`SAS.trimn` and PySpark `.isin()` with negation. Character comparisons
ignore trailing blanks and treat null as blank. A preceding
`FORMAT checkout_flag $100.;` gives a new character flag room for both
IF/ELSE results. The generated code pads the selected value once.
If a later IF/ELSE replaces the flag on every row before anything reads
it, the compiler can omit the earlier assignment.

Idiomatic DATA steps and PROC SQL can combine `INPUT` and `PUT` in
`F.when(...).when(...).otherwise(...)` chains. The first matching condition
wins. A DATA step without a final ELSE keeps the column's previous value
on unmatched rows. A SQL CASE inside ELSE continues the chain, while a
CASE inside THEN remains nested. The compiler keeps separate expressions
when other statements need intermediate results.

#### Use one schema for permanent tables

Pass `--spark-schema analytics` (Lua option `spark_schema='analytics'`) to
map every permanent SAS library to the same Spark schema. Without this
option the compiler keeps the original library names.

| SAS table | Spark name with this option |
| --- | --- |
| `sales.orders`, `finance.orders` | `analytics.orders` |
| `reports.totals` | `analytics.totals` |
| `work.orders`, `temp.orders`, `orders` | `work.orders` |

Use both options below to keep temporary tables local and store only
permanent tables in the catalog.

```sh
lua cli/sas2pyspark -i program.sas -s schema.csv -t pyspark \
  --spark-schema analytics --spark-lazy-work -o job.py
```

With this combination, `run(spark)` reads permanent inputs directly from
`analytics`. Explicit input and output mappings still take precedence.
Supply external WORK inputs through `inputs`. Without `--spark-lazy-work`,
the selected profile reads and writes temporary tables in the `work` schema.

Schema, observation order, transpose domain and verification files can use
the original or mapped library names. When two LIBNAME statements assign the
same quoted directory to different librefs, identical metadata entries for
the same mapped table are accepted. For example, `libname s "/path/s";`
and `libname store "/path/s";` can supply both `s.orders` and `store.orders`.
The compiler resolves double-quoted paths using the macro values in scope
when each LIBNAME executes. For example, `%let root=/path;` followed by
`libname s "&root./s";` resolves to the same directory as `libname store "/path/s";`.
Macro parameters and supported compile-time functions work here too.
Single-quoted paths are literal. Undefined variables and runtime values
from SELECT INTO cannot establish an alias. Paths are compared as text,
preserving case and ignoring trailing slashes. Conflicting
descriptors, unrelated paths and unresolved aliases still require one
definition per mapped table. Metadata callbacks receive mapped names. The compiler
checks for conflicting definitions and repeated destinations after mapping.
Configure partition layouts by the physical Spark name. With retained
macros, the library is fixed at compile time and member substitutions
can still be runtime parameters.

#### Keep WORK datasets lazy

Use `--spark-lazy-work` (Lua option `spark_lazy_work=true`) to compose DATA
steps and PROC SQL as DataFrames. This opts into idiomatic PySpark with the
Delta writer. Install the current runtime from this checkout in your Spark
environment or use `--standalone`. The input schema CSV still describes the
logical SAS tables.

```sh
python3 -m pip install .
lua cli/sas2pyspark -i examples/native_inputs/lazy.sas \
  -s examples/native_inputs/inputs.csv -t pyspark --spark-lazy-work \
  --spark-native-inputs --retain-macros -o job.py
```

With an existing Delta-enabled Spark session, pass each external input as a
DataFrame or a catalog table name. The example assumes that `customers_df`
has columns `id` (DOUBLE) and `col` (STRING).

```python
from job import run

work, queries = run(
    spark,
    inputs={"orders": "landing.raw_orders", "work.customers": customers_df},
    outputs={"reports.sales": "analytics.sales_daily"},
)
```

Inside the [generated Python](examples/native_inputs/lazy.py) each step
references the preceding DataFrame by name. For example, the pricing step
starts with `df_orders` and assigns `df_priced = df_orders.withColumn(...)`.
The join uses `df_priced` and `df_customers` to build `df_enriched`. Spark SQL
receives `df_enriched` directly as a DataFrame argument. The output dictionary
is assembled only for callers at the end of the job.

By default, `run()` contains the sequence of DataFrame transformations in
source order. Runtime helpers and callbacks for operations such as loops
can still be functions. Use `--spark-step-functions` with clean Delta output
to extract eligible transformations into separately testable functions.
For lazy WORK this applies to pipelines of at least four steps without
shared runtime captures or macro stubs.

When PROC SQL builds a grouped summary with `CALCULATED`, idiomatic output
uses the requested metric names in `.agg()` where possible. Independent ratios
and other derived fields can be added together with `.withColumns()`. Hidden
sort fields, name collisions and dependencies between metrics may require
additional projections.

For a standalone job, supply JSON mappings of logical names to catalog names.

```sh
spark-submit job.py \
  --inputs '{"orders":"landing.raw_orders","customers":"reference.clients"}' \
  --outputs '{"reports.sales":"analytics.sales_daily"}'
```

- Input keys are case-insensitive. `orders` and `WORK.ORDERS` are equivalent.
  An unmapped external input raises an error unless it is a permanent table
  with `--spark-schema`. DataFrame inputs are used directly.
- One-level and WORK outputs stay local to each invocation. `--outputs`
  rejects these names. The return value is a dictionary of WORK results
  keyed by lowercase member name and a list of query DataFrames in SAS order.
- Permanent outputs use the existing Delta create-or-replace policy. Unmapped
  destinations keep their SAS names. Use one- or two-part physical table
  names in the active catalog. Configure partition layouts by physical name.
- A permanent write, an explicit action, a scalar SELECT INTO or a required
  validation can trigger a Spark job. Reused lazy plans may be recomputed.
  WORK results disappear when the job ends unless you explicitly save them.
- The flag selects the Delta backend even with the generic profile. It does
  not support Hive, Iceberg or strict fidelity. Without the flag the existing
  storage and return behavior stays unchanged.

See the [generated job](examples/native_inputs/lazy.py) and
[Docker validation](examples/native_inputs/check_lazy.py).

#### Reuse expensive DataFrames across writes

Add `--spark-persist-reused` to `--spark-lazy-work` to cache expensive
intermediate results that feed multiple Delta writes. The compiler tracks
each version of a table separately. It considers joins, grouped queries,
sorts, ranks, loops and stateful operations. Multiple references within
one write or returning a WORK result alone do not trigger persistence.

The generated `run()` releases its own caches on success and on exceptions.
An existing cache owned by the caller stays in place. A later action on
a returned WORK frame may recompute its lineage. Leave the option off when
memory is tight or when the extra writes share little work.

#### Save selected results to Delta

Name the permanent copies in SAS. For example, the following two steps
leave the inputs in WORK and write two managed tables when compiled with
`--spark-lazy-work --spark-schema analytics`.

```sas
libname results "/data/analytics";
data results.master;
  set work.master;
run;
data results.txn_full;
  set work.txn_full;
run;
```

Both `run(spark)` and the generated command write `analytics.master` and
`analytics.txn_full`. To redirect the first table, pass
`--outputs '{"results.master":"review.master"}'` to the generated job.
The other permanent table still uses its default destination. Rerunning
replaces each compatible Delta table in a separate transaction. An existing
table with a different column type requires an explicit schema migration or
a new destination.

With `--spark-lazy-work`, a single-output DATA step can also update a
permanent table that a previous single-output DATA step built in this job.
Use fixed table names and either one SET input or a MERGE. For example,

```sas
data results.detail;
  set work.claims;
run;
data results.detail;
  set results.detail;
  paid = coalesce(claim_amt, 0);
run;
proc sort data=results.detail;
  by descending paid claim_id;
run;
data results.detail;
  set results.detail;
  seq_no + 1;
run;
```

Steps read the preceding DataFrame. Only the final version, including
`paid` and `seq_no`, is written to Delta. A rerun checks that final schema
against the existing table. A schema CSV or an in-place sort of an external
table alone cannot authorize its replacement. Use a distinct destination
when reading an external table for the first time.

By default, lazy WORK jobs keep dates as numeric SAS days since 1960-01-01 in WORK.
At permanent Delta writes, the compiler converts known SAS calendar fields to
Spark `DATE`. It uses type, format, informat and expression metadata.
Numeric durations, times and datetimes retain their numeric units. Declare
dates with a format such as `format start_date date9.;` if the source only
provides untyped numbers.

SAS calculations retain their character widths. Returned WORK DataFrames
and permanent writes trim trailing spaces, preserve leading spaces and map
all-blank strings to null. Compile with `--spark-work-format sas` to inspect
the original WORK padding. This option leaves the permanent output unchanged.

#### Versioned Delta outputs and separate approval

Use `--table-revision-generator` to submit all final permanent outputs together
for review. This opt-in flag implies lazy WORK and requires non-standalone
PySpark Python or notebook output with the Delta runtime. It leaves the
source SAS and logical schema unchanged. Without it, the normal write policy
and two-value return signature stay in effect.

```bash
lua cli/sas2pyspark --target pyspark --table-revision-generator \
  --input sales.sas --schema sales.csv --output sales.py

spark-submit sales.py --reporting-period 202601
spark-submit sales.py --reporting-period 202601 --run-type correction \
  --reason "Updated product mapping"
spark-submit sales.py --reporting-period 202601 --environment test --run-type feature-test
spark-submit sales.py --reporting-period 202602
```

Use a shared persistent metastore and warehouse for separate jobs, approvers
and readers. Configure the same Delta extensions, dependencies and storage
credentials for each session. The default runtime can use
`SAS_RUNTIME_METASTORE_URI` and `SAS_RUNTIME_WAREHOUSE`. A local Spark
in-memory catalog cannot persist table registrations across applications.

The generated job takes a reporting period as a six-digit `YYYYMM` string.
This labels the release. It does not filter or change the SAS calculations.
The pipeline defaults to the normalized SAS filename. Set `--pipeline`
explicitly to distinguish same-named programs or to keep an identity across
renames. Use a stable identifier containing letters, digits and underscores,
starting with a letter or underscore. The runtime lowercases it. The Lua API
accepts `table_revision_generator=true` and an optional `revision_pipeline`.
Supply the pipeline at execution when no usable default exists.

In Python, use `work, queries, revision = run(spark, reporting_period="202601")`.
In a notebook, set the reporting month in **Job parameters**, then run all
cells. Change the parameters and run the whole notebook again for another
attempt. Each queue cell registers a lazy final DataFrame. Submission
materializes the complete set once, checks the stored columns and types, and
returns a schema name such as `sales_prod_202601_r001`. WORK stays local.
Revisions use a fresh schema per attempt with the original table member names.
The flag disables the ordinary `outputs` override. It rejects variable output
names, colliding members, jobs without permanent outputs, mutations, APPEND
and file exports. Ordinary supported same-job DATA step replacements still
publish only their final versions.

The job never approves itself. Run the following in a separate authorized
review session after checking the submitted tables and business totals.

```python
from sas_runtime.revisions import approve_revision, revision_history

revision_history(spark, "sales").orderBy("reporting_period", "revision").show()
approve_revision(spark, "sales_prod_202601_r001", approved_by="reviewer-id")
```

For a correction, supply a non-empty reason and review the new release
separately. A feature test requires `environment="test"`. All test releases
are ineligible for approval. Submission checks data materialization and
schema compatibility with the compiled manifest. Business-specific sign-off
belongs to the reviewer. Approval rechecks the recorded Delta table IDs,
versions and schemas before recording one approval for the whole set.

Resolve once at the start of a report and use that name for every read.
This keeps all reads on the same release if a newer one is approved mid-report.

```python
from sas_runtime.revisions import resolve_revision

current = resolve_revision(spark, "sales")
orders = spark.table(f"{current}.orders")
totals = spark.table(f"{current}.totals")
january = resolve_revision(spark, "sales", reporting_period="202601")
original = resolve_revision(spark, "sales", reporting_period="202601", revision=1)
```

The resolver chooses the highest approved production period, then the highest
approved revision within it. A backdated correction cannot displace a newer
month. A requested historical revision must have been approved. No match
raises `LookupError`. Existing direct reads of the original logical schema
are not redirected. Consumers must adopt the resolver.

**Control tables and operation.** `sas_control.publication_registry` records
the attempt ID, namespace, period, run type, reason, time, submission state
and output metadata. `sas_control.publication_approvals` records approval
events. Use `revision_history` for the effective statuses PENDING, TEST,
FAILED, APPROVED and SUPERSEDED. Both tables are created on first use.
An exclusive schema creation reserves each number. Failed materializations
can leave a partial, unapproved schema. A hard-stop can leave an unregistered
schema. Retries reserve fresh names, so revision numbers can have gaps.
Failures before submission create no output schema.

Restrict approval-table writes to authorized approvers. The `approved_by`
argument is an audit label. Authentication and authorization come from the
catalog and storage permissions. Restrict writes to completed schemas and
direct access to unapproved data. Readers use the current contents of the
selected schema, so it must remain immutable. Retain historical releases
needed by readers. Use a shared catalog with exclusive schema creation and
a supported Delta write coordinator, or serialize writers to the shared
control tables.

#### Native dates and timestamps

Use `--spark-temporal-mode native` for Parquet or Delta jobs whose calendar
fields should remain Spark `DATE` and `TIMESTAMP` columns, including in WORK.
The flag selects clean, idiomatic PySpark Python output and works with
`--standalone`. In Lua, set `spark_temporal_mode='native'`. Omitting it or
passing `--spark-temporal-mode sas` keeps the default numeric behavior.

```bash
lua cli/sas2pyspark -i input.sas -s schema1.csv -t pyspark \
  --output-format python --spark-profile minio-delta --spark-schema analytics \
  --spark-lazy-work --spark-temporal-mode native --standalone -o input_native.py
```

Use CSV types `date` and `datetime`, or numeric fields with SAS formats such
as `DATE9.` and `DATETIME20.`. The compiler also recognizes direct arguments
of calendar functions with known units. Specify the units explicitly for
ambiguous numeric fields. Bare numbers remain numbers. Numeric calendar
inputs use SAS days or seconds since 1960-01-01. Counts, durations and
time-of-day values remain numeric. For a datetime argument use `DTMONTH`
or extract its date with `DATEPART` before using `MONTH` intervals.

Simple DATA steps and PROC SQL projections emit Spark column expressions.
For example, `intnx('month',d,1,'same')` uses `F.add_months`. A lower-bound
filter against a date literal can be pushed down to Parquet. Standalone
jobs include only the Spark helpers required by the program.

| SAS operation | Native temporal behavior |
| --- | --- |
| `INTNX` | Beginning, middle, end and same alignments, including variable-length periods. |
| `INTCK` | Discrete boundary counts and continuous anniversary counts in both directions. |
| Interval specifications | Standard intervals, multiples and shifts such as `YEAR.4`, `QTR2.3` and `DTHOUR8.7`, plus supported weekday, submonth, ISO and retail calendars. With a known interval, the method or alignment can vary by row. |
| `MERGE`, multi-input `SET` and SQL unions | Preserve date and timestamp fields and typed missing values. Sequential MERGE carries earlier observations within a BY group and respects explicit missing updates. |
| `RETAIN`, `LAG`, `DIF` and DO | Carry typed calendar values in windows, dependent state and loop snapshots. Differences are days for dates and seconds for timestamps. |
| `PROC RANK`, `PROC MEANS` and `PROC SUMMARY` | Order native fields, preserve calendar extrema, and return numeric ranks, ranges and counts. |

Native mode keeps the same observation-order requirements. Supply
`--observation-order` when sequence matters, especially for repeated MERGE
keys. A retained calendar value initialized from a matching input column
at `FIRST.key` can use a partitioned window when the BY order is known.
Conditional resets and disjoint groups keep the general reset logic.
Dependent RETAIN chains can replay the ordered prefix at each row,
which can be expensive on large groups. Check `SAS-RETAIN-FOLD` warnings.

An interval name supplied by a column or a retained macro can change the
unit at runtime. These calls keep the existing SAS calculation. Use a
literal interval when the calendar is known. Operations requiring the
actual SAS number, including explicit rounding of an absolute date,
convert the operand to days or seconds. Numeric inputs and DATALINES
values are converted once when entering a typed path.

##### Choosing how to represent SAS datetimes

Use `--spark-timestamp-mode ntz` with native mode for historical SAS clock
readings whose timezone is unknown. Keep your existing SAS schema. In Lua,
set `spark_temporal_mode='native', spark_timestamp_mode='ntz'`.

```bash
lua cli/sas2pyspark -i input.sas -s schema1.csv -t pyspark \
  --output-format python --spark-profile minio-delta --spark-schema analytics \
  --spark-lazy-work --spark-temporal-mode native --spark-timestamp-mode ntz \
  --standalone -o input_ntz.py
```

| Mode | Spark representation | When to use it |
| --- | --- | --- |
| `--spark-temporal-mode sas` | Numeric days and seconds in WORK | Existing SAS numeric pipelines |
| `--spark-temporal-mode native` with `--spark-timestamp-mode ltz` or no timestamp flag | Spark TIMESTAMP with the standard session defaults | Instants displayed and processed in the Spark session zone |
| `--spark-temporal-mode native --spark-timestamp-mode ntz` | TIMESTAMP_NTZ in WORK and permanent outputs | Values whose calendar and clock fields must stay unchanged across session zones |

Both native modes use DATE for dates and numeric values for durations,
counts and times of day. NTZ preserves the original clock reading, including
`2024-03-10 02:30:00` in a New York session, even though the clocks skipped
that hour. A repeated time such as `2024-11-03 01:30:00` cannot distinguish
the two occurrences. NTZ differences measure wall-clock seconds.

NTZ jobs keep physical NTZ fields, parse timezone-free strings directly
and add numeric SAS seconds to a timezone-free 1960 epoch. If a source
already contains a TIMESTAMP instant, Spark uses the session zone to obtain
its clock fields when casting to NTZ. Set `spark.sql.session.timeZone`
consistently for those inputs and for current date/time functions. The
compiler does not infer a source zone or change `spark.sql.timestampType`.
In the default native mode, NTZ inputs are interpreted in the session
zone. UTC enables faster arithmetic for instants.

Check that all Delta readers and writers support the `timestampNtz` table
feature. Use a new destination or migrate an existing DOUBLE or TIMESTAMP
column explicitly. The compiler checks the target types before replacing
the table. This option does not change which outputs are permanent.

See the [standalone correctness tests](docs/native-temporal-benchmark.md)
and [comparison of all three modes](docs/ntz-temporal-benchmark.md).

#### Native Spark input schemas

In idiomatic mode, the generated DataFrame reader checks column names against
the ordered input metadata. Matching DataFrames pass through unchanged.
`SAS.declared_input` removes extra fields and restores the declared order and
case when a physical table differs. This also protects direct copies,
`withColumn` and SQL wildcards. Missing or ambiguous declared columns fail
at the read. Keep descriptors current even when a step uses only a subset.

Native mode still trusts the physical types, including DOUBLE for ordinary SAS
numbers, BIGINT for reference IDs and STRING for character data. Use
`--no-spark-native-inputs` (Lua option `spark_native_inputs=false`) for explicit
projections and casts. Deploy the matching Python runtime with regenerated jobs.

Each independent RAND or UUIDGEN assignment is evaluated in its own column.
Copying the assigned variable reuses its value. SUM, MEAN and RANGE convert
non-finite row results to ordinary missing, including when the overflow occurs
before the last argument. Spark SQL SUM and AVG check the aggregate result.

For DATA steps, the compiler checks the physical Spark type of numeric SET
columns declared as dates or used directly in `YEAR`, `MONTH`, `DAY`, `QTR`,
`WEEKDAY` or the date arguments of `INTCK` and `INTNX` with a known calendar
interval. For example,

```sas
data report;
    set orders;
    format year_month yymmn6.;
    year_month = mdy(month(order_date),10,year(order_date));
run;
```

With the default `--spark-temporal-mode sas`, numeric SAS day counts pass through unchanged.
Spark dates and timestamps become days since 1960-01-01, using the Spark
session time zone for timestamps with an instant. This also changes the
carried-through numeric `order_date` column. For a physical string in a SAS
numeric date column, use ISO dates or ISO date-time text, `20260115`,
`15JAN2026` or a SAS day count like `24121`. Blank and unparseable values
produce missing dates. For a SAS character column, the compiler applies
`ANYDTDTE32.` inside the date function and retains the original text.
Use an explicit INPUT informat for ambiguous date strings.

Simple DATA steps reuse the input DataFrame or apply `withColumn` or
`withColumns` for changed fields. Explicit subsets and renames keep a
projection. Eligible PROC SQL queries preserve wildcards such as `t1.*`.
Computed fields and more complex plans can still require casts.

For a multi-input SET, idiomatic native mode emits one schema alignment
call. For example, with lazy WORK and three columns, the generated code for
`SET ORDER.NORTH ORDER.SOUTH ORDER.EAST ORDER.WEST;` looks like this.

```python
df_append = SAS.align_column_schema(
    [df_order_north, df_order_south, df_order_east, df_order_west],
    character={"NAME": 12},
    numeric=["ID"],
    dates=["START"],
)
```

Deploy the matching `sas_runtime` with generated jobs. The helper inspects
Spark schemas, reuses matching DataFrames, and casts only fields that need
conversion. It fills absent fields with blanks or numeric NULLs, adjusts
declared character width differences, and calls `unionByName` while keeping
duplicates. Output columns follow first appearance across the inputs.
In numeric mode the `dates` and `datetimes` groups become SAS days and
seconds. Native mode keeps the configured Spark calendar types, including
typed nulls when one SET or UNION input lacks a field.
Input options such as WHERE run before alignment. Use SAS numeric time units
when a filter depends on those units.

In idiomatic mode, PROC SQL appends such as
`SELECT * FROM ORDER.NORTH UNION ALL SELECT * FROM ORDER.SOUTH` use the
same helper with `positional=True`. The first SELECT supplies the output
names. Without CORR, later SELECTs match by position, even when aliases differ. Each
branch must have the same number of columns with compatible types.
Filters, joins and expressions run before alignment. `UNION ALL` keeps
duplicates. Each `UNION` normalizes character widths and applies
`.distinct()` at that boundary, so a later `UNION ALL` can reintroduce
duplicates. With `--no-spark-native-inputs`, UNION branches project the
declared columns and align types at runtime. PROC SORT also casts keys and
projects the declared output schema in this mode.

A trailing ORDER BY sorts the combined UNION result using the first SELECT's
output names. Idiomatic queries can order by arithmetic, functions, aggregate
expressions and non-selected keys. Temporary ordering columns are removed
before returning the result. With DISTINCT and non-selected ordering keys,
`SAS-ORDER-003` flags that the first sorted occurrence of each projected
tuple determines its position. Review this rule when duplicate outputs have
different sort values. The write-order policy still applies to CREATE TABLE.
Use an explicit ORDER BY on reads that require ordered Delta results.
Unsupported DataFrame expressions can still use Spark SQL.

PROC SQL `BETWEEN` includes both endpoints in either order, even when
the bounds vary by row. `NOT BETWEEN` takes the complement. Character
`GROUP BY` and `SELECT DISTINCT` keys ignore trailing spaces and treat
NULL, empty strings and all-space values as one blank key. Leading spaces
remain significant. Binary digests keep their original bytes.

For a single SET input, idiomatic mode preserves the existing variable's
type and attributes on a direct, unconditional same-name conversion.
The compiler reports `SEM-IMPLICIT-CONVERSION` because values can change.

- `ID = INPUT(ID,8.)` reads up to eight characters, then writes the number
  back as BEST text at the destination width (up to 32). Leading zeros can
  disappear. Invalid numeric input becomes a formatted missing value (`.`).
- `ID = PUT(ID,Z8.)` formats the number and reads the text back into the
  numeric ID. Nonnumeric text can become missing.

For an intentional type change, assign to a new variable and use DROP and
RENAME on the output. Strict mode still rejects these implicit conversions.

Both PySpark modes warn about unknown names in DROP lists. The compiler
drops known columns and lists missing names in diagnostics and a generated
`# WARNING SEM-PROJECTION` comment. Unknown KEEP and RENAME columns and
projections that remove every column still cause errors.

#### New columns initialized with a quoted blank

For an undeclared column, a first assignment of `''` creates a one-byte
character field in SAS. This applies even when the first branch never runs.
Both PySpark modes report `SAS-TYPE-INFERENCE` in the diagnostics and add
a reviewer comment for each affected column in the generated Python.

```sas
data work.report;
    set orders;
    if missing(checkout_date) then do;
        month_day = '';
        status = '';
    end;
    else do;
        month_day = mdy(month(checkout_date),15,year(checkout_date));
        status = 'READY';
    end;
run;
```

| Assignments in source order | Strict PySpark | Idiomatic PySpark |
| --- | --- | --- |
| `''` then `7` or `123` | BEST1. produces `'7'` or `'*'` | Numeric NULL, 7 or 123 |
| `''` then MDY for January 2026 | The day count exceeds one byte and becomes `'*'` | Numeric NULL or 24121 with SAS date metadata |
| `''` then `'READY'` | A blank or `'R'` | Five bytes, preserving `'READY'` |
| Only `''` | One blank byte | One blank byte |
| Numeric value first, then `''` | Numeric missing | Numeric missing |

Idiomatic mode examines later assignments in the same DATA step, including
nested IF/ELSE branches and counted DO loops. Review any changes from SAS,
especially where a downstream join or filter used truncated text. If both
nonblank character and numeric values are assigned to an undeclared column,
idiomatic mode reports `SEM-ASSIGN` for review. Use INPUT or PUT to make the
intended conversion explicit. Strict mode applies the first destination's
type and width, including implicit conversions.

Existing input columns and preceding LENGTH, FORMAT and INFORMAT declarations
take precedence over inference. Use `.` for numeric missing and declare a date
format when display metadata matters. The strict conversion warning describes
possible data loss at compilation time. It does not reproduce the SAS log or
the per-row `_ERROR_` flag.

#### SET observation ranges and counts

```sas
data work.sample;
  set work.orders(firstobs=10 obs=100) nobs=source_size;
  total_orders=source_size;
run;
```

The example skips nine matching rows and reads up to 91. Each SET input
uses its own one-based inclusive bounds after WHERE and before DATA step
assignments and subsetting IF. Use nonnegative integer OBS values or MAX,
and positive integer FIRSTOBS values, up to 2147483647. OBS=0 reads no rows.
Global OPTIONS statements generate a warning and have no effect.

The compiler applies declared observation ordering before `.offset()` and
`.limit()`, even when the ordering key is dropped. If order is missing or
ties are unresolved, `SAS-ORDER-004` appears in diagnostics and generated
Python. The selected rows can vary until a reviewer supplies the sequence
or a unique tiebreaker via `--observation-order`.

`NOBS=` belongs after the SET dataset list, outside the parentheses. It
creates a temporary numeric variable. Reading it triggers a count of the
full input before WHERE and observation limits, summed across concatenated
inputs. An unused NOBS variable adds no count. Assign it to an ordinary
column to include the value in the output.

`END=` marks the last observation admitted by SET after WHERE
and observation limits. It is evaluated before subsetting IF and OUTPUT.
An empty input produces no observation. You can combine it with NOBS=.

```sas
data work.trailer;
  set work.orders(where=(amount>0)) end=done nobs=source_size;
  total + amount;
  if done then do;
    original_count=source_size;
    output;
  end;
run;
```

Supply the original sequence with `--observation-order` for this running
total and for strict END= processing. For END= alone on one input, idiomatic PySpark
can use available sort keys and input values as a fallback and warns
with `SAS-ORDER-003`. This fallback may choose a different final record.
The temporary flag stays out of the output unless copied to a variable.

Use `set old(in=a) new(in=b);` to tag observations by source. The temporary
`IN=` flags contain 1 or 0. To use END= across concatenated inputs, supply
each source's sequence. See [ordered SET examples](docs/sequential-enhancements.md#multiple-set-inputs)
for BY interleaving, source flags and WHERE= with RENAME=.

In idiomatic PROC SQL joins, the generated code qualifies columns by table
name when the member names are unique. For example, both `T1.*` and `T3.*`
become `orders.*` when they refer to orders in different queries. Consecutive
DataFrame joins reuse named inputs without caching Spark data. Self-joins
and tables with matching names in different libraries retain aliases.
A runtime table override gets a stable qualifier so changing the table
does not break column references. See the [three-table example](examples/native_inputs/joins.py).

For direct SET inputs the schema CSV can include `nullable=false` on known
non-null columns. Alternatively supply `--observation-order order.csv` with
pipe-separated column names. For example, the following declares a unique
order ID and two non-null columns.

```csv
dataset,nonnull,unique_by
work.orders,order_id|quantity,order_id
```

These are trusted facts. A unique key alone does not define observation
order. Keep the existing `sequence` and `sorted_by` metadata where positional
logic requires it. Never infer non-nullness from a sample.

Run `PYTHONPATH=. python3 tests/integration/spark_binary_groups.py` with
Lua, PySpark and Delta Lake to check binary keys, Delta round trips, grouped
aliases and counted loops.

Run `PYTHONPATH=. python3 tests/integration/spark_idiomatic.py` on a machine
with Lua and PySpark to compare the two modes on seed rows, duplicates,
NULLs, ties, large numbers and empty input. To split compilation and
execution, use `--generate DIR` and then `--jobs DIR` on Spark. The fixture
checks money within half a cent and otherwise compares exactly. A NULL
must match another NULL, including after overflow. Add `--candidate reviewed.py` to check a
trusted hand-written or model-proposed `run(spark)` for the same fixture.
Compilation is deterministic and makes no model calls. Tests execute candidate
code locally and fail on mismatches. They do not install a candidate.

### Clean Spark output

Set `--spark-code-style clean` or pass `spark_code_style = 'clean'` to Lua.
The default `raw` style remains available when comparing generated text.

```sh
lua cli/sas2pyspark --input program.sas --schema inputs.csv --target pyspark \
  --spark-code-style clean --output generated.py
```

Clean mode names intermediate columns after the SAS variables they represent
and labels stages such as input reads and MERGE. It binds the input and scaled
value once in literal-unit ROUND while retaining the SAS rounding formula.
Eligible row-level PROC SQL projections reference preceding `CALCULATED`
columns by name. The compiler gives a producer an unambiguous intermediate
name when a source column already uses its SAS name. In idiomatic mode,
a `CALCULATED` alias used in WHERE is computed before filtering, so the
selected value and filter share the same draw from `rand('uniform')`.
Grouped queries can apply scalar functions to the grouped keys and derive
further columns from a single aggregate result.

The compiler also combines independent DataFrame assignments and removes an
outer type-casting SELECT for eligible DATA-step writes and plain PROC SORT.
Spark sort keys use explicit null placement and still order by the input
values before the output casts. The formatter groups adjacent pass-through
columns and separates long CASE branches and lambda bodies. Generated Python
labels steps with SAS source lines and uses multiline SQL blocks where
indentation is safe. Use `--target spark` with the same style for standalone SQL.

For PySpark, the clean CLI wraps long nested calls, containers, lambdas and
window expressions using Python's tokenizer. The formatter compares Python
syntax trees before accepting a change. It leaves comments, multiline SQL
and long literal values intact. Plain Python jobs can still be generated
without Python on the compiler host, using the Lua emitter's layout.
Idiomatic loops use the SAS index and variable names for callbacks and state
slots. Sequential MERGE inputs and read columns include their source names.
Internal names are disambiguated without renaming output columns.

### Interactive Jupyter notebooks

Use `--output-format ipynb` with `--target pyspark` to generate a Jupyter
notebook. The compiler uses the Python 3.9+ standard library for this
conversion. The following example embeds the required helpers and represents
WORK datasets as lazy DataFrames.

```sh
lua cli/sas2pyspark --target pyspark --output-format ipynb \
  --input examples/getting_started/orders.sas \
  --schema examples/getting_started/inputs.csv \
  --spark-profile minio-delta --spark-lazy-work --standalone \
  --output orders.ipynb
```

Open the file in a PySpark kernel. The header explains the supplied flags,
groups compiler messages by code with SAS source locations, and identifies
known write destinations. It also shows effective arithmetic, rounding,
missing-value and ordering settings, including implicit defaults.
Review them before using **Run All**. A rerun can
write permanent tables again. The input schema describes columns only.
For the example, supply the `orders` table or set `inputs = {"orders": df_orders_input}`
in the parameters cell using a DataFrame you have already prepared.

The notebook reuses an existing Spark session or creates one with the
selected profile. Storage access and Delta support must be available in
that environment. The notebook leaves Spark running. With `--standalone`,
the job helpers are embedded in a collapsible cell. No runtime package
installation is required.

The data flow table links to each transformation in execution order. Step
headings report facts from the compiler's plan such as inputs, outputs, BY
keys, duplicate handling, conditional output, loops, rank ties and merge
strategy. A step's Markdown cell stores these facts under
`metadata.sas_step`. The matching code cells carry `metadata.sas_step_id`.
IDs distinguish repeated occurrences on the same source line within one
compilation. The notes describe the program and do not infer business intent.

By default each step shows its PySpark statements directly under the SAS
heading. Both layouts keep the data flow, step descriptions, source-based
names and expression formatting. Loops that need Spark callbacks still
define those callbacks next to the calculation.

Add `--spark-step-functions` to the example above to show eligible lazy WORK
functions in their own cells just before their calls. These definitions use
`metadata.sas_role = "definition"`. Standalone runtime helpers remain in a
separate collapsible cell. Short pipelines, runtime macro captures and other
ineligible steps retain their existing inline form.

In lazy notebooks and scripts, successive
static writes use distinct local DataFrames. For example, two updates to a
new `work.sales` can bind `df_sales_v1`, `df_sales_v2`, then `df_sales`.
The final `work["sales"]` entry and the physical destination names stay the
same. A first update of an external input can read `df_sales_input`. Dynamic
destinations, mutation and append targets, and jobs containing unresolved
macro stubs keep their existing binding rules. Rerunning a deterministic
transformation with unchanged inputs uses its predecessor again. This does
not make external writes, random draws, or changing data sources repeatable.

The transformation cells expose DataFrames directly in the kernel. Inspect
`df_scored` after its DATA step or `work["scored"]` after the results cell
when using lazy WORK. Query DataFrames are available in `queries`.
After changing a value or rerunning a cell, rerun its dependent cells in
order. The results cell releases caches created by `--spark-persist-reused`.
If you stop early, use `_sas_cache.close()` when the setup cell created
that cache. The next full run also releases outstanding job-owned caches.

### Python scripts in notebooks

Clean PySpark deployment jobs include notebook cell markers for macro defaults,
connection setup, the generated job and its command-line entry point. Run the
setup and definition cells, then call `run(spark, ...)` with your active session.
The command-line cell is optional in a notebook. Connection settings and
runtime macro captures are defined in the generated file.

Clean MinIO/Hive jobs can share a replay-safe multi-output DATA-step prefix
through a cached temporary view. Consecutive, compatible macro-generated
summaries over a single grouping key can share one aggregation across output
tables. When the compiler cannot establish those conditions, it emits the
individual queries. The [SHOP examples](examples/shop_clean/README.md) show
the generated layout and benchmark coverage.

Clean `minio-delta` jobs keep SAS steps inline by default. Eligible
plans use DataFrame operations and native `sas_runtime` Column helpers. This
includes simple PROC SQL projections, joins and grouped summaries, ordered
DATA-step state, and eligible numeric counted loops with one unconditional
`OUTPUT` at the end of the body. The compiler uses the validated SQL emitter
for other plan shapes. A multi-output MERGE can still share its input through
a temporary view. See the [regenerated Delta SHOP jobs](examples/shop_delta/README.md).

Spark uses `CREATE TABLE ... USING PARQUET AS SELECT` by default. Set
`spark_table_provider = 'iceberg'` for output in an Iceberg-enabled catalog.
Set `spark_output_policy = 'replace'` with Iceberg to emit
`CREATE OR REPLACE TABLE` for final outputs. The corresponding CLI options are
`--spark-table-provider iceberg --spark-output-policy replace`.
Use a Spark catalog that supports Iceberg replacement.
In the Docker lakehouse, configure the Spark session for that catalog and set it
as the active catalog before executing the generated statements.

The Spark path supports the supplied examples for input and output
KEEP/DROP/RENAME, input WHERE, aligned multi-table SET, conditional assignment
to one variable, subsetting IF, and explicit OUTPUT. PROC SQL supports named
sources, JOIN ... ON, DISTINCT, scalar temporal calls, HAVING, ORDER BY, UNION
and UNION ALL. In a Spark SELECT list, `t1.*` expands only the columns of
source `t1` in schema order. For example, `select t1.*, t2.col1` adds
`t2.col1` after those columns. If `t1` already has a column named `col1`,
give the added column a unique alias.

Copies, projections, input filters and independent assignments share a SELECT
where possible. Aligned SET branches project directly into UNION ALL. Dependent
assignments and filters that consume calculated columns retain their staging
boundaries so successive SAS reads see the expected values.

Spark DATA steps preserve variables introduced only by `FORMAT`,
`INFORMAT` or `LENGTH`. Numeric placeholders contain NULL, including SAS
dates. Character placeholders contain blanks at the declared width. The
compiler retains descriptor metadata and column order. Check the generated
`SAS-UNINITIALIZED` warning for misspellings or intended placeholders.

```sas
data work.template;
    format opened date9. status $12.;
    informat comment $char40.;
    length balance 8;
    stop;
run;
```

This creates four columns and zero observations. Without STOP and without
input, the step emits one observation containing missing values. With SET,
the declared columns follow the input row count and existing values are
preserved. Unconditional STOP before explicit output and unconditional
DELETE can produce empty results. With a verified sequence, conditional
STOP excludes the triggering row and all subsequent rows. Place STOP
before any explicit OUTPUT.

Spark DATA steps accept mixed `LENGTH` groups such as
`length Deposit_ID Customer_ID 8 Customer_Name $40;`. Declare variables before
their first definition. Numeric declarations use eight-byte SAS storage.
For SET, a preceding character `LENGTH` overrides the input widths. Otherwise
the first dataset that supplies each column determines its width. Inputs align
by name, and omitted character columns receive blanks. A wider source produces
a `SEM-SET-TRUNCATION` warning. Character and numeric columns with the same
name still conflict. MERGE declarations require matching types and lengths.

For example, to keep city names up to 40 bytes across three inputs, use

```sas
data work.want;
    length city $40;
    set work.a work.b work.c;
run;
```

For character assignments, the destination keeps its declared or input width.
A new variable without a declaration takes its width from the first assignment
in source order, even when that branch does not run. For example, in
`if flag then result='OK'; else result=upcase(city);`, `result` is two bytes
wide. Declare `length result $30;` before the IF to use 30 bytes instead.
When widths differ, Spark clips text at a complete UTF-8 character boundary
and fills unused bytes with spaces. The same rule applies inside nested DO
blocks and when assigning to an existing input column.

An `IF ... THEN DO; ... END;` group can combine assignments, nested IFs and
explicit OUTPUT. Assignments take effect in source order. Each OUTPUT captures
the values at that statement, and the branch selection stays fixed for the group.
Spark DATA steps support grouped FORMAT declarations, row-wise `NMISS` on numeric
arguments, and `IN` lists of comma- or space-separated literals.

In a Spark DATA step, `0 <= score < 100` tests both bounds. Use `&`, `|` and
`^` for AND, OR and NOT. Leave a space after `&` before a variable name
to avoid a macro reference. Powers associate from the right, so `-x**2`
means `-(x**2)`. [SAS operator precedence](https://support.sas.com/documentation/cdl/en/lrcon/65287/HTML/default/p00iah2thp63bmn1lt20esag14lh.htm)
Assign a random draw to a variable before using it as the
middle operand of a chained comparison or testing it against an integer range.

`code in (-3:-1, 2:5, 7.5)` includes the integers from −3 through −1 and
2 through 5, plus exactly 7.5. Spark checks the bounds and integrality
without enumerating the ranges. [SAS IN ranges](https://support.sas.com/documentation/cdl/en/lrcon/65287/HTML/default/p0eaz2e63dlj17n1i5z17z3h84vp.htm)
For character comparisons, `region =: 'NE'`
and `region in: ('NE', 'SW')` compare through the shorter operand's byte
length, including blank padding on stored fields. [SAS colon modifier](https://support.sas.com/kb/24/851.html)

DATA-step WHERE statements and SET `where=(...)` options support `LIKE`
with an optional literal escape, `CONTAINS`, inclusive `BETWEEN ... AND`,
`IS MISSING`, `IS NULL` and their negations. For example,
`where region like 'N%' and amount between 1 and 5;` filters the input
before the DATA step assigns new values. PROC SQL also supports `CONTAINS`.

Spark DATA steps and PROC SQL support `ROUND(value [, unit])`. The optional
positive unit is the rounding multiple. For example, `ROUND(balance, 0.01)`
rounds to cents, and the default unit rounds to a whole number. A missing
argument or nonpositive unit supplied at runtime yields a missing result.

### Counted DATA-step DO loops

```sas
data work.expanded;
  set work.orders;
  do visit = 1 to visits;
    line_total = amount * visit;
    output;
  end;
run;
```

`DO index=start TO stop [BY increment]` accepts integer literals or per-row
numeric expressions for the bounds and increment. The increment defaults to
1 and can be negative. The range includes its endpoint when the increment
lands on it. Nested counted loops, sequential assignments, and conditional
OUTPUT use the values at the point of execution. After normal completion, its index
holds the first value past the range, or its start value if it ran zero times.
Idiomatic PySpark expands independent index-only loops directly. In native
temporal mode it also expands independent calendar assignments with one
unconditional final OUTPUT. Spark explodes the indices and computes each
row's fields directly. Use `--spark-loop-strategy fold` to force the per-row
accumulator. On the Spark SQL path, `--spark-loop-strategy auto` enables
direct `SEQUENCE` and `EXPLODE` for independent OUTPUT iterations.
The compiler keeps the accumulator when a later iteration reads a prior value,
an OUTPUT snapshot can contain prior-iteration state, or code reads the PDV
after the loop. For independent nested loops, each output query evaluates the
bounds on the path to its own OUTPUT site. If a later path has invalid bounds,
an earlier output table may already exist.

A counted loop may follow THEN or ELSE directly, appear inside a DO group,
or run inside another loop with a different index. The compiler evaluates
the IF condition before running the branch. A skipped loop preserves the
previous index and values, skips bound evaluation and produces no snapshots.
Plain DO groups can also nest inside branches and loops. Declarations such
as LENGTH, FORMAT, INFORMAT, LABEL, KEEP, DROP and RENAME apply to the
whole DATA step even when they appear in a branch that never executes.

This example writes one observation for each calendar month of a warranty.
Missing dates skip the loop. A start and end in the same month produce one row.

```sas
data work.warranty_months;
  set work.warranties;
  if not missing(warranty_start_date) and not missing(warranty_end_date) then do;
    do i = 0 to intck('month', warranty_start_date, warranty_end_date);
      monthdays = day(intnx('month', warranty_start_date, i, 'end'));
      output;
    end;
  end;
run;
```

Using `0` instead of `i` in INTNX always returns the end of the starting
month. With no explicit OUTPUT anywhere in the step, SAS writes one final
observation per input row that reaches the end of the step.

Counted loop bounds must be exact integers with magnitude up to 9,007,199,254,740,991.
Spark raises an execution error for invalid dynamic bounds or a zero step.

One counted range can also have a `WHILE` or `UNTIL` clause after the stop
value or optional `BY` increment.

```sas
data forecast;
  set policy(keep=pol_id premium);
  projected = premium;
  do yr = 1 to 5 while (projected < 2000);
    projected = round(projected * 1.15, 0.01);
  end;
  steps = 0;
  do k = 10 to 1 by -3;
    steps + k;
  end;
run;
```

`WHILE` tests the current index and values before the body. A premium of
2100 skips the body and leaves `yr=1`. `UNTIL` tests after the body, including
on `CONTINUE`, before the index advances. An empty range runs neither body.
In the example the second loop adds 10, 7, 4 and 1, leaving `steps=22` and
`k=-2` on every observation.

Inside iterative loops, `total + expression;` treats a missing contribution
as zero. An unconditional reset such as `steps = 0;` before the loop keeps
the calculation local to each row. Without a reset a new sum variable starts
at zero (or its explicit RETAIN value) and carries across observations.
For that case supply a reliable observation sequence, for example through
`--observation-order`. The compiler reports `SAS-RETAIN-FOLD` because it
replays the ordered prefix for each row. Keep updates to a carried sum
inside one outer loop. Nested loops and conditional resets are supported.

`DO WHILE (condition)` tests before each iteration and can run zero times.
`DO UNTIL (condition)` runs the body at least once and tests after each
iteration. `CONTINUE` skips the rest of the innermost iteration. `LEAVE`
exits the nearest iterative DO or SELECT group. Leaving a counted loop
preserves the current index. Both operations preserve earlier assignments
and OUTPUT snapshots. A plain DO group has no separate exit target.

```sas
data goal;
  set accounts;
  years = 0;
  do while (balance < 1000 and years < 5);
    balance = round(balance * 1.2, 0.01);
    years = years + 1;
  end;
  payments = 0;
  do until (remaining <= 0);
    remaining = remaining - 500;
    payments = payments + 1;
  end;
run;
```

Spark evaluates conditional loops separately for each observation. Each
loop needs a variable updated in the loop or a LEAVE that exits it.
A loop that still needs another iteration after 1,000,000 iterations raises
an execution error. List ranges and changes to an active counted index
remain unsupported. Use ORDER BY when consuming loop output in a specific order.

Run the [standalone loop tests](tests/integration/spark_counted_conditions.py)
with `python3 tests/integration/spark_counted_conditions.py`. For separate
compiler and Spark hosts, use `--generate DIR`, then `--jobs DIR` on the
Spark host with the generated files.

### DATA-step SELECT groups and CALL MISSING

Both standalone and packaged Spark jobs support SELECT groups. With
`select (expression);`, each WHEN lists one or more values to compare
against the original expression. With `select;`, each WHEN lists numeric
or Boolean conditions. The first matching WHEN runs. A comma separates
alternatives within the same WHEN.

```sas
data work.classified;
  set work.transactions;
  length category $10;
  select (type);
    when ('WDL', 'FEE') category = 'DEBIT';
    when ('DEP') category = 'CREDIT';
    otherwise call missing(category);
  end;
  select;
    when (missing(amount)) call missing(category, amount);
    when (amount < 0) do;
      amount = -amount;
      if category = 'DEBIT' then leave;
      category = 'REVIEW';
    end;
    otherwise;
  end;
run;
```

An empty `otherwise;` leaves unmatched rows unchanged. Omitting OTHERWISE
raises an error when Spark evaluates an unmatched row. See the SAS references
for [SELECT](https://support.sas.com/documentation/cdl/en/lestmtsref/63323/HTML/default/p09213s9jc2t99n1vx0omk2rh9ps.htm)
and [LEAVE](https://support.sas.com/documentation/cdl/en/lestmtsref/63323/HTML/default/n03wnjww9jjpm8n1q16exvgtoae9.htm).

`CALL MISSING` assigns ordinary missing to numeric variables and blanks to
character variables at their declared widths. It accepts a comma-separated
list, array members such as `a[i]`, and OF lists such as `of x1-x4`,
`of a[*]` and `of _character_`. Ordinary assignment restrictions still
apply to retained variables, active loop indices and temporary arrays.

### DATA-step arrays

Both Spark SQL and PySpark support one-dimensional and multidimensional arrays in indexed
`DO` loops. An array can refer to existing columns or declare new ones.
Indexed writes update those columns immediately, and later reads and
`OUTPUT` statements see the updated values.

```sas
data work.adjusted;
  set work.sales;
  array sales_by_month[*] jan feb mar;
  do i = 1 to dim(sales_by_month);
    sales_by_month[i] = coalesce(sales_by_month[i], 0) * 1.05;
  end;
  drop i;
run;
```

Use `[*]` to infer the size, a fixed size, or explicit bounds such as
`{0:11}`. Use `DIM`, `LBOUND`, and `HBOUND` in loop bounds. Element lists
can contain names, numbered ranges like `sales1-sales12`, or previously
defined variables selected by `_NUMERIC_`, `_CHARACTER_`, and `_ALL_`.
Use commas between dimensions and specify an optional dimension number
in DIM, LBOUND or HBOUND. The rightmost subscript varies fastest. Each axis
is bounds-checked before the compiler calculates the member position.

```sas
data work.adjusted;
  set work.sales;
  array amounts[0:1, 2] jan feb mar apr;
  do i=lbound(amounts) to hbound(amounts);
    do j=1 to dim(amounts,2);
      amounts[i,j]=coalesce(amounts[i,j],0);
    end;
  end;
  total=sum(of amounts[*]);
  missing_count=nmiss(of _numeric_);
run;
```

Row functions such as SUM, MEAN, MIN, MAX, NMISS and CATX can expand
`of a[*]`, numbered ranges, prefix lists such as `of cost:` and
`_NUMERIC_`, `_CHARACTER_` or `_ALL_` lists. Type and prefix lists
use the variables defined at the call site. DATA-step KEEP and DROP
statements also accept numbered, type and prefix lists.

The Spark compiler limits each DATA step to 4,096 array elements across all
declarations, including temporary arrays and expanded variable lists. ARRAY
declarations can create up to 512 new variables and initialize up to 256 KiB
of character storage per DATA step. Referencing existing variables without
initializers consumes only the element budget. Exceeding a limit produces
`SEM-ARRAY` before the compiler builds padded values.
Character members must share a storage width. Out-of-range dynamic
subscripts raise a Spark execution error.

`_TEMPORARY_` arrays stay out of the output schema. They can be updated in
inputless DATA steps or used as read-only lookups in input-backed steps.
With SET, you can also reset a cell at a constant index unconditionally
before its first read on every row, then use it as per-row scratch space.
Initialized named arrays can be updated in inputless steps. With a SET
input, use new variables for a read-only initialized array. Updates that
require retained array state across observations are diagnosed.

### Shared MERGE staging

Set `spark_stage_run_id` or pass `--spark-stage-run-id <unique-run-id>` to
materialize an eligible common MERGE prefix before writing its output tables.
The run ID accepts 1–40 ASCII letters, digits, or underscores. This applies to
branches with one OUTPUT event per target and uses a staging table in the
first target's namespace. Execute the generated statements in order and stop
on failure. The last statement drops the staging table after the final writes.
If execution stops after staging, check which final tables were written.
Use a fresh run ID for the retry or drop that run's staging table before
retrying. Staging requires create and drop access in that namespace.

### DATA-step iteration counter

Spark SQL and PySpark support reading `_N_` as the one-based DATA-step
iteration number. It counts rows admitted by input `WHERE`, including
iterations later skipped by a subsetting `IF`. Counted `DO` loops and repeated
`OUTPUT` statements in the same iteration share its value.

```sas
data work.numbered;
  set work.orders;
  iteration = _N_;
run;
```

`_N_` is automatic and stays out of the output schema. Copy it to a named
variable as shown to retain it. It can be used in executable expressions.
Assignments to `_N_` and uses in input `WHERE` receive diagnostics.

A single `SET` needs a verified input sequence, such as the column supplied
by `--observation-order` or a sequence inherited from a prior PROC SORT.
The compiler can read that sequence privately when SET excludes it with
`KEEP=` or `DROP=`. Eligible two-input match MERGEs count the merged
observations before any subsetting IF and also require a verified order.
DATALINES uses the input ordinals, and a step without input uses 1.
Concatenated SET inputs with sequential `_N_` use source-list order and
require a verified sequence on every input.

#### Reference keys for downstream joins

Keep the default `sequential` mode for SAS iteration logic. When a direct
assignment such as `rn = _N_;` only supplies a reference key, enable
`--spark-fidelity idiomatic --spark-row-number unique` (Lua options
`spark_fidelity='idiomatic', spark_row_number='unique'`). No observation
sequence or global sort is required to generate this key.

```sas
data work.numbered;
  set work.orders;
  format rn 11.;
  rn = _N_;
run;
data work.ref;
  set work.numbered(keep=rn amount);
run;
proc sql;
  create table work.joined as
  select a.*, b.amount as matched_amount
  from work.numbered a left join work.ref b on a.rn=b.rn;
quit;
```

The generator uses `F.monotonically_increasing_id() + 1` once per numbered
input row. Direct copies, projections and joins preserve Spark LongType
(`BIGINT`), including when explicit casts are enabled. Counted DO loops keep
copied keys in integral state through nested loops and OUTPUT snapshots.
This preserves distinct keys above 2^53. FORMAT remains SAS
display metadata. For a separate compilation, declare the stored key with
`type=bigint` in the input schema CSV on both sides of the join.

Comparison, IN and BETWEEN predicates on these keys keep integer literals
as integers. Write large constants as plain digits, for example
`if id=9007199254740993;`. A fractional or imprecise literal in this context
produces `SEM-REFERENCE-ID`. Ordinary SAS numeric fields still use DOUBLE.

Always derive both sides from the same numbered snapshot. IDs have gaps
and can change when Spark partitions or recomputes the original input.
They are not unique across separate tables or runs. With `--spark-lazy-work`
the job eagerly local-checkpoints the numbered frame. This uses executor
storage and is not durable across executor loss or job restarts. Use a
saved table when you need to reuse IDs across jobs.

Unique mode applies across the program. Only direct unconditional copies
of `_N_` are supported in this mode. Expressions like `if _N_ = 1;` require
sequential mode. Use the copied key for equality joins, not for ordering,
arithmetic or counting.

### Global row counters and ranking

In idiomatic PySpark, `--spark-window-strategy` selects the implementation
for sequential `_N_`, unconditional counters such as `seq_no + 1;` starting
at zero, and PROC RANK without BY. The corresponding Lua option is
`spark_window_strategy`. These settings work with `--standalone`.

| Strategy | When to use it |
| --- | --- |
| `auto` (default) | Use estimated input size for counters and consider both size and distinct values for each global rank variable. |
| `single` | Keep the simple ordered window for small results or environments without JVM access. Unit counters use a cumulative count with an explicit ROWS frame. |
| `distributed` | Use range partitioning and exact offsets for large ordered populations or when estimates are unavailable. |

Automatic planning keeps a single window for small inputs and for plans
with no usable size estimate. At 2 million rows or 64 MiB, counters switch
to distributed execution. For global PROC RANK the planner also checks how
many distinct keys would enter the rank lookup.

* If the estimated distinct count is at least 80% of the input row count,
  use a single window to avoid a large lookup and join. Otherwise use
  distributed ranking. Missing values are excluded from the lookup. All
  input rows count toward the cost of sorting the single window.
* At 8 million rows or 256 MiB, keep the distributed plan regardless of
  cardinality to limit the load on one executor. These thresholds are
  heuristics. Spark's estimates can differ from the actual data.
* Use Spark optimizer column statistics when available. In the intermediate
  size range, missing statistics trigger one parallel aggregate per PROC
  RANK during `run()`. It counts rows and estimates distinct counts for
  all remaining VAR columns together. This can rescan the input. Only the
  summary row reaches Python. Both ranking algorithms compute exact ranks.

For example, with 3 million rows and an estimated size of 70 MiB,
`var amount customer_id;` can rank a frequently repeated amount using
distributed lookup and a unique customer ID using a single window. A single
window may produce Spark's `WindowExec` warning. Explicit modes skip the
cardinality check, as do BY-group ranks and row counters.

The distributed algorithm preserves the complete sort key including direction
and missing-value placement. It computes prefix counts within ranges and adds
the totals of earlier ranges. The driver collects only one total per occupied
range. PROC RANK first reduces equal values to distinct keys or weighted
frequencies, then joins the exact ranks back. The extra shuffle and join
can cost more when almost every value is distinct.

Distributed execution targets classic PySpark. It uses Spark's internal JVM
DataFrame API to share one range exchange between the totals and local
windows. Both passes must use identical range boundaries. Set
`spark.sql.shuffle.partitions` for the cluster. Computing offsets starts
work during `run()`, including for a distributed WORK result which the
caller might never read. Use `single` to keep those transformations lazy.
The automatic choice uses optimizer estimates, which can be inaccurate.

These strategies preserve existing order requirements. Supply a reliable
tie-breaker for order-sensitive rows. BY-group operations retain their local
windows, and conditional sums or dependent retained values still use their
stateful calculations. `SAS-WINDOW-001` warns for remaining global windows
and when the automatic strategy can select a single window. A distributed
counter does not guarantee the presentation order of a DataFrame or Delta
table. Read with `orderBy("seq_no")` to display rows in sequence.

See [standalone performance measurements and checks](docs/window-benchmark.md)
and the [cardinality comparison](docs/rank-cardinality-benchmark.md).

### Running totals and BY-group flags

```sas
data work.totals;
  set work.orders;
  by region customer;
  retain grand_total 100;
  grand_total + amount;
  if first.customer then total=0;
  total + amount;
  end_of_customer = last.customer;
run;
```

A sum statement creates a numeric accumulator initialized to zero, with missing
contributions counted as zero. Spark evaluates the cumulative sum over the
observation sequence with an explicit `ROWS` frame. `RETAIN total 100;` sets an
initial value before any rows are read. A single assignment or one-arm IF
assignment before that accumulator's sum statement can reset it. An unconditional
assignment resets it on every observation. The supported form has one
sum statement per new accumulator and at most one reset before it. If an
IF branch skips the sum statement, the accumulator keeps its current value.
An intervening subsetting IF or OUTPUT receives a diagnostic.

An overflowing total becomes ordinary missing on that observation. The
sum statement `total + amount;` resumes with the next contribution.
The runtime buffers and replays increments after the first overflow until
the next reset. A long sequence after overflow can be costly. The retained
assignment `total = total + amount;` propagates missing until reset.

#### Choosing a group aggregate or a running window

In idiomatic mode, the compiler checks which observations reach each output.
For example, this step emits one row per region and customer.

```sas
data totals(keep=region customer n refunds total average);
  set orders;
  by region customer;
  if first.customer then do;
    n=0; refunds=0; total=0;
  end;
  n+1;
  if amount<0 then refunds+1;
  total+amount;
  if last.customer then do;
    average=total/n;
    output;
  end;
run;
```

With native inputs, verified BY order and an observation sequence, the compiler
can generate one `groupBy(...).agg(...)` for independent counts, conditional
counts, totals and extrema. Arithmetic on the finished metrics follows the
aggregate. SAS numeric missing sorts below zero, so the condition above includes
missing amounts. Specify `if not missing(amount) and amount<0` to exclude them.

Distributed floating-point SUM can round differently and cannot restart a
total after an overflowing prefix. The generated Python marks these reductions
with `SAS-SUM-001`. Add `--spark-arithmetic strict` to the idiomatic command
when reconciling order-sensitive DATA-step totals.
The compiler keeps ordered accumulation within each proven partition and
can still group pure counts and extrema. This option does not change PROC SQL
aggregate semantics.

When detail rows are also needed, a reset on `FIRST.customer` can use a
window partitioned by both `region` and `customer`. A reset on `FIRST.region`
uses only the outer key. Counts and extrema share explicit row frames.
Identical zero-initialized running totals over the same column can share a
result. Retaining a field from the first observation preserves a missing
first value. An unconditional numeric `prev=lag(amount);` followed by
`if first.customer then prev=.;` can use a customer window for the masked
value. Any use of the original queue still sees the previous group.

The compiler checks sort metadata or a matching prefix of the observation
order. `BY NOTSORTED`, unverified grouping, row-dependent reset values,
and conditional queues keep their ordered behavior. Provide the real
tie-breaker to choose survivors and the order within each group.

#### Other retained values and queues

Outside sum statements, RETAIN supports numeric and character initial values,
grouped initializer lists, repeated assignments and dependent updates.
See the [ordered state examples](docs/sequential-enhancements.md#dependent-retain-updates)
for previous-row reads, group resets and the cost of dependent recurrences.
A simple self-addition or subtraction such as `balance=balance+amount;` is
also supported. The update can be wrapped in `ROUND` with a constant unit.
A conditional reset before that update can share an `IF ... THEN DO` block
with a sum-statement reset. Ordinary numeric missing propagates through
subsequent balances until the next reset. Rounded updates replay each ordered
prefix to preserve per-observation rounding, so large groups can be expensive.

With a known observation sequence, IF branches may contain sum statements
and retained extrema such as `peak=max(peak, amount);` or
`low=min(low, amount);`. A conditional reset can initialize each BY group.
For example, `if first.id then flag=0;` followed by
`if status='OPEN' then flag=1;` sets the flag even when the first row is
open. Independent conditional sums between these assignments can use their
own windows. A sum that reads an intermediate retained value in a circular
dependency still raises `SEM-RETAIN-UPDATE`.

`LAG`, `LAGn`, `DIF`, and `DIFn` work in DATA-step assignments and IF conditions.
Each call site reads its own queue in the observation sequence, even across BY
boundaries. A subsetting IF before the assignment changes which rows reach the
queue. With a known observation sequence, a conditional assignment such as
`if type='WDL' then prev=lag(amount);` advances its queue only for matching
observations, including those with missing amounts. Calls inside iterative
loops still receive diagnostics.

In idiomatic mode, a single SET input with no sequence uses declared sort
keys followed by the projected input values in schema order for LAG and DIF.
`SAS-ORDER-003` flags this choice in the diagnostics and generated Python.
Value order cannot recover original SAS observation order. Verify the business
order before using the result. Strict mode requires order evidence.

`FIRST.customer` and `LAST.customer` compare the `(region, customer)` prefix
against the preceding or following observation. A change in region starts a
new customer group. Numeric missing keys compare equal, and Spark compares
character keys under SAS trailing-blank rules. Ordinary BY normally requires
the declared source sort order. Given a verified sequence alone, idiomatic SET
compares neighboring rows and emits `SAS-BY-001` for review. BY NOTSORTED keeps contiguous runs in original
observation order, including a new run when the same key reappears.

Provide the SAS row sequence as a real, non-null, unique numeric column whose
ascending values give the original observation order.
Use the physical sequence column name in `observation_order.key` and declare
its provenance. For an ordinary BY, also list the source sort keys in order.
PROC SORT can use this sequence for first-row deduplication even when an input
`KEEP=` excludes the sequence column from the output.

```lua
observation_order = {
  ['work.orders'] = {
    key = 'obs_seq', stable = true, unique = true, source = 'metadata',
    sorted_by = {'region', 'customer'},
    synthetic = true,
  },
  ['work.customer_details'] = {
    sorted_by = {'region', 'customer'},
    unique_by = {'region', 'customer'},
  },
}
```

This metadata describes the order and key properties of the loaded SAS inputs.
A descending sort key is written as `{name='customer', descending=true}`.
The sequence must be available in the effective input projection. Use
`drop obs_seq;` to omit it from DATA-step output. Use `ORDER BY` when a consuming
query needs a particular row order.

Set `synthetic=true` if the import added the sequence column outside the SAS
record. PROC SORT NODUP then excludes it from record equality. A PROC SORT
output carries its order forward when its projected columns still identify the
sorted observations uniquely.

### DATA step hash lookups

`DECLARE HASH` and `DCL HASH` support read-only lookup datasets. Define
one or more keys, optional data fields and a final `defineDone()`. The
compiler generates a Spark join. A successful `find()` copies data fields
at the lookup site. A failed lookup leaves them unchanged. Use `check()`
when only the return code matters.

```sas
data enriched;
  length region $20;
  if _n_=1 then do;
    declare hash customers(dataset:'cust_raw');
    customers.defineKey('cust_id');
    customers.defineData('region');
    customers.defineDone();
  end;
  set txn_raw;
  region='unknown';
  rc=customers.find();
run;
```

Test for zero on success or nonzero on failure. The generated code uses
1 for a miss. Supply `--observation-order` for the lookup dataset if keys
can repeat. The compiler takes the first observation in that order, or the
last with `duplicate:'replace'`. Without a sequence it checks uniqueness
at execution. Use `duplicate:'error'` to require unique keys even with a
sequence. See the [SAS hash examples](https://support.sas.com/resources/papers/proceedings12/147-2012.pdf).

Use one driving SET dataset. Use unchanged SET keys, either implicit or
supplied through `h.find(key:customer_id,key:month)`. Each hash uses one
key mapping. Keep calls in top-level assignments, conditions or method
statements. Dynamic inserts, deletes, iterators and MULTIDATA are unsupported.
Fields introduced by `if 0 then set rates(keep=rate);` can retain a prior
value on a miss. Use `call missing(rate);` on each observation before FIND
to clear it, or declare the input sequence for retained values.

### Common procedures

| Procedure | Spark output |
| --- | --- |
| SORT | `DATA=`, optional `OUT=`, ordinary `BY` or `BY _ALL_`, and stable `NODUPKEY`, `NODUP` or `NODUPRECS`. With a verified sequence, NODUPKEY keeps the first row per key. NODUP compares adjacent records in sorted order. Optional `DUPOUT=` stores removed observations. `TAGSORT` emits a warning. |
| RANK | Spark windows with BY groups, multiple numeric columns, four tie policies, descending order, GROUPS=, PERCENT, FRACTION and NPLUS1. |
| MEANS and SUMMARY | `WEIGHT`, `FREQ`, `VARDEF=`, `NWAY`, `WAYS`, `TYPES`, `AUTONAME`, and exact percentiles with `QNTLDEF=5`. [Summary options and examples](docs/summary-enhancements.md) |
| FREQ | `TABLES`, `OUT=`, `OUTPUT OUT=... PCHI`, `ORDER=FREQ`, `MISSING`, `OUTPCT`, `OUTCUM` and `OUTEXPECT`. [Frequency options and examples](docs/freq-enhancements.md) |
| CONTENTS and COMPARE | Named validation tables or report DataFrames in `queries`. [Compare a migration](docs/inspection.md) |
| TRANSPOSE | Explicit `VAR`, one `ID`, optional BY and LET. Supply the ordered ID domain with final output column names. Spark checks unknown IDs and duplicate IDs within each group. LET selects the last occurrence using the declared observation order. |
| APPEND | Appends DATA= to BASE= or creates BASE= if absent. FORCE handles descriptor differences. BASE= controls column order and storage attributes. BASE= variables absent from DATA= receive SAS missing values. |

In idiomatic PySpark, basic MEANS and SUMMARY use DataFrame aggregates. CLASS
subtotals use a cube with a grouping mask for `_TYPE_`. NWAY only groups by
the full key. For default statistics the compiler aggregates once and expands
the five `_STAT_` rows. FREQ computes counts before using windows for table,
row and column percentages. A global percentage requires a window across
the grouped counts. Both paths normalize trailing blanks and distinguish
missing CLASS values from subtotals through `_TYPE_` where applicable.

The procedure subset uses unformatted grouping keys for CLASS, FREQ, and
TRANSPOSE ID. Multilabel formats receive diagnostics.
[SAS PROC SORT duplicate behavior](https://support.sas.com/kb/1/566.html)

Idiomatic PROC SQL uses Columns for aggregate NMISS and DISTINCT STD, VAR,
and MEDIAN. DISTINCT statistics use the distinct values in each group or
remerge partition. Grouped COUNT and NMISS use Spark DOUBLE for SAS numeric
outputs. When two joined inputs have a grouping column with the same name,
use distinct output aliases for the selected keys. By default, UNION and UNION ALL
align columns by position, preserving the first SELECT's names and the
widest character length at each position. Character and numeric custom formats, including open
ranges and LOW/HIGH endpoints, use Column conditions in DATA and PROC SQL.

Validated conditional RETAIN updates and ordered state following MERGE can
use DataFrame windows. Dynamic SAS array subscripts are checked at execution.
Counted DO can fold typed state across nested iterations and capture rows at
guarded OUTPUT sites. Each source observation accumulates its own snapshots,
so large loops with many OUTPUT operations can require substantial memory.

Idiomatic scalar calls use Spark expressions for DIVIDE, FUZZ, COMPFUZZ,
NPV, COMPOUND, and the known-literal-rate forms of MORT and SAVING. Literal
CONSTANT calls are resolved on the driver. Multibyte KSUBSTR, KINDEX,
KINDEXC, KVERIFY, and supported literal KSCAN and KCOMPRESS options use
Spark string operations. Rate solving in IRR and other specialized functions
still uses the existing scalar kernels. Cross-observation writes to temporary
arrays retain their compiler diagnostics.

#### Functions in DATA-step IF/ELSE

Use numeric functions directly in conditions or compare character results
to text. In idiomatic mode a comparison assigned in either arm becomes a
numeric 1 or 0. A numeric PRXPARSE handle can supply captures from a direct
PRXMATCH test or an adjacent match assignment. Use the same handle and source
for PRXPOSN. A match made inside one arm cannot supply captures after END or
in the other arm.

```sas
re = prxparse('/([a-z]+)([0-9]+)/');
if prxmatch(re, code) > 0 then do;
    digits = prxposn(re, 2, code);
    last_group = prxparen(re);
end;
```

Moving a conditional LAG or DIF call outside the
branch changes which observations enter its queue. Conditional assignments
such as `if flag then id=input(id,8.);` also require review when the function
would change the destination type. Use a separate, correctly typed variable.

Run `lua tests/integration/if_functions.lua` to check five branch patterns,
four counted-loop patterns and calls with changing arguments in both modes.
In the Spark environment, run `python tests/integration/spark_if_functions.py`
and `python tests/integration/spark_counted_do.py` to check representative
values, branch selection and output rows.

#### PROC RANK on Spark–Delta

```sas
proc rank data=customers out=ranked groups=10 ties=mean descending;
  by region;
  var income balance;
  ranks income_decile balance_decile;
run;
```

The example assigns smaller group numbers to larger values within each
region. Each variable has its own population. Missing values receive NULL
and contribute to neither ranks nor denominators. Rows tied on a variable
stay together, so some group numbers may be absent.

The compiler emits PySpark DataFrame operations in idiomatic mode and Spark SQL
windows in strict mode. Supply an explicit `DATA=` source and a separate
`OUT=` target. No Python UDF or prior physical sort is needed.
Ordinary `BY` values define the partitions. Trailing blanks in character
keys are ignored. `BY NOTSORTED` is unsupported. Without `BY`, a global
window can move the entire population to one Spark partition. See
[global row counters and ranking](#global-row-counters-and-ranking) for
the exact distributed alternative. Delta tables
have no guaranteed read order. Use an explicit sort for downstream ordering.

Use one new `RANKS` name per explicit numeric `VAR` name. Omitting `RANKS`
replaces the selected values in the output table. Omitting both statements
selects numeric columns outside the BY list. The input table stays unchanged.

| Ranking method | Result for rank r and population n | Default TIES |
| --- | --- | --- |
| Ordinary | r, starting at 1 | MEAN |
| GROUPS=k | floor(r × k / (n + 1)), from 0 through k − 1 | MEAN |
| PERCENT | 100 × r / n | HIGH |
| FRACTION | r / n | HIGH |
| NPLUS1 | r / (n + 1) | HIGH |

Choose one ranking method. `TIES=LOW` uses the first position of a tie,
`HIGH` the last, and `MEAN` their average. `DENSE` uses consecutive ranks
and counts distinct nonmissing values for n. See the
[SAS PROC RANK statement](https://support.sas.com/documentation/cdl/en/proc/65145/HTML/default/p16s2o8e4bnqrin1phywxdaxqba7.htm)
and the [Spark–Delta integration test](tests/integration/spark_proc_rank.py).
The scalar character function `RANK(s)` is a separate operation.

#### In-place PROC SORT

Both Spark targets treat an omitted `OUT=` and an `OUT=` naming the input
as the same SAS operation. An unqualified name and its `WORK.` form identify
the same dataset within the compiler.

```sas
proc sort data=orders;
  by customer_id descending order_date;
run;

data latest;
  set orders;
  by customer_id descending order_date;
  if first.customer_id;
run;
```

Writing `proc sort data=orders out=orders;` gives the same result. An ordinary
in-place sort records the BY order for the current program and reports
`SEM-SORT-LOGICAL`. The compiler applies it in order-sensitive operations such
as FIRST., LAST., LAG and _N_. It emits no table write for the sort itself.
A program containing only this sort produces no executable SQL. Independent
Spark reads still need an explicit ORDER BY.

BY can follow statements that use `FIRST.` and `LAST.` after SET or MERGE.
In idiomatic mode, ordinary SET boundary flags can use the declared sort
keys alone. Without a verified sequence, `SEM-BY-TIES` warns that Spark
can choose different first and last rows among ties. BY NOTSORTED,
running totals and other sequence-dependent operations still need order evidence.

An unconditional row counter such as `seq_no + 1;` can use the declared
sort order of a single SET input in idiomatic PySpark. If the sort keys
can tie, `SAS-ORDER-003` warns that remaining input values break ties.
For a grouped PROC SQL summary, the compiler can recover the exact sequence
when all ORDER BY terms are projected and include every grouping key.
This applies to one row per group and excludes remerged detail rows.

When BY keys can tie, supply a verified observation sequence for operations
that depend on which row comes first. The compiler can also use a declared
unique key covered by the sort keys. A single SET with implicit output can
carry order through filtering and renaming when the relevant columns survive
unchanged. Idiomatic PySpark also carries this order to a destination with
a single explicit OUTPUT site outside loops. A consuming SET can use KEEP=
or DROP= to hide a tie breaker from its output while the compiler reads it
internally for the window. Removing or reassigning the sequence in a
materialized intermediate table loses that evidence. Without a
deterministic order, dependent steps can raise
`SEM-ORDER-REQUIRED`.

With `--spark-lazy-work`, PROC SORT can recover input order from a WORK table
created directly by a single INPUT and DATALINES block without executable
transformations. Unless an explicit sequence is supplied, `NODUPKEY`, `NODUP`
and `NODUPRECS` use the original line order to break ties. The ordinal remains
private to the sort and never appears in the WORK or `DUPOUT=` schemas.

In idiomatic PySpark, `NODUPKEY` without a known observation order warns with
`SEM-SORT-TIES`. Generated Python also marks the affected step with
`# WARNING SAS-ORDER-001`, including the SAS line, input dataset and BY keys.
If conflicting rows matter, review the survivor rule. Use a window partitioned
by the original keys and order it by the approved tie-breaker, resolving any
remaining ties. Adding the tie-breaker to the partition keys changes which
rows count as duplicates. For ordinary native deduplication into a new target, Spark can
select any survivor using `dropDuplicates`. SAS character keys are compared
after trimming trailing blanks and treating nulls as blanks. For `DUPOUT=`,
a shared window ranks rows by input values in column order. This produces
complementary outputs, but the survivor can differ from the first SAS row.
Supply `--observation-order order.csv` to the **Lua compiler** when that
choice matters. The compiler uses this metadata to choose windows and
MERGE strategies. A change to the sequence requires regenerating the script.

With idiomatic native inputs, PROC SORT supports mixed numeric and character
keys, descending keys, output renames and verified duplicate selection. Use
`--spark-write-order preserve` to request a final sort before writing. The
default skips that final sort while retaining the windows needed for selection.
`SAS-WRITE-ORDER` reports skipped final sorts and their keys, including SQL
`ORDER BY` on table creation. `SAS-WINDOW-001` flags global windows that
can move all rows to one partition. Delta readers must still request any
required presentation order.

`NODUP` and `NODUPRECS` compare each record with its predecessor within
the sorted BY group. With verified order, a sequence A, B, A retains both
copies of A. With no sequence metadata, idiomatic mode orders ties by row
values and emits `SEM-SORT-TIES` and an inline `# WARNING SAS-ORDER-002`.
This can bring the A records together and change duplicate counts. Review
the order when adjacency matters. Strict mode still requires verified order.
A sequence explicitly marked synthetic is excluded from record comparisons.

In idiomatic mode a conditional `DELETE` outside a counted loop filters
observations at that point in the DATA step. When a step fails, dependent
steps report `SEM-BLOCKED` with the original failure line.

The compiler can follow unique keys through a left-preserving MERGE and
an ordered SQL lookup with a unique right key. A counted loop with one
OUTPUT site extends the input sequence with the loop index when both
survive the projection. For a numeric BY key, a zero reset on FIRST.,
a sum statement and an output on LAST. can become a grouped sum. An
assignment from the last iteration can use `max_by` or `min_by` on the
index. More complex cases use the existing ordered execution path.

In-place `NODUPKEY`, `NODUP` and `NODUPRECS` change the rows. They require
either PySpark's `minio-delta` profile or the Iceberg
provider with `spark_output_policy='replace'`. With `DUPOUT=`, rejected rows
are written before the source is replaced. These are two separate writes.
Use a distinct `OUT=` for Parquet or Hive deduplication, for dataset options
on the in-place input or output, or when the source must remain unchanged.

#### Keeping rejected rows for duplicate analysis

```sas
proc sort data=orders out=unique_orders nodupkey dupout=duplicate_orders;
  by customer_id order_id;
run;
```

With a verified input sequence as described above, for a key with three
observations, the first goes to `unique_orders` and the other two go to
`duplicate_orders`. With `NODUP` or `NODUPRECS`, only adjacent matching
records in the sorted stream are removed. Both outputs support their own
`KEEP=`, `DROP=` and `RENAME=` projections. The duplicate target must differ
from both the input and the survivor target. A duplicate table with no matches still
has the projected schema.

The generated PySpark branches share a ranked DataFrame. The non-lazy
window path persists it until both writes finish. Standalone SQL and generic Iceberg
replacement use separate statements. The writes are independent. After
`run(spark)`, read the named output directly or reference it in a later SAS step.

```python
duplicates = spark.table("duplicate_orders")
duplicates.groupBy("customer_id", "order_id").count().show()
```

The returned list from `run` still contains query results only. To include
the duplicates in that list, follow the sort with
`proc sql; select * from duplicate_orders; quit;`.

Spark targets accept `TAGSORT` with the warning `SEM-SORT-TAGSORT`.
Spark manages sort memory and disk spilling. The option leaves the generated
sort unchanged and provides no guarantee about temporary storage.

Idiomatic PySpark compiles PROC TRANSPOSE to DataFrame aggregations and an
observation-order window for LET. Supply `DATA=`, `OUT=`, one `ID`, and an
explicit `VAR` list. All VAR columns must share a SAS type and character VAR
columns must have the same length. Optional BY grouping uses the existing
sort metadata rules. Spark excludes missing IDs and checks for undeclared
nonmissing IDs when the job executes. Duplicate IDs within a BY group fail
unless LET is specified with a verified observation order.

The pivot schema is determined at compilation from the supplied ID values
and output column names. Automatic ID discovery, formatted-ID naming, and
multi-ID transposes are outside this subset. A wide ID domain increases the
number of aggregate expressions and output columns. Give the Lua API a map
keyed by normalized source dataset and ID column.

```lua
transpose_domains = {
  ['work.orders'] = {
    year = {
      {value=2024, column_name='_2024'},
      {value=2025, column_name='_2025'},
    },
  },
}
```

The CLI reads the same metadata using `--observation-order order.csv` and
`--transpose-domains domains.csv`. The optional order fields are blank when
unused. Use a pipe-separated column list and a leading minus for descending
sort keys.

```csv
dataset,sequence,sorted_by,unique_by,synthetic
work.orders,obs_seq,region|-customer,,true
work.customer_details,,region|-customer,region|customer,
```

```csv
dataset,id,type,value,column_name
work.orders,year,numeric,2024,_2024
work.orders,year,numeric,2025,_2025
```

### Macros and inline data

Before parsing DATA steps and PROCs, both Spark targets expand macro calls
from definitions in the source. Definitions and variable names are
case-insensitive. Calls bind positional or named arguments and defaults,
substitute references such as `&name.`, and can call other macros from
their bodies. The expanded SAS is then compiled as one program.

The CLI expands `%include "rules/defaults.sas";` at compile time. Place the
files in the input directory or its subdirectories. Relative paths resolve
from the file containing the directive. Nested includes and double-quoted
paths containing macro references work. A skipped macro branch never opens
its includes. The CLI checks paths with LuaFileSystem on the compiler host.
Absolute paths, symbolic links, recursion, more than 1,024 includes or more
than 8 MiB of included source receive diagnostics. Generated standalone jobs
do not read these files. Lua callers supply an `include_resolver(path, parent)`
function returning source text and a canonical file ID, or nil and a message.
Diagnostics in included code point to the original include site.

PySpark reports `SAS-OPTIONS-IGNORED` for each executed SAS `OPTIONS`
statement site, including settings in macro bodies. This ignores row limits such as
`OBS=` and `FIRSTOBS=` and date settings such as `YEARCUTOFF=`. Set any
required row limits explicitly and use `--yearcutoff` for two-digit years.

With an explicit `--spark-schema`, a resolved, quoted directory declaration
such as `libname sales "/data/sales";` receives `SAS-LIBNAME-MAPPED`.
The Spark catalog determines storage. The SAS path is used to identify
directory aliases. This mapping passes `--fail-on-incomplete`.
Unsupported engines, connection options, unresolved bindings and declarations
without a schema mapping still receive `SAS-LIBNAME-IGNORED` and block that
check. With no mapping, `set sales.orders;` reads `sales.orders` in Spark.

#### Review unsupported macro calls in PySpark

Both PySpark modes emit a `MACRO-STUB` warning for an unknown macro call or
an unsupported function such as `%sysfunc(custom_cutoff())`. No flag is required.
When the rest of the program is valid, conversion continues. Search the
generated Python for `# WARNING MACRO-STUB`. Calls to the same function
share one editable definition. Each invocation in `run()` includes the
original SAS call and line number in a comment.

```sas
%let cutoff=%sysfunc(custom_cutoff());
%audit(stage=started);
data want;
    set src;
    if order_date >= &cutoff.;
run;
```

Implement `stub_sysfunc_custom_cutoff(spark, *args)` to return a SAS day number
and `stub_macro_audit(spark, *args)` to perform the audit. Arguments
arrive as expanded SAS text in source order, including `"stage=started"`.
These are driver calls. A statement call inside a DATA step runs before
the step. If the original macro generated row-level SAS code, integrate
that logic into the corresponding DataFrame transformation.

An unimplemented function raises `NotImplementedError` when reached.
Earlier steps may already have written data. Complete the functions before
running the job. Review the arguments and source comments for secrets
before sharing it.

Bare scalar uses are numeric. Double-quoted references use text. When a
character width must be inferred, the compiler budgets 200 bytes per
unresolved value. Specify `LENGTH` to set the destination width explicitly.
An unresolved value cannot choose a macro `%IF` branch, set macro `%DO`
bounds or supply an identifier. These cases still need compile-time values.
Malformed calls, undefined variables and unrelated errors retain diagnostics.

For batch migrations, `result.ok` indicates conversion completed.
Jobs with stubs have `result.sql.authoritative=false`,
`result.sql.requires_python=true` and a `result.sql.macro_stubs` list.
SQL-only output cannot carry Python placeholders.

#### Keep %LET values in generated PySpark

Use `--retain-macros` with `cli/sas2pyspark` (Lua API `retain_macros=true`).
It includes **all executed %LET assignments**, even unused values, in the
Python source. Check for secrets before sharing the generated file. Repeated
assignments have distinct suffixes such as `SAS_RATE_2`. A skipped macro
branch contributes no assignments.

```sas
%let src=orders;
%let measure=amount;
%let factor=2;
%let dest=scored;
%let enabled=1;
%let unused=archive;
%if &enabled %then %do;
  data &dest;
    set &src;
    total=&measure * &factor;
  run;
%end;
```

Save this example as `job.sas` and generate an importable module.

```sh
lua cli/sas2pyspark -i job.sas -s examples/getting_started/inputs.csv \
  -t pyspark --spark-profile generic --spark-fidelity idiomatic \
  --retain-macros -o - > job.py
```

Check the `# %% SAS macro defaults` section and the keyword arguments of
`run`. In an existing Spark session, you can call

```python
from job import run
run(spark, sas_src="payments", sas_measure="cost", sas_factor=3, sas_dest="adjusted")
```

Use compatible schemas for overrides. In this example `payments` needs
`id`, `cost` and `discount` with the same types as the example input.
Identifier arguments accept ordinary names, with a library prefix when the
original variable includes one. The SQL and output manifest reflect the
compiled defaults. The Hive and Delta profiles also expose arguments such as
`--sas-factor` to `spark-submit`.

Use idiomatic PySpark for runtime table and column names in eligible DATA
step and PROC SQL DataFrame plans. Ambiguous references and SQL fallback
plans can require recompilation. Values controlling macro expansion such as
`enabled` are checked against their compiled values. Change them in the SAS
source and recompile to select another branch.

Unused assignments also get keyword arguments and, on Hive and Delta,
CLI flags. Their overrides have no effect until the job uses them. Numeric
literals become integers or floats. Zero-padded integer codes, arbitrary
expressions and other text stay strings. After adding a reference, recompile
and check the signature because actual usage takes precedence.

With `--retain-macros`, a valid literal `%let start=mdy(01,01,2026);`
gets a Python `date(2026, 1, 1)` default even if unused. Pass
`sas_start=date(2026, 1, 2)` to `run` or `--sas-start 2026-01-02` on the
Hive and Delta command line. Eligible idiomatic expressions call
`SAS.mdy(sas_start.month, sas_start.day, sas_start.year)` after Spark starts.
Quoted references use the same date with the original MDY formatting.
Spark output retains SAS numeric day semantics. The distinct
`%sysfunc(mdy(1,1,2026))` form evaluates during macro expansion and
keeps its numeric day argument, with a readable date calculation for the default.

In idiomatic mode with `--retain-macros`, the following dependencies are
evaluated on the driver each time `run` is called.

```sas
%let valdate=mdy(01,01,2026);
%let date_2=mdy(month(&valdate),15,year(&valdate));
%let date_3=intnx("months",&date_2,-11,'sameday');
```

The defaults block shows how each date depends on earlier values. For example,
`SAS_DATE_2 = SAS.macro_date(SAS_VALDATE, day=15)` uses the original date.
Override `sas_valdate` to recompute both dates in DATA steps and PROC SQL.
Direct date aliases such as `%let copy=&valdate.;` and whole MDY components
such as `%let start=mdy(1,1,&yr.);` also follow their source values. When
a dependent parameter is exposed, passing it explicitly overrides its
calculated value for that call. A later reassignment of the source macro
does not change the binding used by an earlier assignment.

The supported forms use the same base for MONTH and YEAR, a literal day,
or a literal monthly shift with SAME, SAMEDAY or S alignment. The base may
also be a four-digit-year SAS date literal, a SAS day number or a numeric
`%sysfunc(mdy(...))` result. Monthly shifts clip to the last day of shorter
months. Quoted or structural uses of derived expressions can require
recompilation to preserve their original SAS source text.

#### Default macro handling

With `--spark-profile minio-hive`, numeric scalar literals supplied by a macro
and references inside double-quoted string literals can become typed,
keyword-only Python arguments. The generated job binds their values with
`spark.sql(..., args=sql_parameters)`. For the pricing example:

```python
run(spark, partitions=layouts, sas_min_qty=2, sas_max_discount=0.10)
```

The same overrides work as application arguments after the script name in
`spark-submit 01_pricing_X.py --sas-min-qty 2 --sas-max-discount 0.10`.
Run the script with `--help` to list its parameters. Omitting an argument
uses the corresponding module-level Python variable, such as `SAS_MIN_QTY`
or `SAS_MAX_DISCOUNT`. Edit these assignments at the top of the generated script
to set defaults for subsequent launches. Regenerating the script restores the
values from SAS. Each distinct invocation of a parameterized
branch such as `%tier_rule` can supply its own tier and rate. A macro whose
entire expansion is an eligible ascending PROC SORT generates a reusable
DataFrame function such as `macro_sort_by`.

In idiomatic `minio-delta` and `minio-hive` jobs, the compiler also preserves
eligible list macros as reusable Python functions. For example, the SHOP
`%region_tables` loop uses `%scan(&list, &i)` for both the table suffix and
the equality filter on the grouped character key. Its generated
[`macro_region_tables`](examples/shop_idiomatic/04_region_tables.py) accepts
one sequence, shares the aggregation and writes every requested group,
including empty ones. The corresponding
[`macro_stack`](examples/shop_idiomatic/06_probe_macro_runtime.py) builds the
SET inputs from the same naming template. Pass the same list to both jobs.

```sh
spark-submit 04_region_tables.py --sas-regions NORTH SOUTH EAST WEST CENTRAL NEW
spark-submit 06_probe_macro_runtime.py --sas-regions NORTH SOUTH EAST WEST CENTRAL NEW
```

Python callers can pass `run(spark, sas_regions=["EAST", "NEW"])`.
Omitting this argument uses the SAS list defaults. Elements must contain
only ASCII letters, digits and underscores, be unique ignoring case and
produce valid table identifiers. Matching data values remains case sensitive.
The summary trims trailing blanks before grouping and restores the declared
width for short keys. The Delta projection records SAS formats in column
metadata under `sas_format`. The Hive writer still requires partition
layouts for each new output. Changing a list does not remove old tables.

The compiler checks the provenance of both substitutions and requires one
compatible grouped query per item. A dynamic SET list requires plain inputs
with the same ordered columns. SQL statements and manifests describe the
compile-time defaults. Other macro shapes retain compile-time expansion.

The parser tracks the origin of each scalar reference. A single-quoted
`'Invalid price (&unit)'` stays literal. Outside the supported list patterns, SAS identifiers, macro control flow,
and expressions that determine the compiled program structure still resolve
during compilation. Recompile after changing those. The raw SQL sidecar
contains the compiled defaults.

`%local` declares blank variables in the current call and shadows names
in outer scopes. A declaration preserves any value already set in the
current call, including parameters. `%let` updates the nearest existing
variable or creates it in the current scope. `%global` declares a variable
in the outer scope. Plain `%put` messages with compile-time substitutions
appear in the conversion log as `MACRO-PUT`. Avoid logging sensitive values.

The pre-pass supports `%if/%then/%else`, grouped and counted `%do/%end`,
optional `%by`, `%do %while(...)` and `%do %until(...)`. Conditions accept integer truth and
scalar comparisons. Nested macro functions can use `%length(text)`,
`%scan(text, index[, delimiters])` with ASCII delimiters, and
`%eval(expression)` with decimal integers, parentheses, and `+ - * /`.
`%sysevalf` accepts fractional arithmetic, one symbolic comparison and
optional BOOLEAN, INTEGER, CEIL or FLOOR conversion. `%upcase`, `%lowcase`,
simple balanced `%str` text including commas and spaces, and
`&&prefix&index` with a compile-time suffix are supported.

`%sysfunc` supports MDY with a four-digit year, COUNTW with ASCII delimiters,
date PUTN and date INTNX. Supported INTNX intervals are DAY, WEEK, MONTH,
QTR and YEAR with beginning, middle, end or same alignment. Date output
formats include DATE9., YYMMN6., YYMMDDN8., YYMMDD10., E8601DA. and MONYY7.
For idiomatic PySpark jobs with macro parameters (including lazy WORK),
plain scalar `%sysfunc(today())`, `%sysfunc(date())` and quoted
`"&sysdate9."` can read the driver calendar date once per `run()`.
For example, `%let d=%sysfunc(today()); data dst; day=&d; run;` accepts
`run(spark, sas_d=23435)` or `--sas-d 23435` for 29 February 2024.
The numeric unit is days since 1 January 1960. For reproducible reruns,
override every related parameter together or compile with
`--batch-date 2024-02-29` (Lua option `batch_date='2024-02-29'`).

When the date controls macro branches, names, formatted expansions or
other compile-time logic, the compiler keeps one date across the program.
Without a pinned date, `MACRO-TODAY` warns about the host date and
`--fail-on-incomplete` blocks publication. Recompile with the intended
batch date. The option only affects macro expansion. DATA-step `today()`
still uses Spark's date.

#### Runtime values from SQL and CALL SYMPUTX

```sas
%let month_end=%sysfunc(intnx(month,'31JAN2024'd,1,end),date9.);
proc sql noprint;
  select distinct customer_id into :ids separated by ','
  from eligible order by customer_id;
  select customer_id into :best1-:best10
  from scores order by score desc, customer_id;
quit;
data _null_;
  set orders end=done;
  if done then call symputx('last_order',order_id);
run;
data selected;
  set orders;
  if customer_id in (&ids.);
  month_end="&month_end.";
  leader=&best1.;
  last_id=&last_order.;
run;
```

PySpark supports one unformatted numeric or character expression per
`SELECT ... INTO`. The scalar form reads the first row. Supply ORDER BY
when selection or list order matters. Unordered multirow captures issue
`SAS-INTO-ORDER`. A bounded ascending name range can declare up to 10,000
names. Reading an unassigned name stops the job with a diagnostic.
SEPARATED BY captures at most 65,534 bytes or elements and returns empty
text for zero rows. A comma- or space-separated list can be the sole
operand of IN or NOT IN with matching element types. Prefer a join for
large key sets, since macro captures move values to the driver.

In `DATA _NULL_`, place consecutive CALL SYMPUTX statements at the end or
guard them with one final IF, optionally using a DO group of calls.
The name must be a quoted identifier.
G, L and F scope arguments are accepted. The last matching observation
supplies the value, so declare the original sequence with
`--observation-order`. Empty scalar queries and calls reached by no rows
raise a runtime error. Numeric missing values remain NULL in expressions.
Captured text is stripped of surrounding spaces. Double-quoted references
default to a 200-byte allowance per substitution. Use LENGTH for long text.

These captures work in subsequent DATA steps or SQL statements in the
generated Python job, including `--standalone`. Macro control flow,
identifiers and include paths still require compile-time values. The Lua
bundle marks `result.sql.requires_python`. Execute `result.sql.python`
so the driver resolves the bindings before each consuming step.

When expansion changes the source, `result.ast.expanded_source` contains the
text fed to the parser. Each `result.ast.source_map` entry has
`expanded_start`, `expanded_end`, `source_start`, and `source_end` byte offsets.
`direct` identifies bytes copied verbatim. The compiler maps parser and
semantic diagnostics back to the original SAS input.

Spark supports DATALINES, DATALINES4, CARDS and CARDS4 with one list INPUT record
per line. Whitespace is the default delimiter. Use `INFILE DATALINES DLM='|'
DSD;` for quoted pipe-delimited data. `DSD` also handles empty fields. Use
`TRUNCOVER` or `MISSOVER` to fill missing trailing fields on short lines.
INPUT supports bare `$` and colon-modified character, date, and basic numeric
informats such as `:$40.`, `:date9.`, and `:comma14.2`. Put any separate
INFORMAT declaration before INPUT. Character data uses ASCII byte lengths.
Use `:$CHAR3.` to keep a literal period as a character value padded to
three bytes. With the ordinary `:$3.` informat, a lone period becomes blank.
The compiler diagnoses unsupported input forms such as fixed-column input.

```sas
data work.example;
  length city $12;
  input id city $;
  datalines;
1 Boston
2 Toronto
;
run;
```

Writing a Spark SQL or generic PySpark file also writes one CSV per block under
`<output>.datalines/`. The files contain the SAS column names, typed input
values, and an internal observation ordinal for order-sensitive SAS operations.
Ordinary numeric missing values become empty CSV cells and SAS dates retain
their numeric day counts. Spark SQL reads the file and parses the records with
`FROM_CSV`. Eligible PySpark steps use `spark.read.schema(...).csv(...)`.
[Spark 3.5 CSV reader options](https://spark.apache.org/docs/3.5.7/sql-data-sources-csv.html)

```sh
lua cli/sas2pyspark --input ../sas_sample/01_inputs.sas --target pyspark --output 01_inputs.py
```

The MinIO/Hive profile embeds typed DATALINES by default. Pass
`--datalines-uri s3a://raw/import` to emit CSV sidecars with that runtime prefix.

Use `--target spark --output 01_inputs.sql` for SQL. Programs with only inline
inputs can omit `--schema`. The default paths are absolute local file URLs.
Use `--datalines-dir` to choose where the compiler writes the CSVs. For a
distributed Spark run, use `--datalines-uri` to point the generated code at a
directory accessible to the cluster, and copy the emitted CSVs there with
their original filenames. Plain standard output uses inline VALUES unless you
specify `--datalines-dir`.

For Lua embedding, set `spark_datalines_uri` to enable CSV output and write
each entry's `content` from `result.sql.datalines_files` at its indicated
`path`. Each entry also has a filename in `name`. The Lua API performs no
file writes and retains inline VALUES by default.

### Row-wise functions

Both Spark targets support explicit argument lists for `MIN`, `MAX`,
`COALESCE`, `COALESCEC`, `SUM`, `MEAN`, `N`, `NMISS`, `CMISS`, `STD`, `VAR`,
`MEDIAN`, `SMALLEST`, `LARGEST` and `RANGE` in DATA steps and PROC SQL. For example, `min(rate, 0.15)` caps a
rate at 0.15 and returns 0.15 if the rate is missing. `coalesce(rate, 0)`
supplies a default. Ordinary numeric missing values map to Spark NULL.
`COALESCEC` skips blank strings and honors the declared DATA-step target
length, with a default of 200. PROC SQL also accepts character arguments
to `COALESCE` when all arguments have the same SAS type.

The row statistics skip NULLs. Sample `STD` and `VAR` require at least two
observed values. `MEDIAN` averages the middle pair for even counts.
`largest(2, x, y, z)` selects the second largest observed value, including
duplicates. Ranks are one-based. Invalid or unavailable ranks return NULL.
In PROC SQL, single-argument `STD` and `VAR` still summarize groups.
`IFN` and `IFC` accept comparisons directly, as in `ifn(x > 0, x, 0)` or
`ifc(code =: 'AB', 'match', 'other')`. A comparison produces true or false
even when an operand is missing. For a numeric test such as
`ifn(x, 1, 0, -1)`, a missing `x` selects the fourth argument, or the false
branch when the fourth argument is omitted.

In PROC SQL, `min(rate)`, `max(rate)`, `sum(rate)`, `mean(rate)`,
`n(rate)`, `nmiss(rate)`, and `range(rate)` summarize rows across the
current group or query. Their multi-argument forms operate on the current
row and can also be nested in aggregate calls, as in `max(min(rate, 0.15))`.
Use comma-separated arguments. [SAS PROC SQL summary functions](https://support.sas.com/documentation/cdl/en/sqlproc/63043/HTML/default/p0xwc73ekemkapn1byhceqrwrisb.htm)

### Character functions, formats, and informats

DATA steps and PROC SQL support `||` for concatenation. Stored character
variables retain their SAS byte widths, including trailing blanks. Use
`strip(code) || suffix` to remove leading and trailing spaces from the
first operand. Arithmetic binds more tightly than concatenation, which
binds more tightly than comparisons.

Numeric inputs to `COMPRESS` and `||` use BEST12. conversion, including a
period for numeric missing values. A SAS date stores a day count and a
datetime stores a second count. Use PUT to select a display format.

```sas
data report;
  set orders;
  year_text = compress(year(order_date));
  period = compress(year(order_date) || '-' || put(month(order_date), z2.));
  date_text = compress(put(order_date, date9.));
  stamp = compress(put(created_at, datetime20.),, 'kd');
run;
```

For 29 February 2024, the first three expressions yield `2024`, `2024-02`
and `29FEB2024`. The last expression keeps digits from the formatted
timestamp. Use `datepart(created_at)` to extract a date before calling YEAR
or MONTH on a datetime.

The Spark SQL target implements SCAN, SUBSTR on the right-hand side, COMPRESS,
CATX, INDEX, and PRXMATCH in DATA steps and PROC SQL. Its SCAN and COMPRESS
support a subset of SAS modifiers with constant character lists. Its CATX
accepts character arguments. Its PRXMATCH accepts a constant SAS `/pattern/`
with Java-compatible syntax and optional `i`, `m`, `s`, or `x` flags.
SQL-only compilation rejects unbalanced pattern delimiters. Java validates the
remaining regex syntax at execution. For PySpark, simple literal searches stay
native. General patterns use the portable Python kernel and unsupported or
invalid expressions return NULL by default. This includes Java-only constructs
such as Unicode property escapes.
INDEX and PRXMATCH return one-based UTF-8 byte offsets and zero when there is no
match. Spark string literals preserve SAS text such as `'${name}'` regardless
of Spark SQL variable substitution.

PUT and INPUT accept constant SAS format specifications such as `date9.`,
`yymmdd10.`, `comma14.2`, and `$char12.`. PROC FORMAT VALUE and INVALUE
definitions support exact values, inclusive or exclusive ranges, and OTHER. The compiler
emits CASE expressions for custom mappings. An undefined format,
overlapping ranges, or an unsupported format option receives a diagnostic.
DATA-step FORMAT and INFORMAT declarations are available to downstream
steps and are recorded in the output manifest alongside storage metadata.

### Direct runtime calls and native execution

```python
from pyspark.sql import functions as F
from sas_runtime import functions as S

x, y, text = F.col("x"), F.col("y"), F.col("text")
result = df.select(
    S.put(x, "z5.").alias("code"),
    S.input(text, "comma12.2").alias("amount"),
    S.put(x, "band.", rules={(None, 0): "low", (1, 5): "mid", ...: "other"}).alias("band"),
    S.input(text, "flag.", rules={"yes": 1, "no": 0, ...: None}).alias("flag"),
    S.cmiss(x, y, text).alias("missing_count"),
    S.median(x, y).alias("midpoint"),
    S.datetime().alias("run_seconds"), S.time().alias("clock_seconds"),
)
```

Use Python literals for format names. `PUT` supports zero-filled `Zw.d`,
ordinary numeric widths, COMMA, character widths, HEX and $HEX. `INPUT`
accepts ordinary numeric, BEST, COMMA and character widths. Both support
DATE9., MMDDYY10., DDMMYY10., YYMMDD10. and E8601DA10. For custom rules,
a tuple represents an inclusive range with optional open endpoints.
The key `...` represents OTHER. Use a leading `$` for a character VALUE
source or character INVALUE result. Overlapping ranges raise ValueError.
`datetime()` uses local wall-clock seconds from 1960 and `time()` returns
seconds since midnight, both in the Spark session time zone.

The compiler uses Spark expressions for common case, length, whitespace,
integer, rounding and conditional functions. Literal word options,
two-argument FIND, byte SUBSTR, TRANWRD and TRANSTRN have native paths.
Simple literal PRX substitutions such as `s/foo/bar/` with count -1 use
REPLACE. More complex patterns and dynamic options can require Python.
Mixed CAT calls use native type handling. The optional `character_only=True`
shortcut is for calls where every argument is character data.

### Spark–Delta formats and numeric execution

The [coverage CSV](docs/spark-delta-function-coverage.csv) describes standard
SAS calls on the PySpark `minio-delta` target. `sas_runtime/format_registry.py`
defines supported widths, directions and date parsing rules. After editing it,
run `python3 sas_runtime/format_registry.py` to refresh the Lua table.
The Delta comparison suite checks that both copies agree.

| Family | Supported forms |
| --- | --- |
| Numeric output | Plain widths, COMMA, COMMAX, DOLLAR, NLMNY, PERCENT, Z, BEST and HEX. COMMA uses half-away-from-zero formatting for decimal ties. Negative percentages use parentheses. |
| Date output | DATE5. through DATE11., MONYY5. through MONYY7., YYMMDD6./8./10., YYMMDDN6./8., DDMMYY8./10., MMDDYY8./10., WORDDATE3.–32. and E8601DA10. |
| Time output | TIME widths 2–20 and DATETIME widths 16–40. Fractional seconds need room for the decimal point and requested precision. SAS values represent seconds, with DATETIME measured from 1960-01-01. |
| Character output | Character widths, $CHAR, $UPCASE and $HEX. |
| Input | Numeric widths, BEST, COMMA, COMMAX, DOLLAR, PERCENT, character widths, calendar dates including MONYY, TIME, DATETIME and common ANYDTDTE forms. |

Both strict and idiomatic PySpark support `YYMMN4.` and `YYMMN6.` for output.
A FORMAT statement records display metadata. Spark shows the underlying
numeric SAS date unless you request a formatted string.

```sas
format year_month yymmn6.;
year_month = mdy(01,15,2026);          /* 24121 days since 01JAN1960 */
month_text = vvalue(year_month);       /* "202601" */
```

`put(year_month, yymmn6.)` returns the same text without requiring a FORMAT statement.

A preceding numeric FORMAT or INFORMAT makes a quoted blank in the first
assignment numeric missing. The following step also accepts `''` in place of
the numeric missing value `.`.

```sas
data work.test;
    set work.test;
    format checkout_yearmonth yymmn6.;
    if missing(checkout_date) then checkout_yearmonth = .;
    else checkout_yearmonth = mdy(month(checkout_date),15,year(checkout_date));
run;
```

For this in-place step, idiomatic PySpark with native inputs keeps the
original Spark date, timestamp or string in `checkout_date`. Date arithmetic
uses a temporary day count. Only `checkout_yearmonth` is added to the output.

Idiomatic PySpark additionally accepts `B8601DA8.` for both INPUT and PUT.
Additional PUT formats include `YEAR2.`, `YEAR4.`, `JULIAN5.`, `JULIAN7.`,
`JULDAY3.`, `YYMM5.`–`YYMM7.` and `MMYY5.`–`MMYY7.`.
For example, `put(day, yymmn6.)` returns `202402` for 29 February 2024.
The table lists the supported widths for separator suffixes.

| Families | N (no separator) | B (space), C (colon), D (dash), P (period), S (slash) |
| --- | --- | --- |
| YYMM, MMYY | 4, 6 | 5, 7 |
| YYMMDD, MMDDYY, DDMMYY | 6, 8 | 8, 10 |

The shorter width uses a two-digit year. The additional separator formats
are for display. Existing informats such as `DATE9.` and `YYMMDDN8.` still
parse dates into SAS days since 1960. Deploy the matching `sas_runtime`
for generated Python jobs.

PERCENT rounds at two extra decimal places before shifting the decimal point.
The [PERCENT informat](https://support.sas.com/documentation/cdl/en/leforinforref/64790/HTML/default/n04gd7u98i0arzn17562whq5tow2.htm)
scales values with a percent sign. For example, `28.5%` reads as `0.285` and
`28.5` reads as `28.5`. COMMAX uses a decimal comma and period grouping.
NLMNY uses a fixed currency layout for `en_US` (default), `en_GB`, `de_DE` or
`fr_FR`. Set the compiler option `locale`, CLI flag `--locale` or keyword
`locale` on `S.put` and `S.putn`. No exchange rate conversion is performed.

TIME reads hours and minutes with optional seconds, fractions and AM/PM.
DATETIME reads an English DATE followed by a colon or spaces and a clock.
MONYY uses day 1. WORDDATE uses English names, abbreviated as needed.
Widths below 12 use a month alone. Narrow layouts approximate SAS.

For a variable-length record, `data _null_; set src; put s $varying32. n; run;`
returns a query DataFrame with one string column named `line`. The compiler
supports one final [formatted PUT](https://support.sas.com/documentation/cdl/en/lrdict/64316/HTML/default/a000193609.htm)
of this form. File output, pointer controls and scalar PUT calls with
`$VARYING` are unsupported. Idiomatic output uses the Column builder
`SAS.varying(F.col("s"), F.col("n"), 32)`. Lengths are clamped to the field
width in UTF-8 bytes. Supply lengths on character boundaries.

`ANYDTDTE32.` accepts compact and separated numeric dates, English abbreviated
month names and common date-time strings. It reads the date component. It
does not implement every SAS locale or time-only input. Ambiguous dates use
MDY by default. Two-digit years use the 100-year window starting in 1926.
Override these choices with compiler options `datestyle='DMY', yearcutoff=1950`
or CLI flags `--datestyle DMY --yearcutoff 1950`. The accepted orders are MDY,
DMY and YMD. The Python APIs take the same keyword arguments.

```python
S.input(F.col("raw"), "ANYDTDTE32.", datestyle="DMY", yearcutoff=1950)
S.put(F.col("score"), "band.", rules={(0, 10, "[)"): "low", (10, 20): "high", ...: "out"})
```

The optional third tuple element specifies inclusive or exclusive endpoints
using `[]`, `[)`, `(]` or `()`. Two-element ranges remain inclusive.
In SAS, `0 -< 10` corresponds to `(0, 10, "[)")`. Use a constant format name
for custom catalogs. Column-valued built-in names use Python kernels.

Standard numeric and mixed CAT, CATS, CATT and CATX calls use Spark expressions.
Numeric fields use the same width-fitting BEST12. expression as PUT with
padding removed, including in [CAT](https://support.sas.com/documentation/cdl/en/lefunctionsref/63354/HTML/default/p0wism8jqta3qmn1swtpxrs71e9a.htm).
The optional Python checksum extension `missing=` still uses a UDF.
The compiler folds constant integer remainders and tracks integral results
such as YEAR and MONTH. MOD and MODZ handle zero divisors and insufficient
precision with NULL. MOD also compensates for floating-point errors near
multiples of the divisor. BEST and implicit numeric conversion approximate
SAS significant-digit selection, especially for narrow fields and exponents.
Overflowing fields can display asterisks. A native plan does not imply
bit-for-bit SAS parity.

See [Delta validation and benchmark results](docs/spark-delta-validation.md)
for the comparison procedure and timing methodology.

Numeric INPUT and INPUTN map overflow to NULL, including exponent overflow
such as `1E999`. Character INPUT and PUT widths count UTF-8 bytes. A partial
final code point is dropped and any unused bytes are filled with spaces.
For example, `$CHAR1.` applied to é yields a blank, and `$CHAR2.` preserves é.
Literal and dynamic `$HEX.` encode all bytes before fitting the output width.

### Errors and random-number portability

Python scalar kernels normally map arithmetic, lookup, attribute, type and
value exceptions to NULL. To propagate those exceptions, construct the
expressions or register the generated job's SQL functions within the scope.

```python
with S.strict_errors():
    result = df.select(S.divide(x, y).alias("ratio"))
result.show()  # Spark evaluates the captured policy when the job runs.
```

Manual SQL registration also accepts `S.register_sql(spark, ["divide"], strict=True)`.
The policy applies to Python scalar exceptions, including unsupported
dynamic PRX patterns. Explicit missing results and native Spark expressions
retain their own behavior. Previously registered UDFs keep their policy until
registered again.

SAS random streams are **non-portable**. Spark evaluates literal
`rand('uniform')` and `rand('normal')` natively. Python handles parameterized
and dynamic draws, plus `NORMAL`, `RANUNI`, `UNIFORM`, `RANBIN`, `RANEXP`,
`RANNOR` and `RANPOI`. Positive legacy seeds select a stream per Spark task
and partition. Nonpositive seeds use system randomness. Row order, partitioning,
worker reuse and execution plans can change the results. For exact replay,
persist SAS draws with stable row identifiers and join them into the job.

Supported RAND families include uniform, normal, Bernoulli, binomial,
Poisson, integer, exponential, beta, gamma, chi-square, lognormal, Weibull,
Student's t, F and table. Use `rand('binomial', probability, trials)` or
`ranbin(seed, trials, probability)`. Unsupported families and parameter
combinations return NULL by default. The Python kernels support strict mode.

### Extended SAS functions

The [coverage inventory](docs/sas-function-ownership.csv) lists each
compiler path and direct Python API. The following example uses a numeric
`id`, numeric measurements and character variables `a` and `b`.

```sas
data prepared;
  set source;
  label id='Customer code';
  format id z5.;
  display_id=vvalue(id);
  caption=vlabel(id);
  call sortc(a,b);
  spread=iqr(of x1-x4);
  cutoff=pctl(75,of x1-x4);
  position=whichc('A',a,b);
  event_id=uuidgen();
run;
```

* `CALL SORTC` sorts distinct mutable character variables using their original
  values. Idiomatic output uses Spark array sorting and zero-based element
  access. Retained targets are unsupported. In Python, `S.sortc(a,b)` returns
  an array Column. Select its elements to assign the results together.
  `SCANQ` enables quoted words and `NLITERAL` quotes nonstandard SAS names.
* `VNAME`, `VLABEL` and `VVALUE` use variable references. Labels may come from
  the schema's optional LABEL column or a DATA-step LABEL statement.
  In Python use `S.vlabel("id", schema=df.schema)` or
  `S.vvalue("id", schema=df.schema)` with Spark field metadata containing
  `label` or `format`. An unlabeled variable uses its name. Numeric VVALUE
  defaults to an approximation of BEST12. Explicit formats use the supported
  PUT families. Binary UUIDs use `uuidgen(1,1)` with a constant binary flag.
  Spark controls warning logging.
* `INPUTC`, `INPUTN`, `PUTC` and `PUTN` take character format names.
  Constant names can use PROC FORMAT mappings, or `rules=` in Python.
  Dynamic names use Python for the supported built-in families, including
  fixed-width character, numeric, COMMA, date, hexadecimal and BEST forms,
  plus Z output. For example, `putn(id,'z3.',5)` overrides the width to five.
  Custom catalog lookup requires a constant name.
* `CHOOSEN` accepts negative positions from the end. `ORDINAL` includes
  missing values in the ordering. `WHICHC` and `WHICHN` return a one-based
  position, zero for no match and NULL for a missing search key.
* `CSS`, `CV`, `USS`, `GEOMEAN`, `HARMEAN`, `IQR` and `PCTL` work across
  values in one row and skip missing observations. PCTL uses SAS
  [definition 5](https://support.sas.com/documentation/cdl/en/lefunctionsref/63354/HTML/default/n1m9jbizvp3gwsn1lwf0snogk53i.htm).
  These functions accept explicit OF lists and numbered ranges in DATA steps.
* `COMPOUND(a,f,r,n)`, `MORT(a,p,r,n)` and `SAVING(f,p,r,n)` use fractional
  rates and one missing parameter. [COMPOUND](https://support.sas.com/documentation/cdl/en/lrdict/64316/HTML/default/a000245874.htm)
  requires a known rate. [NPV](https://support.sas.com/documentation/cdl/en/lrdict/64316/HTML/default/a000245922.htm)
  takes a percentage rate before frequency and cash flows. IRR takes frequency
  followed by cash flows and returns a percentage. Frequency zero selects
  continuous discounting. Rate solving uses a bounded search and bisection.
  Multiple roots can produce different answers from SAS. Unbracketed rates
  return NULL by default.
* `ARCOS`, `ARSIN`, `ATAN`, `ATAN2`, `COS`, `COSH`, `SIN`, `SINH`, `TAN`
  and `TANH` use native Spark math. Angles are in radians.

### Spark function coverage

The PySpark Python target registers the required `sas_runtime` functions
at the start of each generated job. The same scalar calls work in DATA-step
expressions and PROC SQL, including nested calls and predicates. By default,
the Spark driver and executors need the Python package. The
[`--standalone` option](#standalone-pyspark-jobs) copies the required
functions and their dependencies directly into the job and skips the six
functions that use `mpmath`. With the package installed, use
`from sas_runtime import functions as S` to call the functions directly with
PySpark Columns or Python literals. SQL-only export is unavailable for jobs
that use these Python-backed functions.

| Family | Supported calls |
| --- | --- |
| Numeric and rounding | `MOD`, `MODZ`, `DIVIDE`, `FUZZ`, `TRUNC`, `COMPFUZZ`, `CONSTANT`, `ROUNDE`, `ROUNDZ`, `INTZ`, `CEIL`, `CEILZ`, `FLOOR`, `FLOORZ`, `FACT`, `GAMMA`, `LGAMMA`, `DIGAMMA`, `TRIGAMMA`, `BETA`, `LBETA`, `ERF`, `ERFC`, `AIRY`, `DAIRY` |
| Calendar | `YYQ`, `DATEJUL`, `JULDATE`, `JULDATE7`, `QTR`, `WEEK`, `DATDIF`, `YRDIF`, `NWKDOM`, `HOLIDAY`, `TZONEID`, `TZONENAME`, `TZONEOFF`, `TZONES2U`, `TZONEU2S` |
| Intervals | `INTNX` and `INTCK` support DAY, WEEK, MONTH, QTR, SEMIYEAR, YEAR, HOUR, MINUTE, SECOND, WEEKDAY with custom weekends, SEMIMONTH, TENDAY, WEEKV, YEARV and retail 445/454/544 calendars, including applicable aliases, shifts, multiples and DT forms. Literal arguments use Spark expressions. Column-valued names or options use Python kernels and Python date limits. Interval inference and metadata helpers have a narrower scope. |
| Character | `LEFT`, `RIGHT`, `TRIM`, `TRIMN`, `STRIP`, `UPCASE`, `LOWCASE`, `PROPCASE`, `CAT`, `CATS`, `CATT`, `CATX`, `CATQ`, `LENGTH`, `LENGTHN`, `LENGTHC`, `LENGTHM`, `SCAN`, `COMPRESS`, `SUBSTR`, `SUBSTRN`, `SUBPAD`, `CHAR`, `FIRST`, `REPEAT`, `REVERSE`, `TRANWRD`, `TRANSTRN`, `TRANSLATE`, `COMPBL`, `IFC`, `CHOOSEC`. `COALESCEC` and `MISSING` use native Spark expressions. |
| Search, comparison and encoding | `INDEX`, `INDEXC`, `INDEXW`, `FIND`, `FINDC`, `FINDW`, `COUNT`, `COUNTC`, `COUNTW`, `VERIFY`, `COMPARE`, `COMPLEV`, `COMPGED`, `SPEDIS`, `SOUNDEX`, `QUOTE`, `DEQUOTE`, `BYTE`, `RANK`, `COLLATE`, URL and HTML encode/decode. `INDEX` uses a native Spark expression. |
| Character classes and Unicode | ASCII `ANY*` and `NOT*` position functions. Unicode `KLENGTH`, `KLENGTHB`, `KSUBSTR`, `KSUBSTRB`, `KUPCASE`, `KLOWCASE`, `KPROPCASE`, `KINDEX`, `KINDEXC`, `KVERIFY`, `KSCAN`, `KCOUNTW`, `KCOMPRESS`, `KTRANSLATE`, `KTRANWRD`, `KTRIM`, `KTRIMN`, `KSTRIP`, `KLEFT`, `KRIGHT`, `KBYTE`, `KRANK`, `KCVT` |
| Regular expressions | Portable `PRXCHANGE` and `PRXMATCH` with patterns or job-scoped handles, `PRXPARSE` with a compile-time pattern, and top-level CALL `PRXCHANGE`, `PRXSUBSTR`, `PRXNEXT`, and `PRXPOSN`. Supported adjacent same-row matches also enable `PRXPOSN` and `PRXPAREN`. In the direct Column API, `S.prxparse("s/a/b/")` validates a literal pattern. `S.prxparen` takes an explicit pattern and source. |

Coverage follows Spark's double and UTF-8 string representation. Exceptional
`DIVIDE` values use ordinary NULL. Numeric fuzzing, calendar edge cases,
and locale-dependent character behavior have no SAS comparison fixtures yet.
The date kernels use Gregorian years supported by Python. Calendar functions
default to a two-digit cutoff of 1920. Pass `--yearcutoff` to override it.
Time zone conversions accept IANA names and signed Spark offsets such as
`+05:30` and `-03:30`, with optional seconds and a maximum magnitude of 18 hours.
`BYTE` and `RANK` represent values 0–255 as Latin-1 code points in Spark strings.
`RANK` returns NULL outside this range. Use `KRANK` for Unicode code points. The interval inference functions cover
common calendar fits. `KCVT` validates text against the named codecs and
returns Unicode text. `SCAN`, `COUNTW`, `COMPRESS`, and the `FIND` family
accept dynamic modifiers and character lists in their applicable argument
positions. The `O` modifier only has equivalent results when its inputs stay
constant. `LENGTHC` and `LENGTHM` use declared SAS byte widths when available.
The CAT family supports numeric items with approximate `BEST12.` formatting.
`COMPGED` uses fixed default costs. Encoding and locale rules, SAS log notes,
and `_ERROR_` side effects have limited coverage.

Custom `INTERVALDS` calendars, regex state across observations, `PRXFREE`,
`PRXDEBUG`, and extended `CALL PRXCHANGE` output arguments are still pending. Counted
DATA-step folds reject Python-backed calls inside their Spark lambda body.
For in-place string replacement, use SAS's `substr(variable, position[, length]) = replacement`
syntax or the Python equivalent `S.substr_assign(value, position, replacement, length=None, width=None)`.
[SAS left-hand SUBSTR reference](https://support.sas.com/documentation/cdl/en/lefunctionsref/63354/HTML/default/p0uev77ebdwy90n1rsd7hwjd2qc3.htm)

Run `PYTHONPATH=. python3 tests/integration/spark_native_functions.py` for
compiled SQL and Column parity, execution plans, interval cases and strict
errors. The test intentionally triggers caught Spark worker failures.
The broader runtime test is `tests/integration/spark_runtime_functions.py`.
It checks the compiler/runtime registry, executes generated DATA-step and
PROC SQL calls, and exercises the standalone Column API with Spark 3.5.1
and Delta 3.2.0.

### DATA-step MERGE

```sas
data work.enriched;
  merge work.orders(in=has_order) work.customer_details(in=has_customer);
  by region customer;
  if has_order;
  found_customer=has_customer;
run;
```

When only BY columns overlap, this SAS left-merge form emits a Spark LEFT JOIN. Idiomatic mode also
recognizes `if has_order=1;` and `if 1=has_order;`. Repeated left keys retain
their rows, and unmatched left rows receive missing values for right-side
columns. Bare `MERGE ...; BY ...;` uses a FULL OUTER JOIN and also keeps
right-only keys. When a left merge reads a flag for a shorter BY prefix,
the compiler includes right-only rows while computing boundaries, then
applies the left-side filter.

Each input can supply a temporary numeric `IN=` flag for presence in the BY
group. Idiomatic mode accepts two or more inputs with matching BY types.
For a two-input MERGE with only BY columns in common and `IN=x` and `IN=y`, an immediate
`if x=0 and y=1;` after BY selects only unmatched rows from the second
input. Idiomatic mode joins that input to the first with `left_anti`.
Duplicates on either side are safe for this presence test. Missing keys
compare null-safely and left-only fields receive SAS missing values.
Steps that inspect FIRST./LAST. or _N_ retain the general plan.

#### Sequential match MERGE in idiomatic PySpark

With `--spark-fidelity idiomatic`, a common non-BY name after input
KEEP, DROP and RENAME selects a sequential match merge. For example, both
tables below contain `id`, `status` and a numeric observation number `seq`.

```sas
data want;
  merge a(drop=seq) b(drop=seq);
  by id;
run;
```

Supply `--observation-order order.csv` for inputs with repeated keys.
The sequence must reproduce the original SAS observation order. The compiler
trusts its stability and uniqueness. It can read the sequence privately
even when DROP removes it from the output.

```csv
dataset,sequence,sorted_by
work.a,seq,id
work.b,seq,id
```

Spark pairs the first observation from each input, then the second, and so
on. A group produces as many rows as its longest input before filtering.
At each position the last input that reads a shared column wins, even if
the new value is missing. If A supplies A1, A2 and A3 and B supplies only
a missing value, the output is missing, A2 and A3. Columns with no new
write retain their previous value within the group. IN= flags describe
group membership. An earlier LENGTH or the first input fixes the shared
character width. Conflicting character and numeric types are rejected.

The generated DataFrame code uses window functions and full joins on the
BY key and observation position. It requires no Python UDF. For a unique
input you can declare `unique_by` instead of a sequence. Without verified
order or uniqueness the job checks for duplicate keys and stops if found.
Spark tables have no implicit row order. Keep an ordering column if a
later step needs one.

In a two-input MERGE, idiomatic PySpark also uses sequential matching
when the right input has a verified sequence and may repeat BY keys,
even if the only shared columns are BY keys. For example, a customer
can match several transactions sorted by customer and transaction number.
If the customer side has one row per key, a conditional assignment to
a customer field carries forward through that customer's later transactions.

For supported updates such as `charge=charge+1;`, each new source read
replaces the carried value, including a read of missing. A BY-group change
also clears that state. Both lookup and sequential merges use this rule.
Updates that depend on unsupported read or write sequences produce
`SEM-MERGE-UPDATE`. Supply a stable sequence for a repeated input.
An `IN=` flag stays constant within its BY group. A default such as
`if not b then total=0;` therefore requires no additional observation
sequence for the assignment itself. The merge still checks input keys.
An in-place sort followed by SET carries the new logical order forward.
The original sequence breaks ties within that order.

#### Lookup merges

For lookup merges, the first input can contain repeated keys. In the general
plan and for left joins, each subsequent lookup must have unique keys.
Missing sort metadata produces `SAS-MERGE-001`. Missing lookup
uniqueness evidence produces `SAS-MERGE-002` and an execution-time check
before joining. The check incurs a Spark action for each unverified lookup.
Duplicate lookup keys stop execution because a join can multiply rows.
This lookup plan does not do sequential many-to-many matching. Strict mode requires
two sorted inputs. An earlier
`PROC SORT ... OUT=...` in the same program supplies its BY metadata.
An ungrouped PROC SQL aggregate without remerge produces at most one row,
so it satisfies both sort and uniqueness requirements for any existing key.
In idiomatic mode, unequal character BY lengths produce a `SEM-MERGE-KEY`
warning and use the wider length. This preserves values that SAS may truncate
to the first input's width. Numeric and character keys cannot be mixed.

For other inputs, declare right-side uniqueness under SAS key equality through
`unique_by`. PROC SORT carries declared source uniqueness through projections
that retain every column in the unique key.
The workspace CLI can also check right-side uniqueness at execution on Spark
when the compiler has no trusted key metadata. The generated MERGE query
raises a database error for duplicate right BY keys, including missing keys
that compare equal in SAS. Lua callers can enable this with
`check_merge_uniqueness=true`. Strict mode still requires BY sort metadata.
Non-BY columns must have distinct names across inputs. If both tables carry
an import sequence column, omit it from the right input projection or rename it.

### Quiet INPUT conversions and PROC SQL column lengths

In DATA steps and PROC SQL, `sas2pyspark` accepts `?` and `??` before an
INPUT informat, as in `input(strip(Deposit_Txt), ?? best12.)`. Invalid
numeric or date text produces a missing value that you can test with
`missing()`. Spark does not maintain the SAS invalid-data log or the
automatic `_ERROR_` flag, so both modifiers use the same conversion.

For Spark and PySpark, a PROC SQL SELECT item can specify a character
width in bytes, for example
`coalescec(b.Region, 'Unknown') as Region length=10`. Spark clips complete
UTF-8 characters to fit, pads with spaces, and carries the width into
subsequent steps. You can combine `LENGTH=` with `FORMAT=` before or after
`AS name`. Numeric columns support `LENGTH=8`.

### Native PROC SQL queries in idiomatic mode

The DataFrame generator handles derived tables in FROM and JOIN, inclusive
BETWEEN and NOT BETWEEN, computed GROUP BY keys and HAVING. A summary
used only by HAVING is removed from the final projection.

```sas
proc sql;
  create table work.selected as
  select d.id, d.total
  from (select id, sum(amount) as total
        from work.orders
        where amount between 1 and 100
        group by id having count(*) > 1) as d
  where d.id in (select id from work.customers);
quit;
```

A single-column, uncorrelated IN or NOT IN filter uses a semi or anti join.
Under OR or NOT the compiler joins a distinct membership marker to preserve
other matches. Duplicate lookup keys cannot multiply the outer rows.

WHERE EXISTS and NOT EXISTS support independent subqueries and correlations
between inner columns and explicitly qualified outer columns. The following
query finds orders with a matching customer whose code starts with `R_`.

```sas
proc sql;
  create table work.selected as
  select t.* from work.orders as t
  where exists (select 1 from work.customers as c
                where c.id=t.id and c.code like 'R!_%' escape '!');
quit;
```

Combine correlation comparisons with AND. Direct EXISTS and NOT EXISTS
filters can use equality or range comparisons. When an outer OR or nested
NOT requires a marker, the comparisons must use equality. Correlated EXISTS
with grouping, summaries or HAVING receives a diagnostic.

LIKE and NOT LIKE are case-sensitive and ignore trailing blanks in the
input value. A percent sign matches zero or more characters and an underscore
matches one. A one-character literal ESCAPE can quote a wildcard or itself
in a literal pattern. A column can supply the pattern without ESCAPE.
[SAS LIKE condition](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a002473693.htm)

Use `UNION CORR` or `UNION ALL CORRESPONDING` to match names case-insensitively
and keep only shared columns in first-SELECT order. ALL preserves duplicates.
`OUTER UNION CORR` keeps duplicates and appends fields found only in the second
SELECT. Missing fields receive numeric missing or character blanks. Matching
columns must have compatible types. For example, `select id, x from a union
corr select y, id from b` yields just `id`. With OUTER UNION CORR the columns
are `id, x, y`. [SAS set operations](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a002473694.htm)

A scalar WHERE subquery such as `amount > (select avg(amount) from orders)`
requires a single ungrouped summary column without HAVING. Idiomatic mode
also supports equality predicates between an inner column and a qualified
outer column in the summary's WHERE clause, such as
`t.amount > (select avg(x.amount) from txn x where x.cust_id=t.cust_id)`.
Spark groups the inner rows by the equality keys and left joins the result.
Other outer references in scalar summaries remain unsupported.

Single-argument MEDIAN uses Spark's aggregate median in idiomatic PROC SQL.
Multiple arguments retain the SAS row function. COUNT of a character column
excludes nulls and blanks. COUNT DISTINCT ignores trailing character blanks.
STD and VAR use the sample estimators. Summary remerge uses Spark windows
and evaluates HAVING after the window values are available. A global remerge
requires a single window partition. Distinct window counts materialize a
set per group, so check memory use on high-cardinality keys.

### PROC SQL formats, computed groups, and summary remerge

Use `AS name FORMAT=spec` to attach a SAS display format to a computed column.
Both CLIs also accept `AS name FORMAT spec` and `FORMAT=spec AS name`.

```sas
proc sql;
  create table work.scored as
  select amount - discount as net format=comma12.2,
         order_date + 1 as next_day format=date9.
  from work.orders;
quit;
```

The compiler carries the display formats into the Spark output manifest and
downstream steps in the same compilation. Both columns remain numeric.
Use `put(amount - discount, comma12.2)` when you need formatted text.

In Spark, `GROUP BY CALCULATED alias` resolves to the corresponding SELECT
expression even if an input column has the same name. With summary functions,
that expression supplies the grouping key. A GROUP BY without a summary
orders detail rows and preserves duplicates. An explicit ORDER BY controls
the result order when present.

```sas
proc sql;
  select order_id, visit, region, line_total,
         sum(line_total) as region_total,
         case region when 'NW' then 'West' else 'Other' end as market,
         case when line_total >= mean(line_total) then 1 else 0 end as at_least_average
  from work.expanded
  group by region
  order by order_id, visit;
quit;
```

Both searched and simple CASE expressions support nesting. Simple CASE uses
SAS equality for ordinary numeric missing values and padded character values.
An omitted ELSE produces numeric missing or a character blank of the inferred
length.

Summary queries that need SAS remerge keep the detail rows and compute summaries
with `OVER (PARTITION BY ...)`, or `OVER ()` for the whole filtered source.
HAVING applies after the remerge. Summary-only queries use regular aggregation.
Supported functions include COUNT, N, FREQ, NMISS, SUM, AVG, MEAN, MIN, MAX,
RANGE, STD and VAR. Remerge supports DISTINCT arguments for COUNT, N, FREQ,
NMISS, SUM, AVG, MEAN, MIN, MAX and RANGE.

[SAS PROC SQL summary functions and remerge](https://support.sas.com/documentation/cdl/en/sqlproc/63043/HTML/default/n123fsko39j44pn16zlt087e1m2h.htm)

### Temporal storage

| SAS value | Spark representation |
| --- | --- |
| Date | Numeric days from 1960-01-01 |
| Datetime | Numeric seconds from 1960-01-01 00:00:00, including fractional seconds |
| Time | Numeric seconds since midnight, including fractional seconds |
| Ordinary missing | SQL NULL |

Outside the multi-input SET conversion described above, load external
temporal columns in these numeric SAS units. Temporal arithmetic
uses the SAS units, so adding one to a date adds a day and adding one to a
datetime adds a second. Simple DATA-step FORMAT statements are accepted as SAS
display declarations. To display a stored SAS date with a Spark DATE type, use
`date_add(DATE '1960-01-01', CAST(sas_date AS INT))` in the consuming query.

Supported calls include DATE/TODAY, DATETIME, TIME, MDY, HMS, DHMS, DATEPART,
TIMEPART, YEAR, MONTH, DAY, WEEKDAY, HOUR, MINUTE, and SECOND. WEEKDAY numbers
Sunday as 1 and Saturday as 7. INTCK and INTNX support the built-in calendar
families DAY, WEEK, WEEKDAY, TENDAY, SEMIMONTH, MONTH, QTR, SEMIYEAR, and YEAR,
plus WEEKV, YEARV, the R445/R454/R544 retail month, quarter, and year families,
and HOUR, MINUTE, and SECOND. Date intervals also accept DT-prefixed datetime
forms. The compiler supports interval multipliers, shift indexes, alternate
WEEKDAY weekends, discrete and continuous counts, and beginning, middle, end,
and same alignment. The native interval path uses compile-time names, methods,
and alignments. Supported subsets with column-valued options use the Python
path described above. Custom INTERVALDS calendars receive a diagnostic.
[SAS interval definitions](https://documentation.sas.com/api/docsets/etsug/15.2/content/intervals.pdf?locale=zh-TW)
DATE/TODAY, DATETIME and TIME use the Spark session time zone for the local clock.
In PySpark, `MDY` accepts numeric arguments, quoted numbers and character
expressions in all three positions. For example, `mdy("02", '29', year_text)`
returns the SAS date for leap day when `year_text` is "2024". Blank,
nonnumeric and invalid calendar components produce a missing date.

Set `--yearcutoff YEAR` to apply the same 100-year window to date and datetime
literals, inline dates, MDY, YYQ, DATEJUL, JULDATE and ANYDTDTE input.
Without this option, the calendar and literal default is 1920 and the
ANYDTDTE default is 1926.

See the [Spark 3.5.7 SQL functions](https://spark.apache.org/docs/3.5.7/api/sql/index.html)
and [Spark CTAS reference](https://spark.apache.org/docs/3.5.7/sql-ref-syntax-ddl-create-table-datasource.html).

## Metadata and API

- An external table needs an ordered column list. Use `numeric` for SAS numeric storage and `character` with a positive `length` for character data. A provider can be a lookup table, a function receiving a normalized dataset reference, or an object with `get_schema(ref)`. Lookup tables accept lowercase keys such as `work.invoices` or `invoices`.
- Supply the physical column spelling in the schema and the physical spelling of external table names in the source. Quoted identifiers preserve case by default. A one-level SAS name resolves to an unqualified SQL table. A two-level external name resolves to a SQL schema and table.
- Numeric input is assumed to be loaded as finite SAS-compatible numbers with ordinary missing represented by SQL NULL. Character input should already carry its SAS values. Storage encodings for special missings, character transcoding, and exceptional floating-point overflow are outside the verified subset. FORMAT and INFORMAT metadata do not apply display formatting in the database.
- Under the default `missing_policy='preserve'`, Spark supports ordinary numeric missing as SQL NULL and applies SAS comparison rules. Special missing values such as `.A` still require a separate encoding or explicit collapse with `missing_policy='collapse', strict=false`, which produces a warning.
- Generated statements assume new output tables. Execute them in bundle order. In-place updates and repeated destinations require a replacement strategy. SQL tables have no inherent observation order.
- `sas2pyspark.new(options)` returns a reusable compiler. `transpile(source, {stop_after='analyze'})` returns intermediate artifacts, including `ast` and `semantic`. The other stop points are `parse`, `lower`, `optimize` and `emit`. Standalone phase functions return an artifact and a diagnostic list. `ast.units` contains source steps. Spans use one-based byte offsets with an exclusive end.
- Check `result.ok` before using `result.sql.statements`. The compiler generates SQL for the caller to execute. The built-in phases require valid predecessor artifacts. Injected phase adapters remain available through `modules` for embedding and debugging.

### Verify output schemas

The workspace CLI accepts an expected descriptor CSV in addition to the input
schema. Use the expected CSV to describe every table created by this invocation.
For a single pipeline stage, include that stage's outputs. Each CSV uses
`libname,memname,name,type,length,varnum`, as in a SAS metadata export.
Writing SQL to a file uses LuaFileSystem. Use `--output -` for standard output.

```sh
lua cli/sas2pyspark --input program.sas --schema inputs.csv --target spark \
  --verify-schema expected_outputs.csv --output result.sql
```

The compiler compares the complete set of output tables, column spelling, column
order, SAS storage type, and byte length. It resolves unqualified members to WORK,
matches dataset names case-insensitively, and uses eight bytes when a numeric
length is unspecified. Verification errors stop compilation before SQL emission.
An existing output file stays intact if verification fails.

To compare two descriptor exports directly, use the same CLI without a SAS
source program.

```sh
lua cli/sas2pyspark --actual-schema schema_actual.csv --verify-schema schema.csv
```

In Lua, pass `expected_schema` to `sas2pyspark.transpile` as a map of dataset names
to ordered descriptors. Inspect the derived map at `result.semantic.output_schema`.
Call `sas2pyspark.verify_schema(actual, expected)` to compare descriptor maps
directly. It returns a Boolean followed by a list of diagnostics.

### Verify Spark storage types

Spark table writes apply an ordered final projection. Ordinary SAS numeric
columns use `DOUBLE`, including date, time, and datetime columns in SAS units.
Reference IDs use `BIGINT`. Character columns use `STRING` and binary digests
use `BINARY`. PROC SQL comparisons in SELECT produce numeric flags
(`0` or `1` as `DOUBLE`), so later steps can compare and sum them. SAS lengths and
formats are preserved in `result.sql.output_manifest`. The manifest records
temporal units and epochs when the source type, an expression, or a recognized
SAS format makes them known. For external columns described only as numeric,
use `date`, `time`, or `datetime` in the input CSV when those units are known.

Export the manifest with the same compilation options used to generate the SQL.

```sh
lua cli/sas2pyspark --input program.sas --schema inputs.csv --target spark \
  --output-format manifest --output output-schema.json
```

After executing the SQL, run `spark-submit cli/verify_spark_schema.py output-schema.json`
with the same Spark catalog configuration used to create the tables. Use
`--database` if the SQL used a different current database for unqualified
tables. For sessions with an in-memory catalog, import `verify(spark, manifest)`
from `cli/verify_spark_schema.py` and call it in the same session. The verifier
checks table existence and exact column names, order, and physical types.
The command exits with status 1 on a mismatch or an empty table list.
For jobs that mutate existing tables, check that the manifest lists every
target you intend to verify.

## Verification

Run the Busted suite from the package root.

```sh
luarocks install busted
LUA_PATH='./src/?.lua;./src/?/init.lua;;' busted tests
python3 -B tests/integration/test_notebook_steps.py
python3 -B tests/integration/test_python_layout.py
```

Run the standalone analytics checks with the local compiler and PySpark
available. The scripts compile both fidelity settings and check the values
in report DataFrames and named outputs. They capture persistent writes in
memory so the checks can run without a configured warehouse.

```sh
for suite in reporting statistics models forecast; do
  python3 "tests/integration/spark_${suite}_p3.py" || exit 1
done
```

With Delta jars already available to Spark, run
`python3 tests/integration/spark_models_p3.py --delta` to exercise seven
persistent model outputs in a temporary local warehouse and read them back.

Run the migration regression tests from the package root in the Spark
environment with Delta Lake enabled. Each script uses an isolated catalog.

```sh
for suite in ordered_state review_values sql_review mutations assignment_types \
             common_expressions semantic_boundaries merge_state sql_calculated; do
  PYTHONPATH=. python3 "tests/integration/spark_${suite}.py" || exit 1
done
```

To check blank-first assignments against MinIO, run
`PYTHONPATH=. python3 tests/integration/spark_assignment_types.py --minio`
in the Spark environment. The test uses an in-memory catalog and a private
warehouse under `SAS_RUNTIME_WAREHOUSE`. It removes its test tables on exit.

To exercise the Docker Hive metastore and MinIO warehouse, run
`PYTHONPATH=. python3 tests/integration/spark_review_values.py --lakehouse`
in the Spark container. This check creates and removes a randomly named test
database. It requires permission to create and drop that database and its
managed Delta tables.

The tests include the original lexer and mock-façade contracts plus end-to-end tests that load the real phases. A separate PostgreSQL fixture verifies values, duplicate counts, missing values, output column order and numeric types. It uses connection-local temporary tables. Set the usual PostgreSQL connection environment for a database where you can create temporary tables, then run the following in Bash.

```sh
set -o pipefail
lua tests/integration/postgres_rows.lua | psql -X --set=ON_ERROR_STOP=1
```

The row fixture was executed on PostgreSQL 14.24. SQL Server, Oracle and Snowflake have SQL-generation tests. Live execution on those systems and comparisons with a SAS runtime are outstanding.

Run the extension row checks from the compiler directory with Lua, LPeg,
PySpark 3.5.7 and Java 11.

```sh
SPARK_LOCAL_IP=127.0.0.1 python3 tests/integration/spark_minio_hive.py
SPARK_LOCAL_IP=127.0.0.1 python3 tests/integration/spark_extensions.py
SPARK_LOCAL_IP=127.0.0.1 python3 tests/integration/spark_shared_targets.py
SPARK_LOCAL_IP=127.0.0.1 python3 tests/integration/spark_datalines_csv.py
```

The packaged `spark-output-tests` directory also contains the supplied SQL
comparison and Spark row suites, with updated order and MERGE diagnostics.
Follow its README to run the full regression suite.

## Package layout and review findings

All modules live under `src/sas2pyspark/` and keep the `sas2pyspark.*` namespace. The rockspec discovers modules under `src/`. Tests live under `tests/`. The project uses the [MIT License](LICENSE). CSV and PNG files carry their license in adjacent `.license` files.

| Original issue | Correction |
| --- | --- |
| Default compilation stopped at a missing analysis method. The façade also referenced nonexistent optimizer, emitter and registry paths. | The public API now runs the real phases. Cross-phase fixtures exercise the default configuration. |
| The DATA-step expression parser contained SQL-emission functions. | A bounded expression parser builds AST nodes using the shared LPeg identifier and literal patterns. |
| The top-level parser and AST visitor expected different root fields and node tags. Invalid source could call a missing constructor. | The parser supplies traversable nodes and uses a registered unsupported node for recovery. |
| PROC SQL could read tokens from the next step, and malformed parenthesized expressions could raise a Lua exception. | Subparsers receive their step boundary, and malformed expressions produce source diagnostics. |
| Dialects exposed instance methods and statement arrays while the emitters expected bound functions and SQL strings. | A registry bridges quoting, typed literals, numeric operations and materialization. |
| The DATA-step emitter could skip non-DATA steps in a mixed program. | The program emitter dispatches each subgraph in order and discards partial output after an emission error. The standalone DATA-step emitter diagnoses a mixed IR program. |
