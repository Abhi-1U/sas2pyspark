<!--
MIT License

Copyright (c) 2026 Abhishek Ulayil

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
-->

# Using sas2pyspark step by step

This walkthrough converts a DATA step and PROC SQL query, runs them on three orders, and checks the result. Run the commands in Bash from the repository root. Keep the same shell so the variables survive between steps. Choose either the local or Docker execution path in step 4.

## 1. Prepare the compiler

Use Lua 5.3 or 5.4 with LPeg 1.0 or later. Match the LuaRocks version to your Lua interpreter. For a user-local installation with Lua 5.4, run the following commands if LPeg is missing.

```bash
lua -v
luarocks --lua-version=5.4 --local install lpeg
eval "$(luarocks --lua-version=5.4 path)"
```

Check that Lua can load LPeg. The CLI locates the source tree itself.

```bash
lua -e 'require("lpeg"); print("Compiler dependencies ready")'
lua cli/sas2pyspark --help
demo=examples/getting_started
work=$(mktemp -d)
echo "$work"
```

The Python package supplies the Spark runtime. The Lua CLI performs the conversion. Installing the Python package alone does not install the compiler.

## 2. Inspect the example and its input schema

Open [orders.sas](../examples/getting_started/orders.sas) and [inputs.csv](../examples/getting_started/inputs.csv). The program treats a missing discount as zero and marks a net amount of at least 100 as a priority order.

```sas
data scored;
  set orders;
  net = amount - coalesce(discount, 0);
  if net >= 100 then priority = 1;
  else priority = 0;
  keep id net priority;
run;
proc sql;
  select id, net, priority from scored order by id;
quit;
```

```csv
libname,memname,name,type,length,varnum
WORK,ORDERS,id,numeric,8,1
WORK,ORDERS,amount,numeric,8,2
WORK,ORDERS,discount,numeric,8,3
```

The CSV describes columns. Supply the actual rows separately through Spark. Use WORK for unqualified SAS names, preserve the original column order in varnum, and give character fields their declared SAS byte lengths. The compiler derives the schema of scored from the DATA step. Both fidelity modes require metadata for external inputs.

## 3. Generate and check the Python

This walkthrough redirects standard output to new files in the temporary directory.
For direct CLI file output or DATALINES CSV files, install the optional
LuaFileSystem module with `luarocks --lua-version=5.4 --local install luafilesystem`.

Start with strict mode. Generate the idiomatic variant for comparison. The generic profile lets the caller supply the Spark session.

If your Spark cluster already has PySpark and you cannot install or update
`sas_runtime`, add [`--standalone`](../README.md#standalone-pyspark-jobs) to
the compilation command below. Run it from the full checkout with `python3`
(3.9 or later) on the compiler host. The converter uses the Python standard
library to copy the functions each job needs and their dependencies into
that job's `.py` file.

The cluster still needs PySpark and any connector JARs required by
your profile. The job creates no temporary runtime package or ZIP and
does not call `addPyFile`. Standalone jobs warn when they skip XLSX exports
or replace functions requiring `mpmath` with numeric NULL. Neither affects
this example.

For a [runnable Jupyter notebook](../README.md#interactive-jupyter-notebooks),
use `--target pyspark --output-format ipynb` and an output filename ending
in `.ipynb`. Supply any external input tables in the notebook environment.
The header lists compiler options and diagnostic locations. Review permanent
writes before running the cells.

For an automated build, use `--fail-on-incomplete` with PySpark Python or notebook
output and check the compiler exit code before submitting. This catches
ignored session settings, unresolved macro calls and known data or output
omissions. A failed conversion preserves any previous output file.
See [the deployment check](../README.md#check-a-job-before-publishing).

```bash
for mode in strict idiomatic; do
  lua cli/sas2pyspark -i "$demo/orders.sas" -s "$demo/inputs.csv" \
    -t pyspark --spark-profile generic --spark-fidelity "$mode" \
    -o - > "$work/$mode.py" || break
done
python3 -m py_compile "$work/strict.py" "$work/idiomatic.py"
cat "$work/idiomatic.py"
```

Inspect the generated run(spark) function. Python compilation checks syntax only. The next step also checks Spark analysis, table writes and returned values. Only execute generated files you trust.

## 4. Run the example

The [runner](../examples/getting_started/run_job.py) creates a temporary view named orders, uses an in-memory catalog and a fresh local warehouse, calls run(spark), and checks all three result rows. Spark writes scored and returns the final SELECT as one DataFrame. The temporary warehouse is discarded at exit.

### Option A — local PySpark

Use a compatible Java installation such as Java 17 and Python 3.10.
For `--standalone` scripts, use your existing PySpark environment and
skip the following setup block.

```bash
java -version
python3 -m venv "$work/venv"
source "$work/venv/bin/activate"
python -m pip install .
python -c 'import pyspark, mpmath, sas_runtime; print(pyspark.__version__)'
```

Run both jobs in the selected environment.

```bash
python "$demo/run_job.py" "$work/strict.py"
python "$demo/run_job.py" "$work/idiomatic.py"
```

### Option B — Docker Spark

For a new local installation, build the supplied Compose stack. Skip these two commands if the service is already running. Building and starting the full stack downloads images and creates local services and volumes.

```bash
docker compose -f docker/lakehouse/compose.yaml build
docker compose -f docker/lakehouse/compose.yaml up -d --wait --wait-timeout 180
```

For `--standalone` scripts, skip the runtime check below. For jobs using
the installed package, verify the runtime first. If the check
reports differences, finish active Spark jobs and save temporary files, then
[rebuild and recreate the Spark service](../README.md#local-docker-lakehouse).

```bash
bash docker/lakehouse/check-runtime.sh
```

Locate the Spark container and run both jobs.

```bash
container=$(docker compose -f docker/lakehouse/compose.yaml ps -q spark)
remote=$(docker exec "$container" mktemp -d /tmp/sas-demo.XXXXXX)
docker cp "$demo/run_job.py" "$container:$remote/"
docker cp "$work/strict.py" "$container:$remote/"
docker cp "$work/idiomatic.py" "$container:$remote/"
for mode in strict idiomatic; do
  docker exec -w "$remote" "$container" \
    python run_job.py "$mode.py" || break
done
```

The demo does not call special functions requiring mpmath. Before using those functions, run `docker exec "$container" python -c 'import mpmath; print(mpmath.__version__)'`. Rebuild an outdated image from the matching checkout. The demo does not test remote MinIO storage.

### Expected output for either option

```text
['id', 'net', 'priority']
[(1.0, 110.0, 1.0), (2.0, 95.0, 0.0), (3.0, 100.0, 1.0)]
```

The middle order verifies the missing discount. The last order verifies the inclusive threshold.

## 5. Check the output schema

Request a manifest separately. The CLI accepts the profile flag only for Python output.

```bash
lua cli/sas2pyspark -i "$demo/orders.sas" -s "$demo/inputs.csv" \
  -t pyspark --output-format manifest -o - > "$work/manifest.json"
python3 -m json.tool "$work/manifest.json"
```

Check that scored contains id, net and priority in that order, each with Spark type DOUBLE. For a persistent deployment, run `python3 cli/verify_spark_schema.py "$work/manifest.json"` against the same configured catalog after the job finishes. The disposable demo tables disappear when its application stops.

## 6. Adapt the workflow to your program

1. Replace the SAS file and CSV. For external data, register matching input views or tables before calling run. For inline DATALINES programs without external inputs, omit -s and keep the emitted CSV sidecars accessible to Spark. Use --datalines-uri when the driver and compiler see different paths.
2. Set date conventions explicitly for ambiguous input. For example, add `--datestyle DMY --yearcutoff 1950` for a 1950–2049 window. Add `--locale de_DE` for the German NLMNY preset.
3. Run strict mode against a small reference dataset. Check column names, types, row counts, duplicates, missing values, negative numbers and dates. Specify ORDER BY when comparing ordered results.
4. Try idiomatic mode. Review rounding, division, overflow and write ordering before adopting it. For closer rounding behavior add `--spark-rounding strict`.
5. For Parquet or Delta calendar columns, try [native dates and timestamps](../README.md#native-dates-and-timestamps) with `--spark-temporal-mode native --standalone`. Add `--spark-timestamp-mode ntz` for SAS clock readings with no known timezone. Keep the SAS schema unchanged. Use `printSchema()` to check the Spark result and verify that downstream Delta readers support the chosen type.
6. Use a separate test database for real jobs. The generic writer can fail on existing tables. Review generated writes and partition settings before rerunning against persistent data.

A generic job can also read a real CSV through a Spark session you already own. The following snippet replaces the three inline orders in the example runner. Substitute your Spark-visible URI and output path.

```python
import runpy
orders = (spark.read.option("header", True)
          .schema("id double, amount double, discount double")
          .csv("file:///data/orders.csv"))
orders.createOrReplaceTempView("orders")
queries = runpy.run_path("/path/to/strict.py")["run"](spark)
for query in queries:
    query.show(truncate=False)
```

## 7. Troubleshoot and test

| Symptom | Action |
| --- | --- |
| SEM-INPUT-SCHEMA | Match the library, dataset and ordered input descriptors to the SAS source. |
| CLI file output requires LuaFileSystem | Use `-o -` without extra output files or install LuaFileSystem for the interpreter running the CLI. |
| Missing or outdated sas_runtime | Regenerate the Python job with `--standalone` or deploy the matching runtime on the driver and workers. |
| PY-INCOMPLETE | Review the listed codes. With `--fail-on-incomplete`, the compiler blocks the job before replacing the output. |
| SAS-OPTIONS-IGNORED | Specify row bounds on SET inputs and use `--yearcutoff` for two-digit years. |
| SAS-LIBNAME-MAPPED | A directory library uses the schema selected by `--spark-schema`. Check the destination before running the generated job. |
| SAS-LIBNAME-IGNORED | Check the mapping from library names to Spark catalog tables. |
| SAS-MERGE-003 or SAS-ORDER-001 | Pass `--observation-order order.csv` to the Lua compiler and regenerate the job. Declare only verified input sequences. |
| SEM-SORT-LOGICAL | An in-place sort supplies BY metadata. Request the reported order when reading the result. |
| SAS-WRITE-ORDER | Compile with `--spark-write-order preserve` to retain eligible final sorts. Order Delta reads explicitly. |
| SAS-WINDOW-001 | Inspect the Spark plan for a global window before running on large inputs. |
| SEM-STANDALONE-MPMATH | Review the affected expression. To calculate its value, compile without `--standalone` and supply the runtime and mpmath to the driver and workers. |
| SEM-STANDALONE-OPENPYXL | The XLSX export was skipped. Use CSV or compile without `--standalone` and supply the runtime with openpyxl on the driver. |
| S3A authentication failure | Check the credential provider configured by your deployment. Rebuild older images and regenerate previously embedded session code. |
| Spark cannot find an input | Check the active database, table name and session that created the view. |
| Conversion diagnostic | Read the SAS line, column and code. Reduce to one failing step and check the supported subset in the [README](../README.md). |

With Busted installed, run the compiler tests. The Python tests below need both Lua and PySpark in the same environment.

```bash
busted --lpath='./src/?.lua;./src/?/init.lua' tests
python3 tests/integration/spark_review_edges.py --generate "$work/jobs"
PYTHONPATH=. python3 tests/integration/spark_review_edges.py --jobs "$work/jobs"
```

See the [follow-up review](review-follow-up.md) for historical findings and additional regression tests.
