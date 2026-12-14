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

# Compiler and runtime review · 14 December 2026

## Remediation update

The nine requested defects in the original review were addressed in the compiler, runtime, packaging and running Spark service. The installed runtime check matched all 19 files. Both the embedded and packaged Hive builders reached the metastore and MinIO with Compose credentials. The expanded parity suite passed 78 Python syntax checks, 26 Spark jobs and 13 direct probes. The six capped resource tests returned controlled diagnostics.

The [README](../README.md) documents the new array budgets, portable PySpark regex behavior and UTF-8 field policy. The findings and counts below describe the pre-fix baseline.

## Original review

The checkout passed the existing compiler tests and the earlier six fixes held on the regression fixtures. The current Docker image still needs deployment work. New edge cases exposed silent numeric and character differences, a Spark job failure and a compiler memory limit. This is a review of the working tree. No compiler, runtime or deployment code was changed.

## Findings in priority order

### 1. High — The default Hive session fails at startup

The running container has AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY. Both MINIO_ACCESS_KEY and MINIO_SECRET_KEY are absent. Calling the checkout's create_session() raised KeyError for MINIO_ACCESS_KEY before connecting. Compare [Compose](../docker/lakehouse/compose.yaml#L3), the [embedded writer](../src/sas2pyspark/transpilers/minio_hive.lua#L43) and the [runtime writer](../sas_runtime/hive.py#L42). Supplying a Spark session to run() bypasses this code. Use one credential configuration across the two writers and exercise the standalone entry point in deployment tests.

The installed package also lacked 14 of the 19 Python source files in the checkout. The other five differed byte-for-byte. The image lacked mpmath, which [pyproject.toml](../pyproject.toml) declares. The [Dockerfile](../docker/lakehouse/Dockerfile#L30) installs the runtime at build time, while [Compose](../docker/lakehouse/compose.yaml#L74) mounts the Lua sources. Rebuild from the same revision and check imports on a worker. No image rebuild or permanent package installation was performed.

### 2. High — Input overflow silently produces infinity

Both generated modes wrote positive infinity for both fields below. The direct dynamic-format UDF returned NULL for the same text. Infinity can propagate into comparisons and totals.

```sas
data overflowread;
  set seed;
  y=input('1E999',best32.);
  z=inputn('1E999','best32.');
run;
```

The [Lua emitter](../src/sas2pyspark/dialects/spark_formats.lua#L357) uses TRY_CAST to DOUBLE. Spark can represent infinity, so the cast succeeds. Literal INPUTN is optimized to the same expression. The [native Python implementation](../sas_runtime/formats.py#L250) has a similar cast. The [scalar wrapper](../sas_runtime/_scalar.py#L60) filters nonfinite doubles. Apply the same finite-result rule to both native paths and cover exponent overflow of both signs.

### 3. High — An invalid literal regex aborts Spark writes

Both modes accepted `y=prxmatch('/[/',s);`. Spark raised PatternSyntaxException while saving the result. The same invalid expression supplied as a Column to the Python UDF returned NULL under its default error policy. This was an invalid-input test. A controlled compile-time diagnostic would also be a valid resolution. The [native resolver](../src/sas2pyspark/dialects/spark_character.lua#L104) checks delimiters and selected restrictions, then the [emitter](../src/sas2pyspark/dialects/spark_character.lua#L169) passes the body to Java. The [UDF](../sas_runtime/prx.py#L36) catches pattern compilation errors. Validate literal patterns before writes or implement a consistent error policy. Avoid assuming Java and Python accept identical regex syntax.

### 4. High — Character arrays can still exhaust compiler memory

Under a 64 MiB Linux address-space cap, `array a[1000000];` produced SEM-ARRAY as intended. The declaration `array a[4096] $ 32767;` exited 1 with “not enough memory”. It fits the member limit but describes nearly 128 MiB of blank fields before other allocations. See [array validation](../src/sas2pyspark/semantic/arrays.lua#L35), [member initialization](../src/sas2pyspark/semantic/analyze.lua#L1372) and [blank construction](../src/sas2pyspark/semantic/analyze.lua#L173). Budget expanded bytes as well as member count, and reuse a symbolic blank value during analysis. No host or JVM crash occurred.

A separate capacity risk remains in [do_rows](../sas_runtime/dataframe.py#L49). The compiler accepted a ten-million-iteration OUTPUT loop. The runtime builds a sequence and concatenates a growing array for every iteration. Large inputs can cause high memory use and repeated copying. The large loop was compiled only. Add an iteration or output-size guard before building the sequence.

### 5. Medium — Dynamic PUTC disagrees with literal PUTC

| Value and format | Literal path | Dynamic format UDF |
| --- | --- | --- |
| é with $HEX. | C3A9 | C3 |
| A with $HEX6. | 41 followed by four spaces | 412020 |
| é with $CHAR1. | 2 bytes | 2 bytes |

The first two cases change only whether the format is a string or F.lit(format). The [dynamic kernel](../sas_runtime/dynamic_formats.py#L101) uses Unicode character count to size the hex output and pads the input before encoding. The [literal path](../sas_runtime/checksums.py#L79) encodes first and pads the result. Share byte-based width handling. For $CHAR1., both [native](../sas_runtime/formats.py#L183) and [dynamic](../sas_runtime/dynamic_formats.py#L121) output exceed one byte. Define how to handle an incomplete UTF-8 character and test the resulting byte length. The test expects the declared width to hold, without prescribing a replacement character.

### 6. Medium — Conversion and installation limitations

- The CLI [loads LuaFileSystem](../cli/sas2pyspark#L312) for file output. The [rockspec](../sas2pyspark-0.8.0-1.rockspec#L32) declares Lua and LPeg only. Install LuaFileSystem explicitly when using the checkout.
- The compiler rejected boolean assignment, chained comparisons, exponentiation and narrowing a runtime character variable. Additional CLI probes rejected PROC SQL LIKE and INPUT with the ?? modifier. These are coverage limits with diagnostics. The invalid date 31FEB24 also received a diagnostic as expected.
- A targeted scan of src, cli and sas_runtime found executable example metadata for [INT](../src/sas2pyspark/functions/numeric.lua#L158) and [ROUND](../src/sas2pyspark/functions/numeric.lua#L183). Move these records to test fixtures for a sample-free source policy. The [region_targets](../src/sas2pyspark/transpilers/generate.lua#L54) identifier uses program-derived values. No sample dataset override was identified. This scan excluded tests, demonstration files and documentation.

## Evidence and scope

| Check | Observed |
| --- | --- |
| Busted | 172 passed, no failures or errors |
| Python compile checks | 162 passed across 27 SAS programs, two modes and three profiles |
| Earlier generic regression suite | 32 jobs and 8 direct probes passed, 14 expected rejection checks passed |
| New generic parity suite | 18 of 22 jobs matched, 2 wrote infinity, 2 aborted on invalid regex |
| New direct runtime checks | 3 of 7 passed, 4 mismatches described above |
| Resource probes | 1 controlled diagnostic, 1 allocation failure |
| Existing Docker suites | spark_format_edges, spark_runtime_functions, spark_delta_runtime and spark_minio_hive passed |
| Guide example | Strict and idiomatic runs returned the expected columns and three rows |

The 162 syntax checks include the deliberately malformed regex as a Python string. Passing Python compilation does not prove Spark SQL validity. Runtime tests used Docker PySpark 3.5.1, local[2], temporary warehouses and the checkout via PYTHONPATH. The full suites used a temporary copy of mpmath 1.3.0. The guide demo also passed without that copy. The deployment-profile syntax matrix did not execute all generated Hive and Delta jobs. Shared MinIO writes, Trino reads, a multi-node cluster and native SAS execution were outside the verified coverage. Row expectations were hand-authored and cross-checked against alternate runtime paths where available. The tests do not certify full SAS equivalence.

## Reproduction

Use the [guide](getting-started.md) for dependencies. Run from the repository root. The memory test runs on Linux and limits only its compiler child. Both regression scripts should exit successfully after the fixes.

```bash
busted --lpath='./src/?.lua;./src/?/init.lua' tests
work=$(mktemp -d)
python3 tests/integration/spark_review_edges.py --generate "$work/jobs"
PYTHONPATH=. python3 tests/integration/spark_review_edges.py --jobs "$work/jobs"
PYTHONPATH=. python3 tests/integration/spark_review_parity.py
python3 tests/integration/review_resource_limits.py
```

The [new parity suite](../tests/integration/spark_review_parity.py) embeds 13 SAS programs, builds the six variants per program, then executes the generic jobs. The [existing suite](../tests/integration/spark_review_edges.py) generates generic jobs. For the additional syntax matrix, recompile its 16 positive fixtures with each --spark-profile and --spark-fidelity combination, --yearcutoff 1950 and the emitted seed.csv. The earlier [baseline report](compiler-runtime-review.md) records the six fixes that preceded this review.
