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

# SAS to PySpark review · 14 December 2026

The default Docker deployment needs fixes before unattended use. The review covered the working tree, with Lua 5.4.4, the repository CLI, and Python 3.10 on Docker PySpark 3.5.1. Production code was left unchanged. Findings below distinguish observed exceptions from mismatches against proposed behavior. No SAS executable was available. Expected rows are hand-authored and check selected fields in ID order, ignoring trailing storage blanks. They do not certify SAS engine parity, all output metadata, or row order in storage.

## Follow-up verification

The findings below record the original baseline. The subsequent patch corrected idiomatic CASE emission, UTF-8 PRXMATCH positions, explicit YEARCUTOFF propagation, BYTE/RANK round trips and fixed time zone offsets. Spark ARRAY declarations now have a cumulative limit of 4,096 elements per DATA step. The million-element case returned SEM-ARRAY under the same 64 MiB cap.

All 170 Lua tests passed. The expanded 16-program matrix produced 96 syntactically valid Python jobs across three profiles and two fidelity modes. All 32 generic jobs matched the expected fields on Docker Spark 3.5.1, as did eight direct probes. Seven additional programs received their expected diagnostics in each mode. The existing native and runtime function suites passed with the checkout and temporary mpmath 1.3.0. The shared deployment and packaging findings remain open.

## Original priorities

1. **High · Generated Hive jobs cannot start in the running Compose environment.** The environment in docker/lakehouse/compose.yaml lines 3–7 exports AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY. Both the embedded writer in src/sas2pyspark/transpilers/minio_hive.lua lines 43–44 and sas_runtime/hive.py lines 42–43 require MINIO_ACCESS_KEY and MINIO_SECRET_KEY. Calling create_session() with the checkout runtime in the container raised KeyError for MINIO_ACCESS_KEY. Both MinIO names were absent. Prefer the configured Hadoop credential provider or accept both complete pairs consistently. Test the standalone entry point, since injecting an existing Spark session bypasses this failure.
2. **High · Idiomatic PROC SQL CASE fails in every Spark profile.** The analyzer in semantic/analyze.lua lines 2684–2696 emits when, then_expr and else_expr. The emitter in transpilers/dataframe_expressions.lua lines 121–131 reads test, value and otherwise. The absent test reaches predicate at line 74 and raises a Lua nil-index error. The CLI exits 1. Strict mode generated and executed this query correctly. Normalize both SQL CASE and DATA step ladders before emission, handle omitted ELSE, and use the SQL fallback for unsupported forms. Guarding only the nil dereference leaves the field mismatch unresolved.
3. **High · Native and Python PRXMATCH disagree.** On the UTF-8 string éx, the compiled literal /x/ returned 2 in both modes. The dynamic-pattern UDF returned 3. dialects/spark_character.lua lines 169–172 returns REGEXP_INSTR directly, whereas sas_runtime/prx.py line 61 counts UTF-8 bytes. This can move a subsequent byte-based substring by one or more bytes. Use a single position convention and test accented and supplementary characters, no match, and matches at the start.
4. **High · Running image differs from the checkout.** All 19 runtime Python files differed or were missing compared with the installed package. This is a byte comparison, not a claim that every difference changes behavior. The image also lacked mpmath. With checkout code on PYTHONPATH, the BETA worker failed at sas_runtime/numeric.py:161. pyproject.toml already declares mpmath and docker/lakehouse/Dockerfile installs the project at build time. Compose mounts the Lua sources but does not mount sas_runtime. Rebuild and recreate the service from the same revision, then check imports and execute a worker-side BETA probe. A temporary copy of mpmath 1.3.0 made the runtime suite pass. No package was installed permanently.
5. **Medium · Large ARRAY declarations can exhaust compiler memory.** semantic/arrays.lua lines 27–30, 92–94 and 114–116 allow very large dimensions and eagerly construct members. Under a 64 MiB virtual-memory cap, a DATA step containing SET seed and ARRAY a[1000000] exited 1 with “not enough memory”. This was a controlled process failure. No host or JVM crash was observed. Validate expansion counts before allocating members, including numbered ranges and initializers, and provide a source diagnostic.
6. **Medium · CLI file output has an undeclared dependency.** cli/sas2pyspark:311 requires lfs for file output and sidecars. The rockspec at line 32 declares only Lua and LPeg. Simulating an unavailable lfs prevented writing a Python job. Include LuaFileSystem in the installation dependencies for CLI users and test a clean installation.

## Compatibility decisions requiring explicit contracts

| Probe | Observed result | Interpretation |
| --- | --- | --- |
| YEARCUTOFF 1950, YEAR(YYQ(24,1)) and YEAR(DATEJUL(24001)) | 1924 in both modes, expected 2024 under a global cutoff | CLI help describes a general cutoff. README documents a separate 1920 calendar window. sas_runtime/calendar.py lines 57–75 defaults to 1920. Pass an explicit cutoff consistently or narrow the CLI help. |
| RANK(BYTE(233)) | 195 in both jobs and the direct UDF, ASCII 65 round-trips | sas_runtime/characters.py lines 339–346 constructs Unicode é and then reads its first UTF-8 byte. A standalone byte 233 is not valid UTF-8. Define a binary representation or reject unsupported codes explicitly. The test assumes byte round-trip behavior. |
| TZONEOFF(0) in Spark session +05:30 | NULL, expected 19800 seconds. Explicit Asia/Kolkata returned 19800 | sas_runtime/calendar.py lines 335–370 uses ZoneInfo with IANA names. Fixed offsets exceed the documented IANA scope. Support Spark offset strings or report unsupported zones clearly. |

At review time, boolean assignment and narrowing an eight-byte variable to two bytes produced SEM-ASSIGN. A chained inequality produced SEM-EXPRESSION and exponentiation produced PAR-EXPR. The current `spark_review_edges.py` suite checks returned values for chained bounds, exponentiation and character narrowing in both modes. It checks direct boolean assignment as a numeric result in idiomatic mode and expects SEM-ASSIGN in strict mode.

## Hard-coded samples

A targeted search of src, cli and sas_runtime found two executable example records in src/sas2pyspark/functions/numeric.lua lines 158 and 183 for INT and ROUND. They are metadata. No example-specific data override was identified. The generated local name region_targets in transpilers/generate.lua:54 is sample-flavored, but its values come from the input steps. Deployment defaults and CLI help examples are separate from sample-driven execution.

## Schema recommendation

Make the CSV optional through metadata discovery. Keep ordered, typed descriptors internally. In idiomatic mode, both SET seed and SELECT id FROM seed failed without metadata with SEM-INPUT-SCHEMA. An inline INPUT and DATALINES program compiled without it. semantic/analyze.lua lines 94–142 reuses earlier outputs or obtains ordered columns from schema_provider. Calls at lines 884, 1873, 2015, 2375 and 2531 cover sorting, input projection and SQL among other paths. This happens before idiomatic emission.

- Add a Spark-side preflight that reads catalog schema, preserves order, maps physical types, and supplies the existing provider or CSV. Cache per source for one compilation. Use explicit overrides for SAS lengths, date versus datetime semantics, formats and labels.
- Spark StringType alone cannot supply a declared SAS byte width. Observed maximum text length is data-dependent. Require additional metadata for padding, truncation, LENGTHC, fixed-width checksums and other width-sensitive operations. Preserve separate observation-order and uniqueness requirements.
- A genuinely late-bound mode could start with explicit projections and simple filters. General SET passthrough, wildcard expansion, collisions, arrays, merges and output verification would need a different analysis path. Removing only the schema error would lose information used downstream.

## Verification and reproduction

- Busted ran 167 tests successfully. The existing Docker suites spark_idiomatic, spark_extended_functions, spark_native_functions, spark_minio_hive and spark_delta_runtime passed. spark_runtime_functions passed on retry with temporary mpmath. Hive and Delta used isolated local warehouses. Shared MinIO writes and Trino reads were not tested.
- Across generic, minio-hive and minio-delta, 13 programs × 2 modes × 3 profiles yielded 75 syntactically valid Python jobs and three CASE generation errors. All 25 generated generic jobs ran to completion. Nineteen matched the selected expectations. The three paired differences were calendar, regex and bytepair. Two of four direct probes differed. Four additional programs produced the expected diagnostics in both modes.
- Run the following from the project root. The tests return a nonzero status on regressions. Run the second phase after successful generation. Use a fresh output directory and a Spark environment with the checkout on the driver and worker import paths. The generated files are executable Python.

```sh
busted --lpath='./src/?.lua;./src/?/init.lua' tests
jobs=$(mktemp -d)
python3 tests/integration/spark_review_edges.py --generate "$jobs"
PYTHONPATH=. python3 tests/integration/spark_review_edges.py --jobs "$jobs"
```

The runner uses the generic profile. For the syntax-only deployment matrix, compile each generated positive SAS fixture with the same seed.csv, --target pyspark, --yearcutoff 1950, both --spark-fidelity values and each --spark-profile. Check the resulting text with Python compile in exec mode. Do not use a shared production catalog for the regression fixtures.
