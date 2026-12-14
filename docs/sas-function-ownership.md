# SAS function ownership in the Spark targets

The [row-by-row audit](sas-function-ownership.csv) preserves the seven original CSV columns, including the reviewer's scores and notes. Use the columns beginning with `current_` for the updated paths. Earlier columns, including scores and live results, preserve the initial review. The 259 rows contain 248 named functions or routines, six interval cases, one interval heading and four workflow helpers.

## Current implementation

| Named operations | Before | Current |
|---|---:|---:|
| Native compiler path for at least one form, plus Python implementation | 49 | 118 |
| Compiler relies on Python UDFs | 143 | 129 |
| Compiler only | 4 | 0 |
| Runtime only | 2 | 1 |
| Neither | 50 | 0 |

Of 248 named operations, the compiler recognizes 247 and the runtime implements
248 including two internal CALL routines. The remaining Python-only name is
`sha256_hex`. The compiler equivalent is `put(sha256(s),$hex64.)`.
The counts reflect implementation availability. They do not measure full
SAS equivalence, throughput or the original weighted scores.

The last 45 reviewed names now have compiler and runtime paths. Of those,
31 can use a native expression for at least one form and 14 require Python.
The [integration test](../tests/integration/spark_extended_functions.py)
exercises all 45 through generated PySpark and direct Python calls. See the
[function notes](../README.md#extended-sas-functions) for supported forms
and differences from SAS.

The compiler can now use Spark expressions for all 19 previously delegated
functions identified below. IFN, Z formatting and five row-wise statistics
are available. Python gained PUT and INPUT formats, custom rules, DATETIME,
TIME, CMISS and expanded literal and dynamic interval families.
The [native execution tests](../tests/integration/spark_native_functions.py)
compare Spark SQL with direct calls and check physical plans for Python
evaluation. See the [runtime guide](../README.md#direct-runtime-calls-and-native-execution)
for options and remaining fallbacks.

In the CSV, the `current_` fields distinguish standalone SQL, generated
PySpark SQL and direct Python calls. Numeric and character CAT calls now use
native Spark expressions. MOD and MODZ are native as well. Native or UDF indicates
argument-dependent routing. An example shows one invocation per function.

---

## Baseline audit before these changes

The remaining sections document the original behavior, including the earlier
gaps and tests. They correspond to CSV columns without the `current_` prefix.

### Who implemented the 248 named operations?

| Classification | Count | Meaning |
|---|---:|---|
| Both | 49 | Lua can emit a native Spark expression for at least one form. Python also implements it. |
| Delegated | 143 | PySpark compilation uses a registered Python kernel for the tested form. The standalone Spark SQL target lacks that implementation. |
| Compiler only | 4 | INPUT, DATETIME, TIME and CMISS |
| Runtime only | 2 | IFN and the SHA256HEX shorthand, exposed as sha256_hex |
| Neither | 50 | No integrated DATA-step implementation or corresponding direct Python function for the requested form |

This gives **196 compiler-recognized operations**, including 143 that rely on Python. The runtime implements 194, including two internal CALL routines. Of these, 192 have direct Python entry points, counting sha256_hex. Availability does not establish full SAS fidelity. These are unweighted counts. The original weights and scores have not been recalculated.

### How to read the CSV

- Filter classification for ownership. The six interval rows also use Compiler only. Filter out rows whose spark_sql is Native literal to count just the four named compiler-only functions.
- spark_sql describes the standalone spark dialect. pyspark_sql describes SQL emitted by the pyspark dialect for a DATA-step assignment. Native means no registered Python kernel in the tested expression. UDF lists the kernel names without the sasrt_ prefix, including width helpers where applicable. Native or UDF depends on arguments.
- python_api is the name in sas_runtime.functions. direct_python distinguishes Spark Column expressions from Python UDFs. The generated DataFrame path can call these helpers directly for selected expressions, depending on profile and options.
- In example, x = 2, y = 3 and s = "abc" with declared length 30. PRX examples share a pattern handle and prior match where required. Examples test routing, not output correctness. No means unavailable in that context. Single-argument SQL aggregates are separate from row-wise calls.

## What changes the gap assessment?

| Case | Compiler | Direct Python |
|---|---|---|
| PUT and INPUT | Both compiled with 8.2, COMMA12.2, DATE9., YYMMDD10. and $CHAR5. Constant names required. PROC FORMAT VALUE and INVALUE mappings compiled. BEST12. worked for INPUT only. HEX8. and $HEX8. worked for PUT only. Z5. failed. | put covers HEX and $HEX only. No input. |
| INPUTC, INPUTN, PUTC, PUTN | Absent | Absent |
| DATETIME and TIME | Local Spark timestamp expressed in SAS seconds since 1960 or seconds since midnight | Absent |
| CMISS | Counts numeric NULLs and character blanks or NULLs together | Absent |
| STD, VAR, MEDIAN | No row-wise form. PROC MEANS OUTPUT supports all three. PROC SQL aggregates support STD and VAR. | No row-wise form |
| SMALLEST and LARGEST | Absent | Absent |
| INTNX and INTCK | Both accepted HOUR, MINUTE, SECOND, WEEKDAY, SEMIMONTH and TENDAY as literals. Dynamic names or options use Python in the PySpark target. | Literal parser rejects all six. Dynamic kernels use that parser and can return NULL on invalid input. |
| RAND, RANUNI and other listed random generators | Absent | Absent. A substitute would need a separate reproducibility assessment. |

The literal interval results do not depend on the HOUR, MINUTE, SECOND and WEEKDAY extraction functions, which exist on both sides. For SHA256HEX, the compiler spelling is PUT(SHA256(s),$HEX64.). Match the byte width of the input when comparing digests.

## Performance and semantics

- SCAN and COMPRESS have native paths for eligible constant character lists and modifiers. PRXMATCH has a native path for eligible slash-delimited literals. Dynamic examples of all three emitted UDFs. SUBSTR and CATX have standalone Spark SQL renderers but emitted Python kernels in PySpark SQL. CATS, MOD, TRANWRD, COUNTW, FIND and PRXCHANGE also emitted kernels. No integer MOD shortcut appeared.
- The reverse also occurs. Direct Python uses native Column expressions for STRIP, TRIM, UPCASE, COMPBL, LENGTH, LENGTHN, LOWCASE, TRIMN, LENGTHC, LENGTHM, QTR, CEIL, FLOOR, IFC, CEILZ, FLOORZ, INTZ, ROUNDE and ROUNDZ. The corresponding PySpark SQL probes used UDFs. Numeric length inputs can fold to 12. These 19 are candidates for reusing native expressions after checking parity.
- Direct CAT wrappers pass Column arguments through cat_column_value with typeof. Generated SQL uses compiler type information to add cat_number for numeric arguments and may add padding or width kernels. No performance timings were taken.
- Strict ROUND uses fuzzy logic. Idiomatic DataFrame generation can select F.round for decimal scales or round_native for a macro unit. Keep strict mode when near-tie differences matter.
- Direct prxparse validates literal patterns. Generated jobs use numeric handles and prxparse_compiled. Unsupported Python regex patterns can yield NULL. Native PRXMATCH uses a separate Java regex path. CALL PRXSUBSTR and CALL PRXNEXT use internal position and length kernels. PRXPOSN and PRXPAREN require compatible match context in compiled code.
- The Python scalar decorator maps selected exceptions and nonfinite double results to NULL. There is no strict switch there. This behavior does not apply universally to native Spark expressions.

## Workflow and storage

The compiler plans retained values and sum statements, fixed-width comparisons and grouping, MERGE checks and counted DO loops. Depending on the plan, generated code can use with_running_state, text_eq, pad_group, assert_unique and do_rows. Rounded running state folds each growing prefix, giving quadratic work for a group without resets. The uniqueness check covers selected lookup plans.

Hive write_output requires partition keys. Delta SasSession.write accepts optional partition layouts. New tables go through saveAsTable even for an empty frame. Replacement checks ordered column names and types via dtypes, plus configured partition layout. This does not compare every schema attribute. No live CENTRAL table was inspected.

## Evidence and limits

The audit checked both dialects with compiler probes, including custom formats, PRX calls, dynamic arguments and procedure statistics. All 137 Lua tests passed with `busted tests`. Live verification used PySpark 3.5.1 in the running Docker container with this checkout on PYTHONPATH, an in-memory catalog and temporary warehouses. The container lacked mpmath, which caused BETA to fail in a Python worker. Supplying mpmath 1.3.0 in the temporary test directory resolved it. The installed container packages were left unchanged.

### Live results

- [Runtime functions](../tests/integration/spark_runtime_functions.py), [shared targets](../tests/integration/spark_shared_targets.py) and [checksums](../tests/integration/spark_checksums.py) passed. The shared suite exercised raw and clean generation for both targets.
- The CSV live_compiler and live_python columns record execution separately. Blank means no row-specific live check on that path. Executed means one smoke input produced a result. It does not certify SAS equivalence. The compiler sweep executed 192 generated SELECT expressions in batches and covered four context-dependent PRX routines through the runtime suite. Direct checks exercised 192 Python entry points, including the driver-side PRXPARSE validator. Direct PUT used HEX8. and direct PRX captures used a pattern string.
- Thirteen shared probes initially returned NULL with unsuitable inputs such as an invalid encoding or interval name. All 13 returned identical non-null values on both paths after using the revised examples marked Matched on retry. INPUT also correctly returned NULL for abc with 8.2 and 123.45 for 12345.
- From SAS epoch zero, INTNX by one returned 3600, 60, 1, 3, 15 and 10 for HOUR, MINUTE, SECOND, WEEKDAY, SEMIMONTH and TENDAY respectively. INTCK to each resulting boundary returned 1. Direct Python INTNX rejected all six literals. A dynamic HOUR column returned NULL, as did a dynamic unsupported PRX pattern.
- DATETIME and TIME returned consistent UTC seconds. CMISS(s,x,.) returned 1. Date and numeric conversions, COMMA and character padding produced expected sample values.
- The supplied Python literal 1.0049999999999999 is represented as 1.005. At unit 0.01 both functions returned 1.01 for that value. At 1.0049999999999988, round returned 1.01 and round_native returned 1.00.

No SAS reference engine comparison or performance benchmark was performed.

- [Function resolution](../src/sas2pyspark/semantic/analyze.lua), [renderer order](../src/sas2pyspark/dialects/registry.lua), [Python kernel bindings](../src/sas2pyspark/dialects/spark_runtime.lua) and [DataFrame emission](../src/sas2pyspark/transpilers/dataframe_expressions.lua)
- [Formats](../src/sas2pyspark/dialects/spark_formats.lua), [time](../src/sas2pyspark/dialects/spark_temporal.lua), [intervals](../src/sas2pyspark/dialects/spark_intervals.lua), [row functions](../src/sas2pyspark/dialects/spark_row_functions.lua) and [procedures](../src/sas2pyspark/semantic/procedures.lua)
- [Python API](../sas_runtime/functions.py), [registration](../sas_runtime/_scalar.py), [interval parser](../sas_runtime/intervals.py), [checksums and PUT](../sas_runtime/checksums.py), [patterns](../sas_runtime/prx.py), [state](../sas_runtime/dataframe.py), [Hive](../sas_runtime/hive.py) and [Delta](../sas_runtime/session.py)
