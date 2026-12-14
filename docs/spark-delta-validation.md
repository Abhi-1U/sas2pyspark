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

# Spark–Delta numeric and format validation

## Results from the local Spark 3.5.1 container

The [comparison runner](../tests/integration/spark_delta_formats.py) executed
a shared SAS DATA step through the PySpark `minio-delta` compiler, wrote to a
temporary Delta warehouse and read back 12 rows. It compared the output with
direct PySpark expressions and dynamic format kernels. It also compared
48 dividend and divisor pairs with the previous Python remainder kernels
through both PROC SQL and the direct API. Additional checks covered date
ambiguity, two-digit year boundaries, fractional seconds, negative datetimes,
narrow numeric output, missing numbers, exclusive ranges and physical plans.

The [format edge suite](../tests/integration/spark_format_edges.py) checks
the generated Spark query, direct Columns and dynamic names on eight more
rows. It verifies numeric CAT width, percentage ties, calendar widths, English
month names, COMMAX, currency layouts, clock parsing, invalid input under ANSI
mode and the variable-length record DataFrame. It checks physical plans for
Python evaluation on the native paths. The Spark comparisons passed. The test environment had no SAS executable.
The expected results below are regression expectations, pending independent
comparison with a Base SAS export.

| Value | Format | Previous display | Current display |
|---:|---|---:|---:|
| 2.5 | COMMA8.0 | 2 | 3 |
| -2.5 | COMMA8.0 | -2 | -3 |
| 0.125 | COMMA12.2 | 0.12 | 0.13 |
| -0.125 | COMMA12.2 | -0.12 | -0.13 |
| 1234.125 | COMMA12.2 | 1,234.12 | 1,234.13 |
| 0.285 | PERCENT9. | 28% | 29% |
| 0.145 | PERCENT9. | 14% | 15% |
| 1.005 | PERCENT9. | 100% | 101% |
| π | CAT | 3.14159265359 | 3.1415926536 |

The additional cases use [SAS WORDDATE examples](https://support.sas.com/documentation/cdl/en/leforinforref/64790/HTML/default/p0ls13my9ksj76n13qptgimvjm5u.htm)
and the documented [DATETIME input widths](https://support.sas.com/documentation/cdl/en/leforinforref/64790/HTML/default/p0py1o500c7qsen1hnn2crgejaig.htm).
The DATE patterns follow the [SAS DATE format examples](https://support.sas.com/documentation/cdl/en/leforinforref/63324/HTML/default/n16vcb736tge20n1ex3yxx49fzqa.htm).
Single-digit hours follow the [SAS TIME format](https://support.sas.com/documentation/cdl/en/lrdict/64316/HTML/default/a000197928.htm).
Negative percentages follow the parentheses convention in the
[SAS PERCENT format](https://support.sas.com/documentation/cdl/en/leforinforref/63324/HTML/default/p0c7jsl3orer8fn14dll459ifzmm.htm).

## One million rows

The [benchmark](../tests/integration/spark_delta_benchmark.py) used two local
Spark threads, four partitions, and one million cached rows. Timing covers
expression evaluation, hashing, reduction and retrieval of one checksum.
Input creation, caching and Delta storage I/O are excluded. Each pair had
one warm-up and three measured runs, alternating execution order.
Adaptive execution was disabled and every action was rebuilt to avoid
timing a reused shuffle. All paired aggregate checksums matched. The test
also checked that each baseline had a Python stage and each new expression
had none. Values below are medians. Ratios use unrounded timings.

| Expression | Python baseline (s) | Native (s) | Speedup |
|---|---:|---:|---:|
| CATX with numeric year and month | 9.683 | 0.783 | 12.37× |
| MOD on integer-valued doubles | 1.411 | 0.076 | 18.60× |
| MOD with a fractional divisor | 1.601 | 0.170 | 9.39× |
| MODZ with a fractional divisor | 1.441 | 0.066 | 21.99× |
| BEST12. with one-decimal values | 2.818 | 0.308 | 9.15× |

The earlier native CATX implementation measured 0.189 s on this workload.
The width-fitting implementation measured 0.783 s after optimizing integer
fields and skipping character trimming on numeric inputs. The Python CAT
baseline also changed to use the new width-fitting conversion. Other Spark
tests overlapped part of the run, so comparisons across runs are approximate.

The baseline uses the retained CAT dispatch and remainder UDFs, plus the
dynamic Python BEST formatter. These are local expression benchmarks.
A whole Delta job also depends on I/O, shuffles, data distribution, hardware
and cluster load. A checksum detects many differences but cannot establish
SAS equivalence.

## Reproduce

Run from the checkout in a Spark 3.5.1 environment with Delta Lake, Lua,
LPeg, and the Python dependencies installed. The test creates an isolated
in-memory catalog and temporary warehouse.

```sh
busted tests
PYTHONPATH=. python3 tests/integration/spark_delta_formats.py
PYTHONPATH=. python3 tests/integration/spark_format_edges.py
PYTHONPATH=. python3 tests/integration/spark_delta_benchmark.py --rows 1000000 --repeats 3
```

For an independent SAS comparison, execute
[delta_reference.sas](../tests/integration/delta_reference.sas) in a writable
Base SAS working directory. The program creates or replaces
`delta_reference.csv` there. The Python runner extracts the marked source
block from the same file. It compares numeric fields with a tolerance and
ignores outer CSV padding in character fields. The Spark-only checks
separately check field padding. The [second SAS fixture](../tests/integration/format_edges.sas)
produces `format_edges.csv` using the US locale. Its runner executes the same
SELECT directly so the physical plan is available before any table write.

```sh
PYTHONPATH=. python3 tests/integration/spark_delta_formats.py --sas-reference delta_reference.csv
PYTHONPATH=. python3 tests/integration/spark_format_edges.py --sas-reference format_edges.csv
```
