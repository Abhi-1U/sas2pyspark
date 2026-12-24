# Ordered DATA steps in standalone PySpark

The compiler supports the following forms in strict and idiomatic PySpark.
Each example runs with `--standalone` and uses built-in Spark expressions.
No Python package needs to be added to the cluster.

## Dependent RETAIN updates

A retained variable starts a row with the preceding row's final value.
The order of reads and writes within the row matters. In this example
`opening` sees the previous balance, except on the first observation of
each customer, where a reset precedes the read.

```sas
data balances;
  set detail;
  by customer;
  length movement $6;
  retain balance peak (100 100) movement 'start';
  if first.customer then do;
    balance=100;
    peak=100;
    movement='start';
  end;
  opening=balance;
  if amount>0 then do;
    balance=balance+amount;
    movement='credit';
  end;
  else if amount ne . then do;
    balance=balance+amount;
    movement='debit';
  end;
  peak=max(balance,peak);
run;
```

Declare the width of character variables before RETAIN. A single initializer
applies to the group of preceding names. Parentheses assign values to names
in order. For example, `retain x1-x3 (2*1 -4) y z 7;` starts x1 and x2 at 1,
x3 at −4, and y and z at 7. Use explicit variable names or numbered ranges.
An expansion can declare up to 512 names per group.
[SAS RETAIN syntax](https://support.sas.com/documentation/cdl/en/lestmtsref/63323/HTML/default/p0t2ac0tfzcgbjn112mu96hkgg9o.htm)

Simple additions, subtractions, extrema and conditional replacements usually
use window functions. A conditional addition can contribute zero when the
branch is skipped. An executed addition of a missing value still produces a
missing balance. A SAS sum statement such as `balance + amount;` treats a
missing contribution as zero.

**Check the cost of `SAS-RETAIN-FOLD` before a large run.** For dependent
assignments, Spark collects the rows up to the current observation and
replays their updates in order. A full step of n observations can therefore
take quadratic work and linear memory for the longest prefix. A BY reset
inside a dependent recurrence does not split the window into independent
partitions. Prefer ordinary running sums when they express the same rule.

The dependent update sequence can include assignments and IF groups. Spark
evaluates at most 64 compiled assignments in that sequence, including
temporary branch markers. Keep filters, OUTPUT and iterative loops outside
it. Retained writes inside iterative loops, Python UDFs in the recurrence and
queues that depend on an intermediate retained value receive diagnostics.

## Multiple SET inputs

```sas
data running;
  set current(in=recent where=(net>0) rename=(amount=net))
      archive(in=older rename=(amount=net)) end=done;
  is_archive=older;
  previous=lag(net);
  total+net;
  last_observation=done;
run;
```

SET first reads the qualifying rows of current, followed by archive.
`IN=` variables are temporary, read-only numeric source flags. Copy them
to keep the indicators in output. Use each flag name once and avoid input
column names. Source tagging by itself does not require an observation
sequence. WHERE= sees renamed columns under their new names.
[SAS input RENAME=](https://support.sas.com/documentation/cdl/en/ledsoptsref/69751/HTML/default/p09ikb01zz9knnn16y401utyq4un.htm)

For LAG, END=, running totals or sequential `_N_`, supply the verified
numeric sequence of each input. A column used as that sequence must be
included in its SET projection. Drop it from the output using a DROP
statement if needed.

To interleave, use `set current archive; by customer;`. The sequence is then
customer, input position in the SET list, and observation position within
the input. Specify matching `sorted_by` columns and directions for each
dataset. Interleaving with NOTSORTED or IN= receives a diagnostic.
A consumer that depends on row order should explicitly sort by a saved
sequence or equivalent keys.

A metadata file for the examples above can look like this when the
`obs_seq` columns are unique, stable and in customer order.

```csv
dataset,sequence,sorted_by
work.detail,obs_seq,customer
work.current,obs_seq,customer
work.archive,obs_seq,customer
```

Pass this CSV with `--observation-order order.csv`. Leave the row-number
mode at its default when using `_N_` for position. The optional unique
reference key mode cannot reconstruct input order.

## Queues and conditional STOP

```sas
data changes;
  set detail;
  if amount=99999 then stop;
  if lag(amount)>0 then previously_positive=1;
  if amount>0 then do;
    if dif(amount)>0 then increased=1;
  end;
run;
```

Each LAG or DIF site advances only for observations reaching it. In this
example the outer IF tests the previous observation while the nested DIF
examines the previous positive amount. An executed call with a missing
argument occupies a queue position. Queues continue across BY boundaries.
Calls inside iterative loops remain unsupported.

A conditional STOP excludes its triggering observation and ends the step.
It requires a known observation sequence and must precede explicit OUTPUT.
A DELETE removes only that observation.

## Verification

Run the executable row checks from the compiler directory with local
PySpark available, or use separate compiler and Spark environments.

```sh
python3 tests/integration/spark_sequential_p2.py
python3 tests/integration/spark_sequential_p2.py --generate /tmp/sequential-jobs
python3 tests/integration/spark_sequential_p2.py --jobs /tmp/sequential-jobs
```

The last command reads the two generated Python files directly. The tests
supply an unsorted input frame, check both fidelity modes and compare the
ordered results with expected rows.
