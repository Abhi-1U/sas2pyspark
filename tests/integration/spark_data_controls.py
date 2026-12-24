# MIT License
#
# Copyright (c) 2026 Abhishek Ulayil
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

"""Compile and run SELECT, LEAVE and CALL MISSING in standalone jobs."""
from pathlib import Path
from subprocess import check_output
from tempfile import TemporaryDirectory
from unittest.mock import patch

PROGRAM = """
data classified;
  set txn_raw;
  length class $8;
  select (type);
    when ('DEP','FEE') do;
      class='in';
      type='WDL';
      if amount=1 then leave;
      class='other';
    end;
    when ('WDL') class='out';
    otherwise;
  end;
  select;
    when (amount>1, missing(amount)) score=101;
    when (amount>=1) score=102;
    otherwise score=103;
  end;
run;
data counted;
  set txn_raw;
  total=0;
  do i=1 to 5;
    if i=2 then continue;
    if i>amount then leave;
    total=total+i;
  end;
run;
data nested;
  set txn_raw;
  total=0;
  do i=1 to 4;
    if i>3 then leave;
    do j=1 to 3;
      if j>i then leave;
      total=total+j;
    end;
  end;
run;
data conditional;
  set txn_raw;
  x=0;
  do while(x<10);
    x=x+1;
    if x>=amount then leave;
  end;
  y=0;
  do until(y>100);
    y=y+1;
    if y>=amount then leave;
  end;
run;
data events;
  set txn_raw;
  do i=1 to 5;
    output;
    if i>=amount then leave;
  end;
run;
data nodefault;
  set txn_raw;
  select (type);
    when ('DEP','OTH') x=1;
    when ('WDL','FEE') x=2;
  end;
run;
data cleared;
   set txn_raw;
   x1=1; x2=2; x3=3;
   array nums[3] x1-x3;
   if type="DEP" then call missing(amount,type);
   if type="FEE" then call missing(of nums[*]);
   if type="WDL" then call missing(of x1-x2);
   do i=1 to 3;
      if i=3 then call missing(nums[i]);
   end;
run;
data one_visit;
  set txn_raw;
  do while(1);
    select(type);
      when ('DEP', 'WDL') ;
      when ('FEE', 'OTH') ;
    end;
    output;
    leave;
  end;
run;
data select_exit;
  set txn_raw;
  count=0;
  do i=1 to 4;
    select;
      when (i=1) do;
        if type='FEE' then leave;
        if type='DEP' then leave;
        count=count+10;
      end;
      when (i=2) continue;
      when (i=3) leave;
      otherwise;
    end;
    count=count+1;
  end;
run;
data matrix;
  set txn_raw;
  x1=1; x2=2; x3=3; x4=4;
  array m[2,2] x1-x4;
  call missing(m[2,1]);
  if type="OTH" then call missing(of _character_);
run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,TXN_RAW,txn_id,numeric,8,1
WORK,TXN_RAW,cust_id,numeric,8,2
WORK,TXN_RAW,txn_date,numeric,8,3
WORK,TXN_RAW,amount,numeric,8,4
WORK,TXN_RAW,type,character,3,5
"""


def generate(mode):
    with TemporaryDirectory() as tmp:
        src = Path(tmp) / "controls.sas"
        schema = Path(tmp) / "schema.csv"
        src.write_text(PROGRAM)
        schema.write_text(SCHEMA)
        flags = ["lua", "cli/sas2pyspark", "--input", str(src), "--schema", str(schema),
                 "--target", "pyspark", "--output-format", "python", "--spark-code-style", "clean",
                 "--spark-profile", "minio-delta", "--spark-fidelity", mode, "--retain-macros",
                 "--collapse-special-missing", "--standalone", "--spark-schema", "analytics", "-o", "-"]
        if mode == "idiomatic":
            flags += ["--spark-lazy-work", "--spark-native-inputs", "--spark-row-number", "unique",
                      "--spark-rounding", "idiomatic"]
        return check_output(flags, text=True)


def verify(spark):
    source = spark.createDataFrame([
        (1., 1., 1., 1., "DEP"),
        (2., 1., 2., 3., "FEE"),
        (3., 1., 3., 5., "WDL"),
        (4., 1., 4., None, "OTH"),
    ], "txn_id double, cust_id double, txn_date double, amount double, type string")
    for mode in ("idiomatic", "strict"):
        job = generate(mode)
        assert all(name not in job for name in ("sas_runtime", "mpmath", "openpyxl", "addPyFile"))
        scope = {}
        exec(job, scope)
        if mode == "idiomatic":
            work, _ = scope["run"](spark, inputs={"txn_raw": source})
        else:
            # Strict mode writes persistent tables. Keep only that I/O in memory.
            work = {}

            def collect(_session, frame, name, **_options):
                work[name.split(".")[-1]] = frame

            with patch.object(spark, "table", return_value=source), patch.object(scope["SasSession"], "write", collect):
                scope["run"](spark)

        def check(name, fields, expected):
            data = work[name]
            keys = ["txn_id", "i"] if name == "events" else ["txn_id"]
            rows = [tuple(v.rstrip() if isinstance(v, str) else v for v in row)
                    for row in data.orderBy(*keys).select(*fields.split()).collect()]
            assert rows == expected, (mode, name, rows, expected)

        check("classified", "type class score", [
            ("WDL", "in", 102), ("WDL", "other", 101), ("WDL", "out", 101), ("OTH", "", 101)])
        check("counted", "i total", [(3, 1), (4, 4), (6, 13), (1, 0)])
        check("nested", "i j total", [(4, 4, 10)] * 4)
        check("conditional", "x y", [(1, 1), (3, 3), (5, 5), (1, 1)])
        check("events", "txn_id i", [(n, i) for n, upper in enumerate((1, 3, 5, 1), 1)
                                      for i in range(1, upper + 1)])
        check("nodefault", "x", [(1,), (2,), (2,), (1,)])
        check("cleared", "amount type x1 x2 x3", [
            (None, "", 1, 2, None), (3, "FEE", None, None, None),
            (5, "WDL", None, None, None), (None, "OTH", 1, 2, None)])
        check("one_visit", "txn_id", [(1,), (2,), (3,), (4,)])
        assert work["one_visit"].columns == source.columns
        check("select_exit", "count i", [(3, 5), (3, 5), (13, 5), (13, 5)])
        check("matrix", "type x1 x2 x3 x4", [
            (kind, 1, 2, None, 4) for kind in ("DEP", "FEE", "WDL", "")])
        print(mode, "standalone SELECT, LEAVE, CALL MISSING passed", flush=True)


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
               .config("spark.sql.catalogImplementation", "in-memory")
               .config("spark.sql.ansi.enabled", "true").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    try:
        verify(session)
    finally:
        session.stop()
