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

"""Check the file-based DATALINES CLI flow on both Spark targets."""
import csv
from datetime import date
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parents[2]
PROGRAM = """
data customers;
    length id 8 customer $16;
    infile datalines dlm='|' dsd;
    input id customer :$16. balance;
    datalines;
3|Maya Chen|0.50
1|"Asha ""A|B"" Rao"|
2||-12.5
;
run;
data dates;
    input id opened :date9.;
    format opened date9.;
    datalines;
1 29FEB2024
2 .
;
run;
data ordinal;
    input id;
    previous=lag(id);
    iteration=_N_;
    cards;
3
1
2
;
run;
data empty;
    input id;
    datalines;
;
run;
data punctuation;
    infile datalines dlm='|' dsd;
    input char_period :$char3. ordinary_period :$3.;
    datalines;
.| .
;
run;
data semantics;
    label_text='cost ${invoice_total}';
    placeholders='${currency} ${invoice_total}';
    byte_index=index('été','t');
    later_byte=index('😀éx','x');
    no_match=index('été','x');
    huge=1e308;
    product=huge*huge;
    addition=huge+huge;
    subtraction=-huge-huge;
    division=huge/1e-308;
    constant_product=1e308*1e308;
    nonmissing=n(product,addition,subtraction,division,constant_product);
    finite=huge*0.5;
    keep label_text placeholders byte_index later_byte no_match nonmissing finite;
run;
"""


def execute(spark, target, path):
    if target == "spark":
        for statement in path.read_text().split(";"):
            if statement.strip():
                spark.sql(statement)
    else:
        namespace = {}
        exec(compile(path.read_text(), str(path), "exec"), namespace)
        assert namespace["run"](spark) == []


def main():
    with TemporaryDirectory(prefix="sas2pyspark-cards-") as temporary:
        work = Path(temporary)
        source = work / "cards.sas"
        source.write_text(PROGRAM)
        spark = (SparkSession.builder.master("local[2]").appName("sas2pyspark DATALINES")
                 .config("spark.sql.warehouse.dir", str(work / "warehouse"))
                 .config("spark.sql.shuffle.partitions", "2")
                 .config("spark.sql.ui.enabled", "false").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        spark.conf.set("invoice_total", "99")
        try:
            for target in ("spark", "pyspark"):
                suffix = "sql" if target == "spark" else "py"
                path = work / f"generated {target}.{suffix}"
                command = ["lua", "cli/sas2pyspark", "--input", str(source), "--target", target,
                           "--spark-code-style", "clean", "--output", str(path)]
                if target == "pyspark":
                    command.extend(["--spark-profile", "generic"])
                subprocess.run(command, cwd=ROOT, check=True)
                artifacts = sorted(Path(f"{path}.datalines").glob("*.csv"))
                assert len(artifacts) == 5
                records = []
                for artifact in artifacts:
                    with artifact.open(newline="") as stream:
                        records.append(list(csv.reader(stream)))
                [contents] = [record for record in records if record[0][1] == "customer"]
                assert contents[0] == ["id", "customer", "balance", "__sas_inline_order"]
                assert contents[2] == ["1", 'Asha "A|B" Rao'.ljust(16), "", "2"]
                assert [["id", "__sas_inline_order"]] in records
                [punctuation] = [record for record in records if record[0][0] == "char_period"]
                assert punctuation[1] == [".  ", "   ", "1"]
                program = path.read_text()
                assert "VALUES" not in program
                if target == "pyspark":
                    assert "spark.read.schema(" in program and "FROM_CSV(" in program
                else:
                    assert "FROM_CSV(" in program
                # Recompilation reuses completed, byte-identical sidecars.
                subprocess.run(command, cwd=ROOT, check=True)
                assert path.read_text() == program
                assert sorted(Path(f"{path}.datalines").glob("*.csv")) == artifacts

                spark.sql(f"CREATE DATABASE {target}_cards")
                spark.sql(f"USE {target}_cards")
                execute(spark, target, path)
                rows = [tuple(row) for row in spark.table("customers").orderBy("id").collect()]
                assert rows == [(1, 'Asha "A|B" Rao'.ljust(16), None),
                                (2, " " * 16, -12.5), (3, "Maya Chen".ljust(16), 0.5)], rows
                dates = [tuple(row) for row in spark.table("dates").orderBy("id").collect()]
                assert dates == [(1, (date(2024, 2, 29) - date(1960, 1, 1)).days), (2, None)], dates
                ordinal = [tuple(row) for row in spark.table("ordinal").orderBy("id").collect()]
                assert ordinal == [(1, 3, 2), (2, 1, 3), (3, None, 1)], ordinal
                assert spark.table("empty").count() == 0
                assert "double" in spark.table("empty").schema.simpleString()
                assert tuple(spark.table("punctuation").first()) == (".  ", "   ")
                assert tuple(spark.table("semantics").first()) == (
                    "cost ${invoice_total}", "${currency} ${invoice_total}", 3, 7, 0, 0, 5e307,
                )
                print(f"{target}: verified CSV quoting, NULLs, dates, order and empty input", flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
