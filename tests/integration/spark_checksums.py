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

"""Check the runtime, generated PySpark and standalone SQL against hashlib."""
import argparse
import hashlib
from pathlib import Path
import runpy
import struct
import subprocess
from tempfile import TemporaryDirectory

SOURCE = """data checks;
length id $5 raw $32 short_digest $3 long_digest $34;
id='abc';
raw=sha256(id);
short_digest=raw;
long_digest=sha256(id);
padded=put(raw,$hex64.);
literal=put(sha256('abc'), $hex64.);
row_sum=put(sha256(catx('|',id,'xy')), $hex64.);
integer_hex=put(-150,hex8.);
float_hex=put(1.5,hex16.);
text_hex=put(id,$hex10.);
run;
proc sql;
select put(sha256(id), $hex64.) as dig, put(raw,$hex64.) as stored from checks;
quit;
"""


def generate(folder):
    folder.mkdir(exist_ok=True, parents=True)
    source = folder / "checks.sas"
    source.write_text(SOURCE)
    compiler = Path(__file__).resolve().parents[2] / "cli/sas2pyspark"
    examples = compiler.parents[1] / "examples"
    subprocess.run(["lua", compiler, "-i", examples / "row_checksum.sas",
                    "-s", examples / "row_checksum_schema.csv", "-t", "pyspark",
                    "--spark-profile", "generic", "--spark-fidelity", "idiomatic",
                    "-o", folder / "reconcile.py"], check=True)
    for mode in ("strict", "idiomatic", "sql"):
        target = (["-t", "spark"] if mode == "sql" else
                  ["-t", "pyspark", "--spark-profile", "generic", "--spark-fidelity", mode])
        output = folder / ("checks.sql" if mode == "sql" else f"{mode}.py")
        subprocess.run(["lua", compiler, "-i", source, *target, "-o", output], check=True)


def verify_runtime(spark):
    from pyspark.sql import functions as F
    from sas_runtime import functions as sas

    messages = ["", "abc", "abc  ", "é🚀", None]
    data = spark.createDataFrame([(m,) for m in messages], "message string")
    methods = ("md5", "sha1", "sha224", "sha256", "sha384", "sha512")
    col = F.col("message")
    for row in data.select(col, *(getattr(sas, name)(col) for name in methods),
                           sas.sha256_hex(col), sas.put(sas.sha256(col), "$hex64.")).collect():
        if row[0] is None:
            assert all(x is None for x in row)
            continue
        expected = [hashlib.new(name, row[0].encode()).digest() for name in methods]
        assert list(row[1:7]) == expected, row
        assert row[7] == row[8] == expected[3].hex().upper(), row
    result = spark.range(1).select(
        sas.hex(sas.sha256(b"\x00\xff")), sas.put("AB", "$hex3."), sas.put("A ", "$hex6."),
        sas.hex("é"), sas.hexw(35.9), sas.hexw(-150, 8), sas.hexw(-0., 16),
        sas.put(None, "hex16."), sas.hex(sas.fixed_bytes("é", 3)),
    ).first()
    assert tuple(result) == (
        hashlib.sha256(b"\x00\xff").hexdigest().upper(), "414", "4120  ", "C3A9",
        "00000023", "FFFFFF6A", "8000000000000000", None, "C3A920",
    ), result
    for bad in ("$HEX0.", "HEX17.", "HEX64.", "$HEX64.2", "$HEX32768."):
        try:
            sas.put("bad", bad)
        except ValueError:
            continue
        raise AssertionError(bad)
    print("Runtime checks passed", flush=True)


def verify_missing_fields(spark):
    from pyspark.sql import functions as F
    from sas_runtime import functions as sas

    cases = [
        ("A", None, "B", "A|<NULL>|B"),
        ("A", "B", None, "A|B|<NULL>"),
        (None, "A", "B", "<NULL>|A|B"),
        (" A ", "", "B   ", "A|<NULL>|B"),
        ("A", "   ", "B", "A|<NULL>|B"),
        (None, None, None, "<NULL>|<NULL>|<NULL>"),
        ("A", "<NULL>", "B", 'A|"<NULL>"|B'),
        ("A|B", "C", "D", '"A|B"|C|D'),
        ("A", "B|C", "D", 'A|"B|C"|D'),
        ('a"b', ".", "é", '"a""b"|.|é'),
    ]
    data = spark.createDataFrame(cases, "a string, b string, c string, expected string")
    fields = [F.col(name) for name in ("a", "b", "c")]
    results = data.select("expected", sas.catx("|", *fields, missing="<NULL>"),
                          sas.row_checksum(*fields), sas.catx("|", *fields)).collect()
    checksums = {}
    for expected, message, digest, legacy in results:
        assert message == expected, (message, expected)
        assert digest == hashlib.sha256(expected.encode()).hexdigest().upper()
        checksums[expected] = digest
        if expected in ("A|<NULL>|B", "A|B|<NULL>", "<NULL>|A|B"):
            assert legacy == "A|B", legacy
    assert len(set(checksums.values())) == len(checksums)

    numbers = spark.createDataFrame([(None,), (float("nan"),), (0.,), (12.5,)], "n double")
    n = F.col("n")
    for value, message, digest in numbers.select(
        n, sas.catx(";", "A", n, "B", missing="NA"),
        sas.row_checksum("A", n, "B", delimiter=";", missing="NA")
    ).collect():
        expected = {0.: "A;0;B", 12.5: "A;12.5;B"}.get(value, "A;NA;B")
        assert message == expected, (message, expected)
        assert digest == hashlib.sha256(expected.encode()).hexdigest().upper()
    for marker in ("", " ", "X|Y", '"quoted"'):
        try:
            sas.catx("|", "A", None, missing=marker)
        except ValueError:
            continue
        raise AssertionError(marker)
    print("Missing-aware checksums passed", flush=True)


def verify_reconciliation(spark, folder):
    from pyspark.sql import functions as F
    from sas_runtime import functions as sas

    orders = spark.createDataFrame(
        [("A", None, 12.5), (None, "A", 12.5), (" A ", "   ", None),
         ("<NULL>", "A|B", 0.), ('a"b', "é", -15.125), (None, None, None)],
        "code string, city string, amount double",
    )
    orders.createOrReplaceTempView("orders")
    runpy.run_path(str(folder / "reconcile.py"))["run"](spark)
    expected = orders.withColumn("checksum", sas.row_checksum(
        F.col("code"), F.col("city"), sas.put(F.col("amount"), "HEX16.")
    ))
    actual = spark.table("reconciled")
    actual_rows = actual.collect()
    assert set(expected.collect()) == set(actual_rows)
    assert len({row.checksum for row in actual_rows}) == len(actual_rows) == 6
    print("Compiled SAS reconciliation example passed", flush=True)


def verify_generated(spark, folder):
    padded = hashlib.sha256(b"abc  ").digest()
    for mode in ("strict", "idiomatic", "sql"):
        db = "checksum_" + mode
        spark.sql(f"CREATE DATABASE {db}")
        spark.catalog.setCurrentDatabase(db)
        if mode == "sql":
            statements = (folder / "checks.sql").read_text().split(";")
            spark.sql(statements[0])
            query = spark.sql(statements[1])
        else:
            query, = runpy.run_path(str(folder / f"{mode}.py"))["run"](spark)
        table = spark.table("checks")
        assert dict(table.dtypes)["raw"] == "binary"
        row = table.first()
        assert row.raw == padded and row.padded == padded.hex().upper(), row
        assert row.short_digest == padded[:3] and row.long_digest == padded + b"  ", row
        assert row.literal == hashlib.sha256(b"abc").hexdigest().upper(), row
        assert row.row_sum == hashlib.sha256(b"abc|xy").hexdigest().upper(), row
        assert row.integer_hex == "FFFFFF6A" and row.text_hex == "6162632020", row
        assert row.float_hex == struct.pack(">d", 1.5).hex().upper(), row
        assert tuple(query.first()) == (row.padded, row.padded)
        print(mode, "checks passed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--generate", type=Path)
    group.add_argument("--jobs", type=Path)
    args = parser.parse_args()
    if args.generate:
        generate(args.generate)
        return
    from pyspark.sql import SparkSession
    with TemporaryDirectory() as work:
        folder = args.jobs or Path(work) / "jobs"
        if not args.jobs:
            generate(folder)
        spark = (SparkSession.builder.master("local[2]").appName("SAS checksums")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", Path(work).as_uri())
                 .config("spark.ui.enabled", "false")
                 .config("spark.ui.showConsoleProgress", "false").getOrCreate())
        try:
            spark.sparkContext.setLogLevel("ERROR")
            verify_runtime(spark)
            verify_missing_fields(spark)
            verify_reconciliation(spark, folder)
            verify_generated(spark, folder)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
