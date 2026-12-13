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

"""Run generated Python and the public Column API against the same Spark session."""

from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F

from sas_runtime import functions as S
from sas_runtime._scalar import _KERNELS


ROOT = Path(__file__).resolve().parents[2]


def verify_registry():
    output = subprocess.check_output(
        ["lua", "-e", """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local runtime=require('sas2pyspark.dialects.spark_runtime')
for name, spec in pairs(runtime.specs) do if not runtime.native[name] then print(spec.kernel) end end
"""],
        cwd=ROOT, text=True,
    )
    assert set(output.split()) <= _KERNELS.keys()


def compile_job(directory):
    source = directory / "program.sas"
    source.write_text("""data work.runtime_functions;
length short $10;
short=' one ';
days=yyq(2025, 2);
interval='month';
alignment='same';
next_date=intnx(interval, '31JAN2024'd, 1, alignment);
rounded=rounde(2.5000000000001);
r=mod(-7, 3);
f=anydigit('x91');
bytes=lengthm(short);
text=tranwrd('alpha beta', 'beta', 'two');
substitution=prxparse('s/([ab])([0-9])/$2$1/');
call prxchange(substitution, -1, 'a1 b2', rx);
pattern=prxparse('/([0-9])/');
call prxsubstr(pattern, rx, matchpos, matchlen);
captured=prxposn(pattern,1,rx);
last_group=prxparen(pattern);
next_start=2;
call prxnext(pattern,next_start,-1,rx,next_position,next_length);
call prxposn(pattern,1,next_capture_pos,next_capture_length);
next_capture=prxposn(pattern,1,rx);
run;
proc sql;
select qtr(days) as quarter, modz(r, 3) as remainder,
       countw(text) as words, trim(rx) as replaced,
       kindex('éclair','c') as kpos, index('éclair','c') as byte_pos,
       tzoneid() as tz, tzoneoff('Asia/Kolkata', '01JAN2024:00:00:00'dt) as zone_offset
from work.runtime_functions
where anydigit(rx);
quit;
""")
    job = directory / "generated.py"
    args = ["lua", str(ROOT / "cli/sas2pyspark"), "-t", "pyspark", "-i", str(source)]
    subprocess.run(args + ["--spark-profile", "minio-delta", "-o", str(job)], check=True)
    rendered = job.read_text()
    assert "SAS.register_sql(" in rendered and "sasrt_prxchange_handle(" in rendered
    assert "sasrt_prxposn_handle(" in rendered
    assert "sasrt_intnx_dynamic(" in rendered and "sasrt_lengthm(" not in rendered
    rejected = subprocess.run(args + ["--output-format", "sql", "-o", "-"], capture_output=True, text=True)
    assert rejected.returncode and "require PySpark Python output" in rejected.stderr, rejected.stderr
    return runpy.run_path(str(job))["run"]


def verify_direct(spark):
    df = spark.createDataFrame([("MONTH", "SAME", "éclair")], ["interval", "alignment", "text"])
    values = df.select(
        S.mod(0.9, 0.3), S.modz(-7, 3), S.divide(1, 0),
        S.compfuzz(1, 1 + 1e-15), S.gamma(5), S.beta(2, 3),
        S.datejul(2001001), S.juldate7(S.datejul(2001001)),
        S.datdif(S.mdy(2, 28, 2020), S.mdy(3, 1, 2020), "ACT/ACT"),
        S.intck(F.col("interval"), S.mdy(1, 31, 2024), S.mdy(2, 28, 2024)),
        S.intnx(F.col("interval"), S.mdy(1, 31, 2024), 1, F.col("alignment")),
        S.klength(F.col("text")), S.klengthb(F.col("text")), S.ksubstr(F.col("text"), 1, 2),
        S.findc("abc123", "", "d", -6), S.catq("CS", " Alpha ", "x,y"),
        S.compged("baobon", "baboon"), S.spedis("fzuzy", "fuzzy"),
        S.airy(2.0), S.prxchange(S.prxparse("s/world/planet/"), 1, "Hello world!"),
    ).first()
    assert tuple(values[:5]) == (0.0, -1.0, None, 0.0, 24.0), values
    assert abs(values[5] - 1 / 12) < 1e-14, values
    assert tuple(values[6:16]) == (14976.0, 2001001.0, 2.0, 1.0, 23435.0,
                                 6.0, 7.0, "éc", 6.0, 'Alpha,"x,y"'), values
    assert tuple(values[16:18]) == (20.0, 10.0) and values[19] == "Hello planet!", values
    assert abs(values[18] - 0.0349241304) < 1e-10, values

    boundaries = df.select(
        S.modz(2**52 + 1, 2), S.constant("EXACTINT", 4),
        S.substrn("ABCDE", -1, 4), S.substrn("ABCDE", 2, None),
        S.soundex("Amnesty"), S.inttest("R445MON"), S.inttest("WEEK.8"),
    ).first()
    assert tuple(boundaries) == (1.0, 2**21, "AB", "", "A523", 1.0, 0.0), boundaries


def verify_character(spark, directory):
    df = spark.createDataFrame([("a,b", ",", "qr", "ab 123")], ["text", "sep", "mods", "mixed"])
    direct = df.select(
        S.ifc(F.lit(None), "yes", "no", "missing"), S.choosec(-2, "first", "second", "third"),
        S.scan(F.col("text"), count=-1, delimiters=F.col("sep"), modifiers=F.col("mods")),
        S.compress(F.col("mixed"), "", "d"), S.countw('a,"b,c",d', ",", "q"),
        S.findw("a b c", "b c"), S.findw("a b c", "b", -5, " ", "e"),
        S.findc("a2b4", "", "bd"), S.verify("abc!", "ab", "c"),
        S.collate(48, length=3), S.substr("éclair", 3, 1),
        S.substr_assign("KIDNAP", 1, "CAT", 3), S.propcase("jANE.dOE"),
        S.missing("  "), S.missing(0), S.missing(None), S.lengthm("a", width=5),
        S.catx(F.col("sep"), " x ", 12, " ", "y", F.lit(None).cast("double")),
        S.lengthn(F.lit(None).cast("double")), S.lengthc(3),
        S.findw("a,b,c", ",b,", ",", "r"), S.quote("abc", "!"),
        S.spedis("SAS", "SUGI"),
    ).first()
    assert tuple(direct) == (
        "missing", "second", "b", "ab ", 3.0, 3.0, 2.0, 4.0, 4.0,
        "012", "c", "CATNAP", "Jane.Doe", True, False, True, 5.0, "x,12,y,.", 12.0, 12.0, 3.0,
        '"abc"', 83.0,
    ), direct

    source = directory / "character.sas"
    source.write_text("""data work.character_functions;
length name $6 short short_quote $3;
name='KIDNAP';
substr(name,1,3)='CAT';
substr(introduced,2)='Z';
separator=',';
mods='qr';
txt='a,"b,c",d';
part=scan(txt,2,separator,mods);
short=catx('-', 'ab', 12);
short_quote=quote('abc');
joined=catx(separator, ' x ', 12, ' ', .);
missing_char=ifc(.,'yes','no','missing');
chosen=choosec(-2,'first','second','third');
digits=compress('b1 c2',,'d');
run;
proc sql;
select name, introduced, part, short, joined, missing_char, chosen, digits,
       collate(48,,3) as seq, findw('a b c','b c') as phrase,
       verify('abc!','ab','c') as pos, substr('éclair',3,1) as b,
       coalescec(' ', chosen) as selected, missing(' ') as empty,
       lengthc(cat('x','y')) as cat_length, lengthm(12) as number_length, short_quote
from work.character_functions;
quit;
proc sql;
select trim(' ') as blank, trimn(' ') as empty, strip(' x ') as stripped,
       left(' x') as lefted, right('x ') as righted, upcase('ab') as upper,
       lowcase('AB') as lower, cats(' a ',' b ') as stripped_items,
       catt(' a ',' b ') as trimmed_items, catq('CS','a','b,c') as quoted_items,
       length('x ') as used_length, lengthn(' ') as empty_length,
       substrn('ABCDE',-1,4) as clipped, subpad('AB',2,3) as padded,
       translate('ABC','1','A','2','C') as translated, compbl('a  b') as compacted,
       tranwrd('aXb','X',trimn(' ')) as replaced, transtrn('aXb','X',trimn(' ')) as removed,
       index('abc','b') as idx, indexc('a1b2','b','1') as idx_char,
       indexw('cat dog',' dog ') as idx_word, find('aBcAbc','ABC','i',4) as found,
       findc('a1b2',,'d',-4) as found_character,
       count('banana','an') as hits, countc('ABBA','b','i') as char_hits,
       notdigit('12x') as not_digit, anydigit('ab1') as any_digit,
       notalpha('ab1') as not_alpha, anyalpha('12x') as any_alpha,
       compare('ABC','abc','i') as compared, complev('test','text') as distance,
       compged('baobon','baboon') as edit_cost, spedis('fzuzy','fuzzy') as spelling,
       soundex('Amnesty') as sounded, reverse('abc') as reversed, repeat('ab',2) as repeated,
       quote('a"b') as quoted, dequote('"a" trailing') as dequoted,
       byte(65) as codepoint, rank('A') as ordinal,
       char('abc',2) as second_char, first('abc') as first_char,
       ksubstr('éclair',1,2) as unicode_prefix
from work.character_functions;
quit;
""")
    job = directory / "character.py"
    subprocess.run([
        "lua", str(ROOT / "cli/sas2pyspark"), "-t", "pyspark", "--spark-profile", "minio-delta",
        "-i", str(source), "-o", str(job),
    ], check=True)
    summaries, expressions = runpy.run_path(str(job))["run"](spark)
    row = summaries.first()
    assert tuple(row) == (
        "CATNAP", " Z      ", "b,c", "", "x,12,.", "missing", "second", "b c",
        "012", 3.0, 4.0, "c", "second", 1.0, 2.0, 12.0, "",
    ), row
    row = expressions.first()
    assert tuple(row) == (
        " ", "", "x", "x ", " x", "AB", "ab", "ab", " a b", 'a,"b,c"',
        1.0, 0.0, "AB", "B  ", "1B2", "a b", "a b", "ab", 2.0, 2.0, 5.0, 4.0, 4.0,
        2.0, 2.0, 3.0, 3.0, 3.0, 3.0, 0.0, 1.0, 20.0, 10.0, "A523", "cba", "ababab",
        '"a""b"', "a", "A", 65.0, "b", "a", "éc",
    ), row


def main():
    verify_registry()
    with TemporaryDirectory() as path:
        directory = Path(path)
        run = compile_job(directory)
        spark = (
            SparkSession.builder.master("local[2]")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.warehouse.dir", (directory / "warehouse").as_uri())
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.databricks.delta.snapshotPartitions", "2")
            .getOrCreate()
        )
        try:
            spark.sparkContext.setLogLevel("WARN")
            verify_direct(spark)
            verify_character(spark, directory)
            actual = run(spark)[0].first()
            assert tuple(actual) == (2.0, -1.0, 2.0, "1a 2b", 2.0, 3.0, "UTC", 19800.0), actual
            row = spark.table("work.runtime_functions").first()
            assert (row.captured, row.last_group) == ("1", 1.0), row
            assert (row.next_start, row.next_position, row.next_length) == (5.0, 4.0, 1.0), row
            assert (row.next_capture, row.next_capture_pos, row.next_capture_length) == ("2", 4.0, 1.0), row
            assert (row.rounded, row.next_date, row.bytes, row.f, row.matchpos, row.matchlen) == (2.0, 23435.0, 10.0, 2.0, 1.0, 1.0), row
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
