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

"""Run Spark 3.5 DATA-step and PROC SQL extension regressions."""
from collections import Counter
from datetime import date
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "cli"))
from verify_spark_schema import verify as verify_spark_schema

COMPILE = r"""
local function num(name) return {name=name,type='numeric'} end
local function char(name,length) return {name=name,type='character',length=length} end
local ordered={num('obs_seq'),char('region',2),num('customer'),num('amount')}
local result=require('sas2pyspark').transpile(io.read('*a'), {
  dialect='spark', spark_loop_strategy=os.getenv('SAS2SQL_TEST_LOOP_STRATEGY'), schema_provider={
    ['work.sorted_events']=ordered, ['work.runs']=ordered,
    ['work.segment_info']={char('region',2),num('customer'),char('segment',2)},
    ['work.source']={
    {name='id',type='numeric'}, {name='n',type='numeric'},
    {name='amount',type='numeric'}, {name='region',type='character',length=3}
  }},
  observation_order={
    ['work.sorted_events']={key='obs_seq',stable=true,unique=true,source='metadata',
      sorted_by={'region','customer'}},
    ['work.runs']={key='obs_seq',stable=true,unique=true,source='metadata'},
    ['work.segment_info']={sorted_by={'region','customer'},unique_by={'region','customer'}},
  },
})
for _,d in ipairs(result.diagnostics) do io.stderr:write(d.code..' '..d.message..'\n') end
assert(result.ok)
for _,statement in ipairs(result.sql.statements) do io.write(statement.sql, string.char(0)) end
"""


def compile_sql(source, loop_strategy="fold"):
    lua_path = f"{ROOT}/src/?.lua;{ROOT}/src/?/init.lua;;"
    output = subprocess.check_output(
        ["lua", "-e", COMPILE], input=source, text=True,
        env={**os.environ, "LUA_PATH": lua_path, "SAS2SQL_TEST_LOOP_STRATEGY": loop_strategy},
    )
    statements = output.split("\0")
    assert statements.pop() == "" and statements
    return statements


def check_loop_expansion(spark):
    source = """
      data work.months_{mode}(keep=i x) work.days_{mode}(keep=i j y);
        do i=3 to 1 by -1;
          x=i*10;
          output work.months_{mode};
          do j=1 to i-1;
            y=x+j;
            if j>1 then output work.days_{mode};
          end;
        end;
      run;
      data work.constants_{mode}(keep=x);
        x=17;
        do i=1 to 3;
          output;
        end;
      run;
    """
    expected = [{(3, 30): 1, (2, 20): 1, (1, 10): 1}, {(3, 2, 32): 1}, {(17,): 3}]
    for mode in ("fold", "auto"):
        for statement in compile_sql(source.format(mode=mode), loop_strategy=mode):
            if mode == "auto":
                assert "AGGREGATE(" not in statement and "LATERAL VIEW EXPLODE(" in statement
            spark.sql(statement)
        for table, rows in zip(("months", "days", "constants"), expected):
            assert Counter(map(tuple, spark.table(f"work.{table}_{mode}").collect())) == rows
    print("[PASS] counted DO expansion with nested output, empty ranges and duplicates", flush=True)


def check_month_shifts(spark):
    epoch = date(1960, 1, 1)
    cases = [
        ("feb_28_stays_28", "year", "2023-02-28", 1, "2024-02-28"),
        ("leap_day_clamps", "year", "2024-02-29", 1, "2025-02-28"),
        ("leap_day_returns", "year", "2024-02-29", 4, "2028-02-29"),
        ("month_end_clamps", "month", "2024-01-31", 1, "2024-02-29"),
        ("month_end_stays_30", "month", "2024-04-30", 1, "2024-05-30"),
        ("quarter_end_stays_30", "qtr", "2024-04-30", 1, "2024-07-30"),
        ("pre_epoch_anniversary", "year", "1959-02-28", 1, "1960-02-28"),
        ("reverse_across_epoch", "month", "1960-01-31", -2, "1959-11-30"),
    ]
    months_per_interval = {"month": 1, "qtr": 3, "year": 12}
    native, translated, expected = [], [], {}
    for name, interval, start, shift, result in cases:
        start_days = (date.fromisoformat(start) - epoch).days
        native.append(f"add_months(DATE '{start}', {shift * months_per_interval[interval]}) AS {name}")
        translated.append((name, f"intnx('{interval}', {start_days}, {shift}, 'same')"))
        expected[name] = (date.fromisoformat(result) - epoch).days
    translated.append(("missing_start", "intnx('month', ., 1, 'same')"))
    translated.append(("missing_increment", "intnx('month', 0, ., 'same')"))
    expected.update(missing_start=None, missing_increment=None)

    ansi_setting = spark.conf.get("spark.sql.ansi.enabled")
    try:
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            builtin = spark.sql("SELECT " + ", ".join(native)).first().asDict()
            for name, _, _, _, result in cases:
                assert builtin[name] == date.fromisoformat(result), (ansi, name, builtin[name], result)

            target = f"work.month_shifts_{ansi}"
            assignments = "\n".join(f"{name} = {call};" for name, call in translated)
            select_items = ", ".join(f"{call} as {name}" for name, call in translated)
            statements = compile_sql(
                f"data {target};\n{assignments}\nrun;\nproc sql; select {select_items}; quit;"
            )
            data_sql, proc_sql = statements
            spark.sql(data_sql)
            actual = spark.table(target).first().asDict()
            assert actual == expected, (ansi, "DATA step", actual, expected)
            actual = spark.sql(proc_sql).first().asDict()
            assert actual == expected, (ansi, "PROC SQL", actual, expected)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", ansi_setting)
    print(f"[PASS] ADD_MONTHS and INTNX SAME on Spark {spark.version}, ANSI enabled and disabled", flush=True)


def check_output_manifest(spark):
    import json

    with TemporaryDirectory(prefix="sas2pyspark-manifest-") as directory:
        folder = Path(directory)
        schema = folder / "schema.csv"
        schema.write_text("libname,memname,name,type,length,varnum\n"
                          "WORK,SOURCE,id,numeric,8,1\n"
                          "WORK,SOURCE,region,character,3,2\n")
        program = folder / "program.sas"
        program.write_text("""
          proc sort data=work.source out=work.manifest_sorted; by id; run;
          proc sql;
            create table work.manifest_bounds as
            select intnx('month',min(id),0) as First_Month format=date9.,
                   count(*) as N from work.manifest_sorted;
          quit;
          data work.manifest_copy;
            set work.manifest_bounds;
            length Caption $12;
            Caption='Bounds';
          run;
        """)
        cli = ["lua", str(ROOT / "cli/sas2pyspark"), "--input", str(program),
               "--schema", str(schema), "--target", "spark", "--output", "-"]
        sql = subprocess.check_output(cli, text=True)
        manifest = json.loads(subprocess.check_output(cli + ["--output-format", "manifest"], text=True))
        for statement in sql.split(";"):
            if statement.strip():
                spark.sql(statement)
        assert verify_spark_schema(spark, manifest) == []
        assert spark.table("work.manifest_bounds").dtypes == [("First_Month", "double"), ("N", "double")]
        assert manifest["tables"][1]["columns"][0]["sas"]["temporal"]["epoch"] == "1960-01-01"
        spark.sql("CREATE TABLE work.manifest_wrong USING PARQUET AS "
                  "SELECT CAST(1 AS INT) AS First_Month, 2D AS N")
        expected = manifest["tables"][1]
        expected["name_parts"] = ["work", "manifest_wrong"]
        issues = verify_spark_schema(spark, manifest)
        assert issues == ["`work`.`manifest_wrong` column 1: expected 'First_Month' DOUBLE, "
                          "found 'First_Month' INT"], issues
        spark.sql("CREATE TABLE work.manifest_swapped USING PARQUET AS SELECT 2D AS N, 1D AS First_Month")
        expected["name_parts"] = ["work", "manifest_swapped"]
        assert len(verify_spark_schema(spark, manifest)) == 2
        expected["name_parts"] = ["work", "manifest_missing"]
        assert "could not read schema" in verify_spark_schema(spark, manifest)[0]
        print("[PASS] output manifest and materialized Spark schemas", flush=True)


CASES = [
    ("loop_output_snapshots", """
        data work.snapshots;
          do i=1 to 5 by 2;
            output;
            x=i*10;
            if i>1 then output;
          end;
        run;
        proc sql; select i,x from work.snapshots; quit;
    """, ["i", "x"], [(1, None), (3, 10), (3, 30), (5, 30), (5, 50)], False),
    ("loop_per_input_and_final_index", """
        data work.totals;
          set work.source;
          total=0;
          do i=n to 2 by -1;
            total=total+i;
            n=0;
          end;
          after=total+i;
          keep id n total i after;
        run;
        proc sql; select * from work.totals order by id; quit;
    """, ["id", "n", "total", "i", "after"], [
        (1, 0, 2, 1, 3), (2, 1, 0, 1, 1), (3, 0, 0, 0, 0), (4, 0, 5, 1, 6),
        (5, 0, 0, 0, 0), (6, 0, 2, 1, 3), (7, 0, 0, 0, 0),
    ], True),
    ("zero_iteration_explicit_output", """
        data work.no_rows; do i=3 to 1; output; end; run;
        proc sql; select i from work.no_rows; quit;
    """, ["i"], [], False),
    ("nested_counted_loops", """
        data work.nested;
          total=0;
          do i=1 to 3;
            do j=1 to i-1;
              if j=1 then marker=i;
              total=total+i+j;
              output;
            end;
            output;
          end;
        run;
        proc sql; select total,i,j,marker from work.nested; quit;
    """, ["total", "i", "j", "marker"], [
        (0, 1, 1, None), (3, 2, 1, 2), (3, 2, 2, 2),
        (7, 3, 1, 3), (12, 3, 2, 3), (12, 3, 3, 3),
    ], False),
    ("grouped_remerge_with_having", """
        proc sql;
          select id, mean(amount) as average, sum(amount) as total,
                 count(distinct amount) as different, n(region) as valid_region
          from work.source where id^=2 group by region
          having amount is not missing and amount >= average
          order by amount desc, id;
        quit;
    """, ["id", "average", "total", "different", "valid_region"], [
        (6, 20, 40, 2, 2), (4, 20, 40, 1, 0), (5, 20, 40, 1, 0),
    ], True),
    ("global_remerge", """
        proc sql;
          select id, sum(amount) as total, calculated total-amount as diff,
                 nmiss(amount) as missing, std(amount) as s, var(amount) as v
          from work.source where id<=3 order by id;
        quit;
    """, ["id", "total", "diff", "missing", "s", "v"], [
        (1, 40, 30, 1, 14.142135624, 200), (2, 40, 10, 1, 14.142135624, 200),
        (3, 40, None, 1, 14.142135624, 200),
    ], True),
    ("computed_partitions_and_distinct_summaries", """
        proc sql;
          select id, case when region in ('A','B') then 'X' else 'Y' end as bucket,
                 sum(distinct amount) as total, avg(distinct amount) as average,
                 nmiss(distinct amount) as missing,
                 sum(case when region='A' then amount else 0 end) as from_a
          from work.source group by 2 order by id;
        quit;
    """, ["id", "bucket", "total", "average", "missing", "from_a"], [
        (1, "X", 40, 20, 1, 70), (2, "X", 40, 20, 1, 70), (3, "X", 40, 20, 1, 70),
        (4, "Y", 20, 20, 0, 0), (5, "Y", 20, 20, 0, 0),
        (6, "X", 40, 20, 1, 70), (7, "X", 40, 20, 1, 70),
    ], True),
    ("computed_grouping_still_collapses_rows", """
        proc sql;
          select case when region in ('A','B') then 'X' else 'Y' end as bucket,
                 freq(region) as with_region, count(*) as tally
          from work.source group by calculated bucket order by bucket;
        quit;
    """, ["bucket", "with_region", "tally"], [("X", 5, 5), ("Y", 0, 2)], True),
    ("case_variants_and_sas_missing", """
        proc sql;
          select id,
                 case amount when . then -1 when 30 then 3 else 0 end as code,
                 case region when 'A' then 'Alpha'
                      when 'B' then case when id in (3,7) then 'Beta!' end
                      when null then null end as label,
                 case when amount between 20 and 30 then (amount ge 20)
                      when amount is missing then 2 end as band
          from work.source where calculated code is not missing order by id;
        quit;
    """, ["id", "code", "label", "band"], [
        (1, 0, "Alpha", None), (2, 3, "Alpha", 1), (3, -1, "Beta!", 2),
        (4, 0, "     ", 1), (5, 0, "     ", 1), (6, 3, "Alpha", 1), (7, -1, "Beta!", 2),
    ], True),
    ("running_sum_in_observation_order", """
        data work.running;
          set work.sorted_events;
          total+amount;
          if obs_seq>=20;
          keep obs_seq total;
        run;
        proc sql; select * from work.running order by obs_seq; quit;
    """, ["obs_seq", "total"], [(20, 2), (30, 5), (40, 9), (50, 9), (60, 14), (70, 21)], True),
    ("retained_initial_value", """
        data work.initialized;
          set work.sorted_events;
          total+amount;
          retain total -5;
          keep obs_seq total;
        run;
        proc sql; select * from work.initialized order by obs_seq; quit;
    """, ["obs_seq", "total"], [(10, -5), (20, -3), (30, 0), (40, 4), (50, 4), (60, 9), (70, 16)], True),
    ("sorted_by_prefix_and_partial_resets", """
        data work.groups;
          set work.sorted_events;
          by region customer;
          retain total 100;
          if first.customer and region='B' then total=10;
          total+amount;
          fc=first.customer;
          lc=last.customer;
          lr=last.region;
          keep obs_seq total fc lc lr;
        run;
        proc sql; select * from work.groups order by obs_seq; quit;
    """, ["obs_seq", "total", "fc", "lc", "lr"], [
        (10, 100, 1, 1, 0), (20, 102, 1, 0, 0), (30, 105, 0, 1, 1),
        (40, 14, 1, 0, 0), (50, 14, 0, 1, 0), (60, 15, 1, 1, 1), (70, 22, 1, 1, 1),
    ], True),
    ("notsorted_flags_and_resets_follow_contiguous_runs", """
        data work.runs_out;
          set work.runs;
          by notsorted region customer;
          if first.customer then total=0;
          total+amount;
          fr=first.region;
          fc=first.customer;
          lc=last.customer;
          keep obs_seq total fr fc lc;
        run;
        proc sql; select * from work.runs_out order by obs_seq; quit;
    """, ["obs_seq", "total", "fr", "fc", "lc"], [
        (1, 0, 1, 1, 0), (2, 2, 0, 0, 1), (3, 4, 1, 1, 0), (4, 5, 0, 0, 1),
        (5, 10, 1, 1, 1), (6, 0, 1, 1, 1), (7, 3, 0, 1, 1), (8, 2, 0, 1, 1), (9, 0, 1, 1, 1),
    ], True),
    ("left_merge_repeats_left_rows_and_keeps_unmatched", """
        data work.left_merge;
          merge work.sorted_events(in=has_event) work.segment_info;
          by region customer;
          if has_event;
          keep obs_seq segment;
        run;
        proc sql; select * from work.left_merge order by obs_seq; quit;
    """, ["obs_seq", "segment"], [
        (10, "NA"), (20, "AA"), (30, "AA"), (40, "BB"), (50, "BB"), (60, "B2"), (70, "  "),
    ], True),
    ("bare_merge_keeps_right_only_keys", """
        data work.full_merge;
          merge work.sorted_events work.segment_info;
          by region customer;
          keep obs_seq customer segment;
        run;
        proc sql; select * from work.full_merge; quit;
    """, ["obs_seq", "customer", "segment"], [
        (10, None, "NA"), (20, 1, "AA"), (30, 1, "AA"), (40, 1, "BB"), (50, 1, "BB"),
        (60, 2, "B2"), (70, 1, "  "), (None, 1, "CC"), (None, 0, "B0"),
    ], False),
    ("left_merge_flags_include_right_only_prefix_boundaries", """
        data work.prefix_merge;
          merge work.sorted_events(in=has_event) work.segment_info;
          by region customer;
          if has_event;
          fr=first.region;
          fc=first.customer;
          keep obs_seq fr fc;
        run;
        proc sql; select * from work.prefix_merge order by obs_seq; quit;
    """, ["obs_seq", "fr", "fc"], [
        (10, 1, 1), (20, 0, 1), (30, 0, 0), (40, 0, 1), (50, 0, 0), (60, 0, 1), (70, 1, 1),
    ], True),
]


def main():
    from pyspark.sql import SparkSession

    bundles = [(name, compile_sql(sas), columns, rows, ordered)
               for name, sas, columns, rows, ordered in CASES]
    with TemporaryDirectory(prefix="sas2pyspark-extensions-") as warehouse:
        spark = (
            SparkSession.builder.master("local[2]").appName("sas2pyspark extensions")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.warehouse.dir", Path(warehouse).as_uri())
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        try:
            spark.sparkContext.setLogLevel("ERROR")
            spark.sql("CREATE DATABASE work")
            check_month_shifts(spark)
            check_loop_expansion(spark)
            spark.createDataFrame([
                (1., 2., 10., "A"), (2., 1., 30., "A "), (3., 0., None, "B"),
                (4., 3., 20., None), (5., 0., 20., "   "), (6., 2., 30., "A"),
                (7., 0., None, "B"),
            ], "id DOUBLE, n DOUBLE, amount DOUBLE, region STRING").write.saveAsTable("work.source")
            event_schema = "obs_seq LONG, region STRING, customer DOUBLE, amount DOUBLE"
            spark.createDataFrame([
                (40, "B", 1., 4.), (70, "D", 1., 7.), (10, "A", None, None),
                (20, "A ", 1., 2.), (60, "B", 2., 5.), (30, "A", 1., 3.), (50, "B", 1., None),
            ], event_schema).write.saveAsTable("work.sorted_events")
            spark.createDataFrame([
                (1, None, None, None), (2, "  ", None, 2.), (3, "A", 1., 4.),
                (4, "A ", 1., 1.), (5, "B", 1., 10.), (6, "A", 1., None),
                (7, "A", 2., 3.), (8, "A ", 1., 2.), (9, None, None, 0.),
            ], event_schema).write.saveAsTable("work.runs")
            spark.createDataFrame([
                ("A", None, "NA"), ("A ", 1., "AA"), ("B", 0., "B0"), ("B", 1., "BB"),
                ("B", 2., "B2"), ("C", 1., "CC"),
            ], "region STRING, customer DOUBLE, segment STRING").write.saveAsTable("work.segment_info")
            for name, statements, columns, expected, ordered in bundles:
                for sql in statements:
                    result = spark.sql(sql)
                assert result.columns == columns, (name, result.columns, columns)
                actual = [tuple(round(v, 9) if isinstance(v, float) else v for v in row)
                          for row in result.collect()]
                if not ordered:
                    actual, expected = Counter(actual), Counter(expected)
                assert actual == expected, (name, actual, expected)
                print(f"[PASS] {name}", flush=True)
            check_output_manifest(spark)
        finally:
            spark.stop()
    print(f"\n{len(bundles)} Spark extension row cases passed")


if __name__ == "__main__":
    main()
