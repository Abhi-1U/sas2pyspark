"""Regression tests for binding, preservation, and CLI safety."""
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from sas_versioner import rewrite

HERE = Path(__file__).resolve().parent
EXAMPLE = HERE / "example"


class VersionTests(unittest.TestCase):
    def test_example_matches_files_and_is_idempotent(self):
        out, report = rewrite((EXAMPLE / "original.sas").read_text())
        self.assertEqual(out, (EXAMPLE / "versioned.sas").read_text())
        self.assertEqual(report, json.loads((EXAMPLE / "versions.json").read_text()))
        self.assertEqual(rewrite(out)[0], out)

    def test_existing_external_work_table_is_the_first_input(self):
        out, report = rewrite(
            "data WORK.ORDERS;set work.orders;run;data report;set ORDERS;run;")
        self.assertEqual(out, "data WORK.ORDERS_step_1;set work.orders;run;"
                              "data report;set WORK.ORDERS_step_1;run;")
        self.assertEqual(report["latest"], {"WORK.ORDERS": "WORK.ORDERS_step_1"})

    def test_independent_chains_set_lists_and_options(self):
        sas = """data a;set lib.a;run;
data b; set a; run;
data a; set work.A(obs=100 where=(ref='x;y')) b(rename=(q=r)) end=last nobs=n;run;
data b; merge a(in=x) b(in=y) lib.b; by k; run;
data z;set b;run;"""
        out, report = rewrite(sas)
        self.assertEqual(out, """data WORK.A_step_1;set lib.a;run;
data WORK.B_step_1; set WORK.A_step_1; run;
data WORK.A_step_2; set work.A_step_1(obs=100 where=(ref='x;y')) WORK.B_step_1(rename=(q=r)) end=last nobs=n;run;
data WORK.B_step_2; merge WORK.A_step_2(in=x) WORK.B_step_1(in=y) lib.b; by k; run;
data z;set WORK.B_step_2;run;""")
        self.assertFalse(report["warnings"])

    def test_multiple_outputs_bind_together_and_output_names_follow_destinations(self):
        out, _ = rewrite("""data good bad; set lib.source; output; run;
data good(keep=id) bad; merge bad good; by id;
if id then output good; else output work.bad; output good bad; run;""")
        self.assertIn("data WORK.GOOD_step_2(keep=id) WORK.BAD_step_2; merge WORK.BAD_step_1 WORK.GOOD_step_1;", out)
        self.assertIn("if id then output WORK.GOOD_step_2; else output work.BAD_step_2;", out)
        self.assertIn("output WORK.GOOD_step_2 WORK.BAD_step_2;", out)

    def test_later_replacement_without_self_read_and_implicit_step_end(self):
        out, _ = rewrite("data a; set lib.old; data copy; set a; data a; set lib.new; data _null_; set a;")
        self.assertEqual(out, "data WORK.A_step_1; set lib.old; data copy; set WORK.A_step_1; "
                              "data WORK.A_step_2; set lib.new; data _null_; set WORK.A_step_2;")

    def test_select_when_output_and_read(self):
        out, report = rewrite("data a;set a;run;data a b;set a b;select(id);"
                              "when(1) output a;when(2) set a;otherwise output b;end;run;")
        self.assertIn("when(1) output WORK.A_step_2;when(2) set WORK.A_step_1;"
                      "otherwise output WORK.B_step_1;", out)
        self.assertFalse(report["warnings"])

    def test_permanent_chain_reads_original_then_follows_new_name(self):
        out, report = rewrite((EXAMPLE / "permanent.sas").read_text())
        self.assertEqual(out, (EXAMPLE / "permanent.versioned.sas").read_text())
        self.assertEqual(report, json.loads((EXAMPLE / "permanent.json").read_text()))
        self.assertEqual(report["latest"], {"A.ORDERS": "A.ORDERS_step_1"})
        self.assertFalse(report["warnings"])
        self.assertEqual(rewrite(out)[0], out)

    def test_work_only_preserves_legacy_warnings(self):
        sas = "data work.x; set lib.x; run; data archive.x; set archive.x;run;"
        out, report = rewrite(sas, work_only=True)
        self.assertEqual(out, sas)
        self.assertIn("permanent", report["warnings"][0])
        self.assertEqual(rewrite(sas, all_work=True, work_only=True)[0],
                         sas.replace("work.x", "work.X_step_1"))
        self.assertEqual(rewrite(sas, all_work=True)[1]["latest"],
                         {"WORK.X": "WORK.X_step_1", "ARCHIVE.X": "ARCHIVE.X_step_1"})

    def test_per_library_versions_and_collisions(self):
        sas = """data a.orders;set A.Orders;run;
data B.orders;set a.orders;run;
data orders;set B.orders;run;
data a.orders b.orders orders; merge A.orders(in=x) b.orders orders;by k;
if x then output A.Orders;else output b.orders orders;run;
data report;set a.orders B.orders work.orders B.orders_step_1;run;"""
        out, report = rewrite(sas)
        self.assertIn("data B.ORDERS_step_2;set a.ORDERS_step_1;", out)
        self.assertIn("merge A.ORDERS_step_1(in=x) b.ORDERS_step_2 WORK.ORDERS_step_1;", out)
        self.assertIn("output A.ORDERS_step_2;else output b.ORDERS_step_3 WORK.ORDERS_step_2;", out)
        self.assertIn("set a.ORDERS_step_2 B.ORDERS_step_3 work.ORDERS_step_2 B.orders_step_1;", out)
        self.assertEqual(report["latest"], {"A.ORDERS": "A.ORDERS_step_2",
                                            "B.ORDERS": "B.ORDERS_step_3",
                                            "WORK.ORDERS": "WORK.ORDERS_step_2"})
        self.assertFalse(report["warnings"])
        self.assertEqual(rewrite(out)[0], out)

    def test_permanent_replacements_without_self_read(self):
        sas = "data a.t;set src.a;run;data b.t;set a.t;run;data a.t;set src.b;run;data t;set a.t b.t;run;"
        out, report = rewrite(sas)
        self.assertEqual(out, "data a.T_step_1;set src.a;run;data b.t;set a.T_step_1;run;"
                              "data a.T_step_2;set src.b;run;data t;set a.T_step_2 b.t;run;")
        self.assertFalse(report["warnings"])

    def test_permanent_sort_and_sql(self):
        sas = """proc sort data=A.orders(keep=k);by k;run;
proc sql; create table a.ORDERS as select orders.k from A.orders;quit;
proc sort data=a.orders out=A.orders;by k;run;
proc export data=A.orders outfile="A.orders" dbms=csv;run;"""
        out, report = rewrite(sas)
        self.assertIn("data=A.orders(keep=k) OUT=A.ORDERS_step_1;", out)
        self.assertIn("create table a.ORDERS_step_2 as select orders.k from A.ORDERS_step_1 AS orders;", out)
        self.assertIn("data=a.ORDERS_step_2 out=A.ORDERS_step_3;", out)
        self.assertIn('data=A.ORDERS_step_3 outfile="A.orders"', out)
        self.assertFalse(report["warnings"])
        self.assertEqual(rewrite(out)[0], out)

    def test_libname_path_aliases_and_reassignment_require_review(self):
        src = """libname a '/orders/'; libname b "/orders"; libname A '/other';"""
        out, report = rewrite(src)
        self.assertEqual(out, src)
        self.assertIn("share a path", report["warnings"][0])
        self.assertIn("changes paths", report["warnings"][1])
        distinct = "libname a '/one';libname b '/two';data a.t;set a.t;run;data b.t;set a.t;run;"
        self.assertFalse(rewrite(distinct)[1]["warnings"])

    def test_nested_if_and_data_step_variable_names(self):
        sas = "data a; set a; if id then set a; output=1; set=2; merge=3; data=4; run;"
        out, _ = rewrite(sas)
        self.assertEqual(out, sas.replace("data a;", "data WORK.A_step_1;"))
        self.assertIn("then set WORK.A_step_1;", rewrite("data a;set a;run;data z;if id then set a;run;")[0])

    def test_only_member_tokens_change(self):
        untouched = """/* data a; set work.a; run; */
* set a; %* data a;
title "data a; ""set a;"" run;";
"""
        body = """data WORK /* test */ . a; set a;
note='it''s a; set work.a;'; amount=a * a;
run;
data report; set Work /* same */ . A; run;"""
        out, _ = rewrite(untouched + body)
        self.assertEqual(out, untouched + body.replace(". a;", ". A_step_1;").replace(". A;", ". A_step_1;"))

    def test_inline_rows_are_opaque(self):
        for header, end in (("datalines", ";"), ("cards4", ";;;;")):
            raw = f"{header};\ndata a; set a; run;\n'no closing quote\n{end}\n"
            out, report = rewrite("data a; input note $;\n" + raw + "run;\ndata a; set a; run;")
            self.assertIn(raw, out)
            self.assertEqual(report["latest"]["WORK.A"], "WORK.A_step_2")

    def test_sort_statistics_export_and_column_predicate(self):
        sas = """data orders; set lib.orders;run;
proc sort data=orders nodupkey; by id;run;
proc print data=orders; where out=orders; run;
proc summary data=orders; var amount; output out=orders sum=total; run;
proc export data=orders outfile='orders.csv' dbms=csv;run;"""
        out, report = rewrite(sas)
        self.assertIn("data=WORK.ORDERS_step_1 nodupkey OUT=WORK.ORDERS_step_2;", out)
        self.assertIn("proc print data=WORK.ORDERS_step_2; where out=orders;", out)
        self.assertIn("output out=WORK.ORDERS_step_3 sum=total;", out)
        self.assertIn("data=WORK.ORDERS_step_3 outfile='orders.csv'", out)
        self.assertEqual(report["latest"]["WORK.ORDERS"], "WORK.ORDERS_step_3")

    def test_explicit_sort_and_sql_aliases_and_nested_selects(self):
        sas = """proc sort data=work.a out=work.a;by k;run;
proc sql;
create table a as select a.k from a join lib.b b on a.k=b.k;
create table out as select t.k from a as t where t.k in (select k from work.a);
create table empty like a;
select x.k from a x, a y where x.k=y.k;
quit;"""
        out, report = rewrite(sas)
        self.assertIn("data=work.a out=work.A_step_1;", out)
        self.assertIn("create table WORK.A_step_2 as select a.k from WORK.A_step_1 AS a join lib.b b", out)
        self.assertIn("from WORK.A_step_2 as t where t.k in (select k from work.A_step_2)", out)
        self.assertIn("create table empty like WORK.A_step_2;", out)
        self.assertIn("from WORK.A_step_2 x, WORK.A_step_2 y", out)
        self.assertFalse(report["warnings"])

    def test_cancel_does_not_publish(self):
        sas = "data x;set x;run;data x;set x;run cancel;data copy;set x;run;"
        self.assertTrue(rewrite(sas)[0].endswith("data copy;set WORK.X_step_1;run;"))

    def test_collisions_and_long_names(self):
        long = "a" * 32
        sas = f"data x; set x;run;data t;set work.X_step_1;run;data {long};set {long};run;"
        out, report = rewrite(sas)
        self.assertIn("data WORK.X_step_2; set x;", out)
        self.assertIn("set work.X_step_1;", out)
        member = report["latest"]["WORK." + long.upper()].split(".")[1]
        self.assertLessEqual(len(member), 32)
        self.assertTrue(member.endswith("_step_1"))

    def test_dynamic_and_opaque_access_requires_review(self):
        for sas in ("data work.&tbl.;set &input.;run;", "data a;set a:;run;",
                    "libname user 'elsewhere';", "options nofmterr user=mydata;",
                    "data v / view=v;set a;run;",
                    "data x;set a1-a20;run;", "%macro m; data t;set t;run;%mend;",
                    "data a;declare hash h(dataset:'work.b');run;",
                    "proc sql;update work.a set id=1;quit;"):
            with self.subTest(sas=sas):
                out, report = rewrite(sas)
                self.assertEqual(out, sas)
                self.assertTrue(report["warnings"])

    def test_malformed_input_does_not_produce_partial_output(self):
        for sas in ("data a;set a;run", "data a;set a;/* unterminated", "title 'bad;",
                    "data a; set a(keep=id; run;", "data a;datalines;\nmissing terminator"):
            with self.subTest(sas=sas), self.assertRaises(ValueError):
                rewrite(sas)


class CliTests(unittest.TestCase):
    def test_permanent_outputs_strict_and_work_only(self):
        with TemporaryDirectory() as directory:
            dst = Path(directory) / "rewritten.sas"
            cmd = [sys.executable, HERE / "sas_versioner.py", EXAMPLE / "permanent.sas", dst, "--strict"]
            legacy = subprocess.run([*cmd, "--work-only"], capture_output=True, text=True)
            self.assertIn("permanent output A.ORDERS left unchanged", legacy.stderr)
            self.assertFalse(dst.exists())
            result = subprocess.run(cmd, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("A.ORDERS -> A.ORDERS_step_1", result.stdout)
            self.assertEqual(dst.read_text(), (EXAMPLE / "permanent.versioned.sas").read_text())

    def test_safe_default_and_review_gate(self):
        with TemporaryDirectory() as directory:
            src = Path(directory) / "input.sas"
            output = src.with_suffix(".versioned.sas")
            mapping = src.with_suffix(".json")
            original = b"\xef\xbb\xbfdata a;set a;run;\r\n%include 'next.sas';\r\n"
            src.write_bytes(original)

            def call(*args):
                return subprocess.run([sys.executable, HERE / "sas_versioner.py", src, *args],
                                      capture_output=True, text=True)

            self.assertNotEqual(call("--strict").returncode, 0)
            self.assertFalse(output.exists())
            result = call("--map", mapping)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("REVIEW", result.stderr)
            self.assertEqual(output.read_bytes(), original.replace(b"data a;", b"data WORK.A_step_1;"))
            self.assertEqual(json.loads(mapping.read_text())["latest"], {"WORK.A": "WORK.A_step_1"})
            self.assertNotEqual(call().returncode, 0)
            self.assertNotEqual(call(src, "--force").returncode, 0)
            self.assertNotEqual(call("--map", src, "--force").returncode, 0)
            self.assertEqual(src.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
