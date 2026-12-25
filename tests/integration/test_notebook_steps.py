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

"""Exercise the full compiler and notebook renderer with Python's standard library."""
import ast
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest


ROOT = Path(__file__).resolve().parents[2]
# Two DATA steps deliberately share a line. The summary is updated in place.
PROGRAM = """data reads;
  input device seq temperature;
  datalines;
8 1 22
8 2 23
8 2 27
9 1 29
;
run;
proc sort data=reads out=events nodupkey dupout=duplicates; by device seq; run;
data history(keep=device seq n) summary(keep=device n);
  set events;
  by device;
  if first.device then n=0;
  n+1;
  output history;
  if last.device then output summary;
run;
data summary; set summary; weight=n*1.15; run; data scaled; set summary; scaled=weight*0.30000000000000004; run;
proc rank data=summary out=ranks descending ties=dense; var weight; ranks place; run;
proc sql; create table combined as select a.device,b.place from summary a left join ranks b on a.device=b.device; quit;
"""


def generate(*flags, source=PROGRAM, output="ipynb"):
    with TemporaryDirectory() as folder:
        path = Path(folder, "temperatures.sas")
        path.write_text(source)
        command = ["lua", "cli/sas2pyspark", "-i", path, "-o", "-", "-t", "pyspark",
                   "--output-format", output, "--spark-lazy-work", *flags]
        result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=True)
        if output == "python":
            return result.stdout
        cells = json.loads(result.stdout)["cells"]
        for cell in cells:
            cell["source"] = "".join(cell["source"])
            if cell["cell_type"] == "code":
                compile(cell["source"], "generated", "exec")
        return cells


class TestNotebookSteps(unittest.TestCase):
    def test_revision_submission_is_explicit_and_separate_from_approval(self):
        source = PROGRAM + """data reports.changes; set summary; run;
data reports.changes; set reports.changes; adjusted=weight*2; run;
data reports.outlook; set summary; next=weight+1; run;"""
        direct = generate(source=source)
        self.assertIn("Review table writes", direct[0]["source"])
        self.assertEqual(sum("io.write(" in c["source"] for c in direct), 2)
        self.assertFalse(any("revision" in c["source"] for c in direct))
        for extra in ([], ["--spark-persist-reused"]):
            with self.subTest(extra=extra):
                cells = generate("--table-revision-generator", *extra, source=source)
                self.assertIn("separate approval", cells[0]["source"])
                self.assertIn("reports.changes", cells[0]["source"])
                self.assertNotIn("Rerunning write cells", cells[0]["source"])
                params, = [c["source"] for c in cells if c["metadata"].get("tags") == ["parameters"]]
                self.assertIn("reporting_period = None", params)
                self.assertIn("feature-test", params)
                self.assertNotIn("outputs =", params)
                code = [c["source"] for c in cells if c["cell_type"] == "code"]
                self.assertFalse(any("io.write(" in text or "approve_revision" in text for text in code))
                queued = [text for text in code if "io.stage(" in text]
                self.assertEqual(len(queued), 2)
                self.assertIn('io.stage(df_reports_changes, "reports.changes")', queued[0])
                self.assertIn('io.stage(df_reports_outlook, "reports.outlook")', queued[1])
                submit, = [c for c in cells if c["metadata"].get("sas_role") == "submit"]
                self.assertNotIn("sas_step_id", submit["metadata"])
                self.assertEqual(submit["source"], code[-2])
                self.assertIn("revision = io.submit()", code[-2])
                self.assertEqual("with _release_on_failure()" in code[-2], bool(extra))
                self.assertEqual("_sas_cache.close()" in code[-1], bool(extra))
                result = next(n for n in ast.parse(code[-1]).body if isinstance(n, ast.Assign))
                self.assertIsInstance(result.value, ast.Dict)
                self.assertIn("revision", code[-1])

    def test_inline_steps_keep_the_same_lineage_and_versions(self):
        for extra in ([], ["--standalone"]):
            with self.subTest(extra=extra):
                cells = generate(*extra)
                wrapped = generate("--spark-step-functions", *extra)
                def facts(book):
                    return [(c["source"], c["metadata"]["sas_step"]) for c in book
                            if "sas_step" in c["metadata"]]
                self.assertEqual(facts(cells), facts(wrapped))
                steps = [c for c in cells if "sas_step_id" in c["metadata"]]
                self.assertEqual(len(steps), 7)
                self.assertTrue(all(c["metadata"].get("sas_role") != "definition" for c in cells))
                self.assertIn("df_summary_v1.withColumn(", steps[3]["source"])
                self.assertNotIn("def build_", "".join(c["source"] for c in cells if c["cell_type"] == "code"))

    def test_step_facts_and_visible_definitions(self):
        for extra in ([], ["--standalone"]):
            with self.subTest(extra=extra):
                cells = generate("--spark-step-functions", *extra)
                steps = [c["metadata"]["sas_step"] for c in cells if "sas_step" in c["metadata"]]
                self.assertEqual(len(steps), 7)
                self.assertEqual(steps[0]["inline_rows"], 4)
                self.assertEqual(steps[1]["sort"], ["device ASC", "seq ASC"])
                self.assertEqual(steps[1]["duplicates"], "duplicates")
                self.assertTrue(steps[1]["first_in_order"])
                self.assertEqual(steps[2]["conditional_outputs"], [{"output": "summary", "flag": "LAST.device"}])
                self.assertEqual(steps[2]["by"], ["device"])
                self.assertEqual(steps[2]["frames"], ["df_history", "df_summary_v1"])
                self.assertEqual(steps[3]["line"], steps[4]["line"])
                self.assertNotEqual(steps[3]["id"], steps[4]["id"])
                self.assertEqual(steps[3]["frames"], ["df_summary"])
                self.assertEqual(steps[4]["frames"], ["df_scaled"])
                self.assertEqual(steps[5]["rank"], {"descending": True, "ties": "DENSE"})
                self.assertEqual(steps[6]["joins"], ["LEFT"])
                self.assertEqual(steps[6]["inputs"], ["summary", "ranks"])
                flow = next(c["source"] for c in cells if c["source"].startswith("## Data flow"))
                for i, cell in enumerate(cells):
                    if "sas_step" not in cell["metadata"]:
                        continue
                    step_id = cell["metadata"]["sas_step"]["id"]
                    self.assertIn(f"(#sas-step-{step_id})", flow)
                    self.assertIn(f'id="sas-step-{step_id}"', cell["source"])
                    definition, call = cells[i + 1:i + 3]
                    self.assertEqual(definition["metadata"]["sas_role"], "definition")
                    self.assertFalse(definition["metadata"].get("jupyter", {}).get("source_hidden"))
                    self.assertEqual(definition["metadata"]["sas_step_id"], step_id)
                    self.assertEqual(call["metadata"]["sas_step_id"], step_id)
                    fn = ast.parse(definition["source"]).body[0]
                    self.assertIsInstance(fn, ast.FunctionDef)
                    self.assertIn(fn.name + "(", call["source"])
                hidden = [c for c in cells if c["metadata"].get("jupyter", {}).get("source_hidden")]
                self.assertEqual(len(hidden), int(bool(extra)))
                self.assertFalse(any("def build_" in c["source"] for c in hidden))

    def test_inline_preserves_literals_and_does_not_treat_data_as_steps(self):
        cells = generate(source="""data first; s='# SAS line 3: PROC SORT [step 4]'; run;
data second; set first; x=1.15; y=0.30000000000000004; run;""")
        self.assertEqual(sum("sas_step" in c["metadata"] for c in cells), 2)
        code = "\n".join(c["source"] for c in cells if c["cell_type"] == "code")
        self.assertIn("# SAS line 3: PROC SORT [step 4]", code)
        self.assertNotIn("def build_", code)
        self.assertIn("F.lit(1.15)", code)
        self.assertIn("F.lit(0.30000000000000004)", code)

    def test_script_wrapping(self):
        result = generate("--spark-code-style", "clean", output="python")
        compile(result, "job.py", "exec")
        self.assertIn("df_summary = df_summary_v1.withColumn(", result)
        self.assertNotIn("def build_", result)
        self.assertNotIn("def update_", result)
        self.assertNotIn("[step ", result)
        self.assertIn("F.lit(0.30000000000000004)", result)


if __name__ == "__main__":
    unittest.main()
