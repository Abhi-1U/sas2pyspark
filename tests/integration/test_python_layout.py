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

"""Run with python3 -B tests/integration/test_python_layout.py, no Spark required."""

import ast
from io import StringIO
from pathlib import Path
import subprocess
import sys
import tokenize
import unittest

CLI = Path(__file__).resolve().parents[2] / "cli"
sys.path.insert(0, str(CLI))
from python_layout import format_python


def content(source):
    """Include comments and exact string spellings, which the AST omits."""
    return [(tok.type, tok.string) for tok in tokenize.generate_tokens(StringIO(source).readline)
            if tok.type != tokenize.NL]


class PythonLayoutTest(unittest.TestCase):
    def formatted(self, source):
        result = format_python(source)
        self.assertEqual(ast.dump(ast.parse(result)), ast.dump(ast.parse(source)))
        self.assertEqual(content(result), content(source))
        self.assertEqual(format_python(result), result)
        compile(result, "generated.py", "exec")
        self.assertNotEqual(result, source)
        return result

    def test_nested_window_and_conditions(self):
        source = (
            'def build_history(events):\n'
            '    # SAS line 19: DATA step -> work.history\n'
            '    return events.withColumn(\n'
            '        "state",\n'
            '        F.coalesce(F.last(F.when(((F.col("first") == 1) | '
            'SAS.text_eq(F.col("status"), "ALERT")), F.struct(F.col("reading").alias("value"))), '
            'ignorenulls=True).over(Window.partitionBy(F.col("sensor")).orderBy(F.col("time"), '
            'F.col("sequence")).rowsBetween(Window.unboundedPreceding, Window.currentRow)), '
            'F.struct(F.lit(None).cast("double").alias("value")))["value"],\n'
            '    )\n'
        )
        result = self.formatted(source)
        self.assertIn('        F.coalesce(\n            F.last(', result)
        self.assertIn('            .over(\n', result)
        self.assertLessEqual(max(map(len, result.splitlines())), 100)

    def test_method_calls_dictionaries_and_lists(self):
        fields = [f'"field_{n}": F.rtrim(F.coalesce(F.col("field_{n}"), F.lit("")))' for n in range(24)]
        order = [f'F.col("field_{n}").asc_nulls_first()' for n in range(18)]
        source = ('rows = rows.withColumns({' + ', '.join(fields) + '})\n'
                  'numbered = SAS.with_row_counter(rows, "id", [' + ', '.join(order) + '], strategy="auto")')
        result = self.formatted(source)
        self.assertLessEqual(max(map(len, result.splitlines())), 100)
        self.assertIn('    {\n        "field_0":', result)
        self.assertIn('    [\n        F.col("field_0")', result)

    def test_lambda_parameters_and_multiline_struct(self):
        source = (
            'def summarize(' + ', '.join(f'source_{i}' for i in range(15)) + '):\n'
            '    return F.transform(F.array(current), lambda row, i: row.withField("snapshots", '
            'F.concat(row["snapshots"], F.array(F.struct(\n'
            '        i.alias("site"),\n'
            '        row["balance"].alias("amount"),\n'
            '    )))))[0]\n'
        )
        result = self.formatted(source)
        self.assertIn('lambda row, i:', result)
        self.assertIn('def summarize(\n', result)
        self.assertLessEqual(max(map(len, result.splitlines())), 100)

    def test_protected_text_and_script_entry_point(self):
        source = (
            '# MIT License\n# SAS line 8: PROC SQL\n'
            'query = spark.sql("""SELECT "\\t", (col), "שלום"\n'
            '    # SAS line 999: not a label\n'
            '    FROM orders WHERE ' + ' OR '.join(f"id={i}" for i in range(28)) + '\n""")\n'
            '# WARNING ORDER-001 ' + 'header ' * 18 + '\n'
            'x = F.lit("   \\t' + 'ü' * 104 + '  ")  # trailing comment\n'
            'x = F.lit("a, b.()") + ' + '\\' + '\n    F.lit(' + repr('x' * 110) + ')\n'
            'raise RuntimeError("Layout must never execute the job")\n'
        )
        self.assertEqual(format_python(source), source)
        source += 'df = df.select(' + ', '.join(f'F.col("c{i}")' for i in range(20)) + ')\n'
        result = self.formatted(source)
        job = subprocess.run(
            [sys.executable, "-B", "-E", "-S", "-X", "utf8", "--", str(CLI / "python_layout.py")],
            input=source, capture_output=True, check=True, encoding="utf-8",
        )
        self.assertEqual(job.stdout, result)
        self.assertEqual(job.stderr, "")

    def test_short_lines_and_already_formatted_input(self):
        source = 'x = F.lit("one")\ny = [\n    "two",\n    "three",\n]\n'
        self.assertEqual(format_python(source), source)
        # Also exercise a full PySpark module with a wide withColumns dictionary.
        source = (CLI.parent / "examples/native_inputs/joins.py").read_text(encoding="utf-8")
        result = format_python(source)
        self.assertEqual(content(source), content(result))
        self.assertEqual(format_python(result), result)
        self.assertLessEqual(max(map(len, result.splitlines())), 100)


if __name__ == "__main__":
    unittest.main()
