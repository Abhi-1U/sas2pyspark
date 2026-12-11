"""Run with Python and SQLGlot installed. Spark is optional for these tests."""

import ast
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "cli"))
from sqlglot import Dialect
from sqlglot_postprocess import postprocess, token_spans, token_spellings


class SqlglotPostprocessTest(unittest.TestCase):
    def test_collapses_pass_through_projections_and_preserves_output_casts(self):
        raw = (
            "CREATE TABLE `out` USING PARQUET AS SELECT CAST(`outer`.`y` AS DOUBLE) AS `Value` "
            "FROM (SELECT `inner`.`x` AS `y` FROM (SELECT `x` FROM `src`) AS `inner`) AS `outer`;"
        )
        sql, note = postprocess(raw, "spark")
        self.assertIsNone(note)
        self.assertNotIn("FROM (", sql)
        self.assertIn("CAST(`x` AS DOUBLE) AS `Value`", sql)
        self.assertTrue(sql.endswith(";"))

    def test_respects_dialect_and_keeps_complex_sql_when_tokens_change(self):
        for dialect, quote, alias_keyword in (
            ("spark", "`", "AS "), ("postgres", '"', "AS "), ("snowflake", '"', "AS "),
            ("oracle", '"', ""), ("tsql", "[", "AS "),
        ):
            end = "]" if quote == "[" else quote
            col, src, alias = [quote + name + end for name in ("x", "src", "source")]
            raw = f"SELECT {col} FROM (SELECT {col} FROM {src}) {alias_keyword}{alias}"
            with self.subTest(dialect=dialect):
                sql, note = postprocess(raw, dialect)
                if note:
                    tokenize = Dialect.get_or_raise(dialect).tokenize
                    self.assertEqual(token_spellings(raw, token_spans(tokenize(raw))),
                                     token_spellings(sql, token_spans(tokenize(sql))))
                else:
                    self.assertIn(f"FROM {src}", sql)
                    self.assertNotIn("FROM (", sql)

        raw = "SELECT CASE WHEN id <=> other THEN 1D ELSE 2D END AS flag, '`a`' AS a FROM t;"
        sql, note = postprocess(raw, "spark")
        self.assertNotEqual(raw, sql)
        self.assertIn("Applied layout only", note)
        tokenize = Dialect.get_or_raise("spark").tokenize
        self.assertEqual(token_spellings(raw, token_spans(tokenize(raw))),
                         token_spellings(sql, token_spans(tokenize(sql))))
        self.assertEqual(raw, postprocess(raw, "spark", preserve_layout=True)[0])
        comment = "SELECT /*+ BROADCAST(t) */ x FROM t;"
        self.assertEqual(comment, postprocess(comment, "spark")[0])

    def test_joins_ordered_windows_and_nested_calculations_are_not_merged(self):
        for raw in (
            "SELECT a FROM (SELECT DISTINCT a FROM t) AS q",
            "SELECT a FROM (SELECT a FROM t ORDER BY a LIMIT 1) AS q",
            "SELECT a FROM (SELECT ROW_NUMBER() OVER (ORDER BY x) AS a FROM t) AS q",
            "SELECT a FROM (SELECT CAST(x AS DOUBLE) AS a FROM t) AS q",
            "SELECT a FROM (SELECT t.a FROM t LEFT JOIN u ON t.a = u.a) AS q",
        ):
            with self.subTest(raw=raw):
                self.assertIn("FROM (", postprocess(raw, "spark")[0])

    def test_merges_spark_output_casts_without_reserializing_the_join(self):
        opaque = """(
  SELECT l.x AS input_x, COALESCE(r.rate, 0D) AS rate
  FROM l LEFT JOIN r ON l.id <=> r.id
)"""
        raw = f"""CREATE TABLE result USING PARQUET AS
SELECT CAST(`__sas_output`.x AS DOUBLE) AS x, CAST(`__sas_output`.rate AS DOUBLE) AS rate
FROM (
  SELECT input_x AS x, rate FROM {opaque} AS calculated_values ORDER BY x DESC
) AS `__sas_output`;"""
        sql, note = postprocess(raw, "spark", preserve_layout=True)
        self.assertIsNone(note)
        self.assertNotIn("__sas_output", sql)
        self.assertIn(opaque, sql)
        self.assertIn("ORDER BY\n  calculated_values.input_x DESC", sql)

        complex_order = raw.replace("ORDER BY x DESC", "ORDER BY x + 1D DESC")
        self.assertEqual(complex_order, postprocess(complex_order, "spark", preserve_layout=True)[0])

    def test_cli_writes_legacy_sql_and_optimizes_sql_in_pyspark(self):
        with TemporaryDirectory() as directory:
            path = Path(directory)
            program = path / "source.sas"
            schema = path / "schema.csv"
            program.write_text("data dest; set src; copy=a; run; proc sql; select a from src; quit;")
            schema.write_text("libname,memname,name,type,length,varnum\nWORK,SRC,a,numeric,8,1\n")
            cli = ["lua", "cli/sas2sql", "--input", str(program), "--schema", str(schema)]
            legacy = subprocess.check_output([*cli, "--target", "spark", "--output", "-"], cwd=ROOT)
            subprocess.run([
                *cli, "--target", "spark", "--sql-optimizer", "sqlglot", "--output", str(path / "result.sql"),
            ], cwd=ROOT, check=True)
            self.assertEqual(legacy, (path / "result.raw.sql").read_bytes())
            self.assertNotIn("FROM (", (path / "result.sql").read_text())

            other_raw = path / "original.sql"
            python = subprocess.check_output([
                *cli, "--target", "pyspark", "--spark-profile", "generic", "--sql-optimizer", "sqlglot",
                "--output", "-", "--raw-sql-output", str(other_raw),
            ], cwd=ROOT, text=True)
            tree = ast.parse(python)
            self.assertIn("df.withColumn(", python)
            queries = [node.args[0].value for node in ast.walk(tree) if isinstance(node, ast.Call)
                       and isinstance(node.func, ast.Attribute) and node.func.attr == "sql"]
            self.assertEqual(["SELECT\n  `a`\nFROM `src`;"], queries)
            self.assertIn('FROM (', other_raw.read_text())

            (path / "nested").mkdir()
            collision = subprocess.run([
                *cli, "--target", "spark", "--sql-optimizer", "sqlglot",
                "--output", str(path / "overlapping.sql"), "--raw-sql-output",
                str(path / "nested" / ".." / "overlapping.sql"),
            ], cwd=ROOT, text=True, capture_output=True)
            self.assertEqual(1, collision.returncode)
            self.assertIn("must point to different files", collision.stderr)
            self.assertFalse((path / "overlapping.sql").exists())


if __name__ == "__main__":
    unittest.main()
