"""Exercise real SAS7BDAT input, independent SQL connections and report exports."""

import json
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from decimal import Decimal
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import duckdb
import pandas as pd
import pyreadstat
from openpyxl import load_workbook

from sas_reconciler import reconcile
from sas_reconciler.__main__ import main
from sas_reconciler.inputs import connect
from sas_reconciler.mapping import resolve


class ReconciliationTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.source = self.folder / "file.sas7bdat"
        self.report = self.folder / "report.xlsx"
        self.database = self.folder / "audit.duckdb"
        self.target = duckdb.connect()
        self.addCleanup(self.target.close)
        self.target.execute("ATTACH ':memory:' AS lake")
        self.config = {
            "source": {"file": self.source, "keys": ["id"]},
            "target": {"catalog": "lake", "schema": "main", "table": "target", "keys": ["code"]},
            "output": {"report": self.report, "database": self.database},
            "comparison": {"batch_size": 2},
        }

    def run_check(self, **data):
        pyreadstat.write_sas7bdat(pd.DataFrame(data), self.source)
        return reconcile(self.config, connection=self.target)

    def test_combined_differences_and_null_keys(self):
        self.config["source"]["keys"].append("region")
        self.config["target"]["keys"].append("zone")
        self.config["numeric_columns"] = {"balance": "total+tax", "fee": "fee"}
        self.config["character_columns"] = {"Status": "customer:status", "flag": "flag_1"}
        self.config["comparison"].update(absolute_tolerance=0.01, character_batch_size=1)
        self.target.execute("""CREATE TABLE lake.main.target (
            code BIGINT, zone VARCHAR, "total+tax" DECIMAL(22,2), fee DOUBLE,
            "customer:status" VARCHAR, flag_1 VARCHAR)""")
        self.target.execute("""INSERT INTO lake.main.target VALUES
            (1,'a',0,1,'ACTIVE','Y'), (1,'a',0,2,'ACTIVE','N'),
            (2,'b',2,3,NULL,'N'), (3,'c',.52,4,'ok','Y'), (4,'d',NULL,5,'d','N'),
            (NULL,NULL,3,6,'a  ','N'), (6,'g',8,7,'g','Y')""")
        result = self.run_check(
            ID=[1.0, 1.0, 2.0, 3.0, 4.0, None, 5.0],
            Region=["a", "a", "b", "c", "d", "", "f"],
            Balance=[0.0, None, 2.0, 0.51, None, 3.0, 10.0],
            Fee=[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0],
            Status=["ACTIVE", "CLOSED", "   ", "ok", "d", "a", "f"],
            Flag=["Y", "Y", "N", "Y", "N", "N", "Y"],
        )
        self.assertEqual(result["Status"], "FAIL")
        self.assertEqual(result["SAS rows"], 7)
        self.assertEqual(result["Trino rows"], 7)
        self.assertEqual(result["Total row count"], "PASS")
        self.assertEqual(result["Key row-count mismatches"], 2)
        self.assertEqual(result["Numeric mismatches"], 5)
        self.assertEqual(result["Character mismatches"], 8)
        with duckdb.connect(str(self.database), read_only=True) as db:
            missing = db.execute(
                "SELECT k001,status FROM row_counts WHERE status <> 'PASS' ORDER BY k001"
            ).fetchall()
            self.assertEqual(missing, [(5, "MISSING TRINO"), (6, "MISSING SAS")])
            self.assertEqual(
                db.execute("""SELECT sas_valid,trino_valid,status FROM numeric_sums
                WHERE k001=1 AND column_id='N001'""").fetchone(),
                (1, 2, "FAIL"),
            )
            self.assertEqual(
                db.execute("""SELECT val,sas_frequency,trino_frequency FROM character_frequencies
                WHERE k001=1 AND column_id='C001' ORDER BY val""").fetchall(),
                [("ACTIVE", 1, 2), ("CLOSED", 1, 0)],
            )
            self.assertEqual(
                db.execute("""SELECT difference,status FROM numeric_sums
                WHERE k001=3 AND column_id='N001'""").fetchone(),
                (-0.01, "PASS"),
            )
            self.assertEqual(
                db.execute("SELECT count(*) FROM row_counts WHERE k001 IS NULL").fetchone(), (1,)
            )
        with closing(load_workbook(self.report, read_only=True)) as book:
            self.assertEqual(len(book.sheetnames), 6)
            self.assertEqual(book["Numeric Sums"]["A2"].value, 1)
            self.assertEqual(book["Numeric Sums"]["A1"].value, "K001 · ID")
            self.assertEqual(book["Numeric Sums"]["E2"].value, "total+tax")
            self.assertEqual(book["Character Frequencies"]["E2"].value, "customer:status")
            self.assertIn("customer:status", [row[3] for row in book["Column Mapping"].values])

    def test_large_integer_and_decimal_precision(self):
        base = 2**60
        self.target.execute("CREATE TABLE lake.main.target(code BIGINT, amount BIGINT, fee DECIMAL(22,2))")
        self.target.execute(
            "INSERT INTO lake.main.target VALUES (?, ?, ?)",
            [base, base + 1, Decimal("1152921504606846976.01")],
        )
        result = self.run_check(id=[float(base)], amount=[float(base)], fee=[float(base)])
        self.assertEqual(result["Key row-count mismatches"], 0)
        self.assertEqual(result["Numeric mismatches"], 2)
        with duckdb.connect(str(self.database)) as db:
            self.assertEqual(
                db.execute("SELECT difference FROM numeric_sums ORDER BY column_id").fetchall(),
                [(-1.0,), (-0.01,)],
            )

    def test_high_scale_decimals_and_opposite_signs(self):
        self.target.execute("CREATE TABLE lake.main.target(code DECIMAL(38,38), x DECIMAL(38,38))")
        self.target.execute("""INSERT INTO lake.main.target VALUES
            (0.9,0.9), (0.2,-0.75), (0.3,'0.99999999999999999999999999999999999999')""")
        result = self.run_check(id=[0.9, 0.2, 0.3], x=[0.9, 0.75, 1.0])
        self.assertEqual(result["Key row-count mismatches"], 0)
        self.assertEqual(result["Numeric mismatches"], 2)
        with duckdb.connect(str(self.database)) as db:
            self.assertEqual(
                db.execute("SELECT difference FROM numeric_sums ORDER BY k001").fetchall(),
                [(1.5,), (1e-38,), (0.0,)],
            )

    def test_report_cap_does_not_hide_mismatches(self):
        self.config["comparison"].update(max_report_rows=1, relative_tolerance=0.01)
        self.target.execute(
            "CREATE TABLE lake.main.target AS SELECT * FROM (VALUES ('A',101),('B',2),('C',1)) t(code,x)"
        )
        result = self.run_check(id=["A", "B", "C"], x=[100.0, 2.0, 3.0])
        self.assertEqual(result["Numeric mismatches"], 1)
        self.assertEqual(result["Details truncated"], "Yes")
        with closing(load_workbook(self.report, read_only=True)) as book:
            rows = list(book["Numeric Sums"].values)
            self.assertEqual(len(rows), 2)
            self.assertEqual((rows[1][0], rows[1][-1]), ("C", "FAIL"))
        with duckdb.connect(str(self.database)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM numeric_sums").fetchone(), (3,))

    def test_character_only_and_unequal_counts(self):
        self.target.execute("CREATE TABLE lake.main.target AS SELECT '001' code, 'A' status")
        result = self.run_check(id=["001", "001"], status=["A", "A"])
        self.assertEqual((result["Difference"], result["Status"]), (1, "FAIL"))
        self.assertEqual(result["Total row count"], "FAIL")
        self.assertEqual((result["Numeric comparisons"], result["Character mismatches"]), (0, 1))

    def test_changed_trino_row_count_between_queries(self):
        self.target.execute("CREATE TABLE lake.main.target AS SELECT '001' code, 'A' status")
        from sas_reconciler.inputs import fetch_groups

        def fetch_then_change(db, connection, table, *args):
            fetch_groups(db, connection, table, *args)
            if table == "trino_groups":
                connection.execute("INSERT INTO lake.main.target VALUES ('002', 'B')")

        with (
            patch("sas_reconciler.engine.fetch_groups", side_effect=fetch_then_change),
            self.assertRaisesRegex(ValueError, "stable snapshot"),
        ):
            self.run_check(id=["001"], status=["A"])
        self.assertFalse(self.report.exists())
        self.assertFalse(self.database.exists())

    def test_multi_column_frequency_and_missing_values(self):
        self.target.execute("CREATE TABLE lake.main.target(code VARCHAR, status VARCHAR, flag VARCHAR)")
        self.target.execute("""INSERT INTO lake.main.target VALUES
            ('a',NULL,'Y'), ('a',' X   ','Y'), ('a','X',NULL), ('a','  ',NULL)""")
        result = self.run_check(id=["a", "a", "a", "a"], status=["", " X", "X", ""], flag=["Y", "Y", "", ""])
        self.assertEqual(result["Status"], "PASS")
        self.assertEqual(result["Character comparisons"], 5)
        with duckdb.connect(str(self.database)) as db:
            self.assertEqual(
                db.execute("""SELECT column_id, sas_frequency FROM character_frequencies
                WHERE val IS NULL ORDER BY column_id""").fetchall(),
                [("C001", 2), ("C002", 2)],
            )

    def test_empty_tables(self):
        self.target.execute("CREATE TABLE lake.main.target(code DOUBLE, amount DOUBLE)")
        result = self.run_check(id=pd.Series(dtype=float), amount=pd.Series(dtype=float))
        self.assertEqual((result["Status"], result["SAS rows"], result["Trino rows"]), ("PASS", 0, 0))

    def test_no_partial_files_on_error_or_overwrite(self):
        self.target.execute("CREATE TABLE lake.main.target(code BIGINT, amount DOUBLE)")
        with self.assertRaisesRegex(duckdb.Error, "loses precision"):
            self.run_check(id=[1.25], amount=[1.0])
        self.assertFalse(self.database.exists())
        self.assertFalse(self.report.exists())
        self.report.write_bytes(b"original")
        with self.assertRaises(FileExistsError):
            reconcile(self.config, connection=self.target)
        self.assertEqual(self.report.read_bytes(), b"original")

    def test_cli_paths_and_exit_codes(self):
        pyreadstat.write_sas7bdat(pd.DataFrame({"ID": [1.0], "amount": [10.0]}), self.source)
        self.target.execute("CREATE TABLE lake.main.target AS SELECT 1 code, 10 amount")
        self.config["source"]["file"] = self.source.name
        self.config["output"] = {"report": self.report.name}
        path = self.folder / "config.json"
        path.write_text(json.dumps(self.config))
        with (
            patch("sas_reconciler.inputs.connect", side_effect=self.target.cursor),
            redirect_stderr(StringIO()),
            redirect_stdout(StringIO()),
        ):
            self.assertEqual(main(["--config", str(path)]), 0)
            self.assertTrue(self.report.exists())
            self.assertEqual(main(["--config", str(path)]), 2)
            self.report.unlink()
            self.target.execute("UPDATE lake.main.target SET amount=999")
            self.assertEqual(main(["--config", str(path)]), 1)
            self.assertTrue(self.report.exists())


class ConfigurationTest(unittest.TestCase):
    def test_invalid_mappings(self):
        source = {"id": "double", "x": "string"}
        target = [("number", "bigint"), ("value", "varchar")]
        for names in [[], ["number", "value"], ["missing"], ["value"], ["number"]]:
            with self.subTest(names=names), self.assertRaises(ValueError):
                resolve({"source": {"keys": ["id"]}, "target": {"keys": names}}, source, target)
        for mapping in [
            {"numeric_columns": {"x": "value"}},
            {"character_columns": {"x": "value", "X": "value"}},
            {"numeric_columns": {"id": "number"}},
        ]:
            with self.subTest(mapping=mapping), self.assertRaises(ValueError):
                resolve(
                    {"source": {"keys": ["id"]}, "target": {"keys": ["number"]}, **mapping}, source, target
                )

    def test_no_plaintext_credentials(self):
        env = {
            "TRINO_HOST": "trino.example",
            "TRINO_USER": "alice",
            "TRINO_PASSWORD": "test",
            "TRINO_HTTP_SCHEME": "http",
        }
        with patch.dict("os.environ", env, clear=True), self.assertRaisesRegex(ValueError, "HTTPS"):
            connect()


if __name__ == "__main__":
    unittest.main()
