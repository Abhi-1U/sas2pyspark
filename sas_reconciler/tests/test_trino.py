"""Offline integration check using the Trino DB-API and a paged HTTP fixture."""

import json
import unittest
from contextlib import closing
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyreadstat
import requests
from openpyxl import load_workbook
from trino.dbapi import connect


class TrinoFixture(requests.Session):
    """Run the shared SQL subset in a separate engine, never on a network."""

    endpoint = "https://fixture.invalid/v1/statement"

    def __init__(self, database):
        super().__init__()
        self.database = database
        self.statements = []
        self.pages = 0

    def send(self, request, **kwargs):
        if request.method == "POST":
            sql = request.body.decode()
            self.statements.append(sql)
            self.database.execute(sql)
            self.columns = []
            for name, kind, *_ in self.database.description:
                typ = str(kind).lower()
                args = [{"kind": "LONG", "value": 2147483647}] if typ == "varchar" else []
                self.columns.append(
                    {"name": name, "type": typ, "typeSignature": {"rawType": typ, "arguments": args}}
                )
            self.rows = self.database.fetchall()
        elif request.method == "GET" and request.url == self.next_uri:
            self.pages += 1
        else:
            raise AssertionError(f"Unexpected {request.method} {request.url}")
        # Each response contains just one row, so batches cross page boundaries.
        payload = {
            "id": str(len(self.statements)),
            "infoUri": self.endpoint,
            "stats": {},
            "columns": self.columns,
            "data": self.rows[:1],
        }
        self.rows = self.rows[1:]
        if self.rows:
            self.next_uri = f"{self.endpoint}/{payload['id']}/{len(self.rows)}"
            payload["nextUri"] = self.next_uri
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(payload).encode()
        return response


class TrinoIntegrationTest(unittest.TestCase):
    @unittest.skipUnless(find_spec("pandas"), "writing an XPORT fixture requires pandas")
    def test_quoted_aggregates_and_paged_responses(self):
        import pandas as pd

        from sas_reconciler import reconcile

        with TemporaryDirectory() as directory, duckdb.connect() as db:
            xpt = Path(directory) / "orders.xpt"
            report = Path(directory) / "result.xlsx"
            source = pd.DataFrame(
                {
                    "ID": [10.0, 10.0, 20.0, 30.0, 40.0],
                    "AMOUNT": [2.0, 3.0, 4.0, 5.0, 6.0],
                    "STATUS": ["Y", "N", "N", "Y", "Y"],
                }
            )
            pyreadstat.write_xport(source, str(xpt))
            db.execute("ATTACH ':memory:' AS lake")
            db.execute('''CREATE TABLE lake.main.target (
                "customer ""id""" DOUBLE, "total:amt" DOUBLE, "state+name" VARCHAR
            )''')
            db.execute("""INSERT INTO lake.main.target VALUES
                (40,6,'Y'), (30,5,'Y'), (10,3,'N'), (20,4,'N'), (10,2,'Y')""")
            config = {
                "source": {"file": str(xpt), "keys": ["ID"]},
                "target": {"catalog": "lake", "schema": "main", "table": "target", "keys": ['customer "id"']},
                "numeric_columns": {"AMOUNT": "total:amt"},
                "character_columns": {"STATUS": "state+name"},
                "comparison": {"batch_size": 2},
                "output": {"report": str(report)},
            }
            fixture = TrinoFixture(db)
            with closing(
                connect(
                    host="fixture.invalid",
                    user="tester",
                    http_scheme="https",
                    http_session=fixture,
                    max_attempts=1,
                )
            ) as trino:
                result = reconcile(config, connection=trino)
            self.assertEqual(result["Status"], "PASS")
            self.assertEqual((result["SAS rows"], result["Trino rows"]), (5, 5))
            self.assertGreater(fixture.pages, 3)
            sql = "\n".join(fixture.statements)
            self.assertIn('"customer ""id"""', sql)
            self.assertIn('"total:amt"', sql)
            self.assertIn('"state+name"', sql)
            self.assertIn("SUM(", sql.upper())
            self.assertIn("GROUP BY", sql.upper())
            with closing(load_workbook(report, read_only=True)) as book:
                self.assertIn("Character Frequencies", book.sheetnames)
                self.assertIn("Numeric Sums", book.sheetnames)


if __name__ == "__main__":
    unittest.main()
