"""Run with python -m unittest discover -s sas2parquet."""

import os
import tempfile
import unittest
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyreadstat

from sas2parquet import convert, write_dataframe


SAMPLE = Path(__file__).with_name("orders.csv")


class ConversionTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.output = self.root / "orders"

    def parts(self):
        self.assertTrue((self.output / "_SUCCESS").is_file())
        files = sorted(self.output.glob("*.parquet"))
        self.assertTrue(files)
        tables = [pq.read_table(path) for path in files]
        self.assertTrue(all(t.schema == tables[0].schema for t in tables))
        return tables

    def test_csv_and_dataframe(self):
        frame = pd.read_csv(SAMPLE, dtype={"postal_code": "string"})
        self.assertEqual(write_dataframe(frame, self.output, chunk_size=3), (7, 3))
        parts = self.parts()
        self.assertEqual([len(t) for t in parts], [3, 3, 1])
        result = pa.concat_tables(parts)
        self.assertEqual(result["postal_code"][0].as_py(), "00123")
        self.assertEqual(result["amount"].null_count, 1)
        self.assertEqual(result["order_id"].type, pa.float64())
        self.assertEqual(result["customer"][5].as_py(), "Zoë")
        other = self.root / "csv"
        self.assertEqual(convert(SAMPLE, other, chunk_size=2, compression="zstd"), (7, 4))
        self.assertTrue(pq.read_table(other).equals(result))

    def test_late_text_and_nulls(self):
        path = self.root / "mixed.csv"
        path.write_text("id,x,y,z\n123,1,,\n456,2,,\n789,NA,5,\n", encoding="utf-8")
        convert(path, self.output, chunk_size=1, string_columns=["id"])
        table = pa.concat_tables(self.parts())
        self.assertEqual(table["id"].to_pylist(), ["123", "456", "789"])
        self.assertEqual(table["x"].to_pylist(), ["1", "2", "NA"])
        self.assertEqual(table["y"].to_pylist(), [None, None, 5.0])
        self.assertEqual(table["y"].type, pa.float64())
        self.assertEqual(table["z"].type, pa.string())

    def test_empty_frame(self):
        frame = pd.DataFrame({"price": pd.Series(dtype="float64")})
        self.assertEqual(write_dataframe(frame, self.output), (0, 1))
        self.assertEqual(self.parts()[0].schema, pa.schema([("price", pa.float64())]))

    def test_reject_bad_inputs_and_existing_output(self):
        for size in (0, -1, 1.5):
            with self.assertRaises(ValueError):
                convert(SAMPLE, self.output, chunk_size=size)
        with self.assertRaises(ValueError):
            convert(SAMPLE, self.output, string_columns=["typo"])
        for line in ("id,ID", "id,bad name", "id,id"):
            path = self.root / "bad.csv"
            path.write_text(line + "\n1,2\n")
            with self.assertRaises(ValueError):
                convert(path, self.output)
        self.assertFalse(self.output.exists())
        convert(SAMPLE, self.output)
        with self.assertRaises(FileExistsError):
            convert(SAMPLE, self.output)
        self.assertEqual(len(self.parts()[0]), 7)

    @unittest.skipUnless(os.getenv("SAS_TEST_FILE"), "Set SAS_TEST_FILE to a small .sas7bdat fixture")
    def test_sas7bdat_round_trip(self):
        path = os.environ["SAS_TEST_FILE"]
        expected, _ = pyreadstat.read_sas7bdat(path, disable_datetime_conversion=True)
        rows, count = convert(path, self.output, chunk_size=3)
        self.assertEqual(rows, len(expected))
        self.assertEqual(count, max(1, (rows + 2) // 3))
        parts = self.parts()
        self.assertTrue(all(len(t) == 3 for t in parts[:-1]))
        pd.testing.assert_frame_equal(pa.concat_tables(parts).to_pandas(), expected)


if __name__ == "__main__":
    unittest.main()
