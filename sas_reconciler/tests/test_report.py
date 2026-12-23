"""Read back the streamed workbook to verify values and Excel-safe rendering."""

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from openpyxl import load_workbook

from sas_reconciler import report


class ReportTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name, "report.xlsx")

    def generate(self, summary, sheets):
        report.write_report(self.path, summary, iter(sheets))
        book = load_workbook(self.path)
        self.addCleanup(book.close)
        return book

    def test_summary_and_filterable_details(self):
        summary = {"Status": "FAIL", "SAS rows": 3, "Trino rows": 2, "Difference": 1}
        counts = [("a", 2, 2, "PASS"), ("b", 1, 0, "FAIL")]
        headers = ["K001", "SAS rows", "Trino rows", "Status"]
        book = self.generate(
            summary,
            [
                ("Row Counts", headers, iter(counts)),
                ("Numeric Sums", ["K001", "Difference"], iter(())),
            ],
        )
        self.assertEqual(book.sheetnames, ["Summary", "Row Counts", "Numeric Sums"])
        self.assertEqual(dict(list(book["Summary"].values)[1:]), summary)
        counts_sheet = book["Row Counts"]
        self.assertEqual(list(counts_sheet.values), [tuple(headers), *counts])
        self.assertEqual(counts_sheet.freeze_panes, "B2")
        self.assertEqual(counts_sheet.auto_filter.ref, "A1:D3")
        self.assertNotEqual(counts_sheet["D2"].fill.fgColor, counts_sheet["D3"].fill.fgColor)
        self.assertEqual(book["Numeric Sums"].auto_filter.ref, "A1:B1")

    def test_untrusted_strings_remain_literal_and_xml_safe(self):
        headers = ["=2+2", "Balance+Interest", "Region:Code", "Customer ID", "a_b"]
        row = ("=1+1", "#N/A", "A\x00B", "áβ", "x" * 34000)
        book = self.generate(
            {"Status": "PASS", "SAS file": "=foo"}, [("Character Frequencies", headers, [row])]
        )
        sheet = book["Character Frequencies"]
        self.assertEqual(next(iter(sheet.values)), tuple(headers))
        self.assertEqual(book["Summary"]["B3"].data_type, "s")
        for cell in [sheet["A1"], sheet["A2"], sheet["B2"]]:
            self.assertEqual(cell.data_type, "s")
        self.assertEqual(sheet["A2"].value, "=1+1")
        self.assertEqual(sheet["C2"].value, r"A\x00B")
        self.assertEqual(sheet["D2"].value, "áβ")
        self.assertEqual(len(sheet["E2"].value), 32767)
        self.assertTrue(sheet["E2"].value.endswith("[truncated]"))

    def test_preserves_large_ids_and_precise_sums(self):
        number = Decimal("123456789012345678.9000")
        book = self.generate(
            {"Status": "PASS"},
            [
                (
                    "Numeric Sums",
                    ["K001", "K002", "SAS sum", "Trino sum", "Difference"],
                    [(2**63 - 1, "0003", Decimal("10.25"), number, None), (float(2**60), "0004", 1, 1, 0)],
                ),
            ],
        )
        cells = book["Numeric Sums"][2]
        self.assertEqual([c.value for c in cells], [str(2**63 - 1), "0003", 10.25, str(number), None])
        self.assertEqual([c.data_type for c in cells[:4]], ["s", "s", "n", "s"])
        self.assertEqual(book["Numeric Sums"]["A3"].value, str(2**60))

    def test_invalid_sizes_fail_before_saving(self):
        with patch.object(report, "_MAX_ROWS", 3):
            for headers, rows, message in [
                (["K001"], [(1,), (2,), (3,)], "row limit"),
                (["K001"], [()], "headers"),
                (["K001"] * 16385, [], "columns"),
            ]:
                with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                    report.write_report(self.path, {"Status": "FAIL"}, [("Row Counts", headers, rows)])
                self.assertFalse(self.path.exists())


if __name__ == "__main__":
    unittest.main()
