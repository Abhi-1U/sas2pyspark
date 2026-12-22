"""Smoke-test the standalone versioner with the adjacent Lua compiler."""
import ast
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest


HERE = Path(__file__).resolve().parent
EXAMPLE = HERE / "example"
COMPILER = HERE.parent / "cli" / "sas2pyspark"
MODES = (("strict", []), ("idiomatic", []), ("idiomatic", ["--spark-lazy-work"]))


@unittest.skipUnless(COMPILER.is_file() and shutil.which("lua"), "Requires the adjacent compiler and Lua")
class CompilerIntegrationTest(unittest.TestCase):
    def run_command(self, *args):
        result = subprocess.run(args, cwd=HERE.parent, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr or result.stdout)

    def test_permanent_chain_read_and_write_targets(self):
        with tempfile.TemporaryDirectory() as tmp:
            rewritten, job = Path(tmp) / "chain.sas", Path(tmp) / "chain.py"
            self.run_command(sys.executable, HERE / "sas_versioner.py", EXAMPLE / "permanent.sas",
                             rewritten, "--strict")
            for mode, options in MODES:
                with self.subTest(mode=mode, options=options):
                    self.run_command("lua", COMPILER, "--target", "pyspark", "--spark-profile", "minio-delta",
                                     "--input", rewritten, "--schema", EXAMPLE / "permanent_inputs.csv",
                                     "--spark-fidelity", mode, *options, "--output", job)
                    tree = ast.parse(job.read_text(encoding="utf-8"))
                    calls = sorted((n for n in ast.walk(tree) if isinstance(n, ast.Call)
                                    and isinstance(n.func, ast.Attribute)), key=lambda n: n.lineno)
                    reads = [n.args[0].value.lower().replace("`", "") for n in calls
                             if n.func.attr in ("table", "read")]
                    writes = [n.args[1].value.lower() for n in calls if n.func.attr == "write"]
                    intermediates = ["a.orders_step_1", "b.orders"]
                    lazy = "--spark-lazy-work" in options
                    self.assertEqual(reads, ["a.orders"] if lazy else ["a.orders", *intermediates])
                    self.assertEqual(writes, intermediates if lazy else [*intermediates, "work.orders"])

    def test_three_step_order_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            rewritten = Path(tmp) / "versioned.sas"
            self.run_command(sys.executable, HERE / "sas_versioner.py", EXAMPLE / "original.sas", rewritten)
            sas = rewritten.read_text(encoding="utf-8").lower()
            statements = re.findall(r"^\s*((?:data|set|merge)\s+[^;]+);", sas, re.M)
            self.assertEqual([" ".join(s.split()) for s in statements], [
                "data work.orders_step_1", "set lib.orders",
                "data work.orders_step_2", "set work.orders_step_1",
                "data work.orders_step_3", "merge work.orders_step_2 lib.payments",
            ])
            compile_job = ["lua", COMPILER, "--target", "pyspark", "--spark-profile", "minio-delta",
                           "--input", rewritten, "--schema", EXAMPLE / "inputs.csv"]
            missing_order = subprocess.run(
                [*compile_job, "--spark-fidelity", "strict", "--output", Path(tmp) / "unordered.py"],
                cwd=HERE.parent, text=True, capture_output=True)
            self.assertNotEqual(missing_order.returncode, 0)
            self.assertIn("SEM-BY-SORT", missing_order.stderr)

            for mode, options in MODES:
                with self.subTest(mode=mode, options=options):
                    job = Path(tmp) / (mode + ".py")
                    self.run_command(*compile_job, "--spark-fidelity", mode, *options, "--output", job,
                                     "--observation-order", EXAMPLE / "order.csv")
                    tree = ast.parse(job.read_text(encoding="utf-8"), filename=str(job))
                    literals = "\n".join(n.value for n in ast.walk(tree)
                                         if isinstance(n, ast.Constant) and isinstance(n.value, str))
                    names = literals.lower().replace("`", "")
                    for table in ("lib.orders", "lib.payments", "orders_step_1", "orders_step_2", "orders_step_3"):
                        self.assertIn(table, names)
                    if "--spark-lazy-work" in options:
                        reads = [n.args[0].value for n in ast.walk(tree) if isinstance(n, ast.Call)
                                 and isinstance(n.func, ast.Attribute) and n.func.attr == "read"]
                        self.assertCountEqual(reads, ["lib.orders", "lib.payments"])


if __name__ == "__main__":
    unittest.main()
