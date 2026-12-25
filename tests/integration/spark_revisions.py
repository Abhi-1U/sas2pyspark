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

"""Run locally with spark-submit and the Delta 3.2.0 Spark and storage JARs."""

from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from urllib.parse import urlparse

from pyspark import SparkContext
from pyspark.sql import SparkSession

from sas_runtime.revisions import RevisionJob, approve_revision, resolve_revision, revision_history
from sas_runtime.session import SasSession


ROOT = Path(__file__).resolve().parents[2]
SOURCE = """libname warehouse '/warehouse';
data raw;
input meter value;
datalines;
8 23
9 24
;
run;
data warehouse.readings; set raw; run;
data warehouse.readings; set warehouse.readings; scaled=value*2; run;
data warehouse.alerts; set raw; if value>30; run;
"""


def compile_meter_job(folder):
    source = Path(folder, "Meter Readings.sas")
    source.write_text(SOURCE)
    result = subprocess.run([
        "lua", "cli/sas2pyspark", "-i", source, "-o", "-", "-t", "pyspark",
        "--table-revision-generator", "--spark-code-style", "clean",
        "--spark-schema", "warehouse", "--spark-native-inputs",
    ], cwd=ROOT, check=True, capture_output=True, text=True)
    scope = {"__name__": "meter_test"}
    exec(compile(result.stdout, "meters.py", "exec"), scope)
    return scope["run"]


def verify(spark, folder):
    check = TestCase()
    pipeline = "meter_readings"
    options = dict(pipeline=pipeline, reporting_period="202607", environment="prod",
                   run_type="scheduled", reason=None, partitions={},
                   expected={"warehouse.readings": [("value", "double")]})

    def job(**changes):
        return RevisionJob(spark, **{**options, **changes})

    for invalid in (dict(pipeline="bad.name"), dict(reporting_period="202613"),
                    dict(reporting_period=None), dict(environment="live"),
                    dict(run_type="feature-test"), dict(run_type="correction", reason=" "),
                    dict(expected={}), dict(expected={"a.t": [], "b.t": []})):
        with check.assertRaises(ValueError):
            job(**invalid)
    with check.assertRaisesRegex(ValueError, "Missing revision"):
        job().submit()
    with check.assertRaisesRegex(ValueError, "schema differs"):
        job().stage(spark.range(1), "warehouse.readings")
    with check.assertRaisesRegex(RuntimeError, "Direct writes"):
        job().write(spark.range(1), "warehouse.readings")
    with check.assertRaisesRegex(RuntimeError, "Direct writes"):
        job().append(spark.range(1), "warehouse.readings", txn_id="refuse")

    run = compile_meter_job(folder)
    # Simulate a writer dying immediately after it reserved a schema.
    spark.sql("CREATE SCHEMA meter_readings_prod_202607_r001")
    _, _, first = run(spark, reporting_period="202607")
    check.assertEqual(first, "meter_readings_prod_202607_r002")
    check.assertEqual(spark.table(first + ".alerts").count(), 0)
    check.assertEqual(sorted(r.scaled for r in spark.table(first + ".readings").collect()), [46, 48])
    with check.assertRaises(LookupError):
        resolve_revision(spark, pipeline)
    with check.assertRaises(ValueError):
        approve_revision(spark, first, approved_by="")
    approve_revision(spark.newSession(), first, approved_by="reviewer")
    check.assertEqual(resolve_revision(spark.newSession(), pipeline), first)
    approve_revision(spark, first, approved_by="second reviewer")
    check.assertEqual(revision_history(spark, pipeline).first().approved_by, "reviewer")
    check.assertEqual(spark.table("sas_control.publication_approvals").count(), 1)

    original = SasSession.write

    def fail_second(session, frame, name, **kwargs):
        if name.endswith(".alerts"):
            raise RuntimeError("injected failure")
        original(session, frame, name, **kwargs)

    with patch.object(SasSession, "write", fail_second):
        with check.assertRaisesRegex(RuntimeError, "injected failure"):
            run(spark, reporting_period="202607")
    failed, = revision_history(spark, pipeline).filter("status = 'FAILED'").collect()
    with check.assertRaises(ValueError):
        approve_revision(spark, failed.schema_name, approved_by="reviewer")
    check.assertEqual(resolve_revision(spark, pipeline), first)

    _, _, changed = run(spark, reporting_period="202607")
    spark.sql(f"DELETE FROM {changed}.readings WHERE meter = 8")
    with check.assertRaisesRegex(ValueError, "changed after submission"):
        approve_revision(spark, changed, approved_by="reviewer")
    check.assertEqual(resolve_revision(spark, pipeline), first)
    check.assertFalse(spark.catalog.databaseExists("warehouse"))
    print("PASS revision validation, allocation, empty output, failed writes and approval integrity")


if __name__ == "__main__":
    if SparkContext._active_spark_context is not None:
        raise RuntimeError("Use a fresh process with an isolated catalog")
    with TemporaryDirectory() as tmp:
        warehouse = Path(tmp, "warehouse").resolve()
        session = (SparkSession.builder.master("local[2]").appName("revision-tests")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", warehouse.as_uri())
                   .config("spark.sql.defaultCatalog", "spark_catalog")
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.sql.shuffle.partitions", "2")
                   .config("spark.databricks.delta.snapshotPartitions", "2")
                   .config("spark.ui.enabled", "false")
                   .config("spark.ui.showConsoleProgress", "false").getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            if (session.conf.get("spark.sql.catalogImplementation") != "in-memory"
                    or Path(urlparse(session.conf.get("spark.sql.warehouse.dir")).path) != warehouse
                    or {d.name for d in session.catalog.listDatabases()} != {"default"}):
                raise RuntimeError("Expected an empty, isolated local catalog")
            verify(session, tmp)
        finally:
            session.stop()
