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

"""Versioned Delta outputs for generated jobs. Approval is a separate operation."""

from datetime import datetime, timezone
import json
import re
from uuid import uuid4

from pyspark.errors import AnalysisException
from pyspark.sql import Window, functions as F

from .session import JobIO, SasSession, _identifier


_REGISTRY = "sas_control.publication_registry"
_APPROVALS = "sas_control.publication_approvals"
_RECORD = """pipeline string, environment string, reporting_period string,
    revision bigint, schema_name string, attempt_id string, run_type string,
    reason string, submitted_at timestamp, state string, outputs_json string"""
_APPROVAL = "attempt_id string, schema_name string, approved_by string, approved_at timestamp"


def _pipeline(value):
    _identifier(value)
    return value.lower()


def _period(value):
    if (not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}(?:0[1-9]|1[0-2])", value)
            or value[:4] == "0000"):
        raise ValueError("reporting_period must be a valid YYYYMM string")
    return value


def _ensure_table(spark, table, columns):
    if not spark.catalog.tableExists(table):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({columns}) USING DELTA")


def _append(spark, table, columns, values, transaction):
    # Retrying a control-table commit must not create a second event.
    frame = spark.createDataFrame([values], columns)
    (frame.write.format("delta").mode("append").option("txnAppId", transaction)
     .option("txnVersion", 0).saveAsTable(table))


def _reserve(spark, pipeline, environment, period):
    # The catalog's exclusive CREATE, not a count or a max, reserves the name.
    # Never reuse a reserved schema, even if its writer died before recording it.
    prefix = f"{pipeline}_{environment}_{period}_r"
    records = spark.table(_REGISTRY).where(
        (F.col("pipeline") == pipeline) & (F.col("environment") == environment)
        & (F.col("reporting_period") == period)
    )
    last = records.agg(F.max("revision")).first()[0] or 0
    number = last + 1
    while True:
        name = f"{prefix}{number:03d}"
        try:
            spark.sql("CREATE SCHEMA " + _identifier(name))
            return number, name
        except AnalysisException as exc:
            if exc.getErrorClass() not in ("SCHEMA_ALREADY_EXISTS", "DATABASE_ALREADY_EXISTS"):
                raise
            number += 1


def _snapshot(spark, schema_name, member):
    name = f"{_identifier(schema_name)}.{_identifier(member)}"
    detail = spark.sql(f"DESCRIBE DETAIL {name}").first()
    if detail["format"] != "delta":
        raise ValueError(f"Expected a Delta table for {name}")
    version = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()["version"]
    return {"id": detail["id"], "version": version, "columns": dict(spark.table(name).dtypes)}


class RevisionJob(JobIO):
    """Collect one final frame per permanent output. Never write to live names."""

    def __init__(self, spark, *, pipeline, reporting_period, environment, run_type,
                 reason, expected, inputs=None, partitions=None, schema=None):
        self.pipeline = _pipeline(pipeline)
        self.reporting_period = _period(reporting_period)
        if environment not in ("prod", "test"):
            raise ValueError("environment must be prod or test")
        if run_type not in ("scheduled", "correction", "feature-test"):
            raise ValueError("Unknown revision run type")
        if run_type == "feature-test" and environment != "test":
            raise ValueError("A feature-test requires the test environment")
        if reason is not None and not isinstance(reason, str):
            raise ValueError("reason must be text")
        if run_type == "correction" and not (reason and reason.strip()):
            raise ValueError("A correction requires a reason")
        self.environment = environment
        self.run_type = run_type
        self.reason = reason
        super().__init__(spark, inputs=inputs, partitions=partitions, schema=schema)
        self._expected = {}
        members = set()
        for name, columns in expected.items():
            key = self._key(name)
            library, member = key.split(".")
            _identifier(library)
            _identifier(member)
            if library in ("work", "temp") or member in members:
                raise ValueError(f"Invalid or ambiguous permanent revision target {name}")
            members.add(member)
            self._expected[key] = [(col, dtype.lower()) for col, dtype in columns]
        if not members:
            raise ValueError("A revision requires permanent outputs")
        self._frames = {}
        self._closed = False

    def write(self, *args, **kwargs):
        raise RuntimeError("Direct writes are disabled for revision jobs")

    append = write

    def stage(self, frame, name, *dates):
        """Register the normalized final frame without triggering a write."""
        if self._closed:
            raise RuntimeError("Revision already submitted. Start a new run.")
        key = self._key(name)
        if key not in self._expected or key in self._frames:
            raise ValueError(f"Unexpected or repeated revision output {name}")
        exposed = self.output_frame(frame, *dates)
        if exposed.dtypes != self._expected[key]:
            raise ValueError(
                f"Output schema differs for {key}: expected {self._expected[key]}, got {exposed.dtypes}"
            )
        self._frames[key] = exposed

    def submit(self):
        """Materialize a fresh private schema. Return its name, never approve it."""
        if self._closed:
            raise RuntimeError("Revision already submitted. Start a new run.")
        self._closed = True
        missing = self._expected.keys() - self._frames.keys()
        if missing:
            raise ValueError(f"Missing revision outputs: {sorted(missing)}")
        spark = self._spark
        if not spark.catalog.tableExists(_REGISTRY):
            spark.sql("CREATE SCHEMA IF NOT EXISTS sas_control")
            _ensure_table(spark, _REGISTRY, _RECORD)
        number, schema = _reserve(spark, self.pipeline, self.environment, self.reporting_period)
        attempt = uuid4().hex
        snapshots = {}

        def record(state):
            values = (self.pipeline, self.environment, self.reporting_period, number,
                      schema, attempt, self.run_type, self.reason, datetime.now(timezone.utc),
                      state, json.dumps(snapshots))
            _append(spark, _REGISTRY, _RECORD, values, "revision-" + attempt)

        try:
            layouts = {}
            for key in self._frames:
                library, member = key.split(".")
                configured = self._delta._partitions.get((library, member))
                if configured is not None:
                    layouts[f"{schema}.{member}"] = configured
            writer = SasSession(spark, layouts)
            for key, frame in self._frames.items():
                member = key.split(".")[1]
                writer.write(frame, f"{schema}.{member}", mode="create")
                snapshot = _snapshot(spark, schema, member)
                if list(snapshot["columns"].items()) != self._expected[key]:
                    raise ValueError(f"Stored revision schema differs for {key}")
                snapshots[key] = snapshot
        except Exception as error:
            try:
                record("FAILED")
            except Exception as log_error:
                raise error from log_error
            raise
        record("PENDING" if self.environment == "prod" else "TEST")
        return schema



def _approved(spark):
    if not spark.catalog.tableExists(_APPROVALS):
        return spark.createDataFrame([], _APPROVAL)
    return spark.table(_APPROVALS)


def revision_history(spark, pipeline):
    """Return all attempts, deriving supersession without editing old approvals."""
    name = _pipeline(pipeline)
    records = (spark.table(_REGISTRY) if spark.catalog.tableExists(_REGISTRY)
               else spark.createDataFrame([], _RECORD))
    history = (records.where(F.col("pipeline") == name)
               .join(_approved(spark), ["attempt_id", "schema_name"], "left"))
    by_period = Window.partitionBy("pipeline", "reporting_period", "environment")
    approved = (F.col("approved_at").isNotNull() & (F.col("environment") == "prod")
                & (F.col("state") == "PENDING"))
    latest = F.max(F.when(approved, F.col("revision"))).over(by_period)
    status = (F.when(~approved, F.col("state"))
              .when(F.col("revision") == latest, "APPROVED").otherwise("SUPERSEDED"))
    return history.withColumn("status", status).drop("state")


def approve_revision(spark, schema_name, *, approved_by):
    """Approve one completed production release. Grant approval writes only to approvers."""
    _identifier(schema_name)
    if not isinstance(approved_by, str) or not approved_by.strip():
        raise ValueError("An approver is required")
    if not spark.catalog.tableExists(_REGISTRY):
        raise LookupError("No submitted revisions")
    rows = spark.table(_REGISTRY).where(F.col("schema_name") == schema_name).take(2)
    if len(rows) != 1:
        raise LookupError(f"Expected exactly one submission for {schema_name}")
    row = rows[0]
    if row.environment != "prod" or row.state != "PENDING":
        raise ValueError("Only completed production revisions can be approved")
    previous = (revision_history(spark, row.pipeline)
                .where((F.col("reporting_period") == row.reporting_period) &
                       (F.col("status") == "APPROVED")).first())
    if previous and previous.revision >= row.revision:
        if previous.attempt_id == row.attempt_id:
            return schema_name
        raise ValueError("A newer revision is already approved")
    snapshots = json.loads(row.outputs_json)
    if not snapshots:
        raise ValueError("Cannot approve an empty release")
    for key, expected in snapshots.items():
        if _snapshot(spark, schema_name, key.split(".")[1]) != expected:
            raise ValueError(f"Revision changed after submission: {key}")
    _ensure_table(spark, _APPROVALS, _APPROVAL)
    values = (row.attempt_id, schema_name, approved_by.strip(), datetime.now(timezone.utc))
    _append(spark, _APPROVALS, _APPROVAL, values, "approve-" + row.attempt_id)
    return schema_name


def resolve_revision(spark, pipeline, reporting_period=None, revision=None):
    """Resolve one approved production schema for a report, including historical revisions."""
    name = _pipeline(pipeline)
    if reporting_period is not None:
        reporting_period = _period(reporting_period)
    if revision is not None and (reporting_period is None or type(revision) is not int or revision < 1):
        raise ValueError("An explicit revision needs a reporting period and a positive integer")
    if not spark.catalog.tableExists(_REGISTRY) or not spark.catalog.tableExists(_APPROVALS):
        raise LookupError(f"No approved release for {name}")
    records = spark.table(_REGISTRY).where(
        (F.col("pipeline") == name) & (F.col("environment") == "prod") & (F.col("state") == "PENDING")
    )
    if reporting_period is not None:
        records = records.where(F.col("reporting_period") == reporting_period)
    if revision is not None:
        records = records.where(F.col("revision") == revision)
    row = (records.join(_approved(spark), ["attempt_id", "schema_name"], "left_semi")
           .orderBy(F.desc("reporting_period"), F.desc("revision")).first())
    if row is None:
        raise LookupError(f"No approved release for {name}")
    return row.schema_name
