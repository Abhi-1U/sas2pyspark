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

"""Dataset resolution and transactional Delta writes for generated PySpark jobs."""

import json
import os
import re
from collections.abc import Mapping

from pyspark.sql import SparkSession, functions as F


_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z_0-9]*")


def _identifier(name):
    if not isinstance(name, str) or not _IDENTIFIER.fullmatch(name):
        raise ValueError(f"Invalid Delta catalog identifier: {name!r}")
    return chr(96) + name + chr(96)


def create_delta_session():
    """Build a Spark session with Delta and optional S3A/Hive configuration.

    Supply the Delta and matching Hadoop AWS JARs through spark-submit.
    Spark's Hadoop configuration can provide credentials or credential providers.
    """
    builder = (
        SparkSession.builder.appName("sas2pyspark-delta")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", os.environ.get("SAS_RUNTIME_TIMEZONE", "UTC"))
    )
    settings = {
        "SAS_RUNTIME_WAREHOUSE": "spark.sql.warehouse.dir",
        "SAS_RUNTIME_METASTORE_URI": "spark.hadoop.hive.metastore.uris",
        "MINIO_ENDPOINT": "spark.hadoop.fs.s3a.endpoint",
    }
    for env, key in settings.items():
        if env in os.environ:
            builder = builder.config(key, os.environ[env])
    endpoint = os.environ.get("MINIO_ENDPOINT")
    if endpoint:
        builder = builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
        if endpoint.startswith("http://"):
            builder = builder.config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    if os.environ.get("SAS_RUNTIME_METASTORE_URI"):
        builder = builder.enableHiveSupport()
    return builder.getOrCreate()


class SasSession:
    """Resolve SAS names in Spark's active catalog and manage Delta tables."""

    def __init__(self, spark, partitions=None):
        self.spark = spark
        self._libraries = {}
        self._replacement_txns = {}
        if partitions is None:
            partitions = json.loads(os.environ.get("SAS2SQL_PARTITIONS", "{}"))
        if not isinstance(partitions, Mapping):
            raise ValueError("SAS2SQL_PARTITIONS must be a JSON object keyed by schema.table")
        self._partitions = {}
        for name, columns in partitions.items():
            if not isinstance(name, str) or not isinstance(columns, (list, tuple)):
                raise ValueError("Partition layouts require schema.table keys and lists of column names")
            schema, table = self._resolve(name)
            if any(not isinstance(column, str) for column in columns):
                raise ValueError(f"Invalid partition layout for {name}")
            keys = [column.lower() for column in columns]
            if len(set(keys)) != len(keys):
                raise ValueError(f"Duplicate partition columns for {name}")
            self._partitions[(schema.lower(), table.lower())] = keys

    def libname(self, library, schema):
        """Bind a SAS libref to a schema in the active Spark catalog."""
        _identifier(library)
        _identifier(schema)
        self._libraries[library.lower()] = schema

    def _resolve(self, dataset):
        if not isinstance(dataset, str):
            raise ValueError(f"Expected a Delta catalog table name: {dataset!r}")
        parts = dataset.split(".")
        if len(parts) == 1:
            parts.insert(0, self.spark.catalog.currentDatabase())
        if len(parts) != 2:
            raise ValueError(f"Expected a one- or two-level SAS dataset: {dataset!r}")
        schema, table = parts
        _identifier(schema)
        _identifier(table)
        return self._libraries.get(schema.lower(), schema), table

    def read(self, dataset):
        return self.spark.table(".".join(map(_identifier, self._resolve(dataset))))

    def protect_replacements(self, run_id, insert_targets):
        """Replay both halves of overwrite + INSERT under the same batch ID."""
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError("Persistent Delta INSERT requires a run ID")
        for dataset in insert_targets:
            schema, table = self._resolve(dataset)
            self._replacement_txns[schema.lower(), table.lower()] = (run_id, 0)

    def write(self, frame, dataset, *, mode="create", txn_id=None, allow_work_additions=False):
        """Create, replace or append to a Delta table."""
        if mode not in {"create", "replace", "append"}:
            raise ValueError(f"Unsupported SAS Delta write mode: {mode!r}")
        if mode == "append" and (not isinstance(txn_id, str) or not txn_id.strip()):
            raise ValueError("Delta PROC APPEND requires a transaction ID")
        schema, table = self._resolve(dataset)
        target = ".".join(map(_identifier, (schema, table)))
        if allow_work_additions and (mode != "replace" or schema.lower() != "work"
                                     or not dataset.lower().startswith("work.")):
            raise ValueError("Adding columns in place requires an explicit WORK replacement")
        key = schema.lower(), table.lower()
        configured_keys = self._partitions.get(key)
        # Delta deduplicates each write independently. Replacing the table
        # again while skipping its retried INSERT would lose the inserted rows.
        protected = mode == "replace" and key in self._replacement_txns
        if protected:
            run_id, i = self._replacement_txns[key]
            txn_id = f"{run_id}:{i}:replace"
            self._replacement_txns[key] = run_id, i + 1
        target_exists = self.spark.catalog.tableExists(target)
        if allow_work_additions and not target_exists:
            raise ValueError(f"Missing in-place WORK input: {dataset}")
        if len({column.lower() for column in frame.columns}) != len(frame.columns):
            raise ValueError(f"Ambiguous output columns for {dataset}")
        if target_exists and mode == "create":
            raise ValueError(f"Target dataset already exists: {dataset}")
        writer = frame.write.format("delta")
        if protected or mode == "append":
            writer = writer.option("txnAppId", txn_id).option("txnVersion", 0)
        if target_exists:
            detail = self.spark.sql(f"DESCRIBE DETAIL {target}").first()
            if detail is None or detail["format"] != "delta":
                raise ValueError(f"Existing target {dataset} must be a Delta table")
            if configured_keys is not None and configured_keys != [
                column.lower() for column in detail["partitionColumns"]
            ]:
                raise ValueError(f"Existing Delta partition layout differs for {dataset}")
            existing = self.spark.table(target)
            before, after = existing.dtypes, frame.dtypes
            if before != after:
                if not allow_work_additions or after[:len(before)] != before:
                    raise ValueError(f"Existing Delta column names, order or types differ for {dataset}")
                # Publish additional fields and replacement rows in one commit.
                writer = writer.option("mergeSchema", "true")
            if mode == "append":
                writer.mode("append").save(detail["location"])
            else:
                writer.mode("overwrite").option("partitionOverwriteMode", "static").save(detail["location"])
            self.spark.catalog.refreshTable(target)
            return
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {_identifier(schema)}")
        if configured_keys:
            names = {column.lower(): column for column in frame.columns}
            if any(key not in names for key in configured_keys) or len(configured_keys) == len(names):
                raise ValueError(f"Invalid Delta partition columns for {dataset}: {configured_keys}")
            writer = writer.partitionBy(*(names[key] for key in configured_keys))
        writer.mode("error").saveAsTable(target)


def macro_items(values):
    """Normalize a space-separated SAS list or CLI/Python sequence before I/O."""
    if isinstance(values, str):
        values = values.split()
    items = []
    seen = set()
    for value in values:
        if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_]+", value):
            raise ValueError(f"Invalid SAS table name component: {value!r}")
        if value.lower() in seen:
            raise ValueError(f"Repeated SAS table name component: {value!r}")
        items.append(value)
        seen.add(value.lower())
    return items


def macro_tables(items, prefix, suffix, *, exclude):
    """Build ordinary identifiers from the source template before any writes."""
    tables = []
    for item in items:
        name = prefix + item + suffix
        parts = name.split(".")
        if len(parts) > 2 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
            raise ValueError(f"Invalid expanded table name: {name}")
        if parts[-1].lower() == exclude.split(".")[-1].lower():
            raise ValueError(f"Macro input and output would overlap: {name}")
        tables.append(name)
    return tables


class JobIO:
    """Resolve external inputs and publish outputs at the job boundaries."""

    def _key(self, name):
        if not isinstance(name, str) or not name or not all(name.split(".")):
            raise ValueError(f"Invalid SAS dataset name: {name!r}")
        key = (name if "." in name else "work." + name).lower()
        if self._schema:
            library, member = key.split(".")
            return ("work" if library in ("work", "temp") else self._schema) + "." + member
        return key

    def _mapping(self, items):
        if items is None:
            return {}
        if not isinstance(items, Mapping):
            raise ValueError("Expected a mapping keyed by SAS dataset name")
        result = {}
        for name, value in items.items():
            key = self._key(name)
            if key in result:
                raise ValueError(f"Duplicate dataset mapping: {name}")
            result[key] = value
        return result

    def __init__(self, spark, inputs=None, outputs=None, partitions=None, *, schema=None):
        if schema is not None:
            _identifier(schema)
            if schema.lower() in ("work", "temp"):
                raise ValueError("The permanent schema cannot be WORK or TEMP")
        self._schema = schema.lower() if schema else None
        self._spark = spark
        self._inputs = self._mapping(inputs)
        self._outputs = self._mapping(outputs)
        self._snapshot_targets = set()
        self.work = {}
        self._delta = SasSession(spark, partitions=partitions)
        for key, target in self._outputs.items():
            if key.startswith("work."):
                raise ValueError(f"WORK is temporary. Use a permanent SAS library for {key}")
            self._delta._resolve(target)

    def protect_replacements(self, run_id, insert_targets):
        self._delta.protect_replacements(run_id, (self.target(name) for name in insert_targets))

    def _catalog_key(self, name):
        if "." not in name:
            name = self._spark.catalog.currentDatabase() + "." + name
        return name.lower()

    def snapshot_inputs(self, targets):
        """Resolve catalog targets before reading any lazy WORK dependencies."""
        self._snapshot_targets = {self._catalog_key(self.target(name)) for name in targets}

    def read(self, name):
        key = self._key(name)
        if key not in self._inputs and self._schema and not key.startswith("work."):
            source, frame = key, self._delta.read(key)
        elif key not in self._inputs:
            raise KeyError(f"Supply inputs[{key!r}] as a Spark DataFrame or Delta table name")
        else:
            source = self._inputs[key]
            if not isinstance(source, str):
                return source
            frame = self._spark.table(source)
        if self._snapshot_targets and self._catalog_key(source) in self._snapshot_targets:
            from .mutations import snapshot
            return snapshot(frame)
        return frame

    @staticmethod
    def output_frame(frame, *dates):
        """Normalize only the exposed result. Intermediate SAS calculations retain days and padding."""
        updates = {}
        for name, dtype in frame.dtypes:
            col = F.col("`" + name.replace("`", "``") + "`")
            if name in dates:
                if dtype in ("date", "timestamp", "timestamp_ntz"):
                    updates[name] = col.cast("date")
                else:
                    updates[name] = F.date_add(F.lit("1960-01-01").cast("date"), col.cast("int"))
            elif dtype == "string":
                trimmed = F.rtrim(col)
                updates[name] = F.when(trimmed != "", trimmed)
        return frame.withColumns(updates) if updates else frame

    def write(self, frame, name, *dates):
        """A runtime macro may redirect a permanent output to WORK."""
        key = self._key(name)
        if key.startswith("work."):
            self.work[key.split(".", 1)[1]] = frame
            return
        target = self._outputs.get(key, key if self._schema else name)
        self._delta.write(self.output_frame(frame, *dates), target, mode="replace")

    def append_work(self, name, rows):
        """A WORK base supplied at the job boundary is optional."""
        if self._key(name) not in self._inputs:
            return rows
        base = self.read(name)
        if [c.lower() for c in base.columns] != [c.lower() for c in rows.columns]:
            raise ValueError(f"Supply matching PROC APPEND BASE metadata for {name}")
        return base.select(*(base[c].cast(t).alias(c) for c, t in rows.dtypes)).unionByName(rows)

    def target(self, name):
        """Resolve mutations against output mappings, never an input DataFrame."""
        key = self._key(name)
        target = self._outputs.get(key, key if self._schema else name)
        if key in self._inputs:
            source = self._inputs[key]
            if not isinstance(source, str) or self._catalog_key(source) != self._catalog_key(target):
                raise ValueError(f"Mutation requires the same catalog input and output for {name}")
        return target

    def append(self, frame, name, *dates, txn_id):
        key = self._key(name)
        target = self._outputs.get(key, key if self._schema else name)
        self._delta.write(self.output_frame(frame, *dates), target, mode="append", txn_id=txn_id)
        return self._delta.read(target)
