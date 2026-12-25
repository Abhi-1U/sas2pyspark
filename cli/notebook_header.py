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


"""Build Markdown notes from the compilation, without importing a generated job."""

import ast
from html import escape
from io import StringIO
import ntpath
import re
import tokenize


# Use the invocation for provenance. Normalized options may include inferred
# defaults, and some CLI switches are renamed or combined before compilation.
_ALIASES = {"-i": "input", "-s": "schema", "-t": "target", "--dialect": "target", "-o": "output"}
_DESCRIPTIONS = {
    "input": "Read this SAS program.",
    "schema": "Use these column definitions for external inputs.",
    "target": "Translate SAS to PySpark.",
    "output": "Write the notebook to this file.",
    "output=-": "Send the notebook to standard output.",
    "output-format": "Generate an interactive Jupyter notebook.",
    "compiler-root": "Load the compiler from the specified directory.",
    "observation-order": "Use declared sequence, sort and uniqueness keys.",
    "transpose-domains": "Map TRANSPOSE IDs or SCORE labels to output columns.",
    "datalines-dir": "Write generated CSV inputs to this directory.",
    "datalines-uri": "Read generated CSV inputs at a Spark-accessible location.",
    "verify-schema": "Check the output columns against the expected schema.",
    "locale": "Interpret monetary values using this locale.",
    "datestyle": "Resolve ambiguous dates using this component order.",
    "yearcutoff": "Start the two-digit year range at this year.",
    "batch-date": "Fix the date used by date-sensitive macros.",
    "spark-schema": "Map permanent libraries to this Spark schema.",
    "spark-profile=minio-delta": "Use Delta tables with the MinIO profile.",
    "spark-profile=minio-hive": "Use the Hive metastore and MinIO profile.",
    "spark-profile=generic": "Use the session's configured Spark catalog.",
    "standalone": "Embed the required SAS helpers and their dependencies.",
    "fail-on-incomplete": "Block incomplete conversions except for allowed cases.",
    "allow-incomplete": "Keep warnings for these exceptions and allow generation.",
    "spark-table-provider": "Select the storage provider for output tables.",
    "spark-loop-strategy": "Control loop expansion and accumulator use.",
    "spark-fidelity=strict": "Prioritize SAS-compatible operations.",
    "spark-fidelity=idiomatic": "Prefer native PySpark operations where supported.",
    "spark-rounding=strict": "Use SAS-compatible rounding rules for ROUND.",
    "spark-rounding=idiomatic": "Use Spark expressions to evaluate ROUND.",
    "spark-arithmetic": "Control whether Spark can regroup DATA step sums.",
    "spark-row-number=sequential": "Number observations sequentially for `_N_`.",
    "spark-row-number=unique": "Use unique IDs for eligible `_N_` keys. Gaps are possible.",
    "spark-write-order=preserve": "Apply requested final sorts to output DataFrames.",
    "spark-write-order=skip": "Omit final sorts that do not affect later calculations.",
    "spark-window-strategy=auto": "Choose by input size and the distinct values in each ranked column.",
    "spark-window-strategy=single": "Use one partition for global counters and ranks.",
    "spark-window-strategy=distributed": "Use range partitions and offsets for eligible global counters and ranks.",
    "spark-lazy-work": "Keep WORK as DataFrames and publish permanent outputs to Delta.",
    "table-revision-generator": "Stage the permanent outputs together in a new Delta schema for separate approval.",
    "spark-persist-reused": "Cache costly DataFrames shared by multiple writes.",
    "spark-work-format": "Control padding in the returned WORK DataFrames.",
    "spark-temporal-mode=sas": "Calculate with numeric SAS dates and datetimes.",
    "spark-temporal-mode=native": "Use Spark dates and timestamps in supported calculations.",
    "spark-timestamp-mode=ntz": "Preserve wall-clock timestamp fields without a time zone.",
    "spark-timestamp-mode=ltz": "Use Spark's session time zone for timestamps.",
    "spark-step-functions": "Extract eligible transformations into functions.",
    "spark-native-inputs": "Check column names and trust the Spark input types.",
    "no-spark-native-inputs": "Explicitly select and cast input columns.",
    "retain-macros": "Keep executed SAS `%LET` values in Python.",
    "spark-code-style=clean": "Format the generated PySpark expressions and SQL for review.",
    "spark-code-style=raw": "Keep the original generated code layout.",
    "spark-stage-run-id": "Share eligible MERGE results within this run.",
    "spark-output-policy": "Choose whether to create or replace output tables.",
    "collapse-special-missing": "Convert SAS special numeric missing values to Spark nulls.",
}


def _basename(value):
    return ntpath.basename(re.split(r"[?#]", value, 1)[0].rstrip("/\\")) or "(path hidden)"


def _text(value):
    # In particular, %PUT may supply arbitrary text in an info diagnostic.
    text = " ".join(str(value).split())
    text = re.sub(r"(?i)\b[\w.-]*(?:password|pwd|token|secret|api_key|access_key|authorization)\s*[:=].*",
                  "(credential hidden)", text)
    text = re.sub(r"(?i)\b[a-z][\w+.-]*://\S+", "(URI hidden)", text)
    text = re.sub(r"(?<![\w/<])(?:[A-Za-z]:[\\/]|\\\\|/)(?=\S)\S+", "(path hidden)", text)
    return re.sub(r"([\\`|*_\[\]$~])", r"\\\1", escape(text, quote=False))


def _code(value):
    # An unusual filename or identifier should never break the table or
    # produce a new Markdown link, HTML element or math expression.
    text = " ".join(str(value).split())
    if any(char in text for char in "`|<>$"):
        return _text(text)
    return f"`{text}`"


def _options(args, revisioned=False):
    rows = ["| Argument | Purpose |", "| --- | --- |"]
    i = 0
    while i < len(args):
        flag, sep, value = args[i].partition("=")
        i += 1
        key = _ALIASES.get(flag, flag.lstrip("-"))
        if not sep and i < len(args) and (args[i] == "-" or not args[i].startswith("-")):
            value = args[i]
            i += 1
        if key in {"compiler-root", "datalines-dir", "datalines-uri", "spark-stage-run-id"}:
            value = "(hidden)"
        elif key in {"input", "schema", "output", "observation-order", "transpose-domains", "verify-schema"}:
            value = _basename(value)
        argument = flag + (sep or " ") + value if value else flag
        purpose = _DESCRIPTIONS.get(f"{key}={value}") or _DESCRIPTIONS.get(key, "Compiler setting.")
        if revisioned and key == "spark-lazy-work":
            purpose = "Keep WORK as DataFrames and queue permanent outputs until submission."
        if revisioned and key == "spark-schema":
            purpose = "Map permanent library names to this logical schema before revisioning."
        rows.append(f"| {_code(argument)} | {purpose} |")
    return ("## Compiler options\n\nThese are the supplied arguments. File paths show the filename only.\n\n"
            + "\n".join(rows))


def _comments(source):
    # Only inspect Python comments. DATALINES and embedded SQL may contain
    # strings that look like compiler warnings.
    lines = source.split("\n")
    line = None
    for token in tokenize.generate_tokens(StringIO(source).readline):
        if token.type != tokenize.COMMENT:
            continue
        label = re.match(r"# SAS line (\d+):", token.string)
        if label:
            line = int(label[1])
        match = re.fullmatch(r"# (WARNING|INFO|NOTE) ([A-Z0-9-]+)(?: (.*))?", token.string)
        if match:
            level, code, message = match.groups()
            if not message:
                # PROC SORT writes a multi-line explanation after its code.
                parts = []
                for index in range(token.start[0], len(lines)):
                    comment = lines[index].lstrip()
                    if not comment.startswith("#") or comment.startswith(("# WARNING", "# INFO", "# NOTE", "# SAS line")):
                        break
                    parts.append(comment[1:].strip())
                message = " ".join(parts).strip()
            yield level.lower(), code, message or "See the full advisory in the corresponding step.", line


def _diagnostics(payload):
    # The compiler emits some review points in Python only. Prefer precise
    # diagnostic spans over the step heading used by inline comments.
    groups = {}
    for item in payload.get("diagnostics", ()):
        key = (item["severity"].lower(), item["code"], item["message"])
        line, column = item.get("line"), item.get("column")
        location = f"{line}:{column}" if line and column else str(line or "—")
        groups.setdefault(key, []).append(location)
    reported = set(groups)
    for severity, code, message, line in _comments(payload["source"]):
        key = (severity, code, message)
        if key not in reported:
            groups.setdefault(key, []).append(str(line or "—"))

    sections = ["## Compiler diagnostics"]
    for level, title in [("warning", "Warnings"), ("info", "Information"), ("note", "Notes")]:
        table = []
        count = 0
        for (severity, code, message), locations in groups.items():
            if severity != level:
                continue
            count += len(locations)
            where = ", ".join(dict.fromkeys(locations))
            table.append(f"| {_code(code)} | {where} | {_text(message)} |")
        if table:
            sections.append(f"### {title} ({count})\n\n| Code | SAS line and column | Message |\n"
                            "| --- | --- | --- |\n" + "\n".join(table))
    if len(sections) == 1:
        sections.append("The compiler reported no warnings, information messages or notes.")
    return "\n\n".join(sections)


def _targets(source):
    # Inspect calls within run() only. Bundled helpers contain writer
    # implementations even when the program never writes a table.
    for node in ast.parse(source).body:
        if not isinstance(node, ast.FunctionDef) or node.name != "run":
            continue
        for call in ast.walk(node):
            if not isinstance(call, ast.Call):
                continue
            fn = call.func
            if isinstance(fn, ast.Attribute) and fn.attr in {"saveAsTable", "insertInto"}:
                index = 0
            elif isinstance(fn, ast.Name) and fn.id == "write_output":
                index = 1
            elif (isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name)
                  and fn.value.id in {"io", "sas"} and fn.attr in {"write", "append", "stage"}):
                index = 1
            else:
                continue
            arg = call.args[index] if len(call.args) > index else None
            yield arg.value if isinstance(arg, ast.Constant) and isinstance(arg.value, str) else None


def header(payload):
    """Return a list of Markdown cells to place before the executable cells."""
    options = payload["options"]
    title = f"# PySpark notebook for {_code(_basename(payload['input']))}"
    notes = ["## Execution notes"]
    targets = dict.fromkeys(_targets(payload["source"]))
    names = ", ".join(_code(name) for name in targets if name)
    revisioned = options.get("table_revision_generator")
    if revisioned:
        notes.append("Set `reporting_period` in **Job parameters** to a `YYYYMM` string before **Run All**. "
                     "After changing inputs or transformations, run the full notebook again.")
        notes.append(f"**Revision outputs**  {names}. The queue cells register DataFrames. "
                     "The submission cell writes them to a new schema. "
                     "Production revisions need separate approval. Test revisions cannot be approved.")
    elif names:
        notes.append(f"**Review table writes before running.** This job targets {names}. "
                     "Rerunning write cells can change existing data.")
    if None in targets:
        notes.append("Some write destinations depend on runtime parameters. Check them before running.")
    if not revisioned:
        notes.append("Run the cells in order with **Run All**. After editing a cell, rerun the cells that depend on it.")
    if options.get("spark_lazy_work"):
        notes.append("WORK datasets remain available as DataFrames. Spark can recompute them when you inspect them.")
    if "with ExitStack() as _sas_cache:" in payload["source"]:
        notes.append("The results cell releases job-owned caches. If you pause before finishing, "
                     "run `_sas_cache.close()` to release them.")
    settings = payload.get("settings")
    if settings:
        labels = (("fidelity", "Fidelity"), ("arithmetic", "Arithmetic"), ("rounding", "Rounding"),
                  ("write_order", "Final sorts"), ("missing", "Special missing values"),
                  ("temporal", "Dates and times"))
        effective = " · ".join(f"{label} {_code(settings[k])}" for k, label in labels if k in settings)
        notes.append("**Effective compiler settings**  \n" + effective)
    return [title + "\n\n" + "\n\n".join(notes), _options(payload["args"], revisioned), _diagnostics(payload)]
