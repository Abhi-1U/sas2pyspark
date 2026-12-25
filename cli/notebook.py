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

"""Turn the compiler's final PySpark module into an interactive nbformat 4 job.

Read the generated module as data. Never import or execute it on the compiler
host. Use Python statement boundaries for the job and tokenizer comments for
SAS source labels, so text inside a SQL string cannot become a cell boundary.
"""
import ast
from io import StringIO
import json
import re
import sys
import tokenize

from notebook_header import _code, _text, header
from notebook_steps import flow, step_heading
from python_layout import format_python


class Notebook:
    def __init__(self, payload):
        self.cells = []
        self.steps = {step["id"]: step for step in payload.get("steps", [])}
        self.clean = payload["options"].get("spark_code_style") != "raw"

    def add(self, kind, text, **metadata):
        text = text.strip("\n")
        if not text.strip():
            return
        if kind == "code" and self.clean and not metadata.get("jupyter", {}).get("source_hidden"):
            text = format_python(text)
        cell = dict(id=f"sas-{len(self.cells) + 1:04d}", cell_type=kind,
                    source=text.splitlines(keepends=True), metadata=metadata)
        if kind == "code":
            # Catch invalid cell boundaries before writing an unusable file.
            compile(text, cell["id"], "exec")
            cell.update(execution_count=None, outputs=[])
        self.cells.append(cell)

    def section(self, title, code, **metadata):
        if not code.strip():
            return
        self.add("markdown", "## " + title)
        self.add("code", code, **metadata)

    def document(self):
        return dict(nbformat=4, nbformat_minor=5, cells=self.cells, metadata={
            "kernelspec": {"display_name": "Python 3 (ipykernel)", "language": "python", "name": "python3"},
            "language_info": {"name": "python", "file_extension": ".py"},
        })


class Module:
    def __init__(self, source):
        self.tree = ast.parse(source)
        self.run = next(n for n in self.tree.body if isinstance(n, ast.FunctionDef) and n.name == "run")
        self.prelude = self.tree.body[:self.tree.body.index(self.run)]
        self.lines = source.split("\n")
        self.literal_lines = set()
        self.labels = {}
        self.builders = {}
        for token in tokenize.generate_tokens(StringIO(source).readline):
            line, column = token.start
            if token.type == tokenize.STRING:
                self.literal_lines.update(range(line + 1, token.end[0] + 1))
            elif token.type == tokenize.COMMENT:
                match = re.fullmatch(r"# SAS line (\d+): (.+?)(?: \[step (\d+)\])?", token.string)
                if match:
                    self.labels[line] = (column, match[1], match[2], int(match[3] or 0))

    def place_builders(self, statements):
        """Pair compiler-generated definitions with their direct, labelled calls.

        The same SAS line can expand several times. Only move a plain builder
        with a matching occurrence ID. Keep all other prelude dependencies in place.
        """
        calls = {}
        for stmt in statements:
            if (isinstance(stmt, ast.Assign) and isinstance(stmt.value, ast.Call)
                    and isinstance(stmt.value.func, ast.Name)):
                label = self.labels.get(stmt.lineno - 1)
                if label and label[0] == stmt.col_offset and label[3]:
                    calls[label[3]] = stmt.value.func.id
        for node in self.prelude[:]:
            if (not isinstance(node, ast.FunctionDef) or node.decorator_list
                    or node.args.defaults or node.args.kw_defaults or node.returns):
                continue
            # Warnings can appear between the source label and the first
            # statement, and the definition signature itself may wrap.
            label_line = next((i for i in range(node.lineno + 1, node.body[0].lineno)
                               if i in self.labels), None)
            if label_line is None:
                continue
            label = self.labels[label_line]
            if calls.get(label[3]) != node.name:
                continue
            # Omit the redundant SAS comment, now presented in the heading.
            self.builders[label[3]] = (self.block(node.lineno, label_line) + "\n"
                                       + self.block(label_line + 1, node.end_lineno + 1))
            self.prelude.remove(node)

    def block(self, start, stop, depth=0):
        """Extract whole lines [start, stop), preserving whitespace inside literals."""
        return "\n".join(
            self.lines[i - 1] if i in self.literal_lines else self.lines[i - 1][depth:]
            for i in range(start, stop)
        ).strip("\n")

    def statement(self, node):
        decorators = getattr(node, "decorator_list", None)
        start = decorators[0].lineno if decorators else node.lineno
        return self.block(start, node.end_lineno + 1)


def parameters(module):
    args = module.run.args
    positional = args.args[len(args.args) - len(args.defaults):]
    editable, bindings = [], []
    for arg, default in [*zip(positional, args.defaults), *zip(args.kwonlyargs, args.kw_defaults)]:
        if arg.arg == "append_run_id":
            editable.append("# Set a unique batch ID. Reuse that ID only when retrying the same batch.")
        if arg.arg == "reporting_period":
            editable.append('# Required. Replace None with the reporting month as a string, e.g. "202601".')
        if arg.arg == "environment":
            editable.extend([
                '# For a production correction set run_type="correction" and provide a reason.',
                '# For a feature test set environment="test" and run_type="feature-test".',
            ])
        lines = bindings if arg.arg.startswith("sas_") else editable
        lines.append(f"{arg.arg} = {ast.unparse(default)}")
    return editable, bindings


def setup(book, module):
    editable, bindings = parameters(module)
    helpers, imports, defaults = [], [], []
    for node in module.prelude:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            if isinstance(node, ast.Import) and node.names[0].name == "argparse":
                continue
            imports.append(module.statement(node))
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            target = node.target if isinstance(node, ast.AnnAssign) else node.targets[0]
            bucket = defaults if isinstance(target, ast.Name) and target.id.startswith("SAS_") else helpers
            bucket.append(module.statement(node))
        else:
            helpers.append(module.statement(node))
    if imports:
        book.section("PySpark imports", "\n".join(imports))
    if helpers:
        # Keep the standalone license and bundled dependencies together.
        if module.lines[0].startswith("# MIT License"):
            helpers.insert(0, module.block(1, module.lines.index("") + 1))
        book.section("Job helpers", "\n\n\n".join(helpers), jupyter={"source_hidden": True})
    if editable or defaults:
        book.section("Job parameters", "\n".join(defaults + editable), tags=["parameters"])

    # A notebook owns neither the user's Spark session nor the kernel's argv.
    creator = "SparkSession.builder.getOrCreate()"
    for node in module.prelude:
        if any((isinstance(n, ast.FunctionDef) and n.name == "create_session") or
               (isinstance(n, ast.alias) and (n.asname or n.name) == "create_session") or
               (isinstance(n, ast.Name) and n.id == "create_session" and isinstance(n.ctx, ast.Store))
               for n in ast.walk(node)):
            creator = "create_session()"
            break
    book.section("Spark session", f'''from pyspark.sql import SparkSession

if globals().get("spark") is None:
    spark = SparkSession.getActiveSession()
    if spark is None:
        spark = {creator}''')
    return bindings


CACHE_SETUP = '''from contextlib import contextmanager

# Run All can follow an earlier run that stopped partway through.
if "_sas_cache" in globals():
    _sas_cache.close()
_sas_cache = ExitStack()

@contextmanager
def _release_on_failure():
    try:
        yield
    except BaseException:
        _sas_cache.close()
        raise'''


def is_write(node):
    if not isinstance(node, ast.Expr) or not isinstance(node.value, ast.Call):
        return False
    return ast.unparse(node.value.func) in {"io.write", "io.stage", "sas.write", "write_output", "export_file"}


def step_cells(book, module, statements, start, stop, cached):
    depth = statements[0].col_offset
    # Only whole statements can start an independent write cell. A nested
    # write inside a loop, conditional or try/finally stays with its owner.
    labels = {line: (number, title, occurrence) for line, (indent, number, title, occurrence) in module.labels.items()
              if start <= line < stop and indent == depth}
    writes = {n.lineno: n for n in statements if start <= n.lineno < stop and is_write(n)}
    boundaries = sorted({start, *labels, *writes, *(n.end_lineno + 1 for n in writes.values()), stop})
    occurrence = 0
    for begin, end in zip(boundaries, boundaries[1:]):
        if begin in labels:
            number, text, occurrence = labels[begin]
            operation, _, datasets = text.partition(" -> ")
            step = book.steps.get(occurrence, {})
            title = step_heading(number, operation, datasets, step)
            book.add("markdown", title, **({"sas_step": step} if step else {}))
            if occurrence in module.builders:
                book.add("code", module.builders[occurrence], sas_step_id=occurrence, sas_role="definition")
            begin += 1
        elif begin in writes:
            call = writes[begin].value
            name = ast.unparse(call.func)
            title = {"export_file": "Export file", "io.stage": "Queue output"}.get(name, "Write table")
            if name != "export_file" and len(call.args) >= 2:
                title += " · " + _code(ast.unparse(call.args[1]).strip("'"))
            book.add("markdown", "#### " + title)
        # Keep the original indentation inside the notebook's cache guard.
        code = module.block(begin, end, depth - (4 if cached else 0))
        if not code.strip():
            continue
        if not any(line.strip() and not line.lstrip().startswith("#") for line in code.split("\n")):
            book.add("markdown", "\n\n".join("> " + _text(line.strip().removeprefix("# "))
                                                for line in code.split("\n") if line.strip()))
            continue
        if cached:
            code = "with _release_on_failure():\n" + code
        metadata = {"sas_step_id": occurrence} if occurrence else {}
        book.add("code", code, **metadata)


def render(payload):
    module = Module(payload["source"])
    book = Notebook(payload)
    revisioned = payload["options"].get("table_revision_generator")
    body = module.run.body
    result = body[-1]
    if not isinstance(result, ast.Return):
        raise ValueError("Expected the generated job to end with its results")
    start = body[0].end_lineno + 1 if ast.get_docstring(module.run) is not None else body[0].lineno
    cache = next((n for n in body if isinstance(n, ast.With)
                  and isinstance(n.items[0].optional_vars, ast.Name)
                  and n.items[0].optional_vars.id == "_sas_cache"), None)
    statements = cache.body if cache else body[:-1]
    depth = statements[0].col_offset
    module.place_builders(statements)
    notes, options, diagnostics = header(payload)
    book.add("markdown", notes)
    book.add("markdown", flow(module.labels, depth, book.steps, module.run.lineno, result.lineno))
    book.add("markdown", options)
    book.add("markdown", diagnostics)
    bindings = setup(book, module)
    if revisioned:
        # A failed rerun must not show the previous submission as its result.
        bindings.append("revision = None")
    first = cache.lineno + 1 if cache else start
    labels = [i for i, (indent, _, _, _) in module.labels.items()
              if first <= i < result.lineno and indent == depth]
    split = min(labels, default=first)
    if cache:
        bindings.extend([module.block(start, cache.lineno, 4), CACHE_SETUP])
    bindings.append(module.block(first, split, depth))
    book.section("Initialize the job", "\n".join(bindings))
    book.add("markdown", "## SAS transformations")
    stop = result.lineno
    if revisioned:
        # Submission belongs to the full run, independently of the last SAS step.
        submit = statements[-1]
        if not (isinstance(submit, ast.Assign) and isinstance(submit.value, ast.Call)
                and ast.unparse(submit.value.func) == "io.submit"):
            raise ValueError("Expected a final revision submission before returning results")
        stop = submit.lineno
    step_cells(book, module, statements, split, stop, bool(cache))
    if revisioned:
        code = module.block(submit.lineno, submit.end_lineno + 1, depth - (4 if cache else 0))
        if cache:
            code = "with _release_on_failure():\n" + code
        book.add("markdown", "## Submit output revision\n\n"
                 "Run this cell once after queuing all outputs. To start a new run, use **Run All**.")
        book.add("code", code, sas_role="submit")

    output = []
    if cache:
        output.append("_sas_cache.close()")
    if isinstance(result.value, ast.Tuple):
        returned = module.block(result.lineno, result.end_lineno + 1, result.col_offset)
        suffix = ", queries, revision" if revisioned else ", queries"
        output.append("work = " + returned.removeprefix("return ").removesuffix(suffix))
        output.append('print(f"{len(work)} WORK tables", sorted(work))')
    output.append('print(f"{len(queries)} query results")')
    if revisioned:
        output.append('print("Submitted revision schema", revision)')
    book.section("Results and cleanup" if cache else "Results", "\n".join(output))
    if revisioned:
        book.add("markdown", "## Review and downstream access\n\n"
                 "Review the submitted schema before approving a production revision through "
                 "`sas_runtime.revisions.approve_revision` in a separate session.\n\n"
                 "Import `resolve_revision` from `sas_runtime.revisions`. Select one approved schema per report "
                 "with `resolve_revision(spark, pipeline)` for the latest approved period or "
                 "`resolve_revision(spark, pipeline, reporting_period=reporting_period)` for this period. "
                 "Use that same schema for all tables in the report.")
    return book.document()


if __name__ == "__main__":
    json.dump(render(json.load(sys.stdin)), sys.stdout, indent=1, ensure_ascii=False)
    print()
