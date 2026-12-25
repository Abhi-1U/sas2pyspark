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

"""Copy the definitions used by a generated job. Never import or execute the runtime."""

import ast
import builtins
from collections import defaultdict
from graphlib import TopologicalSorter
from pathlib import Path
import symtable
import sys
from textwrap import indent


RUNTIME = Path(__file__).resolve().parents[1] / "sas_runtime"


def global_names(table):
    """Follow global loads, including those in nested functions and comprehensions."""
    for symbol in table.get_symbols():
        if symbol.is_global() and symbol.is_referenced():
            yield symbol.get_name()
    for child in table.get_children():
        yield from global_names(child)


def attributes(node, owner):
    return {n.attr for n in ast.walk(node) if isinstance(n, ast.Attribute)
            and isinstance(n.value, ast.Name) and n.value.id == owner}


def session_methods(job, classes):
    """Prune session methods, following both self calls and JobIO's delegated calls."""
    for name, owner in (("JobIO", "io"), ("SasSession", "sas")):
        cls = classes[name]
        methods = {node.name: node for node in cls.body if isinstance(node, ast.FunctionDef)}
        used = attributes(job, owner) | {"__init__"}
        if name == "SasSession":
            used.update(node.attr for node in ast.walk(classes["JobIO"])
                        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Attribute)
                        and node.value.attr == "_delta")
        pending = list(used)
        while pending:
            method = methods.get(pending.pop())
            if method:
                extra = attributes(method, "self") - used
                used.update(extra)
                pending.extend(extra)
        cls.body = [node for node in cls.body if not isinstance(node, ast.FunctionDef) or node.name in used]


class Specialize(ast.NodeTransformer):
    """Remove unavailable export paths and non-serializable driver state."""

    def __init__(self, formatted_csv):
        self.formatted_csv = formatted_csv

    def visit_If(self, node):
        # XLSX steps were already diagnosed and skipped by the SAS compiler.
        test = node.test
        if isinstance(test, ast.Compare) and isinstance(test.left, ast.Name) and test.left.id == "dbms":
            if isinstance(test.ops[0], ast.NotIn):
                return ast.parse('if dbms != "csv": raise ValueError("Standalone export requires CSV")').body[0]
            if isinstance(test.ops[0], ast.Eq):
                return node.body if ast.literal_eval(test.comparators[0]) == "csv" else node.orelse
        if isinstance(node.test, ast.Name) and node.test.id == "formats" and not self.formatted_csv:
            return None
        # Direct references replace the package's dynamic public function lookup.
        if (isinstance(test, ast.UnaryOp) and isinstance(test.op, ast.Not)
                and isinstance(test.operand, ast.Name) and test.operand.id == "needs_patterns"):
            return None
        return self.generic_visit(node)

    def visit_Call(self, node):
        # Jobs use the default missing-value policy. Don't close over ContextVar
        # in a worker when a scalar expression calls another scalar's kernel.
        if isinstance(node.func, ast.Attribute) and node.func.attr == "get" and isinstance(
                node.func.value, ast.Name) and node.func.value.id == "_STRICT":
            return ast.Constant(False)
        return self.generic_visit(node)


def character_kernels(module):
    """Expand just the requested members of the two runtime-generated families."""
    for node in module.body:
        if not isinstance(node, ast.For):
            continue
        if isinstance(node.iter, ast.Name) and node.iter.id == "_CLASSES":
            for key in module.defs["_CLASSES"].value.keys:
                for prefix in ("any", "not"):
                    name = prefix + key.value
                    yield name, f"{name} = _class_function({key.value!r}, {prefix == 'any'})"
        elif isinstance(node.iter, ast.Tuple):
            # Specialize the alias factory, including its result type.
            for base in node.iter.elts:
                name = "k" + base.id
                dtype = "double" if base.id == "countw" else "string"
                yield name, f"@scalar({dtype!r})\ndef {name}(*args):\n    return {base.id}.__wrapped__(*args)"


class Module:
    def __init__(self, path):
        self.lines = path.read_text(encoding="utf-8").splitlines()
        self.body = ast.parse("\n".join(self.lines), filename=str(path)).body
        self.original = set(self.body)
        self.defs = {}
        self.imports = {}
        self.updates = defaultdict(list)
        for node in self.body:
            if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
                self.defs[node.name] = node
            elif isinstance(node, ast.Assign):
                self.defs[node.targets[0].id] = node
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                for alias in node.names:
                    self.imports[alias.asname or alias.name] = node, alias
            elif isinstance(node, (ast.For, ast.Expr)):
                # Format tables, interval aliases and modifier maps are populated
                # incrementally. A selected table needs all its updates in order.
                for item in ast.walk(node):
                    if (isinstance(item, ast.Subscript) and isinstance(item.ctx, ast.Store)
                            or isinstance(item, ast.Attribute) and item.attr == "update"):
                        if isinstance(item.value, ast.Name):
                            self.updates[item.value.id].append(node)
        self.selected = {}
        self.bindings = {}
        self.exports = set()
        self.dependencies = set()

    def source(self, node):
        # Keep the original formatting and comments for unmodified definitions.
        # Start after any removed cache decorator. Synthesized kernels have no
        # corresponding source span in the original module.
        if node not in self.original:
            return ast.unparse(node)
        decorators = getattr(node, "decorator_list", ())
        start = decorators[0].lineno if decorators else node.lineno
        original = "\n".join(self.lines[start - 1:node.end_lineno])
        if ast.dump(ast.parse(original).body[0]) == ast.dump(node):
            return original
        return ast.unparse(node)

    def render(self, name):
        # A lexical scope preserves original local names (sum, int, _text, ...)
        # without shadowing builtins used by other helpers. Spark cloudpickle
        # serializes these nested functions by value even for named driver jobs.
        builder = "_build_" + name.lstrip("_")
        parts = ["\n".join(sorted(self.bindings.values()))] if self.bindings else []
        parts.extend(self.selected[node] for node in self.body if node in self.selected)
        exports = sorted(self.exports)
        if exports:
            parts.append("return " + ", ".join(exports))
        target = ", ".join(reference(name, key) for key in exports)
        call = (target + " = " if target else "") + builder + "()"
        return f"def {builder}():\n" + indent("\n\n".join(parts), "    ") + "\n\n" + call


def reference(module, name):
    return "_sas_" + module.lstrip("_") + "_" + name


class Inliner:
    def __init__(self, job):
        self.modules = {}
        self.kernels = {}
        for path in sorted(RUNTIME.glob("*.py")):
            if path.stem in {"_mpmath", "_xlsx"}:
                continue
            module = self.modules[path.stem] = Module(path)
            for node in module.body:
                if isinstance(node, ast.FunctionDef) and any(
                        isinstance(dec, ast.Call) and isinstance(dec.func, ast.Name)
                        and dec.func.id == "scalar" for dec in node.decorator_list):
                    self.kernels[node.name] = path.stem
        chars = self.modules["characters"]
        for name, source in character_kernels(chars):
            node, = ast.parse(source).body
            chars.body.append(node)
            chars.defs[name] = node
            self.kernels[name] = "characters"
        self.aliases = ast.literal_eval(self.modules["functions"].defs["_ALIASES"].value)
        session_methods(job, self.modules["session"].defs)
        self.specialize = Specialize(any(isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
                                         and call.func.id == "export_file" and
                                         any(kw.arg == "formats" for kw in call.keywords)
                                         for call in ast.walk(job)))

    def export(self, module, name, consumer=None):
        """Resolve re-exports and the functions facade, then request a cross-scope binding."""
        scope = self.modules[module]
        if name in scope.imports:
            node, alias = scope.imports[name]
            if isinstance(node, ast.ImportFrom) and node.level:
                return self.export(node.module, alias.name, consumer)
        if module == "functions" and name not in scope.defs:
            name = self.aliases.get(name, name)
            return self.export(self.kernels[name], name, consumer)
        if consumer is not None:
            consumer.dependencies.add(module)
        scope.exports.add(name)
        self.select(module, scope.defs[name])
        return reference(module, name)

    def select(self, module, node):
        scope = self.modules[module]
        if node in scope.selected:
            return
        # Reserve first so recursive definitions and mutually updated tables terminate.
        scope.selected[node] = ""
        if module in {"export", "_scalar"}:
            self.specialize.visit(node)
        if isinstance(node, ast.FunctionDef):
            # The C lru_cache wrapper is only pickleable by module reference.
            node.decorator_list = [d for d in node.decorator_list if not (
                isinstance(d, ast.Call) and isinstance(d.func, ast.Name) and d.func.id == "lru_cache")]
        source = ast.unparse(node)
        table = symtable.symtable(source, module, "exec")
        assigned = {symbol.get_name() for symbol in table.get_symbols() if symbol.is_assigned()}
        names = sorted(set(global_names(table)) - assigned)
        for name in names:
            if name in scope.defs:
                self.select(module, scope.defs[name])
                for update in scope.updates[name]:
                    self.select(module, update)
            elif name in scope.imports:
                statement, alias = scope.imports[name]
                if not isinstance(statement, ast.ImportFrom) or not statement.level:
                    prefix = f"from {statement.module} " if isinstance(statement, ast.ImportFrom) else ""
                    scope.bindings[name] = prefix + "import " + ast.unparse(alias)
                elif statement.module:
                    scope.bindings[name] = name + " = " + self.export(statement.module, alias.name, scope)
            elif name not in vars(builtins) and name not in {"__name__", "__package__"}:
                raise ValueError(f"Unresolved helper dependency {module}.{name}")
        LocalReferences(self, scope).visit(node)
        scope.selected[node] = scope.source(node)

    def render(self, bindings):
        graph = {name: sorted(scope.dependencies) for name, scope in self.modules.items() if scope.selected}
        if not graph:
            return ""
        functions = self.modules["functions"]
        license_text = "\n".join(functions.lines[:functions.body[0].lineno - 1]).rstrip()
        parts = ["from types import SimpleNamespace"] if any(
            value.startswith("SimpleNamespace(") for value in bindings.values()) else []
        for name in TopologicalSorter(graph).static_order():
            parts.append(self.modules[name].render(name))
        parts.append("return " + ", ".join(bindings.values()))
        return (license_text + "\n\n# %% SAS helpers used by this job\ndef _sas_helpers():\n"
                + indent("\n\n".join(parts), "    ") + "\n\n\n"
                + ", ".join(bindings) + " = _sas_helpers()\n\n\n# %% Generated PySpark job\n")


class LocalReferences(ast.NodeTransformer):
    def __init__(self, inliner, scope):
        self.inliner = inliner
        self.scope = scope

    def visit_Attribute(self, node):
        if isinstance(node.value, ast.Name) and node.value.id in self.scope.imports:
            statement, alias = self.scope.imports[node.value.id]
            if isinstance(statement, ast.ImportFrom) and statement.level and not statement.module:
                return ast.Name(self.inliner.export(alias.name, node.attr, self.scope), ast.Load())
        return self.generic_visit(node)

    def visit_ImportFrom(self, node):
        if not node.level:
            return node
        # Keep lazy references lazy (calendar and interval helpers refer to one another).
        return [ast.parse((a.asname or a.name) + " = " + self.inliner.export(node.module, a.name)).body[0]
                for a in node.names]

    def visit_Global(self, node):
        return ast.Nonlocal(node.names)


def column_helper(job, owner, name):
    """Keep the full CATX API for indirect calls, missing markers and **kwargs."""
    if name == "catx":
        direct = {call.func for call in ast.walk(job) if isinstance(call, ast.Call)
                  and all(kw.arg not in (None, "missing") for kw in call.keywords)}
        uses = (n for n in ast.walk(job) if isinstance(n, ast.Attribute) and n.attr == name
                and isinstance(n.value, ast.Name) and n.value.id == owner)
        if all(ref in direct for ref in uses):
            return "_catx_columns"
    return name


def inline(source):
    job = ast.parse(source)
    lines = source.splitlines(keepends=True)
    imports = [n for n in job.body if isinstance(n, ast.ImportFrom)
               and n.module and n.module.split(".")[0] == "sas_runtime"]
    if not imports:
        return source
    selector = Inliner(job)
    used = set(global_names(symtable.symtable(source, "<job>", "exec")))
    bindings = {}
    for statement in imports:
        for i in range(statement.lineno - 1, statement.end_lineno):
            lines[i] = ""
        for alias in statement.names:
            local = alias.asname or alias.name
            if local not in used:
                continue
            if statement.module == "sas_runtime" and alias.name in {"functions", "mutations"}:
                members = [key + "=" + selector.export(alias.name, column_helper(job, local, key))
                           for key in sorted(attributes(job, local))]
                bindings[local] = "SimpleNamespace(" + ", ".join(members) + ")"
            else:
                module = statement.module.partition(".")[2] or "__init__"
                bindings[local] = selector.export(module, alias.name)

    # SQL UDFs are registered by string name. They may have a different
    # implementation from the Column helper of the same name.
    for call in ast.walk(job):
        if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute) and call.func.attr == "register_sql":
            for name in ast.literal_eval(call.args[1]):
                module = selector.kernels[name]
                selector.select(module, selector.modules[module].defs[name])

    output = selector.render(bindings) + "".join(lines)
    # Reject unbound worker references but allow helpers defined by the job
    # itself, such as the input date normalizer.
    table = symtable.symtable(output, "<standalone>", "exec")
    bound = {s.get_name() for s in table.get_symbols() if s.is_assigned() or s.is_imported()}
    for name in global_names(table):
        if name.startswith("_sas_") and name not in bound:
            raise ValueError(f"Unresolved standalone binding {name}")
    compile(output, "<standalone>", "exec")
    return output


if __name__ == "__main__":
    try:
        result = inline(Path(sys.argv[1]).read_text(encoding="utf-8"))
    except (KeyError, ValueError, OSError, SyntaxError) as error:
        print(f"Standalone dependency selection failed: {error}")
        sys.exit(1)
    sys.stdout.buffer.write(result.encode("utf-8"))
