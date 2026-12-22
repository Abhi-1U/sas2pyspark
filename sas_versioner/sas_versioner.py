#!/usr/bin/env python3
"""Version repeated and self-referencing SAS datasets in their own libraries."""
from __future__ import annotations

import argparse
from bisect import bisect_right
from collections import Counter
from dataclasses import dataclass, field
import json
from pathlib import Path
import re
import sys
from zlib import crc32


@dataclass(frozen=True)
class Token:
    text: str
    start: int
    line: int

    @property
    def key(self):
        return self.text.upper()

    @property
    def end(self):
        return self.start + len(self.text)


# Keep byte-for-byte source slices between changes. Neither comments nor
# string contents are searchable for table names or statement terminators.
TOKEN = re.compile(
    r"""[\s\ufeff]+|/\*.*?\*/|%\*[^;]*;|'(?:''|[^'])*'[nN]?|"(?:""|[^"])*"[nN]?"""
    r"|%?[A-Za-z_&][A-Za-z_0-9&]*|[0-9]+|.", re.S
)
IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
INLINE = {"DATALINES", "CARDS", "PARMCARDS", "DATALINES4", "CARDS4", "PARMCARDS4"}


def statements(source: str):
    """Yield SAS statements without trivia, terminators or inline data rows."""
    lines = [m.start() for m in re.finditer("\n", source)]
    pos, tokens = 0, []
    while pos < len(source):
        start = pos
        word = TOKEN.match(source, pos).group()
        pos += len(word)
        if word[0].isspace() or word[0] == "\ufeff" or word.startswith(("/*", "%*")):
            continue
        line = bisect_right(lines, start) + 1
        if word == "*" and not tokens:
            end = source.find(";", pos)
            if end < 0:
                raise ValueError(f"line {line}: unterminated statement comment")
            pos = end + 1
            continue
        if word in {"'", '"'} or source.startswith(("/*", "%*"), start):
            raise ValueError(f"line {line}: unterminated quote or comment")
        if word != ";":
            tokens.append(Token(word, start, line))
            continue
        if not tokens:
            continue
        yield tokens
        if len(tokens) == 1 and tokens[0].key in INLINE:
            terminator = ";;;;" if tokens[0].key.endswith("4") else ";"
            end = re.compile(r"(?m)^[ \t]*" + terminator + r"[ \t]*\r?$").search(source, pos)
            if not end:
                raise ValueError(f"line {line}: missing {tokens[0].key} terminator")
            pos = end.end()
        tokens = []
    if tokens:
        raise ValueError(f"line {tokens[0].line}: missing statement terminator")


@dataclass(frozen=True)
class Ref:
    name: str                     # Case-insensitive logical identity, including libref.
    token: Token                  # Member token only, so comments around a dot survive.
    qualified: bool
    alias_at: int | None = None   # Preserve a SQL qualifier after renaming a source.


@dataclass
class Step:
    kind: str
    line: int
    reads: list[Ref] = field(default_factory=list)
    writes: list[Ref] = field(default_factory=list)
    outputs: list[Ref] = field(default_factory=list)
    sort_at: int | None = None


def top_level(tokens):
    """Ignore dataset options, nested expressions and function arguments."""
    result, depth = [], 0
    for token in tokens:
        if token.text == "(":
            depth += 1
        elif token.text == ")":
            depth -= 1
            if depth < 0:
                raise ValueError(f"line {token.line}: unexpected ')'")
        elif depth == 0:
            result.append(token)
    if depth:
        raise ValueError(f"line {tokens[0].line}: unclosed '('")
    return result


def key(tokens, i):
    return tokens[i].key if 0 <= i < len(tokens) else ""


def reference(tokens, i):
    """Read one static one- or two-level name. Never match a dynamic prefix."""
    if i >= len(tokens):
        return None, i
    qualified = key(tokens, i + 1) == "."
    library = tokens[i].key if qualified else "WORK"
    j = i + 2 if qualified else i
    if (j >= len(tokens) or not IDENT.fullmatch(library) or
            not IDENT.fullmatch(tokens[j].text) or
            key(tokens, j + 1) in {".", ":", "-", "#"}):
        return None, i
    token = tokens[j]
    return Ref(f"{library}.{token.key}", token, qualified), j + 1


class Parser:
    def __init__(self):
        self.steps = []
        self.warnings = []
        self.reserved = set()

    def warn(self, token, message):
        self.warnings.append(f"line {token.line}: {message}")

    def names(self, tokens, i, dest):
        while i < len(tokens):
            if tokens[i].text == "/" or key(tokens, i + 1) == "=":
                break
            if tokens[i].key in {"_NULL_", "_DATA_", "_LAST_"}:
                if tokens[i].key != "_NULL_":
                    self.warn(tokens[i], "implicit dataset name requires review")
                i += 1
                continue
            ref, end = reference(tokens, i)
            if ref is None:
                self.warn(tokens[i], "dynamic name, name literal or dataset list left for review")
                break
            dest.append(ref)
            i = end

    def data_statement(self, step, tokens):
        flat = top_level(tokens)
        for i, token in enumerate(flat):
            if i and flat[i-1].key not in {"THEN", "ELSE", "WHEN", "OTHERWISE"}:
                continue
            if key(flat, i+1) == "=":
                continue
            if token.key in {"SET", "MERGE", "UPDATE"}:
                self.names(flat, i+1, step.reads)
            elif token.key == "OUTPUT":
                self.names(flat, i+1, step.outputs)
            elif token.key == "MODIFY":
                self.warn(token, "MODIFY needs manual review")
        if (key(tokens, 0) in {"DECLARE", "DCL"} and key(tokens, 1) in {"HASH", "HITER"}) or any(
               t.key in {"OPEN", "EXIST", "HASH", "HITER", "EXECUTE"} and
               key(tokens, i+1) == "(" for i, t in enumerate(tokens)):
            self.warn(tokens[0], "indirect dataset access may refer to a prior version")

    def procedure(self, step, tokens, header=False):
        # A predicate such as WHERE out=orders compares two variables. Only
        # look for options on PROC headers and actual output statements.
        if not header and tokens[0].key not in {"OUTPUT", "TABLE", "TABLES"}:
            return
        flat = top_level(tokens)
        for i, token in enumerate(flat):
            if key(flat, i+1) != "=":
                continue
            if header and token.key in {"DATA", "BASE", "COMPARE"}:
                dest = step.reads
            elif token.key in {"OUT", "DUPOUT", "OUTEST", "OUTSTAT", "OUTSUM", "OUTFREQ"}:
                dest = step.writes
            else:
                continue
            ref, _ = reference(flat, i+2)
            if ref:
                dest.append(ref)
            else:
                self.warn(token, f"unresolved PROC option {token.text}=")
        if header and step.kind == "PROC SORT" and not step.reads:
            self.warn(tokens[0], "PROC SORT requires a static DATA= input for versioning")
        if header and step.kind == "PROC SORT" and step.reads and not any(
                t.key == "OUT" and key(flat, i+1) == "=" for i, t in enumerate(flat)):
            # A SORT without OUT= also replaces its input. Insert an explicit
            # destination, retaining the original options and BY statement.
            step.sort_at = tokens[-1].end
            step.writes.insert(0, step.reads[0])
        if header and step.kind in {"PROC DELETE", "PROC DATASETS", "PROC APPEND"}:
            self.warn(tokens[0], f"{step.kind} changes datasets in place. Review subsequent bindings")

    def sql(self, tokens):
        step = Step("PROC SQL", tokens[0].line)
        self.steps.append(step)
        if key(tokens, 0) == "CREATE" and key(tokens, 1) == "TABLE":
            ref, after = reference(tokens, 2)
            if ref:
                step.writes.append(ref)
                if key(tokens, after) == "LIKE":
                    source, _ = reference(tokens, after+1)
                    if source:
                        step.reads.append(source)
                    else:
                        self.warn(tokens[after], "unresolved SQL LIKE source")
            else:
                self.warn(tokens[0], "unresolved SQL CREATE TABLE destination")
        elif key(tokens, 0) not in {"SELECT", "RESET", "DESCRIBE"}:
            self.warn(tokens[0], "SQL mutation or non-query statement requires review")
            return

        # Track FROM lists separately at each depth, including nested selects.
        qualifiers = {t.key for i, t in enumerate(tokens) if key(tokens, i+1) == "."}
        clauses = {"WHERE", "GROUP", "HAVING", "ORDER", "UNION", "EXCEPT", "INTERSECT"}
        boundaries = clauses | {"JOIN", "LEFT", "RIGHT", "FULL", "INNER", "OUTER", "CROSS", "ON"}
        depths, depth = set(), 0
        for i, token in enumerate(tokens):
            word = token.key
            if word == "(":
                depth += 1
            elif word == ")":
                depths.discard(depth)
                depth -= 1
            elif word in clauses:
                depths.discard(depth)
            elif word in {"FROM", "JOIN"} or (word == "," and depth in depths):
                depths.add(depth)
                if key(tokens, i+1) == "(":
                    continue
                ref, j = reference(tokens, i+1)
                if not ref:
                    self.warn(token, "dynamic or unsupported SQL source requires review")
                    continue
                if key(tokens, j) == "(":
                    nested = 1
                    j += 1
                    while j < len(tokens) and nested:
                        nested += (tokens[j].text == "(") - (tokens[j].text == ")")
                        j += 1
                following = key(tokens, j)
                aliased = IDENT.fullmatch(following) and following not in boundaries
                if ref.token.key in qualifiers and not aliased:
                    ref = Ref(ref.name, ref.token, ref.qualified, tokens[j-1].end)
                step.reads.append(ref)

    def parse(self, source):
        current, macro_depth = None, 0
        library_paths = {}
        for tokens in statements(source):
            # A.X_step_1 reserves that member in A only. Also reserve names in
            # later statements and skipped macro bodies before allocating any.
            for i, token in enumerate(tokens):
                if IDENT.fullmatch(token.text):
                    library = tokens[i-2].key if i >= 2 and tokens[i-1].text == "." else "WORK"
                    self.reserved.add(f"{library}.{token.key}")
            first = tokens[0]
            word = first.key
            if word == "%MACRO":
                macro_depth += 1
                self.warn(first, "macro definition skipped. Review dataset references after expansion")
            if macro_depth:
                macro_depth -= word == "%MEND"
                continue
            if (word == "LIBNAME" and key(tokens, 1) == "USER") or (
                    word == "OPTIONS" and any(t.key == "USER" and key(tokens, i+1) == "="
                                              for i, t in enumerate(tokens))):
                self.warn(first, "default library may differ from WORK. Qualify one-level names before rewriting")
            elif word == "LIBNAME" and len(tokens) >= 3 and tokens[2].text.startswith(("'", '"')):
                # Binding is by libref. Simple path aliases or reassignment
                # can invalidate that assumption even in static SAS programs.
                library = tokens[1].key
                path = tokens[2].text[1:-1].rstrip("/\\")
                if library in library_paths and library_paths[library] != path:
                    self.warn(first, f"LIBNAME {library} changes paths. Check versioned references")
                for other, prior in library_paths.items():
                    if other != library and prior == path:
                        self.warn(first, f"LIBNAME {library} and {other} share a path. Check dataset aliases")
                        break
                library_paths[library] = path
            elif word in {"RUN", "QUIT"} and key(tokens, 1) != "=":
                if key(tokens, 1) == "CANCEL" and self.steps and self.steps[-1] is current:
                    self.steps.pop()
                if word == "QUIT" or not current or current.kind != "PROC SQL":
                    current = None
            elif word == "DATA" and key(tokens, 1) != "=":
                current = Step("DATA", first.line)
                self.steps.append(current)
                flat = top_level(tokens)
                self.names(flat, 1, current.writes)
                if any(t.key == "VIEW" and key(flat, i+1) == "=" for i, t in enumerate(flat)):
                    self.warn(first, "DATA step view references require manual review")
                if not current.writes and len(tokens) == 1:
                    self.warn(first, "DATA with an implicit destination requires review")
            elif word == "PROC" and key(tokens, 1) != "=":
                current = Step("PROC " + key(tokens, 1), first.line)
                if current.kind != "PROC SQL":
                    self.steps.append(current)
                    self.procedure(current, tokens, header=True)
            elif word.startswith("%"):
                if word not in {"%LET", "%GLOBAL", "%LOCAL", "%PUT"}:
                    self.warn(first, "macro or include may read or replace tables. Review after expansion")
            elif current and current.kind == "DATA":
                self.data_statement(current, tokens)
            elif current and current.kind == "PROC SQL":
                self.sql(tokens)
            elif current:
                self.procedure(current, tokens)
        if macro_depth:
            raise ValueError("unterminated %MACRO definition")
        return self.steps


def version_name(dataset, number, reserved):
    """Allocate a valid member name even for long names and existing suffixes."""
    library, base = dataset.split(".", 1)
    while True:
        suffix = f"_step_{number}"
        stem = base
        if len(stem) + len(suffix) > 32:
            tag = f"_{crc32(base.encode('ascii')):08x}"
            stem = base[:32-len(suffix)-len(tag)] + tag
        candidate = f"{library}.{stem}{suffix}"
        if candidate.upper() not in reserved:
            reserved.add(candidate.upper())
            return candidate, number
        number += 1


def rewrite(source: str, *, all_work: bool = False, work_only: bool = False) -> tuple[str, dict]:
    """Return rewritten SAS and a JSON-compatible version map for one program."""
    parser = Parser()
    steps = parser.parse(source)
    counts = Counter(ref.name for step in steps for ref in step.writes)
    selected = set()
    for step in steps:
        inputs = {src.name for src in step.reads}
        for ref in step.writes:
            is_work = ref.name.startswith("WORK.")
            needs_version = counts[ref.name] > 1 or ref.name in inputs or (all_work and is_work)
            if not needs_version:
                continue
            if work_only and not is_work:
                parser.warn(ref.token, f"repeated or in-place permanent output {ref.name} left unchanged")
            else:
                selected.add(ref.name)
    counters, latest, edits, history = Counter(), {}, [], []

    def replace(ref, name):
        replacement = name.split(".", 1)[1] if ref.qualified else name
        edits.append((ref.token.start, ref.token.end, replacement))
        if ref.alias_at is not None:
            edits.append((ref.alias_at, ref.alias_at, " AS " + ref.token.text))

    for step in steps:
        # Resolve every read before publishing any output of this step.
        reads, pending = [], {}
        for ref in step.reads:
            reads.append(latest.get(ref.name, ref.name))
            if ref.name in latest:
                replace(ref, latest[ref.name])
        for ref in step.writes:
            if ref.name not in selected:
                continue
            if ref.name in pending:
                raise ValueError(f"line {ref.token.line}: duplicate output {ref.name}")
            name, number = version_name(ref.name, counters[ref.name]+1, parser.reserved)
            counters[ref.name] = number
            pending[ref.name] = name
            if step.sort_at is not None and ref is step.reads[0]:
                edits.append((step.sort_at, step.sort_at, " OUT=" + name))
            else:
                replace(ref, name)
        for ref in step.outputs:
            if ref.name in pending:
                replace(ref, pending[ref.name])
        if pending or any(ref.name in latest for ref in step.reads):
            history.append({"line": step.line, "kind": step.kind, "reads": reads, "versions": pending})
        latest.update(pending)

    chunks, pos = [], 0
    for start, end, text in sorted(edits):
        if start < pos:
            raise ValueError("ambiguous overlapping dataset references")
        chunks.extend((source[pos:start], text))
        pos = end
    chunks.append(source[pos:])
    return "".join(chunks), {"latest": latest, "steps": history, "warnings": parser.warnings}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path, nargs="?", help="default: INPUT.versioned.sas")
    parser.add_argument("--map", type=Path, metavar="JSON", help="write the step bindings and latest names")
    parser.add_argument("--all-work", action="store_true", help="also version single-write WORK tables")
    parser.add_argument("--work-only", action="store_true", help="leave permanent outputs unchanged and flag overwrites for review")
    parser.add_argument("--strict", action="store_true", help="stop before writing if a review warning occurs")
    parser.add_argument("--encoding", default="utf-8", help="file encoding, default utf-8")
    parser.add_argument("--force", action="store_true", help="replace existing output files, never the input")
    args = parser.parse_args(argv)
    output = args.output or args.input.with_suffix(".versioned.sas")
    paths = [args.input, output] + ([args.map] if args.map else [])
    try:
        for i, path in enumerate(paths):
            for earlier in paths[:i]:
                if path.resolve() == earlier.resolve() or (
                        path.exists() and earlier.exists() and path.samefile(earlier)):
                    parser.error("input, output and map must be different files")
            if i and path.exists() and not args.force:
                parser.error(f"{path} exists. Use --force to replace an output")
            if i and (not path.parent.is_dir() or path.is_dir()):
                parser.error(f"invalid output path {path}")
        text = args.input.read_bytes().decode(args.encoding)
        result, report = rewrite(text, all_work=args.all_work, work_only=args.work_only)
        for message in report["warnings"]:
            print("REVIEW", message, file=sys.stderr)
        if args.strict and report["warnings"]:
            parser.error("review warnings found. No output written")
        mode = "wb" if args.force else "xb"
        encoded = result.encode(args.encoding)
        with output.open(mode) as stream:
            stream.write(encoded)
        if args.map:
            with args.map.open(mode) as stream:
                stream.write((json.dumps(report, indent=2) + "\n").encode())
        count = sum(len(s["versions"]) for s in report["steps"])
        print(f"Wrote {output} ({count} version{'s' if count != 1 else ''})")
        for name, latest in report["latest"].items():
            print(f"{name} -> {latest}")
        if any(not name.startswith("WORK.") for name in report["latest"]):
            print("Versioned permanent outputs use new names. Publish them separately if other jobs need the original names.")
    except (OSError, ValueError, LookupError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
