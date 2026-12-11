"""Conservative SQLGlot post-processing for generated SAS2SQL statements."""

from difflib import SequenceMatcher
import struct
import sys

try:
    import sqlglot
    from sqlglot import Dialect, exp
    from sqlglot.errors import ErrorLevel, SqlglotError
    from sqlglot.optimizer import optimize
    from sqlglot.optimizer.merge_subqueries import merge_subqueries
except ModuleNotFoundError as error:
    if error.name != "sqlglot":
        raise
    sys.exit("SQLGlot is required for --sql-optimizer sqlglot. Install it with python3 -m pip install sqlglot==26.33.0.")


DIALECTS = {
    "spark": "spark", "pyspark": "spark", "postgres": "postgres",
    "postgresql": "postgres", "sqlserver": "tsql", "oracle": "oracle",
    "snowflake": "snowflake",
}
QUERY_ARGS = {"expressions", "from", "from_"}


def has_only(node, keys):
    return all(key in keys or not value for key, value in node.args.items())


def plain_alias(alias):
    return isinstance(alias, exp.TableAlias) and isinstance(alias.this, exp.Identifier) and not alias.columns


def output_names(query):
    names = []
    for item in query.expressions:
        name = item.args.get("alias") if isinstance(item, exp.Alias) else item.this
        if not isinstance(name, exp.Identifier):
            return None
        names.append(name)
    if len({name.name.casefold() for name in names}) == len(names):
        return names


def projection_signature(query, *, outer=True):
    """Describe a single table and its ordered output columns and casts."""
    if not isinstance(query, exp.Select) or not has_only(query, QUERY_ARGS):
        return None
    source = query.args.get("from") or query.args.get("from_")
    if not isinstance(source, exp.From) or not has_only(source, {"this"}):
        return None
    source = source.this
    if isinstance(source, exp.Subquery):
        alias = source.args.get("alias")
        if not plain_alias(alias) or not has_only(source, {"this", "alias"}):
            return None
        underlying = projection_signature(source.this, outer=False)
        if underlying is None:
            return None
        table, columns = underlying
        available = dict(columns)
    elif isinstance(source, exp.Table):
        alias = source.args.get("alias")
        if not has_only(source, {"this", "db", "catalog", "alias"}) or not isinstance(source.this, exp.Identifier):
            return None
        if alias and not plain_alias(alias):
            return None
        table = source.copy()
        table.set("alias", None)
        available = None
    else:
        return None
    qualifier = alias.this if alias else source.this
    names = output_names(query)
    if not names:
        return None
    projection = []
    for name, item in zip(names, query.expressions):
        value = item.this if isinstance(item, exp.Alias) else item
        cast = None
        if outer and isinstance(item, exp.Alias) and isinstance(value, exp.Cast):
            if not has_only(value, {"this", "to"}) or not isinstance(value.to, exp.DataType):
                return None
            cast = value.copy()
            value = value.this
        if not isinstance(value, exp.Column) or not has_only(value, {"this", "table"}):
            return None
        if not isinstance(value.this, exp.Identifier):
            return None
        if value.table and value.args.get("table") != qualifier:
            return None
        column = exp.Column(this=value.this.copy()) if available is None else available.get(value.this)
        if column is None:
            return None
        if cast is not None:
            cast.set("this", column.copy())
        projection.append((name, cast if cast is not None else column))
    return table, projection


def token_spans(tokens):
    if tokens and tokens[-1].token_type.name == "SEMICOLON":
        tokens = tokens[:-1]
    # A single Spark literal like 1D may have several SQLGlot tokens.
    return list(dict.fromkeys((token.start, token.end + 1) for token in tokens))


def token_spellings(sql, spans):
    return [sql[first:last] for first, last in spans]


def transfer_layout(raw, original_spans, pretty, pretty_spans):
    """Borrow whitespace between identical adjacent tokens without copying SQL."""
    original = token_spellings(raw, original_spans)
    formatted = token_spellings(pretty, pretty_spans)
    matcher = SequenceMatcher(None, original, formatted)
    result, position = [], 0
    for before, after, count in matcher.get_matching_blocks():
        for offset in range(1, count):
            first = original_spans[before + offset - 1][1]
            last = original_spans[before + offset][0]
            gap = pretty[pretty_spans[after + offset - 1][1]:pretty_spans[after + offset][0]]
            if first <= last and not gap.strip() and not raw[first:last].strip() and gap != raw[first:last]:
                result.extend((raw[position:first], gap))
                position = last
    result.append(raw[position:])
    return "".join(result)


def parse_statement(sql, dialect):
    statements = sqlglot.parse(sql, read=dialect)
    if len(statements) == 1 and not isinstance(statements[0], exp.Command):
        return statements[0]


def select_source(query):
    source = query.args.get("from") or query.args.get("from_")
    return source.this if isinstance(source, exp.From) else None


def subquery_bounds(tokens, subquery):
    """Find the text of the parentheses before a verified subquery alias."""
    alias = subquery.args["alias"].this.meta.get("start")
    for i, token in enumerate(tokens):
        if token.start == alias and i >= 2 and tokens[i - 1].text.upper() == "AS":
            end = tokens[i - 2]
            if end.token_type.name != "R_PAREN":
                return None
            depth = 0
            for previous in reversed(tokens[:i - 1]):
                kind = previous.token_type.name
                if kind == "R_PAREN":
                    depth += 1
                elif kind == "L_PAREN":
                    depth -= 1
                    if depth == 0:
                        return previous.start, end.end + 1
    return None


def merge_spark_output(raw, tokens, tree, render, tokenize):
    """Merge the compiler's output casts with a rename-only projection."""
    if not isinstance(tree, exp.Create) or tree.kind != "TABLE" or not isinstance(tree.expression, exp.Select):
        return None
    output = select_source(tree.expression)
    if not isinstance(output, exp.Subquery) or output.alias != "__sas_output" or not isinstance(output.this, exp.Select):
        return None
    inner = select_source(output.this)
    if not isinstance(inner, exp.Subquery) or inner.alias != "calculated_values" or not plain_alias(inner.args.get("alias")):
        return None
    bounds = subquery_bounds(tokens, inner)
    if not bounds:
        return None
    first, last = bounds
    opaque_name = "`__sas_sqlglot_input`"
    masked = raw[:first] + opaque_name + raw[last:]
    shell = parse_statement(masked, "spark")
    if not isinstance(shell, exp.Create):
        return None
    baseline = render(shell, pretty=False)
    if token_spellings(masked, token_spans(tokenize(masked))) != token_spellings(baseline, token_spans(tokenize(baseline))):
        return None

    query = shell.expression
    projection = select_source(query).this
    order = projection.args.get("order")
    projection.set("order", None)
    passthrough = projection_signature(projection, outer=False)
    signature = projection_signature(query)
    if passthrough is None or signature is None:
        return None
    rewritten = optimize(query, dialect="spark", rules=(merge_subqueries,))
    relation = select_source(rewritten)
    if not isinstance(relation, exp.Table) or relation.alias != inner.alias:
        return None
    if projection_signature(rewritten) != signature:
        return None
    if order:
        # ORDER BY in the original inner projection sees values before casts.
        # The qualified input references keep that ordering after the merge.
        renamed = dict(passthrough[1])
        moved = order.copy()
        for term in moved.expressions:
            key = term.this
            if not isinstance(key, exp.Column) or not has_only(key, {"this"}) or key.this not in renamed:
                return None
            term.set("this", exp.Column(this=renamed[key.this].this.copy(),
                                        table=relation.args["alias"].this.copy()))
        rewritten.set("order", moved)
    shell.set("expression", rewritten)
    proposed = render(shell, pretty=True)
    if proposed.count(opaque_name) != 1 or parse_statement(proposed, "spark") != shell:
        return None
    proposed = proposed.replace(opaque_name, raw[first:last], 1)
    relation.replace(inner.copy())
    if parse_statement(proposed, "spark") != shell:
        return None
    return proposed + (";" if raw.rstrip().endswith(";") else "")


def postprocess(raw, dialect, preserve_layout=False):
    """Return SQL and an optional reason when we keep the original text."""
    def render(tree, *, pretty):
        return tree.sql(dialect=dialect, pretty=pretty, unsupported_level=ErrorLevel.RAISE)

    try:
        tokenize = Dialect.get_or_raise(dialect).tokenize
        tokens = tokenize(raw)
        if any(token.comments or token.token_type.name == "HINT" for token in tokens):
            return raw, "SQL comments or hints were kept in place"
        tree = parse_statement(raw, dialect)
        if tree is None:
            return raw, "expected one parsed SQL statement"
        if dialect == "spark":
            merged = merge_spark_output(raw, tokens, tree, render, tokenize)
            if merged:
                return merged, None
        baseline = render(tree, pretty=True)
        original_spans, pretty_spans = token_spans(tokens), token_spans(tokenize(baseline))
        original_tokens = token_spellings(raw, original_spans)
        if (original_tokens != token_spellings(baseline, pretty_spans) or
                parse_statement(baseline, dialect) != tree):
            if preserve_layout:
                return raw, "Kept the compiler's layout because SQLGlot changed tokens on round-trip"
            laid_out = transfer_layout(raw, original_spans, baseline, pretty_spans)
            if (laid_out != raw and original_tokens == token_spellings(laid_out, token_spans(tokenize(laid_out)))
                    and parse_statement(laid_out, dialect) == tree):
                return laid_out, "Applied layout only because SQLGlot changed tokens on round-trip"
            return raw, "SQLGlot could not round-trip the original SQL without token changes"

        result = None if preserve_layout else baseline
        is_ctas = isinstance(tree, exp.Create) and tree.kind == "TABLE"
        query = tree.expression if is_ctas else tree
        signature = projection_signature(query)
        if signature is not None and query.find(exp.Subquery):
            rewritten = optimize(query, dialect=dialect, rules=(merge_subqueries,))
            if rewritten != query and projection_signature(rewritten) == signature:
                candidate = tree.copy()
                if is_ctas:
                    candidate.set("expression", rewritten)
                else:
                    candidate = rewritten
                proposed = render(candidate, pretty=True)
                if parse_statement(proposed, dialect) == candidate:
                    result = proposed
        if result:
            return result + (";" if raw.rstrip().endswith(";") else ""), None
        return raw, "No eligible SQLGlot rewrite"
    except (SqlglotError, RecursionError, NotImplementedError) as error:
        return raw, f"SQLGlot kept the original statement ({type(error).__name__})"


def read_fields(stream):
    while header := stream.read(4):
        size, = struct.unpack(">I", header)
        value = stream.read(size)
        if len(value) != size:
            raise ValueError("Incomplete SQLGlot input record")
        yield value


def write_field(data, stream):
    stream.write(struct.pack(">I", len(data)))
    stream.write(data)


def main():
    dialect = DIALECTS[sys.argv[1]]
    preserve_layout = "--preserve-layout" in sys.argv[3:]
    with open(sys.argv[2], "rb") as stream:
        for raw in read_fields(stream):
            try:
                sql, note = postprocess(raw.decode("utf-8"), dialect, preserve_layout)
                result = sql.encode("utf-8")
            except UnicodeDecodeError:
                result, note = raw, "SQLGlot received a statement outside UTF-8"
            write_field(result, sys.stdout.buffer)
            write_field((note or "").encode("utf-8"), sys.stdout.buffer)


if __name__ == "__main__":
    main()
