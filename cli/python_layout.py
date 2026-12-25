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

"""Wrap generated Python at existing expression boundaries, without executing it."""

import ast
from io import StringIO
import sys
import tokenize


_WIDTH = 100
_OPEN = "([{"
_CLOSE = ")]}"


class _Statement:
    """Token spans for one logical line, including any implicit continuations."""

    def __init__(self, tokens, lines, offsets, source):
        self.tokens = tokens
        self.lines = lines
        self.offsets = offsets
        self.source = source
        self.close = {}
        stack = []
        for i, token in enumerate(tokens):
            if token.type != tokenize.OP:
                continue
            if token.string in _OPEN:
                stack.append(i)
            elif token.string in _CLOSE:
                self.close[stack.pop()] = i

    def span(self, start, stop):
        left, col = self.tokens[start].start
        right, end = self.tokens[stop - 1].end
        return self.offsets[left] + col, self.offsets[right] + end

    def render(self, start, stop, indent, enclosed=False):
        """Keep short expressions intact. Only break inside existing brackets."""
        lo, hi = self.span(start, stop)
        original = self.source[lo:hi]
        if "\n" in original:
            # The caller may have introduced a new nesting level around an
            # already multiline expression. Rebase its existing indentation.
            first = self.lines[self.tokens[start].start[0]]
            old = first[:len(first) - len(first.lstrip())]
            original = original.replace("\n" + old, "\n" + indent)
        if all(len(line) <= _WIDTH for line in (indent + original).split("\n")):
            return original
        # Keep a row of inline data together when its fixed-width fields
        # exceed the margin by just a few spaces.
        if (len(indent) + len(original) <= _WIDTH + 12 and original.startswith("(")
                and all(t.type in (tokenize.STRING, tokenize.NUMBER)
                        or t.string in ("(", ")", ",", "-", "None")
                        for t in self.tokens[start:stop])):
            return original

        commas, logical, chain, groups = [], [], [], []
        in_lambda = False
        i = start
        while i < stop:
            value = self.tokens[i].string
            if i in self.close and self.close[i] < stop:
                end = self.close[i]
                if i + 1 < end:
                    groups.append((i, end))
                i = end
            elif value == "lambda":
                in_lambda = True
            elif value == ":":
                in_lambda = False
            elif value == "," and not in_lambda and i + 1 < stop:
                commas.append(i + 1)
            elif value in ("|", "&", "or", "and") and i > start:
                logical.append(i)
            elif value == "." and i > start and self.tokens[i - 1].string in _CLOSE:
                chain.append(i)
            i += 1

        newline = "\n" + indent
        cuts = commas or logical or chain
        if enclosed and cuts:
            parts = []
            for a, b in zip([start] + cuts, cuts + [stop]):
                item = self.render(a, b, indent, True)
                if parts and item.startswith((".alias(", ".cast(")):
                    tail = parts[-1].rsplit("\n", 1)[-1]
                    if len(indent) + len(tail.lstrip()) + len(item) <= _WIDTH:
                        parts[-1] += item
                        continue
                parts.append(item)
            return newline.join(parts)
        if not groups:
            return original
        # Keep the longest argument list together as a unit. Recursing on
        # both sides also handles long chains outside implicit continuation.
        left, right = max(groups, key=lambda pair: pair[1] - pair[0])
        inner = indent + "    "
        return (
            self.render(start, left + 1, indent)
            + "\n" + inner + self.render(left + 1, right, inner, True)
            + newline + self.render(right, stop, indent)
        )


def format_python(source: str) -> str:
    """Apply whitespace-only wrapping and return the original on any AST change."""
    lines = [""] + source.split("\n")
    if not any(len(line) > _WIDTH for line in lines):
        return source
    # Token positions are 1-based for lines and 0-based for columns.
    offsets = [0, 0]
    for line in lines[1:-1]:
        offsets.append(offsets[-1] + len(line) + 1)
    output = []
    cursor = 0
    tokens = []
    protected = False
    try:
        before = ast.dump(ast.parse(source))
        for tok in tokenize.generate_tokens(StringIO(source).readline):
            if tok.type in (tokenize.NL, tokenize.INDENT, tokenize.DEDENT, tokenize.ENDMARKER):
                continue
            if tok.type == tokenize.COMMENT:
                # Preserve inline comments and directives in their exact position.
                protected = protected or bool(tokens)
            elif tok.type == tokenize.NEWLINE:
                if tokens and not protected:
                    first, col = tokens[0].start
                    last = tokens[-1].end[0]
                    if any(len(lines[n]) > _WIDTH for n in range(first, last + 1)):
                        row = _Statement(tokens, lines, offsets, source)
                        start, end = row.span(0, len(tokens))
                        if "\\\n" not in source[start:end]:
                            output.append(source[cursor:start])
                            output.append(row.render(0, len(tokens), lines[first][:col]))
                            cursor = end
                tokens = []
                protected = False
            else:
                # Triple-quoted SQL and interpolated literals must stay byte
                # identical, even when they contain Python-looking syntax.
                if tok.start[0] != tok.end[0] or tokenize.tok_name[tok.type] in (
                    "FSTRING_START", "TSTRING_START"
                ):
                    protected = True
                tokens.append(tok)
        if output:
            result = "".join(output) + source[cursor:]
            if ast.dump(ast.parse(result)) == before:
                return result
    except (SyntaxError, tokenize.TokenError, RecursionError):
        pass
    return source


if __name__ == "__main__":
    # Avoid universal newline translation inside embedded SQL strings.
    sys.stdout.buffer.write(format_python(sys.stdin.buffer.read().decode("utf-8")).encode("utf-8"))
