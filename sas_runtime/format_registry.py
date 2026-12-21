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

"""Canonical format definitions. Run this file to refresh the packaged Lua table."""
import re
from pathlib import Path

# family -> (directions, minimum width, maximum width, default width, max decimals)
SPECS = {
    "": ("io", 1, 32, 0, 31), "COMMA": ("io", 1, 32, 6, 31),
    "Z": ("o", 1, 32, 0, 31), "BEST": ("io", 1, 32, 12, 0),
    "DOLLAR": ("o", 2, 32, 6, 31), "PERCENT": ("o", 4, 32, 6, 31),
    "$": ("io", 1, 32767, 0, 0), "$CHAR": ("io", 1, 32767, 0, 0),
    "$UPCASE": ("o", 1, 32767, 0, 0),
    "TIME": ("o", 2, 20, 8, 19), "DATETIME": ("o", 16, 40, 16, 9),
    "WORDDATE": ("o", 3, 32, 18, 0), "COMMAX": ("io", 1, 32, 6, 31),
    "NLMNY": ("o", 1, 32, 9, 31),
    "ANYDTDTE": ("i", 5, 32, 9, 0),
}
# Informat widths differ from output widths.
INPUT_SPECS = {name: ("i", lo, hi, default, 0) for name, lo, hi, default in (
    ("DATETIME", 13, 40, 18), ("TIME", 5, 32, 8))}
INPUT_SPECS.update({name: ("i", 1, 32, 6, 31) for name in ("DOLLAR", "PERCENT")})
# Symbol prefix, suffix, grouping separator, decimal point.
LOCALES = {"en_US": ("$", "", ",", "."), "en_GB": ("£", "", ",", "."),
           "de_DE": ("", " €", ".", ","), "fr_FR": ("", " €", " ", ",")}
CLOCK = r"^([+-]?)([0-9]{1,6})[:.]([0-5]?[0-9])(?:[:.]([0-5]?[0-9](?:[.][0-9]+)?))? *(AM|PM)?$"
STAMP = r"^([0-9]{1,2}[- ]?[A-Z]{3}[- ]?(?:[0-9]{4}|[0-9]{2}))[: ]+(.+)$"

# Spark patterns, also translated to strftime by the dynamic kernel.
DATES = {
    "DATE": {5: "ddMMM", 6: "ddMMM", 7: "ddMMMyy", 8: "ddMMMyy",
             9: "ddMMMyyyy", 10: "ddMMMyyyy", 11: "dd-MMM-yyyy"},
    "MONYY": {5: "MMMyy", 6: "MMMyy", 7: "MMMyyyy"},
    "YYMMDD": {6: "yyMMdd", 8: "yy-MM-dd", 10: "yyyy-MM-dd"},
    "YYMMDDN": {6: "yyMMdd", 8: "yyyyMMdd"},
    "E8601DA": {10: "yyyy-MM-dd"}, "MMDDYY": {8: "MM/dd/yy", 10: "MM/dd/yyyy"},
    "DDMMYY": {8: "dd/MM/yy", 10: "dd/MM/yyyy"},
}
for _name, _patterns in DATES.items():
    SPECS[_name] = ("io", min(_patterns), max(_patterns),
                    {"DATE": 7, "MONYY": 5}.get(_name, max(_patterns)), 0)


# Additional Spark date patterns supported by idiomatic compilation.
# Keep output-only separators separate from the input parsing rules.
EXTRA_DATES = {
    "B8601DA": {8: "yyyyMMdd"}, "YEAR": {2: "yy", 4: "yyyy"},
    "JULIAN": {5: "yyDDD", 7: "yyyyDDD"}, "JULDAY": {3: "DDD"},
    # Use a punctuation placeholder for literal M in Spark date patterns.
    "YYMM": {5: "yy#MM", 6: "yy#MM", 7: "yyyy#MM"},
    "MMYY": {5: "MM#yy", 6: "MM#yy", 7: "MM#yyyy"},
}
for _suffix, _sep in {"B": " ", "C": ":", "D": "-", "N": "", "P": ".", "S": "/"}.items():
    for _family, _parts in (("YYMM", "ym"), ("MMYY", "my"), ("YYMMDD", "ymd"),
                            ("DDMMYY", "dmy"), ("MMDDYY", "mdy")):
        _name = _family + _suffix
        if _name in DATES:
            continue
        _patterns = {}
        for _year in ("yy", "yyyy"):
            _tokens = {"y": _year, "m": "MM", "d": "dd"}
            _pattern = _sep.join(_tokens[c] for c in _parts)
            _patterns[len(_pattern)] = _pattern
        EXTRA_DATES[_name] = _patterns
for _name, _patterns in EXTRA_DATES.items():
    DATES[_name] = _patterns
    _default = {"JULIAN": 5}.get(_name, 8 if 10 in _patterns else max(_patterns))
    SPECS[_name] = ("io" if _name == "B8601DA" else "o", min(_patterns), max(_patterns), _default, 0)


def parse(fmt, reading):
    match = re.fullmatch(r"([BE]8601DA|[A-Z$]*)(\d*)\.(\d*)", fmt)
    if match and match[1] in SPECS:
        family = match[1]
        modes, lo, hi, default, maximum = INPUT_SPECS.get(family, SPECS[family]) if reading else SPECS[family]
        w = int(match[2] or (32 if reading and family == "BEST" else default))
        d = int(match[3] or 0)
        if (("i" if reading else "o") in modes and lo <= w <= hi and d <= maximum and d < w
                and (family not in DATES or w in DATES[family])
                and not (reading and family == "DATE" and w < 7)
                and not (d and family in ("TIME", "DATETIME") and w < (9 if family == "TIME" else 17) + d)):
            return family, w, d
    raise ValueError(f"Unsupported SAS {'informat' if reading else 'format'}: {fmt}")



def date_rules(family, width, style):
    """Return anchored patterns and rewrites to yyyy-MM-dd or yy-MM-dd."""
    iso = (r"^([0-9]{4})[-/.]([0-9]{1,2})[-/.]([0-9]{1,2})$", "$1-$2-$3")
    compact = (r"^([0-9]{4})([0-9]{2})([0-9]{2})$", "$1-$2-$3")
    short = (r"^([0-9]{2})([0-9]{2})([0-9]{2})$", "$1-$2-$3")
    ymd = (r"^([0-9]{2})[-/.]([0-9]{1,2})[-/.]([0-9]{1,2})$", "$1-$2-$3")
    named = (r"^([0-9]{1,2})[- ]?([A-Z]{3})[- ]?([0-9]{2}|[0-9]{4})$", "$3-$2-$1")
    us = (r"^([0-9]{1,2})[-/.]([0-9]{1,2})[-/.]([0-9]{2}|[0-9]{4})$", "$3-$1-$2")
    eu = (us[0], "$3-$2-$1")
    if family == "ANYDTDTE":
        rules = [compact, iso, named, (r"^([A-Z]{3})[ ]([0-9]{1,2}),?[ ]([0-9]{2}|[0-9]{4})$", "$3-$1-$2")]
        if style == "YMD":
            rules.append(ymd)
        rules.extend([eu, us] if style == "DMY" else [us, eu])
        rules.append((short[0], {"MDY": "$3-$1-$2", "DMY": "$3-$2-$1", "YMD": "$1-$2-$3"}[style]))
        return rules
    if family == "MONYY":
        return [(r"^([A-Z]{3})([0-9]{2}|[0-9]{4})$", "$2-$1-01")]
    if family == "DATE":
        return [named]
    if family in ("YYMMDDN", "B8601DA"):
        return [compact if width == 8 else short]
    if family == "YYMMDD":
        if width == 6:
            return [short]
        return [compact, ymd, short] if width == 8 else [iso, compact, ymd, short]
    if family in ("DDMMYY", "MMDDYY"):
        rule = eu if family == "DDMMYY" else us
        return [rule, (r"^([0-9]{2})([0-9]{2})([0-9]{2}|[0-9]{4})$", rule[1])]
    return [(r"^([0-9]{4})-([0-9]{2})-([0-9]{2})$", "$1-$2-$3")]


def validate_options(datestyle, yearcutoff):
    if datestyle not in ("MDY", "DMY", "YMD") or type(yearcutoff) is not int or not 1000 <= yearcutoff <= 9900:
        raise ValueError("Expected MDY, DMY or YMD and a YEARCUTOFF between 1000 and 9900")

def lua_source():
    # Preserve the module's license when rebuilding the Lua registry.
    header = Path(__file__).read_text(encoding="utf-8").split("\n\n", 1)[0]
    lines = [line.replace("#", "--", 1) for line in header.splitlines()]
    lines.extend(["", "-- Generated by sas_runtime/format_registry.py. Edit the Python definitions.", "return {"])
    for name, (modes, lo, hi, default, maximum) in SPECS.items():
        dates = ", ".join(f"[{w}]='{v}'" for w, v in DATES.get(name, {}).items())
        extra = ", dates={" + dates + "}" if dates else ""
        if name in EXTRA_DATES and name != "YYMMN":
            extra += ", idiomatic=true"
        lines.append(f"  ['{name}']={{modes='{modes}', min={lo}, max={hi}, default={default}, decimals={maximum}{extra}}},")
    lines.extend([f"  clock='{CLOCK}', stamp='{STAMP}',", "  locales={"])
    for key, values in LOCALES.items():
        quoted = ", ".join("'" + v + "'" for v in values)
        lines.append(f"    {key}={{{quoted}}},")
    lines.append("  }, inputs={")
    for name, (modes, lo, hi, default, maximum) in INPUT_SPECS.items():
        lines.append(f"    {name}={{modes='i', min={lo}, max={hi}, default={default}, decimals={maximum}}},")
    lines.append("  }, rules={")
    for family, widths in {**DATES, "ANYDTDTE": [0]}.items():
        if "i" not in SPECS[family][0]:
            continue
        for width in widths:
            for style in (["MDY", "DMY", "YMD"] if family == "ANYDTDTE" else [""]):
                key = family + (style or str(width))
                rules = ", ".join("{'" + regex + "', '" + replacement + "'}" for regex, replacement in date_rules(family, width, style))
                lines.append(f"    {key}={{{rules}}},")
    return "\n".join(lines + ["  }", "}", ""])


if __name__ == "__main__":
    target = Path(__file__).resolve().parents[1] / "src/sas2pyspark/dialects/format_registry.lua"
    target.write_text(lua_source())
