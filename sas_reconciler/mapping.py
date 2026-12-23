"""Resolve columns once, retaining the original labels for audit and display."""

from __future__ import annotations

import re
from dataclasses import dataclass

_NUMBERS = {"tinyint", "smallint", "integer", "bigint", "real", "double"}
_DECIMAL = re.compile(r"decimal\((\d+),\s*(\d+)\)")
_TEXT = re.compile(r"(?:var)?char(?:\(\d+\))?")


def quote(name: str) -> str:
    """Quote a single identifier, including any embedded punctuation."""
    if not isinstance(name, str) or not name.strip() or "\x00" in name:
        raise ValueError(f"Invalid identifier {name!r}")
    return '"' + name.replace('"', '""') + '"'


def _index(items):
    by_name = {}
    for name, kind in items:
        quote(name)
        if name.casefold() in by_name:
            raise ValueError(f"Ambiguous column {name!r} (case-insensitive matching)")
        by_name[name.casefold()] = (name, kind.lower())
    return by_name


@dataclass(frozen=True)
class Column:
    alias: str
    sas: str
    trino: str
    kind: str
    trino_type: str

    @property
    def sql_type(self):
        # Only generated types enter SQL. Do not interpolate DB metadata.
        if self.kind == "character":
            return "VARCHAR"
        if self.trino_type in ("double", "real"):
            return "DOUBLE"
        decimal = _DECIMAL.fullmatch(self.trino_type)
        scale = int(decimal[2]) if decimal else 0
        return f"DECIMAL(38,{scale})"


def resolve(config, sas_types, trino_types):
    """Return key, numeric and character mappings. An explicit map selects a subset."""
    sas = _index(sas_types.items())
    trino = _index(trino_types)
    used_sas, used_trino = set(), set()
    keys, numeric, character = [], [], []

    def pair(left, right, role):
        quote(left)
        quote(right)
        a, b = left.casefold(), right.casefold()
        if a not in sas:
            raise ValueError(f"Unknown SAS column {left!r}")
        if b not in trino:
            raise ValueError(f"Unknown Trino column {right!r}")
        if a in used_sas or b in used_trino:
            raise ValueError(f"Duplicate mapping or key reuse for {left!r} / {right!r}")
        used_sas.add(a)
        used_trino.add(b)
        source, raw = sas[a]
        target, dtype = trino[b]
        kind = "character" if raw == "string" else "numeric"
        if _TEXT.fullmatch(dtype):
            expected = "character"
        elif dtype in _NUMBERS or _DECIMAL.fullmatch(dtype):
            expected = "numeric"
        else:
            raise ValueError(
                f"Unsupported Trino type {dtype} on {target!r}. Use a typed view or select other columns."
            )
        if kind != expected or role not in ("key", "auto", kind):
            raise ValueError(f"Type mismatch for {role} mapping {source!r} ({kind}) to {target!r} ({dtype})")
        prefix, columns = (
            ("K", keys) if role == "key" else (("N", numeric) if kind == "numeric" else ("C", character))
        )
        columns.append(Column(f"{prefix}{len(columns) + 1:03d}", source, target, kind, dtype))

    left, right = config["source"]["keys"], config["target"]["keys"]
    if not isinstance(left, list) or not isinstance(right, list) or not left or len(left) != len(right):
        raise ValueError("source.keys and target.keys must be nonempty lists of equal length")
    for a, b in zip(left, right):
        pair(a, b, "key")

    if "numeric_columns" in config or "character_columns" in config:
        for kind in ("numeric", "character"):
            mapping = config.get(kind + "_columns", {})
            if not isinstance(mapping, dict):
                raise TypeError(f"{kind}_columns must map SAS names to Trino names")
            for a, b in mapping.items():
                pair(a, b, kind)
        if not numeric and not character:
            raise ValueError(
                "Specify at least one comparison column or omit both maps for automatic matching"
            )
    else:
        for name, _ in sas.values():
            if name.casefold() not in used_sas:
                pair(name, name, "auto")
        extra = [name for name, _ in trino.values() if name.casefold() not in used_trino]
        if extra:
            raise ValueError(
                f"Unmapped Trino columns {extra}. Specify explicit column maps to compare a subset."
            )
    return keys, numeric, character
