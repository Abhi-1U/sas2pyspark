"""CLI for the standalone SAS reconciler."""

import argparse
import json
import sys
from pathlib import Path

from .runner import reconcile


def _unique(items):
    obj = {}
    for key, value in items:
        if key in obj:
            raise ValueError(f"Duplicate JSON setting {key!r}")
        obj[key] = value
    return obj


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="sas-reconciler",
        description="Compare SAS and Trino aggregates and write an Excel report.",
        epilog="Exit codes are 0 for a match, 1 for differences and 2 for an incomplete run.",
    )
    parser.add_argument("--config", type=Path, required=True, help="Path to a reconciliation JSON file")
    args = parser.parse_args(argv)
    try:
        config = json.loads(args.config.read_text(encoding="utf-8-sig"), object_pairs_hook=_unique)
        if not isinstance(config, dict):
            raise TypeError("The configuration must be a JSON object")
        for section, name in (("source", "file"), ("output", "report"), ("output", "database")):
            if isinstance(config.get(section), dict) and name in config[section]:
                config[section][name] = args.config.parent / config[section][name]
        summary = reconcile(config)
    except Exception as error:  # noqa: BLE001 - Convert driver and file errors to the CLI exit code.
        print(f"Reconciliation error: {error}", file=sys.stderr)
        return 2
    print(
        f"{summary['Status']} | SAS rows {summary['SAS rows']} | Trino rows {summary['Trino rows']} "
        f"| Key count mismatches {summary['Key row-count mismatches']} "
        f"| Numeric mismatches {summary['Numeric mismatches']} "
        f"| Character mismatches {summary['Character mismatches']} | {config['output']['report']}"
    )
    return 0 if summary["Status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
