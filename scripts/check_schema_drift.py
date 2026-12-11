"""Compare the committed baseline schema with the schema of the run that just finished.

Exit 0 = identical columns/types. Exit 1 = drift (new/removed columns or changed types),
printed as GitHub Actions `::warning::` lines. Used by the daily workflow; non-fatal there
because dlt already *fails* the run on type changes and *evolves* on new columns.
"""

import sys
from pathlib import Path

import yaml

BASE = Path(".dlthub/schemas/hdb_resale.schema.yaml")
RUN = Path(".dlthub/schemas/export/hdb_resale.schema.yaml")


def columns(path: Path) -> dict[str, str]:
    tables = yaml.safe_load(path.read_text())["tables"]
    out = {}
    for tname, table in tables.items():
        if tname.startswith("_dlt"):
            continue
        for cname, col in table.get("columns", {}).items():
            out[f"{tname}.{cname}"] = col.get("data_type", "?")
    return out


def main() -> int:
    if not RUN.exists():
        print("::notice::no exported schema (nothing loaded this run)")
        return 0
    base, run = columns(BASE), columns(RUN)
    drift = False
    for name in sorted(run.keys() - base.keys()):
        print(f"::warning::schema drift: new column {name} ({run[name]})")
        drift = True
    for name in sorted(base.keys() - run.keys()):
        print(f"::warning::schema drift: column {name} missing from this run")
        drift = True
    for name in sorted(base.keys() & run.keys()):
        if base[name] != run[name]:
            print(f"::warning::schema drift: {name} {base[name]} -> {run[name]}")
            drift = True
    return 1 if drift else 0


if __name__ == "__main__":
    sys.exit(main())
