#!/usr/bin/env python3
import os
import re
import sys
from pathlib import Path

from pyhive import hive

DDL_DIR = Path(os.environ.get("DDL_DIR", "/opt/airflow/ddl"))


def statements(sql_file):
    text = "\n".join(l for l in sql_file.read_text().splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in text.split(";") if s.strip()]


def main():
    cur = hive.Connection(host=os.environ.get("HIVE_HOST", "hive"), port=10000,
                          username="hive", auth="NOSASL").cursor()
    databases = sorted((DDL_DIR / "database").glob("*.sql"))
    files = sorted(DDL_DIR.glob("*.sql"))
    if not databases or not files:
        sys.exit(f"no .sql files in {DDL_DIR}/database or {DDL_DIR}")
    # databases first, the table DDLs reference telecom.*
    for f in databases:
        for stmt in statements(f):
            cur.execute(stmt)
        print(f"applied database/{f.name}", flush=True)
    for f in files:
        for stmt in statements(f):
            cur.execute(stmt)
        if re.search(r"PARTITIONED\s+BY", f.read_text(), re.I):
            cur.execute(f"MSCK REPAIR TABLE telecom.{f.stem}")
        print(f"applied {f.name}", flush=True)

    cur.execute("SELECT radio, COUNT(*) FROM telecom.cell_towers_final GROUP BY radio ORDER BY radio")
    for radio, n in cur.fetchall():
        print(f"  final {radio}: {n}")


if __name__ == "__main__":
    main()
