#!/usr/bin/env python3
"""Run a HiveQL file against HiveServer2 with PyHive.

  python3 run_sql.py /opt/airflow/sql/raw_ingest.sql --var input=/data/x.csv --var batch=diff-2026-11-08

--var k=v becomes `SET hivevar:k=v` in the session, so the SQL file uses ${hivevar:k} exactly as it
would with `beeline --hivevar k=v` (the same file runs unchanged in both). Statements are separated
by ';' (the file must not contain ';' inside strings). Lines starting with '--' are comments.
"""
import argparse
import os
import re
import sys
import time
from pathlib import Path

from pyhive import hive

SAFE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
SAFE_VALUE = re.compile(r"^[A-Za-z0-9_./:=-]+$")  # no spaces, quotes or ';' -> nothing to inject


def statements(path):
    text = "\n".join(l for l in Path(path).read_text().splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in text.split(";") if s.strip()]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("sql_file")
    p.add_argument("--var", action="append", default=[], metavar="KEY=VALUE")
    p.add_argument("--host", default=os.environ.get("HIVE_HOST", "hive"))
    p.add_argument("--port", type=int, default=10000)
    args = p.parse_args()

    cur = hive.Connection(host=args.host, port=args.port, username="hive", auth="NOSASL").cursor()
    for kv in args.var:
        key, _, value = kv.partition("=")
        if not SAFE_NAME.match(key) or not SAFE_VALUE.match(value):
            sys.exit(f"invalid --var {kv!r}")
        cur.execute(f"SET hivevar:{key}={value}")

    stmts = statements(args.sql_file)
    for i, stmt in enumerate(stmts, 1):
        head = " ".join(stmt.split())[:90]
        t0 = time.time()
        print(f"[{i}/{len(stmts)}] {head} ...", flush=True)
        cur.execute(stmt)
        print(f"    done in {time.time() - t0:.1f}s", flush=True)


if __name__ == "__main__":
    main()
