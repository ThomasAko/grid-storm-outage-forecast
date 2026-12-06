"""Run the Athena analysis SQL locally against the parquet output with DuckDB.

The queries in sql/analysis are written in the common subset of Athena
(Trino) and DuckDB SQL, so the exact same files run in both places.

Usage: python scripts/query_local.py <data_root> sql/analysis/05_model_vs_baselines.sql [...]
       python scripts/query_local.py <data_root> all
"""
import glob
import os
import sys

import duckdb


def connect(root: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    for table_dir in sorted(glob.glob(os.path.join(root, "curated", "*"))):
        name = os.path.basename(table_dir)
        partitioned = any(os.path.isdir(p) for p in glob.glob(os.path.join(table_dir, "*=*")))
        pattern = os.path.join(table_dir, "*", "*.parquet") if partitioned else os.path.join(table_dir, "*.parquet")
        con.sql(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{pattern}', hive_partitioning={int(partitioned)})")
    return con


def main():
    root, files = sys.argv[1], sys.argv[2:]
    if files == ["all"]:
        files = sorted(glob.glob(os.path.join(os.path.dirname(__file__), "..", "sql", "analysis", "*.sql")))
    con = connect(root)
    for f in files:
        print(f"\n-- {os.path.basename(f)}")
        print(con.sql(open(f).read()))


if __name__ == "__main__":
    main()
