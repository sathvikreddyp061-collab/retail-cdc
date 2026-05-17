"""Materialize Iceberg bronze.cdc_events into DuckDB so dbt can read it.

Same pattern as the claims-lakehouse refresh script — DuckDB's httpfs
extension reads the parquet directory directly. Idempotent: drop + recreate
on every run.
"""

from __future__ import annotations

import os
from pathlib import Path

import duckdb


DUCKDB_PATH = Path(os.getenv("DUCKDB_PATH", "data/duckdb/retail.duckdb"))
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
S3_BUCKET = os.getenv("S3_BUCKET", "lakehouse")
ACCESS = os.getenv("S3_ACCESS_KEY", "minioadmin")
SECRET = os.getenv("S3_SECRET_KEY", "minioadmin")


def main() -> None:
    DUCKDB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DUCKDB_PATH))
    con.execute("INSTALL httpfs; LOAD httpfs;")
    endpoint = S3_ENDPOINT.replace("http://", "").replace("https://", "")
    con.execute(f"SET s3_endpoint='{endpoint}'")
    con.execute(f"SET s3_access_key_id='{ACCESS}'")
    con.execute(f"SET s3_secret_access_key='{SECRET}'")
    con.execute("SET s3_url_style='path'")
    con.execute("SET s3_use_ssl=false")

    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    con.execute("DROP TABLE IF EXISTS bronze.cdc_events")

    glob = f"s3://{S3_BUCKET}/warehouse/bronze/cdc_events/data/**/*.parquet"
    print(f"loading bronze from {glob}")
    con.execute(f"""
        CREATE TABLE bronze.cdc_events AS
        SELECT * FROM read_parquet('{glob}', hive_partitioning=1, union_by_name=true)
    """)
    n = con.execute("SELECT COUNT(*) FROM bronze.cdc_events").fetchone()[0]
    print(f"loaded {n:,} rows into bronze.cdc_events")


if __name__ == "__main__":
    main()
