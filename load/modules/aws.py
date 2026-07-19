"""AWS/S3 export: write bronze (raw) DuckDB tables to S3 as Parquet."""

from __future__ import annotations

import logging
import shutil
import subprocess

import duckdb

log = logging.getLogger(__name__)

BRONZE_SCHEMAS = ("nba", "ncaa")


def _sql_string(value: str) -> str:
    return value.replace("'", "''")


def _upload_duckdb_files(
    db_path: str,
    bucket: str,
    prefix: str,
    region: str,
) -> None:
    """Upload bronze, silver, and gold DuckDB files with the AWS CLI."""
    aws_cli = shutil.which("aws")
    if aws_cli is None:
        raise RuntimeError(
            "AWS CLI is required to upload DuckDB files. Install it or disable S3 export."
        )

    from load.modules.warehouse import _bronze_path, _gold_path, _silver_path

    database_paths = {
        "bronze": _bronze_path(db_path),
        "silver": _silver_path(db_path),
        "gold": _gold_path(db_path),
    }
    base = prefix.strip("/")
    for name, path in database_paths.items():
        if not path.exists():
            log.warning("Skipping missing DuckDB file: %s", path)
            continue
        destination = f"s3://{bucket}/{base}/{name}.duckdb"
        log.info("  %s -> %s", path, destination)
        subprocess.run(
            [aws_cli, "s3", "cp", str(path), destination, "--region", region],
            check=True,
        )


def export_to_s3(
    db_path: str,
    bucket: str,
    prefix: str,
    *,
    region: str = "us-west-2",
    duckdb_prefix: str = "duckdb",
) -> None:
    """Export bronze tables as Parquet and upload all DuckDB files to S3.

    Each source schema is exported under prefix/nba/ and prefix/ncaa/
    with one Parquet file per table. The bronze, silver, and gold database
    files are uploaded under duckdb_prefix.

    Args:
        db_path: Path to DuckDB file.
        bucket: S3 bucket name.
        prefix: S3 key prefix for Parquet data.
        region: AWS region containing the bucket.
        duckdb_prefix: S3 key prefix for DuckDB database files.

    Returns:
        None
    """
    log.info("Exporting to S3 (bucket=%s, prefix=%s)...", bucket, prefix)
    from load.modules.warehouse import _bronze_path
    bronze_path = _bronze_path(db_path)
    con = duckdb.connect(str(bronze_path))
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        f"""
        CREATE OR REPLACE SECRET nba_s3 (
            TYPE s3,
            PROVIDER credential_chain,
            REGION '{_sql_string(region)}'
        )
        """
    )
    base = prefix.rstrip("/")
    for schema in BRONZE_SCHEMAS:
        tables = con.execute(
            """
            SELECT table_name FROM information_schema.tables
            WHERE table_schema = ?
            """,
            [schema],
        ).fetchall()
        for (table_name,) in tables:
            s3_path = f"s3://{bucket}/{base}/{schema}/{table_name}.parquet"
            log.info("  %s.%s -> %s", schema, table_name, s3_path)
            con.execute(
                f"""
                COPY "{schema}"."{table_name}"
                TO '{_sql_string(s3_path)}'
                (FORMAT PARQUET, OVERWRITE_OR_IGNORE true)
                """
            )
    con.close()
    _upload_duckdb_files(
        db_path,
        bucket,
        duckdb_prefix,
        region,
    )
    log.info("S3 export complete")
