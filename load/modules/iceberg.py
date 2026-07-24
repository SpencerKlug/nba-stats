"""Iceberg on S3: publish bronze DuckDB tables as Iceberg tables in the AWS Glue catalog.

Each bronze schema (nba, ncaa) maps to a Glue database of the same name, and each
bronze table becomes an Iceberg table underneath the warehouse prefix on S3.

Write semantics mirror `warehouse.upsert_bronze_table` so the lake stays consistent
with the DuckDB warehouse:
  - tables with season + season_type: overwrite just that (season, season_type)
  - tables with season only: overwrite just that season
  - tables with neither (ncaa.teams): full replace
"""

from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import duckdb
    import pyarrow as pa
    from pyiceberg.catalog.glue import GlueCatalog
    from pyiceberg.table import Table

log = logging.getLogger(__name__)

BRONZE_SCHEMAS = ("nba", "ncaa")

# Tables carrying no season column; every load replaces them wholesale.
FULL_REPLACE_TABLES = {("ncaa", "teams")}

TABLE_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
}


def build_catalog(
    bucket: str,
    *,
    region: str = "us-west-2",
    warehouse_prefix: str = "iceberg",
    catalog_name: str = "glue",
) -> GlueCatalog:
    """Create a Glue-backed Iceberg catalog rooted at s3://bucket/warehouse_prefix.

    Credentials come from the standard AWS chain (profile or instance role).

    Args:
        bucket: S3 bucket holding the Iceberg warehouse.
        region: AWS region for Glue and S3.
        warehouse_prefix: Key prefix for the warehouse root.
        catalog_name: Local name for the catalog object.

    Returns:
        Configured GlueCatalog.
    """
    from pyiceberg.catalog.glue import GlueCatalog

    return GlueCatalog(
        catalog_name,
        **{
            "warehouse": f"s3://{bucket}/{warehouse_prefix.strip('/')}",
            "glue.region": region,
            "s3.region": region,
        },
    )


def _warehouse_root(bucket: str, warehouse_prefix: str) -> str:
    return f"s3://{bucket}/{warehouse_prefix.strip('/')}"


def glue_catalog_id(region: str = "us-west-2") -> str:
    """Resolve the Glue catalog id (the AWS account id) for ATTACH."""
    catalog_id = os.environ.get("NBA_GLUE_CATALOG_ID")
    if catalog_id:
        return catalog_id
    import boto3

    return boto3.client("sts", region_name=region).get_caller_identity()["Account"]


def attach_duckdb(
    con: duckdb.DuckDBPyConnection,
    *,
    region: str = "us-west-2",
    catalog_id: str | None = None,
    alias: str = "glue_cat",
) -> duckdb.DuckDBPyConnection:
    """Attach the Glue Iceberg catalog to a DuckDB connection.

    Lets DuckDB read the Iceberg tables straight from S3, so no local .duckdb
    file is needed. Credentials come from the standard AWS chain.

    Args:
        con: Open DuckDB connection.
        region: AWS region for Glue and S3.
        catalog_id: Glue catalog id; defaults to NBA_GLUE_CATALOG_ID or the caller's account.
        alias: Catalog alias to query through (e.g. glue_cat.nba.playbyplay).

    Returns:
        The same connection, with the catalog attached.
    """
    con.execute("INSTALL iceberg; LOAD iceberg;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        f"CREATE OR REPLACE SECRET {alias}_s3 "
        f"(TYPE s3, PROVIDER credential_chain, REGION '{region}')"
    )
    con.execute(
        f"ATTACH IF NOT EXISTS '{catalog_id or glue_catalog_id(region)}' "
        f"AS {alias} (TYPE iceberg, ENDPOINT_TYPE glue)"
    )
    return con


def connect_duckdb(
    *,
    region: str = "us-west-2",
    catalog_id: str | None = None,
    alias: str = "glue_cat",
) -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB connection with the Glue Iceberg catalog attached."""
    import duckdb as duckdb_

    return attach_duckdb(
        duckdb_.connect(), region=region, catalog_id=catalog_id, alias=alias
    )


def _ensure_namespace(catalog: GlueCatalog, namespace: str, location: str) -> None:
    """Create the Glue database if it does not already exist."""
    from pyiceberg.exceptions import NamespaceAlreadyExistsError

    try:
        catalog.create_namespace(namespace, {"location": location})
        log.info("Created Glue database: %s", namespace)
    except NamespaceAlreadyExistsError:
        log.debug("Glue database already exists: %s", namespace)


def _partition_columns(column_names: list[str]) -> list[str]:
    """Partition columns matching the grain that loads overwrite."""
    return [c for c in ("season", "season_type") if c in column_names]


def _ensure_table(
    catalog: GlueCatalog,
    namespace: str,
    table_name: str,
    arrow_schema: pa.Schema,
    location: str,
) -> Table:
    """Load the Iceberg table, creating it (partitioned by season) when missing."""
    from pyiceberg.exceptions import NoSuchTableError

    identifier = f"{namespace}.{table_name}"
    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        pass

    table = catalog.create_table(
        identifier,
        schema=arrow_schema,
        location=location,
        properties=TABLE_PROPERTIES,
    )
    partition_cols = _partition_columns(list(arrow_schema.names))
    if partition_cols:
        with table.update_spec() as update:
            for col in partition_cols:
                update.add_identity(col)
    log.info("Created Iceberg table %s (partitioned by %s)", identifier, partition_cols or "nothing")
    return table


def _align_to_table(arrow_table: pa.Table, table: Table) -> pa.Table:
    """Evolve the Iceberg schema for new columns, then cast data to the table schema."""
    import pyarrow as pa_

    with table.update_schema() as update:
        update.union_by_name(arrow_table.schema)

    target = table.schema().as_arrow()
    for name in target.names:
        if name in arrow_table.column_names:
            continue
        field = target.field(name)
        arrow_table = arrow_table.append_column(field, pa_.nulls(arrow_table.num_rows, field.type))
    return arrow_table.select(target.names).cast(target)


def _overwrite_filter(
    column_names: list[str],
    season: str | None,
    season_type: str | None,
) -> Any:
    """Build the row filter identifying the slice a load replaces."""
    from pyiceberg.expressions import AlwaysTrue, And, EqualTo

    if season is None or "season" not in column_names:
        return AlwaysTrue()
    if "season_type" in column_names and season_type is not None:
        return And(EqualTo("season", season), EqualTo("season_type", season_type))
    return EqualTo("season", season)


def publish_bronze(
    db_path: str,
    bucket: str,
    *,
    region: str = "us-west-2",
    warehouse_prefix: str = "iceberg",
    season: str | None = None,
    season_type: str | None = None,
    schemas: tuple[str, ...] = BRONZE_SCHEMAS,
    only_table: str | None = None,
) -> None:
    """Publish bronze DuckDB tables to Iceberg tables in Glue.

    With season=None every table is fully replaced (use for the initial backfill).
    With a season, only that season's slice is overwritten, matching the DuckDB upsert.

    Args:
        db_path: Path to the bronze DuckDB file or its directory.
        bucket: S3 bucket holding the Iceberg warehouse.
        region: AWS region for Glue and S3.
        warehouse_prefix: Key prefix for the warehouse root.
        season: Season to overwrite, or None for a full replace of each table.
        season_type: NBA season type paired with season.
        schemas: Bronze schemas to publish.
        only_table: Publish just this table name when set.

    Returns:
        None
    """
    import duckdb

    from load.modules.warehouse import _bronze_path

    root = _warehouse_root(bucket, warehouse_prefix)
    log.info("Publishing Iceberg tables to %s (region=%s)", root, region)
    catalog = build_catalog(bucket, region=region, warehouse_prefix=warehouse_prefix)

    con = duckdb.connect(str(_bronze_path(db_path)), read_only=True)
    try:
        for schema in schemas:
            tables = [
                name
                for (name,) in con.execute(
                    """
                    SELECT table_name FROM information_schema.tables
                    WHERE table_schema = ? ORDER BY table_name
                    """,
                    [schema],
                ).fetchall()
                if only_table is None or name == only_table
            ]
            if not tables:
                continue
            _ensure_namespace(catalog, schema, f"{root}/{schema}")
            for table_name in tables:
                _publish_one(
                    con,
                    catalog,
                    schema=schema,
                    table_name=table_name,
                    location=f"{root}/{schema}/{table_name}",
                    season=season,
                    season_type=season_type,
                )
    finally:
        con.close()
    log.info("Iceberg publish complete")


def _publish_one(
    con: duckdb.DuckDBPyConnection,
    catalog: GlueCatalog,
    *,
    schema: str,
    table_name: str,
    location: str,
    season: str | None,
    season_type: str | None,
) -> None:
    """Create/evolve one Iceberg table and write the relevant slice of bronze data."""
    full_replace = (schema, table_name) in FULL_REPLACE_TABLES
    columns = [
        name
        for (name,) in con.execute(
            """
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = ? AND table_name = ?
            """,
            [schema, table_name],
        ).fetchall()
    ]

    query = f'SELECT * FROM "{schema}"."{table_name}"'
    params: list[str] = []
    if season is not None and not full_replace and "season" in columns:
        query += " WHERE season = ?"
        params.append(season)
        if "season_type" in columns and season_type is not None:
            query += " AND season_type = ?"
            params.append(season_type)
    arrow_table = con.execute(query, params).fetch_arrow_table()

    table = _ensure_table(catalog, schema, table_name, arrow_table.schema, location)
    aligned = _align_to_table(arrow_table, table)

    if full_replace or season is None:
        from pyiceberg.expressions import AlwaysTrue

        predicate = AlwaysTrue()
    else:
        predicate = _overwrite_filter(list(aligned.column_names), season, season_type)

    table.overwrite(aligned, overwrite_filter=predicate)
    log.info("  %s.%s -> %d rows", schema, table_name, aligned.num_rows)
