"""Iceberg on S3 with a bronze / silver / gold layout in the AWS Glue catalog.

Glue only supports single-level namespaces, so each layer+schema pair becomes one
Glue database named ``{layer}_{schema}`` (e.g. ``bronze_nba``, ``silver_games``,
``gold_standings``). S3 paths stay hierarchical:

    s3://bucket/iceberg/{layer}/{schema}/{table}/

- **bronze** schemas are sources (``nba``, ``ncaa``)
- **silver** / **gold** schemas are domains (``games``, ``players``, …)

DuckDB is used only as a query engine (attach the Glue catalog).

Write semantics for season loads:
  - tables with season + season_type: overwrite just that (season, season_type)
  - tables with season only: overwrite just that season
  - tables with neither (bronze_ncaa.teams): full replace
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

LAYERS = ("bronze", "silver", "gold")
BRONZE_SOURCES = ("nba", "ncaa")

# Tables carrying no season column; every load replaces them wholesale.
FULL_REPLACE_TABLES = {("bronze_ncaa", "teams")}

TABLE_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
}


def glue_namespace(layer: str, schema: str) -> str:
    """Glue database name for a medallion layer + schema (source or domain)."""
    layer = layer.lower().strip()
    schema = schema.lower().strip()
    if layer not in LAYERS:
        raise ValueError(f"layer must be one of {LAYERS}, got {layer!r}")
    if not schema or "_" in schema:
        raise ValueError(
            f"schema must be a single token without underscores (got {schema!r}); "
            "Glue encodes layer_schema as one database name"
        )
    return f"{layer}_{schema}"


def parse_namespace(namespace: str) -> tuple[str, str]:
    """Split a Glue database name into (layer, schema)."""
    if "_" not in namespace:
        raise ValueError(
            f"Expected Glue namespace '{{layer}}_{{schema}}', got {namespace!r}"
        )
    layer, schema = namespace.split("_", 1)
    if layer not in LAYERS:
        raise ValueError(f"Unknown layer {layer!r} in namespace {namespace!r}")
    return layer, schema


def table_location(
    bucket: str,
    warehouse_prefix: str,
    layer: str,
    schema: str,
    table_name: str,
) -> str:
    """S3 root for one Iceberg table: …/iceberg/{layer}/{schema}/{table}/."""
    root = _warehouse_root(bucket, warehouse_prefix)
    return f"{root}/{layer}/{schema}/{table_name}"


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
        alias: Catalog alias to query through (e.g. glue_cat.bronze_nba.playbyplay).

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
    partition_cols: list[str] | None = None,
) -> Table:
    """Load the Iceberg table, creating it when missing.

    Partition columns default to the season/season_type columns that loads overwrite.
    """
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
    if partition_cols is None:
        partition_cols = _partition_columns(list(arrow_schema.names))
    if partition_cols:
        with table.update_spec() as update:
            for col in partition_cols:
                update.add_identity(col)
    log.info(
        "Created Iceberg table %s (partitioned by %s)",
        identifier,
        partition_cols or "nothing",
    )
    return table


def _overwrite(table: Table, arrow_table: pa.Table, predicate: Any) -> None:
    """Replace the rows matching predicate, ignoring the empty-delete warning.

    PyIceberg warns when the delete half of an overwrite matches nothing, which is
    the normal case for a table or partition that does not exist yet.
    """
    import warnings

    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore", message="Delete operation did not match any records"
        )
        table.overwrite(arrow_table, overwrite_filter=predicate)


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
        arrow_table = arrow_table.append_column(
            field, pa_.nulls(arrow_table.num_rows, field.type)
        )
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


def _prepare_write(
    *,
    namespace: str,
    table_name: str,
    bucket: str,
    region: str,
    warehouse_prefix: str,
    catalog: GlueCatalog | None,
) -> tuple[GlueCatalog, str]:
    """Resolve catalog + table S3 location for a Glue namespace."""
    layer, schema = parse_namespace(namespace)
    root = _warehouse_root(bucket, warehouse_prefix)
    catalog = catalog or build_catalog(
        bucket, region=region, warehouse_prefix=warehouse_prefix
    )
    _ensure_namespace(catalog, namespace, f"{root}/{layer}/{schema}")
    location = table_location(bucket, warehouse_prefix, layer, schema, table_name)
    return catalog, location


def upsert_dataframe(
    df: Any,
    *,
    namespace: str,
    table_name: str,
    bucket: str,
    region: str = "us-west-2",
    warehouse_prefix: str = "iceberg",
    season: str | None = None,
    season_type: str | None = None,
    catalog: GlueCatalog | None = None,
) -> int:
    """Upsert a pandas DataFrame into an Iceberg table, creating it if needed.

    Season-scoped overwrite matches the load pipeline's season-idempotent semantics.
    Pass season=None (or a full-replace table) to replace the whole table.

    Args:
        df: Pandas DataFrame to write.
        namespace: Glue database name (e.g. bronze_nba).
        table_name: Iceberg table name.
        bucket: S3 bucket holding the Iceberg warehouse.
        region: AWS region for Glue and S3.
        warehouse_prefix: Key prefix for the warehouse root.
        season: Season to overwrite, or None for a full replace.
        season_type: NBA season type paired with season.
        catalog: Existing catalog to reuse instead of building one.

    Returns:
        Number of rows written.
    """
    import pyarrow as pa_

    if df is None or len(df) == 0:
        return 0

    arrow_table = pa_.Table.from_pandas(df, preserve_index=False)
    catalog, location = _prepare_write(
        namespace=namespace,
        table_name=table_name,
        bucket=bucket,
        region=region,
        warehouse_prefix=warehouse_prefix,
        catalog=catalog,
    )
    table = _ensure_table(catalog, namespace, table_name, arrow_table.schema, location)
    aligned = _align_to_table(arrow_table, table)

    full_replace = (namespace, table_name) in FULL_REPLACE_TABLES
    if full_replace or season is None:
        from pyiceberg.expressions import AlwaysTrue

        predicate = AlwaysTrue()
    else:
        predicate = _overwrite_filter(list(aligned.column_names), season, season_type)

    _overwrite(table, aligned, predicate)
    return aligned.num_rows


def publish_arrow(
    arrow_table: pa.Table,
    *,
    namespace: str,
    table_name: str,
    bucket: str,
    region: str = "us-west-2",
    warehouse_prefix: str = "iceberg",
    partition_by: list[str] | None = None,
    catalog: GlueCatalog | None = None,
) -> int:
    """Replace an Iceberg table's contents with an Arrow table, creating it if needed.

    Used by the dbt plugin to materialize models, so a dbt model becomes an
    Iceberg table in Glue rather than only a local DuckDB relation.

    Args:
        arrow_table: Data to write.
        namespace: Glue database name (e.g. gold_standings).
        table_name: Iceberg table name.
        bucket: S3 bucket holding the Iceberg warehouse.
        region: AWS region for Glue and S3.
        warehouse_prefix: Key prefix for the warehouse root.
        partition_by: Partition columns; defaults to season/season_type when present.
        catalog: Existing catalog to reuse instead of building one.

    Returns:
        Number of rows written.
    """
    from pyiceberg.expressions import AlwaysTrue

    catalog, location = _prepare_write(
        namespace=namespace,
        table_name=table_name,
        bucket=bucket,
        region=region,
        warehouse_prefix=warehouse_prefix,
        catalog=catalog,
    )
    identifier = f"{namespace}.{table_name}"
    table = _ensure_table(
        catalog,
        namespace,
        table_name,
        arrow_table.schema,
        location,
        partition_cols=partition_by,
    )
    try:
        aligned = _align_to_table(arrow_table, table)
    except Exception as exc:
        # Full-replace writers (dbt) should not be blocked by legacy column types
        # after source remaps (e.g. game_date string → date).
        from pyiceberg.exceptions import ValidationError

        if not isinstance(exc, ValidationError) and "Cannot change column type" not in str(
            exc
        ):
            raise
        log.warning(
            "Incompatible Iceberg schema for %s (%s); dropping and recreating",
            identifier,
            exc,
        )
        catalog.drop_table(identifier)
        table = _ensure_table(
            catalog,
            namespace,
            table_name,
            arrow_table.schema,
            location,
            partition_cols=partition_by,
        )
        aligned = arrow_table
    _overwrite(table, aligned, AlwaysTrue())
    return aligned.num_rows
