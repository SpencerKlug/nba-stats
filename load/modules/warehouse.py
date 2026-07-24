"""Iceberg warehouse: season-idempotent writes of raw NBA/NCAA tables to AWS Glue.

Durable storage is Iceberg on S3 under Glue databases ``bronze_{source}``
(e.g. ``bronze_nba``). DuckDB is used only as an in-memory query engine
elsewhere (dbt, CLI), never as a file-backed warehouse.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Literal

import pandas as pd

from load.modules import iceberg

log = logging.getLogger(__name__)

BRONZE_SOURCES = iceberg.BRONZE_SOURCES
Source = Literal["nba", "ncaa"]

DEFAULT_BUCKET = "nba-talk-to-data"
DEFAULT_REGION = "us-west-2"
DEFAULT_WAREHOUSE_PREFIX = "iceberg"


@dataclass
class Warehouse:
    """Glue/Iceberg connection settings reused across a load run."""

    bucket: str = DEFAULT_BUCKET
    region: str = DEFAULT_REGION
    warehouse_prefix: str = DEFAULT_WAREHOUSE_PREFIX
    _catalog: object | None = None

    def catalog(self):
        if self._catalog is None:
            self._catalog = iceberg.build_catalog(
                self.bucket,
                region=self.region,
                warehouse_prefix=self.warehouse_prefix,
            )
        return self._catalog


def open_warehouse(
    *,
    bucket: str = DEFAULT_BUCKET,
    region: str = DEFAULT_REGION,
    warehouse_prefix: str = DEFAULT_WAREHOUSE_PREFIX,
) -> Warehouse:
    """Open an Iceberg warehouse rooted at s3://bucket/warehouse_prefix."""
    log.info(
        "Opening Iceberg warehouse s3://%s/%s (region=%s)",
        bucket,
        warehouse_prefix.strip("/"),
        region,
    )
    return Warehouse(bucket=bucket, region=region, warehouse_prefix=warehouse_prefix)


def upsert_bronze_table(
    warehouse: Warehouse,
    source: Source,
    table_name: str,
    df: pd.DataFrame,
    season: str,
    season_type: str | None = None,
) -> None:
    """Create or upsert season-level rows under Glue database bronze_{source}.

    Args:
        warehouse: Open Iceberg warehouse.
        source: 'nba' or 'ncaa'; maps to Glue database bronze_nba / bronze_ncaa.
        table_name: Table name (e.g. team_game_logs, teams).
        df: Data to write.
        season: Season year (e.g. 2026).
        season_type: NBA API season type (e.g. Regular Season). None for NCAA.
    """
    if df.empty:
        log.debug("Skipping empty table: bronze_%s.%s", source, table_name)
        return

    namespace = iceberg.glue_namespace("bronze", source)
    rows = iceberg.upsert_dataframe(
        df,
        namespace=namespace,
        table_name=table_name,
        bucket=warehouse.bucket,
        region=warehouse.region,
        warehouse_prefix=warehouse.warehouse_prefix,
        season=season,
        season_type=season_type,
        catalog=warehouse.catalog(),
    )
    log.info("  upserted %s.%s: %d rows", namespace, table_name, rows)


def write_for_season(
    warehouse: Warehouse,
    tables: dict[str, pd.DataFrame],
    season: str,
    *,
    source: Source,
    season_type: str | None = None,
) -> None:
    """Write one season's raw tables into Iceberg (Glue database bronze_{source}).

    Args:
        warehouse: Open Iceberg warehouse.
        tables: Raw tables keyed by name (e.g. team_game_logs, teams).
        season: Season year (e.g. 2026).
        source: 'nba' or 'ncaa'.
        season_type: NBA API season type. Pass None for NCAA.
    """
    log.info(
        "Writing season=%s source=%s season_type=%s to Iceberg bronze_%s",
        season,
        source,
        season_type,
        source,
    )
    for name, df in tables.items():
        upsert_bronze_table(
            warehouse, source, name, df, season=season, season_type=season_type
        )


# Backward-compatible alias used by older call sites / docs.
write_duckdb_for_season = write_for_season
