"""dbt-duckdb plugin that materializes models as Iceberg tables in the AWS Glue catalog.

DuckDB can read the Glue Iceberg catalog but cannot write to it, so dbt models are
published through PyIceberg instead. The `external` materialization writes the model
to Parquet, then calls this plugin's `store()`, which loads that Parquet into an
Iceberg table.

Registered in transform/profiles.yml:

    plugins:
      - module: load.modules.dbt_iceberg
        alias: iceberg_glue
        config:
          bucket: nba-talk-to-data
          region: us-west-2

Per-model overrides (`iceberg_namespace`, `iceberg_table`, `partition_by`) may be set
in a model's `config()` block.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from dbt.adapters.duckdb.plugins import BasePlugin

if TYPE_CHECKING:
    from dbt.adapters.duckdb.utils import TargetConfig

DEFAULT_BUCKET = "nba-talk-to-data"
DEFAULT_REGION = "us-west-2"
DEFAULT_WAREHOUSE_PREFIX = "iceberg"

# dbt schemas are prefixed by the DuckDB database name (e.g. main_marts); the Glue
# database should just be the layer.
SCHEMA_PREFIX = "main_"


class Plugin(BasePlugin):
    """Publishes dbt models to Iceberg tables via PyIceberg."""

    def initialize(self, config: dict[str, Any]) -> None:
        self._bucket = config.get("bucket", DEFAULT_BUCKET)
        self._region = config.get("region", DEFAULT_REGION)
        self._warehouse_prefix = config.get("warehouse_prefix", DEFAULT_WAREHOUSE_PREFIX)
        self._namespace_override = config.get("namespace")
        self._catalog = None

    def _get_catalog(self):
        from load.modules import iceberg

        if self._catalog is None:
            self._catalog = iceberg.build_catalog(
                self._bucket,
                region=self._region,
                warehouse_prefix=self._warehouse_prefix,
            )
        return self._catalog

    def _namespace(self, target_config: TargetConfig) -> str:
        configured = target_config.config.get("iceberg_namespace")
        if configured:
            return configured
        if self._namespace_override:
            return self._namespace_override
        schema = target_config.relation.schema or "main"
        return schema[len(SCHEMA_PREFIX) :] if schema.startswith(SCHEMA_PREFIX) else schema

    def store(self, target_config: TargetConfig) -> None:
        """Load the Parquet file dbt just wrote into an Iceberg table."""
        import pyarrow.parquet as pq
        from pyarrow import fs

        from load.modules import iceberg

        if target_config.location is None:
            raise ValueError(
                "The iceberg plugin requires materialized='external' so dbt writes a "
                "file for the plugin to publish."
            )

        filesystem, path = fs.FileSystem.from_uri(target_config.location.path)
        arrow_table = pq.read_table(path, filesystem=filesystem)

        iceberg.publish_arrow(
            arrow_table,
            namespace=self._namespace(target_config),
            table_name=target_config.config.get("iceberg_table")
            or target_config.relation.identifier,
            bucket=self._bucket,
            region=self._region,
            warehouse_prefix=self._warehouse_prefix,
            partition_by=target_config.config.get("partition_by"),
            catalog=self._get_catalog(),
        )
