"""One-shot migration: old Glue DBs (nba, ncaa, nba_marts) → medallion layout.

  bronze_nba / bronze_ncaa  ← nba / ncaa
  gold_*                    ← rebuilt by dbt (nba_marts is dropped after)

Usage (from repo root):
  python -m load.modules.migrate_medallion
  python -m load.modules.migrate_medallion --drop-old
"""

from __future__ import annotations

import argparse
import logging
import sys

log = logging.getLogger(__name__)

# Old Glue database → new bronze_{source}
BRONZE_MAP = {
    "nba": "bronze_nba",
    "ncaa": "bronze_ncaa",
}

# Old nba_marts tables → new gold_{domain} (optional; dbt rebuild is preferred)
GOLD_MAP = {
    "dim_games": ("gold_games", "dim_games"),
    "dim_teams": ("gold_games", "dim_teams"),
    "dim_players": ("gold_players", "dim_players"),
    "fact_player_per_game": ("gold_players", "fact_player_per_game"),
    "fact_player_shots": ("gold_players", "fact_player_shots"),
    "fact_playbyplay": ("gold_playbyplay", "fact_playbyplay"),
    "fact_standings": ("gold_standings", "fact_standings"),
}


def migrate(
    *,
    bucket: str = "nba-talk-to-data",
    region: str = "us-west-2",
    warehouse_prefix: str = "iceberg",
    migrate_gold: bool = True,
    drop_old: bool = False,
) -> None:
    """Copy tables into the medallion Glue databases."""
    from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

    from load.modules import iceberg

    catalog = iceberg.build_catalog(
        bucket, region=region, warehouse_prefix=warehouse_prefix
    )

    for old_ns, new_ns in BRONZE_MAP.items():
        try:
            tables = [name for _, name in catalog.list_tables(old_ns)]
        except NoSuchNamespaceError:
            log.info("Skip missing namespace %s", old_ns)
            continue
        log.info("Migrating %s → %s (%d tables)", old_ns, new_ns, len(tables))
        for table_name in tables:
            src = catalog.load_table(f"{old_ns}.{table_name}")
            arrow = src.scan().to_arrow()
            n = iceberg.publish_arrow(
                arrow,
                namespace=new_ns,
                table_name=table_name,
                bucket=bucket,
                region=region,
                warehouse_prefix=warehouse_prefix,
                catalog=catalog,
            )
            log.info("  %s.%s → %s.%s (%d rows)", old_ns, table_name, new_ns, table_name, n)

    if migrate_gold:
        try:
            mart_tables = {name for _, name in catalog.list_tables("nba_marts")}
        except NoSuchNamespaceError:
            mart_tables = set()
            log.info("Skip missing namespace nba_marts")
        for table_name, (new_ns, new_table) in GOLD_MAP.items():
            if table_name not in mart_tables:
                continue
            src = catalog.load_table(f"nba_marts.{table_name}")
            arrow = src.scan().to_arrow()
            n = iceberg.publish_arrow(
                arrow,
                namespace=new_ns,
                table_name=new_table,
                bucket=bucket,
                region=region,
                warehouse_prefix=warehouse_prefix,
                catalog=catalog,
            )
            log.info(
                "  nba_marts.%s → %s.%s (%d rows)",
                table_name,
                new_ns,
                new_table,
                n,
            )

    if drop_old:
        for old_ns in (*BRONZE_MAP.keys(), "nba_marts"):
            try:
                tables = [name for _, name in catalog.list_tables(old_ns)]
            except NoSuchNamespaceError:
                continue
            for table_name in tables:
                ident = f"{old_ns}.{table_name}"
                try:
                    catalog.drop_table(ident)
                    log.info("Dropped table %s", ident)
                except NoSuchTableError:
                    pass
            try:
                catalog.drop_namespace(old_ns)
                log.info("Dropped namespace %s", old_ns)
            except Exception as exc:  # noqa: BLE001 — best-effort cleanup
                log.warning("Could not drop namespace %s: %s", old_ns, exc)

    log.info("Migration complete")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Migrate Glue Iceberg tables to medallion layout")
    parser.add_argument("--bucket", default="nba-talk-to-data")
    parser.add_argument("--region", default="us-west-2")
    parser.add_argument("--s3-iceberg-prefix", default="iceberg", dest="warehouse_prefix")
    parser.add_argument(
        "--skip-gold",
        action="store_true",
        help="Do not copy nba_marts (let dbt rebuild gold)",
    )
    parser.add_argument(
        "--drop-old",
        action="store_true",
        help="Drop old Glue databases nba, ncaa, nba_marts after copy",
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(message)s",
    )
    migrate(
        bucket=args.bucket,
        region=args.region,
        warehouse_prefix=args.warehouse_prefix,
        migrate_gold=not args.skip_gold,
        drop_old=args.drop_old,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
