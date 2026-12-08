"""
Load SportsDataverse Parquet releases into Iceberg bronze tables.

NBA  → Glue database bronze_nba   (tables sdv_*)
MBB  → Glue database bronze_ncaa  (tables sdv_*)

Usage:
  python -m load.sportsdataverse --league nba --season 2026
  python -m load.sportsdataverse --league mbb --season 2026
  python -m load.sportsdataverse --league both --season 2026
  python -m load.sportsdataverse --league nba --season 2026 --dataset schedule
  python -m load.sportsdataverse --league nba --start-season 2024 --end-season 2026
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

from load.modules import utils, warehouse
from load.sportsdataverse.fetch import DATASETS, DEFAULT_DATASETS, load_league_tables

log = logging.getLogger(__name__)

LEAGUE_TO_SOURCE = {
    "nba": "nba",
    "mbb": "ncaa",
}


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load SportsDataverse NBA / men's college basketball into Iceberg"
    )
    parser.add_argument(
        "--league",
        choices=["nba", "mbb", "both"],
        default="both",
        help="nba, mbb (men's college), or both (default)",
    )
    parser.add_argument(
        "--season",
        default=utils.current_nba_season(),
        help="Season end-year (e.g. 2026 for 2025-26); default is current NBA season",
    )
    parser.add_argument("--start-season", default=None, help="Backfill start (inclusive)")
    parser.add_argument("--end-season", default=None, help="Backfill end (inclusive)")
    parser.add_argument(
        "--dataset",
        action="append",
        default=None,
        metavar="NAME",
        help="Load only this dataset (repeatable). Default: core set per league.",
    )
    parser.add_argument(
        "--list-datasets",
        action="store_true",
        help="Print available dataset names and exit",
    )
    parser.add_argument(
        "--s3-bucket",
        default=os.environ.get("NBA_S3_BUCKET", warehouse.DEFAULT_BUCKET),
    )
    parser.add_argument(
        "--s3-region",
        default=os.environ.get("NBA_S3_REGION", warehouse.DEFAULT_REGION),
    )
    parser.add_argument(
        "--s3-iceberg-prefix",
        default=os.environ.get("NBA_S3_ICEBERG_PREFIX", warehouse.DEFAULT_WAREHOUSE_PREFIX),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and print row counts only; do not write Iceberg",
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Lazy import so --help works without sportsdataverse installed.
    from load.sportsdataverse import fetch as sdv_fetch

    sdv_fetch._ensure_registry()

    if args.list_datasets:
        for league, loaders in DATASETS.items():
            print(f"{league}:")
            defaults = set(DEFAULT_DATASETS[league])
            for name in sorted(loaders):
                mark = " (default)" if name in defaults else ""
                print(f"  {name}{mark}")
        return 0

    leagues = ["nba", "mbb"] if args.league == "both" else [args.league]
    seasons = utils.resolve_seasons(args.season, args.start_season, args.end_season)
    datasets = args.dataset

    wh = None
    if not args.dry_run:
        wh = warehouse.open_warehouse(
            bucket=args.s3_bucket,
            region=args.s3_region,
            warehouse_prefix=args.s3_iceberg_prefix,
        )

    for league in leagues:
        source = LEAGUE_TO_SOURCE[league]
        for season in seasons:
            log.info("=== %s season=%s → bronze_%s ===", league, season, source)
            tables = load_league_tables(league, season, datasets=datasets)
            if not tables:
                log.warning("No tables loaded for %s season=%s", league, season)
                continue
            if args.dry_run:
                for name, df in tables.items():
                    print(f"{league}\t{season}\t{name}\t{len(df)}")
                continue
            assert wh is not None
            # season_type=None → overwrite the whole season slice (ESPN types stay as columns).
            try:
                warehouse.write_for_season(
                    wh, tables, season=season, source=source, season_type=None
                )
            except Exception:
                log.exception(
                    "Iceberg write failed for %s season=%s — continuing",
                    league,
                    season,
                )
                continue

    log.info("Done.")
    return 0



if __name__ == "__main__":
    sys.exit(main())
