"""
Load raw NCAA men's basketball data from stats.ncaa.org into Iceberg on S3.

Usage:
  python -m load.ncaa --season 2026
  python -m load.ncaa --start-season 2022 --end-season 2026
  python -m load.ncaa --limit 10
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

from load.modules import utils, warehouse
from load.ncaa import load_ncaa_mbb_season

log = logging.getLogger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Load NCAA men's basketball data into Iceberg tables on S3 (AWS Glue)"
    )
    parser.add_argument("--season", default="2026", help="Season end year (e.g. 2026 for 2025-26)")
    parser.add_argument("--start-season", default=None, help="Backfill start. Use with --end-season.")
    parser.add_argument("--end-season", default=None, help="Backfill end. Use with --start-season.")
    parser.add_argument(
        "--s3-bucket",
        default=os.environ.get("NBA_S3_BUCKET", warehouse.DEFAULT_BUCKET),
        help=f"S3 bucket (default: {warehouse.DEFAULT_BUCKET})",
    )
    parser.add_argument(
        "--s3-region",
        default=os.environ.get("NBA_S3_REGION", warehouse.DEFAULT_REGION),
        help="AWS region containing the S3 bucket",
    )
    parser.add_argument(
        "--s3-iceberg-prefix",
        default=os.environ.get("NBA_S3_ICEBERG_PREFIX", warehouse.DEFAULT_WAREHOUSE_PREFIX),
        help="S3 prefix for the Iceberg warehouse root",
    )
    parser.add_argument("--skip-team-list", action="store_true", help="Do not fetch team list")
    parser.add_argument("--skip-games", action="store_true", help="Do not fetch game schedule")
    parser.add_argument("--skip-box-scores", action="store_true", help="Do not fetch player box scores")
    parser.add_argument(
        "--scoreboard-day",
        action="store_true",
        help="Use only the daily scoreboard (one day of games). Default is full season via each team's schedule.",
    )
    parser.add_argument(
        "--no-playwright",
        action="store_true",
        help="Use plain HTTP (requests) only; default is Playwright to avoid Akamai blocks",
    )
    parser.add_argument(
        "--playwright-visible",
        action="store_true",
        help="Show browser window (sometimes helps bot detection; default is headless)",
    )
    parser.add_argument("--limit", type=int, default=None, metavar="N", help="Cap games for testing")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    seasons = utils.resolve_seasons(args.season, args.start_season, args.end_season)
    log.info("NCAA MBB load: %d season(s) %s -> %s", len(seasons), seasons[0], seasons[-1])

    wh = warehouse.open_warehouse(
        bucket=args.s3_bucket,
        region=args.s3_region,
        warehouse_prefix=args.s3_iceberg_prefix,
    )
    for i, season in enumerate(seasons, 1):
        log.info("=== NCAA season %s (%d/%d) ===", season, i, len(seasons))
        tables = load_ncaa_mbb_season(
            season=season,
            include_team_list=not args.skip_team_list,
            include_games=not args.skip_games,
            include_box_scores=not args.skip_box_scores,
            use_team_schedules=not args.scoreboard_day,
            limit=args.limit,
            use_playwright=not args.no_playwright,
            playwright_headless=not args.playwright_visible,
        )
        warehouse.write_for_season(
            wh, tables, season=season, source="ncaa", season_type=None
        )

    log.info("Done.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
