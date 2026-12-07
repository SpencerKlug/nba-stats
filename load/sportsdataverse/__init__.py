"""Load SportsDataverse Parquet releases into Iceberg bronze tables."""

from load.sportsdataverse.fetch import DATASETS, load_league_tables

__all__ = ["DATASETS", "load_league_tables"]
