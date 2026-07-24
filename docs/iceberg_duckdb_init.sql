-- Attach the NBA Iceberg tables (S3 + AWS Glue) to a DuckDB CLI session.
--
--   duckdb -init docs/iceberg_duckdb_init.sql
--   D SELECT count(*) FROM glue_cat.bronze_nba.playbyplay;
--   D SELECT * FROM glue_cat.gold_standings.fact_standings LIMIT 5;
--
-- Glue databases are named {layer}_{schema}:
--   bronze_nba, bronze_ncaa, silver_games, gold_standings, …
--
-- Credentials come from the standard AWS chain (profile or instance role).
-- Replace the ATTACH id if you query a different AWS account's Glue catalog.

INSTALL iceberg;
LOAD iceberg;
INSTALL httpfs;
LOAD httpfs;

CREATE OR REPLACE SECRET glue_cat_s3 (
    TYPE s3,
    PROVIDER credential_chain,
    REGION 'us-west-2'
);

ATTACH IF NOT EXISTS '188551133114' AS glue_cat (TYPE iceberg, ENDPOINT_TYPE glue);
