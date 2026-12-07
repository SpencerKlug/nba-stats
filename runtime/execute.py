"""Optional execution of compiled metric SQL against DuckDB or Athena."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from runtime.compile import compile_query
from runtime.model import SemanticModel


class ExecuteError(RuntimeError):
    """Raised when a compiled query cannot be executed."""


def load_runtime_config(path: str | Path | None) -> dict[str, Any]:
    if path is None:
        return {}
    cfg_path = Path(path)
    if not cfg_path.is_file():
        raise ExecuteError(f"config file not found: {cfg_path}")
    with cfg_path.open(encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}
    if not isinstance(raw, dict):
        raise ExecuteError("runtime config root must be a mapping")
    return raw


def execute_duckdb(
    sql: str,
    *,
    region: str = "us-west-2",
    attach_iceberg: bool = True,
) -> dict[str, Any]:
    """Run SQL on in-memory DuckDB, optionally attaching the Glue Iceberg catalog.

    Uses ``load.modules.iceberg.connect_duckdb`` when available so queries can
    read ``glue_cat.<database>.<table>``. For models whose ``source`` is already
    ``database.table`` (Athena-style), callers may need sources that include the
    DuckDB catalog alias, or a view layer — see runtime/README.md.
    """
    try:
        import duckdb
    except ImportError as exc:
        raise ExecuteError("duckdb is required for dialect=duckdb execute") from exc

    if attach_iceberg:
        try:
            from load.modules.iceberg import connect_duckdb

            con = connect_duckdb(region=region)
        except Exception as exc:
            # Fall back to a bare connection when AWS/Glue is unavailable.
            con = duckdb.connect()
            return {
                "engine": "duckdb",
                "sql": sql,
                "warning": (
                    f"Iceberg/Glue attach failed ({type(exc).__name__}: {exc}); "
                    "ran against bare in-memory DuckDB"
                ),
                "error": (
                    "Query not executed against warehouse tables. "
                    "Fix AWS credentials / Glue access, or point sources at local tables."
                ),
                "rows": [],
                "columns": [],
                "row_count": 0,
                "attach_error": str(exc),
            }
    else:
        con = duckdb.connect()

    try:
        relation = con.sql(sql)
        columns = list(relation.columns)
        rows_tuples = relation.fetchall()
    except Exception as exc:
        raise ExecuteError(f"DuckDB execution failed: {exc}") from exc
    finally:
        con.close()

    rows = [dict(zip(columns, row, strict=True)) for row in rows_tuples]
    return {
        "engine": "duckdb",
        "sql": sql,
        "columns": columns,
        "rows": rows,
        "row_count": len(rows),
    }


def execute_athena(
    sql: str,
    *,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run SQL on Athena when boto3 (and optionally awswrangler) is available.

    Without credentials or libraries this returns a documented stub payload
    rather than inventing fake warehouse rows.
    """
    cfg = config or {}
    athena = cfg.get("athena") if isinstance(cfg.get("athena"), dict) else cfg
    region = athena.get("region", "us-west-2")
    database = athena.get("database") or athena.get("schema")
    workgroup = athena.get("workgroup", "primary")
    catalog = athena.get("catalog", "AwsDataCatalog")
    output = athena.get("output_location") or athena.get("s3_output")

    # Prefer awswrangler when installed.
    try:
        import awswrangler as wr  # type: ignore

        if not database:
            raise ExecuteError(
                "Athena execute requires athena.database in the runtime config"
            )
        df = wr.athena.read_sql_query(
            sql,
            database=database,
            data_source=catalog,
            workgroup=workgroup,
            s3_output=output,
            ctas_approach=False,
        )
        columns = list(df.columns)
        rows = df.to_dict(orient="records")
        return {
            "engine": "athena",
            "sql": sql,
            "columns": columns,
            "rows": rows,
            "row_count": len(rows),
            "region": region,
            "database": database,
            "workgroup": workgroup,
            "catalog": catalog,
        }
    except ImportError:
        pass
    except Exception as exc:
        raise ExecuteError(f"Athena (awswrangler) execution failed: {exc}") from exc

    try:
        import boto3
        from botocore.exceptions import BotoCoreError, ClientError
    except ImportError as exc:
        return {
            "engine": "athena",
            "sql": sql,
            "stub": True,
            "message": (
                "Athena execute stub: install boto3 or awswrangler and configure "
                "AWS credentials plus runtime/config.example.yml (region, database, "
                "workgroup, output_location)."
            ),
            "region": region,
            "database": database,
            "workgroup": workgroup,
            "catalog": catalog,
            "rows": [],
            "columns": [],
            "row_count": 0,
            "import_error": str(exc),
        }

    if not database:
        raise ExecuteError(
            "Athena execute requires athena.database in the runtime config"
        )
    if not output:
        raise ExecuteError(
            "Athena execute via boto3 requires athena.output_location "
            "(s3://bucket/prefix/)"
        )

    client = boto3.client("athena", region_name=region)
    start_kwargs: dict[str, Any] = {
        "QueryString": sql,
        "QueryExecutionContext": {
            "Database": database,
            "Catalog": catalog,
        },
        "ResultConfiguration": {"OutputLocation": output},
        "WorkGroup": workgroup,
    }
    try:
        started = client.start_query_execution(**start_kwargs)
        execution_id = started["QueryExecutionId"]
        # Poll briefly; long queries should use awswrangler or an async runner.
        import time

        for _ in range(60):
            meta = client.get_query_execution(QueryExecutionId=execution_id)
            state = meta["QueryExecution"]["Status"]["State"]
            if state in {"SUCCEEDED", "FAILED", "CANCELLED"}:
                break
            time.sleep(1)
        else:
            raise ExecuteError(f"Athena query timed out: {execution_id}")
        if state != "SUCCEEDED":
            reason = meta["QueryExecution"]["Status"].get("StateChangeReason")
            raise ExecuteError(f"Athena query {state}: {reason}")

        results = client.get_query_results(QueryExecutionId=execution_id)
        result_set = results["ResultSet"]
        columns = [
            c["Name"] for c in result_set["ResultSetMetadata"]["ColumnInfo"]
        ]
        data_rows = result_set.get("Rows") or []
        # First row is the header when using get_query_results.
        body = data_rows[1:] if data_rows else []
        rows: list[dict[str, Any]] = []
        for row in body:
            values = [cell.get("VarCharValue") for cell in row.get("Data", [])]
            rows.append(dict(zip(columns, values, strict=False)))
        return {
            "engine": "athena",
            "sql": sql,
            "columns": columns,
            "rows": rows,
            "row_count": len(rows),
            "query_execution_id": execution_id,
            "region": region,
            "database": database,
            "workgroup": workgroup,
            "catalog": catalog,
        }
    except ExecuteError:
        raise
    except (BotoCoreError, ClientError, Exception) as exc:
        raise ExecuteError(f"Athena (boto3) execution failed: {exc}") from exc


def execute_query(
    model: SemanticModel,
    query: dict[str, Any],
    *,
    dialect: str = "duckdb",
    config: dict[str, Any] | None = None,
    config_path: str | Path | None = None,
    pretty: bool = False,
) -> dict[str, Any]:
    """Compile then execute a metric query."""
    cfg = config if config is not None else load_runtime_config(config_path)
    compiled = compile_query(model, query, dialect=dialect, pretty=pretty)
    sql = compiled["sql"]
    dialect = dialect.lower().strip()

    if dialect == "duckdb":
        duck_cfg = cfg.get("duckdb") if isinstance(cfg.get("duckdb"), dict) else {}
        region = (
            duck_cfg.get("region")
            or (cfg.get("athena") or {}).get("region")
            or "us-west-2"
        )
        result = execute_duckdb(
            sql,
            region=region,
            attach_iceberg=bool(duck_cfg.get("attach_iceberg", True)),
        )
    elif dialect == "athena":
        result = execute_athena(sql, config=cfg)
    else:
        raise ExecuteError(f"unsupported execute dialect: {dialect}")

    result["compiled"] = compiled
    return result
