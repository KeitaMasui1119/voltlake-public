"""Run the real dbt project on a few hand-written silver rows.

Each test module builds one dataset once (dbt takes a few seconds to start) and
checks the marts' values against numbers worked out by hand. The silver tables
are plain DuckDB tables with the columns of their schema CSVs, so a model that
reads a column silver does not have fails here. No storage, no catalog.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pytest

from common.dbt_project import (
    DbtWorkspace,
    dataset_marts,
    failed_results,
    run_dbt,
    warned_results,
)
from common.duckdb_utils import create_duckdb_connection
from common.gold_publish import check_columns, gold_schema_path, key_columns
from common.iceberg.schema import build_table_schema
from common.iceberg_window_write import ensure_unique_keys
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from orchestration.pl_gold import read_mart

AS_OF = date(2026, 12, 30)

Rows = Sequence[Mapping[str, Any]]


class GoldBuild:
    """The outcome of one ``dbt build`` over the given silver rows."""

    def __init__(self, workspace: DbtWorkspace, dataset: str, exit_code: int) -> None:
        self.exit_code = exit_code
        run_results = workspace.read_artifact("run_results")
        self.failures = failed_results(run_results)
        self.warnings = warned_results(run_results)
        self.marts: dict[str, pl.DataFrame] = {}
        if exit_code == 0:
            for mart in dataset_marts(workspace.read_artifact("manifest"), dataset):
                frame = read_mart(workspace.database, mart)
                # What publishing would refuse, caught without a catalog.
                schema_path = gold_schema_path(dataset, mart.name)
                check_columns(frame, schema_path)
                keys = key_columns(schema_path)
                ensure_unique_keys(frame, key_cols=keys, table_identifier=mart.name)
                self.marts[mart.name] = frame.sort(list(keys))

    def row(self, mart: str, **key: Any) -> dict[str, Any]:
        """The single row of a mart whose columns equal ``key``."""
        return self.marts[mart].row(by_predicate=_matches(key), named=True)


def _matches(key: Mapping[str, Any]) -> pl.Expr:
    return pl.all_horizontal([pl.col(name) == value for name, value in key.items()])


def _create_tables(
    conn: duckdb.DuckDBPyConnection, *, layer: str, build_schema: str
) -> None:
    """Every table the layer's schema CSVs declare, empty."""
    conn.execute(f"CREATE SCHEMA {build_schema}")
    for path in sorted((ICEBERG_SCHEMA_ROOT / layer).rglob("*.csv")):
        empty = build_table_schema(str(path)).as_arrow().empty_table()
        conn.register("empty_table", empty)
        conn.execute(f"CREATE TABLE {build_schema}.{path.stem} AS FROM empty_table")
        conn.unregister("empty_table")


def _insert(conn: duckdb.DuckDBPyConnection, table: str, rows: Rows) -> None:
    conn.register("new_rows", pl.DataFrame(list(rows), infer_schema_length=None))
    conn.execute(f"INSERT INTO {table} BY NAME SELECT * FROM new_rows")
    conn.unregister("new_rows")


BuildGold = Callable[..., GoldBuild]


@pytest.fixture(scope="session")
def build_gold(tmp_path_factory: pytest.TempPathFactory) -> BuildGold:
    """``build_gold(dataset, silver={table: rows}, gold={table: rows})``.

    ``gold`` is for the published gold tables a mart reads as a source.
    """

    def build(
        dataset: str,
        *,
        silver: Mapping[str, Rows],
        gold: Mapping[str, Rows] | None = None,
        as_of_date: date = AS_OF,
    ) -> GoldBuild:
        workspace = DbtWorkspace(tmp_path_factory.mktemp(dataset, numbered=True))
        conn = create_duckdb_connection(
            database=Path(workspace.database), configure_s3=False
        )
        try:
            _create_tables(conn, layer="silver", build_schema="silver")
            _create_tables(conn, layer="gold", build_schema="gold_published")
            for table, rows in silver.items():
                _insert(conn, f"silver.{table}", rows)
            for table, rows in (gold or {}).items():
                _insert(conn, f"gold_published.{table}", rows)
        finally:
            conn.close()
        with pytest.MonkeyPatch.context() as patch:
            # profiles.yml reads these; nothing in the build uses them.
            patch.setenv("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
            patch.setenv("AWS_ACCESS_KEY_ID", "testing")
            patch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
            exit_code = run_dbt(
                workspace,
                "build",
                "--select",
                f"+marts.{dataset}",
                variables={"as_of_date": as_of_date.isoformat()},
            )
        return GoldBuild(workspace, dataset, exit_code)

    return build
