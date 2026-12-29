"""Silver -> dbt build -> gold on an in-process S3 (docs/design/gold-dbt.md).

Everything is real but the data: the silver table is written by the shared
window write, the orchestrator mounts it through DuckDB's iceberg extension, dbt
runs in its own process against moto, and the mart is published to the catalog
in tmp_path. Nothing here reaches R2.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

import polars as pl
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import AlwaysTrue

from common.iceberg_window_write import write_window_replace
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.timezones import JST
from orchestration.pl_gold import run_gold_orchestrated_pipeline

SILVER = "silver.occto_area_demand_actuals"
GOLD = "gold.occto_area_demand_daily"
AS_OF = date(2026, 12, 30)
LAST_DAY = AS_OF - timedelta(days=2)


def _write_silver(catalog: Catalog, *, days: int, mwh: float) -> None:
    rows = [
        {
            "target_date": LAST_DAY - timedelta(days=day),
            "hour_of_day": hour,
            "area": "kyushu",
            "delivery_datetime": datetime.combine(
                LAST_DAY - timedelta(days=day), time(hour), tzinfo=JST
            ),
            "demand_mwh": mwh + hour,
            "source_data": "test",
        }
        for day in range(days)
        for hour in range(24)
    ]
    schema = ICEBERG_SCHEMA_ROOT / "silver" / "occto_area_demand_actuals"
    write_window_replace(
        catalog,
        table_identifier=SILVER,
        schema_path=str(schema / "occto_area_demand_actuals.csv"),
        frame=pl.DataFrame(rows).with_columns(pl.col("hour_of_day").cast(pl.Int32)),
        key_cols=("target_date", "hour_of_day", "area"),
        overwrite_filter=AlwaysTrue(),
        execution_id="silver-run",
    )


def _rows(catalog: Catalog, table: str) -> pl.DataFrame:
    frame = pl.from_arrow(catalog.load_table(table).scan().to_arrow())
    assert isinstance(frame, pl.DataFrame)
    return frame


def _run(catalog_name: str) -> list[str]:
    results = run_gold_orchestrated_pipeline(
        dataset="occto_area_demand", catalog_name=catalog_name, as_of_date=AS_OF
    )
    return [result.status for result in results]


def test_gold_is_published_replaced_and_kept_when_a_test_fails(
    provisioned_catalog: Catalog, catalog_name: str
) -> None:
    # The first run creates the table with the whole history.
    _write_silver(provisioned_catalog, days=3, mwh=100.0)
    assert _run(catalog_name) == ["success", "success"]
    first = _rows(provisioned_catalog, GOLD)
    assert first["demand_mwh"].to_list() == [24 * 100.0 + sum(range(24))] * 3
    assert first["source_data"].unique().to_list() == [SILVER]

    # A correction in silver replaces the rows; it does not add any.
    _write_silver(provisioned_catalog, days=3, mwh=200.0)
    assert _run(catalog_name) == ["success", "success"]
    second = _rows(provisioned_catalog, GOLD)
    assert second["min_demand_mw"].to_list() == [200.0] * 3

    # A data test that fails (demand far out of range) publishes nothing.
    _write_silver(provisioned_catalog, days=3, mwh=9_000_000.0)
    assert _run(catalog_name) == ["failed"]
    assert _rows(provisioned_catalog, GOLD).equals(second)

    # The run log holds the failed run too, and the run that wrote the rows.
    runs = _rows(provisioned_catalog, "metadata.pipeline_run_log")
    assert runs["run_id"].n_unique() == 3
    assert set(second["execution_id"]) < set(runs["run_id"])
    assert runs.filter(pl.col("step_status") == "failed").height == 1
