"""Silver -> dbt build -> gold on an in-process S3 (docs/design/gold-dbt.md).

Everything is real but the data: the silver table is written by the shared
window write, the orchestrator mounts it through DuckDB's iceberg extension, dbt
runs in its own process against moto, and the mart is published to the catalog
in tmp_path. Nothing here reaches R2.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import AlwaysTrue

from common.dbt_project import MARTS_DIR, mart_datasets
from common.iceberg.catalog import provision_table
from common.iceberg.schema import build_table_schema
from common.iceberg_window_write import write_window_replace
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.timezones import JST
from orchestration.pl_gold import run_gold_orchestrated_pipeline

SILVER = "silver.occto_area_demand_actuals"
GOLD = "gold.occto_area_demand_daily"
AS_OF = date(2026, 12, 30)
LAST_DAY = AS_OF - timedelta(days=2)


# The least each dataset builds from: {dataset: {silver table: rows}}. Every
# dataset needs an entry; tests/gold/ is where the numbers are checked.
_ONE_SOURCE: Mapping[str, Mapping[str, Sequence[Mapping[str, Any]]]] = {
    "occto_area_demand": {
        "occto_area_demand_actuals": [
            {
                "target_date": LAST_DAY,
                "hour_of_day": 0,
                "area": "kyushu",
                "demand_mwh": 1.0,
            }
        ]
    },
    "area_supply_demand": {
        # What the demand is checked against before the mart is built.
        "occto_area_demand_actuals": [],
        **{
            f"area_supply_demand_{area}": [
                {"target_date": LAST_DAY, "slot_of_day": 0, "demand_mw": 100}
            ]
            for area in (
                "hokkaido",
                "tohoku",
                "tokyo",
                "chubu",
                "hokuriku",
                "kansai",
                "chugoku",
                "shikoku",
            )
        },
    },
    "power_usage": {
        "power_usage_kansai_hourly": [
            {"target_date": LAST_DAY, "hour_of_day": 0, "actual_demand": 1500}
        ],
        **{
            f"power_usage_{area}_{block}": []
            for area in (
                "hokkaido",
                "tokyo",
                "chubu",
                "hokuriku",
                "chugoku",
                "okinawa",
            )
            for block in ("hourly", "daily_summary")
        },
        "power_usage_kansai_daily_summary": [{"target_date": LAST_DAY}],
        "occto_area_demand_actuals": [],
    },
    "supply_demand_actuals": {
        "occto_area_demand_actuals": [],
        **{
            f"supply_demand_actuals_{company}": [
                {"target_date": LAST_DAY, "hour_of_day": 0, "actual_demand_10k_kw": 500}
            ]
            for company in ("tohoku", "chugoku", "shikoku")
        },
    },
    "occto_unit_generation": {
        "occto_unit_generation_actuals": [
            {
                "target_date": LAST_DAY,
                "time_code": 1,
                "area": "東京",
                "power_generation_method_and_fuel_type": "原子力",
                "generation_kwh": 650_000,
            }
        ]
    },
    "jma_forecast": {
        "jma_forecast_daily": [
            {
                "area_name": "tokyo",
                "forecast_date": LAST_DAY,
                "source_kind": "short",
                "weather_code": "100",
                "report_datetime": datetime.combine(LAST_DAY, time(5), tzinfo=JST),
            }
        ],
        "jma_forecast_temp": [],
        "jma_forecast_pop": [],
        "jma_area_mapping": [{"area_name": "tokyo", "city_name": "東京"}],
    },
    "hjks_outages": {
        "hjks_outages": [
            {
                "area_name": "tokyo",
                "plant_type": "原子力",
                "outage_category": "計画停止",
                "authorized_output_kw": 1_100_000,
                "recovery_date": LAST_DAY,
                "is_in_latest_snapshot": True,
            }
        ],
        "hjks_units": [],
        "occto_unit_generation_actuals": [],
    },
}

SMALLEST_INPUTS: Mapping[str, Mapping[str, Sequence[Mapping[str, Any]]]] = {
    **_ONE_SOURCE,
    # Reads the marts of three other datasets, so their silver tables, and the
    # JEPX gold table as it was published.
    "area_market": {
        **_ONE_SOURCE["area_supply_demand"],
        **_ONE_SOURCE["hjks_outages"],
        "occto_area_demand_actuals": [
            {
                "target_date": LAST_DAY,
                "hour_of_day": hour,
                "area": "kyushu",
                "demand_mwh": 1.0,
            }
            for hour in range(24)
        ],
        "gold.jepx_spot_price_daily": [
            {
                "delivery_date": LAST_DAY,
                "area_name": "kyushu",
                "avg_price": Decimal("12.5"),
            }
        ],
    },
}

# What a required column that no model reads is filled with, by Iceberg type.
FILLERS: Mapping[str, Any] = {
    "timestamptz": datetime(2026, 12, 28, tzinfo=UTC),
    "date": LAST_DAY,
    "string": "x",
    "int": 0,
    "long": 0,
    "boolean": True,
}


def _qualified(table: str) -> str:
    """A name in SMALLEST_INPUTS is a silver table unless it names its layer."""
    return table if "." in table else f"silver.{table}"


def _schema_path(table: str) -> Path:
    layer, name = table.split(".")
    [path] = (ICEBERG_SCHEMA_ROOT / layer).rglob(f"{name}.csv")
    return path


def _write_rows(
    catalog: Catalog, table: str, rows: Sequence[Mapping[str, Any]]
) -> None:
    """Write rows to ``<layer>.<name>``, filling the required columns left out.

    No rows makes an empty table: a dataset must build when one company has none.
    """
    path = _schema_path(table)
    if not rows:
        provision_table(catalog, table, str(path))
        return
    schema = build_table_schema(str(path))
    fillers = {
        field.name: FILLERS[str(field.field_type)]
        for field in schema.fields
        if field.required
    }
    filled = [{**fillers, **row, "source_data": "test"} for row in rows]
    names = {name for row in filled for name in row}
    selected = schema.select(*(f.name for f in schema.fields if f.name in names))
    frame = pl.from_arrow(pa.Table.from_pylist(filled, schema=selected.as_arrow()))
    assert isinstance(frame, pl.DataFrame)
    write_window_replace(
        catalog,
        table_identifier=table,
        schema_path=str(path),
        frame=frame,
        key_cols=tuple(sorted(schema.identifier_field_names())),
        overwrite_filter=AlwaysTrue(),
        execution_id="silver-run",
    )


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


@pytest.mark.parametrize("dataset", mart_datasets())
def test_every_dataset_reads_its_input_tables_and_publishes_its_marts(
    provisioned_catalog: Catalog, catalog_name: str, dataset: str
) -> None:
    for table, rows in SMALLEST_INPUTS[dataset].items():
        _write_rows(provisioned_catalog, _qualified(table), rows)

    results = run_gold_orchestrated_pipeline(
        dataset=dataset, catalog_name=catalog_name, as_of_date=AS_OF
    )

    marts = sorted(path.stem for path in (MARTS_DIR / dataset).glob("*.sql"))
    assert [r.name for r in results] == ["dbt_build", *(f"publish_{m}" for m in marts)]
    assert {r.status for r in results} == {"success"}
    for mart in marts:
        assert _rows(provisioned_catalog, f"gold.{mart}").height > 0
