"""Unit tests for the Chugoku supply_demand_actuals raw-to-bronze parsing helpers.

parse_year_csv() / extract_target_date_rows() are pure functions exercised
directly (no object storage/Iceberg needed), same coverage philosophy as
test_source_to_bronze_power_usage_hokuriku.py -- the Iceberg append path
itself has no equivalent coverage for JEPX/OCCTO/power_usage_hokuriku
either. Correctness against real live data (2026-08-14) was additionally
verified manually during development.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyiceberg.catalog.sql import SqlCatalog

from common.iceberg.catalog import provision_table
from pipeline.bronze import source_to_bronze_supply_demand_actuals_chugoku as module
from pipeline.bronze.source_to_bronze_supply_demand_actuals_chugoku import (
    extract_target_date_rows,
    parse_year_csv,
)

CHUGOKU_TEXT = (
    "2026/8/15 1:52 UPDATE\r\n"
    "\r\n"
    "DATE,TIME,実績(万kW)\r\n"
    "2026/4/1,0:00,600\r\n"
    "2026/4/1,1:00,590\r\n"
)


def test_parse_year_csv_skips_update_and_blank_line():
    df = parse_year_csv(CHUGOKU_TEXT)

    assert df.columns == ["DATE", "TIME", "実績(万kW)"]
    assert df.height == 2


def test_extract_target_date_rows_filters_and_normalizes_unpadded_date():
    df = parse_year_csv(CHUGOKU_TEXT)

    result = extract_target_date_rows(df, date(2026, 4, 1))

    assert result.height == 2
    assert set(result["DATE"].to_list()) == {"2026-04-01"}
    assert result["TIME"].to_list() == ["00:00", "01:00"]


def test_extract_target_date_rows_returns_empty_for_unmatched_date():
    df = parse_year_csv(CHUGOKU_TEXT)

    result = extract_target_date_rows(df, date(2099, 1, 1))

    assert result.is_empty()


# ---------------------------------------------------------------------------
# A lost race with another writer (Basin migration P2b)
# ---------------------------------------------------------------------------


@pytest.fixture
def catalog(tmp_path: Path) -> SqlCatalog:
    catalog = SqlCatalog(
        "scratch",
        uri=f"sqlite:///{tmp_path / 'catalog.db'}",
        warehouse=(tmp_path / "warehouse").as_uri(),
    )
    provision_table(catalog, module.TABLE_IDENTIFIER, module.SCHEMA_PATH)
    return catalog


def test_a_day_another_writer_ingested_meanwhile_is_not_appended_twice(
    catalog: SqlCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The other writer appends the same day between this run's check and its
    # append. This run's commit is refused; its retry checks again, finds the
    # day, and appends nothing -- PyIceberg's own replay would have added it.
    target = date(2026, 4, 1)
    real_check = module.target_date_exists
    checks: list[bool] = []

    def racing_check(table: object, target_date: date) -> bool:
        found = real_check(table, target_date)
        if not checks:
            other = catalog.load_table(module.TABLE_IDENTIFIER)
            rows = module._prepare_rows(None, "b", "k", target, "other", "other-run")  # type: ignore[arg-type]
            other.append(rows.to_arrow().cast(other.schema().as_arrow()))
        checks.append(found)
        return found

    monkeypatch.setattr(module, "get_catalog", lambda _name: catalog)
    monkeypatch.setattr(module, "read_object_text", lambda **_: CHUGOKU_TEXT)
    monkeypatch.setattr(module, "target_date_exists", racing_check)
    monkeypatch.setattr("common.iceberg.commit_retry._BACKOFF_BASE_SECONDS", 0.0)

    appended = module.run_source_to_bronze_supply_demand_actuals_chugoku(
        None,  # type: ignore[arg-type]
        "b",
        "k",
        target,
        catalog_name="scratch",
        execution_id="this-run",
    )

    assert appended == 0
    assert checks == [False, True]
    held = catalog.load_table(module.TABLE_IDENTIFIER).scan().to_arrow()
    assert set(held.column("execution_id").to_pylist()) == {"other-run"}
    assert held.num_rows == 2
