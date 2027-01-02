"""A table location left unset follows the catalog the run is given.

Before this, the default locations came from VOLTLAKE_CATALOG alone, so
`--catalog dlh_sandbox` with the variable unset wrote the sandbox catalog while
DuckDB read production's tables -- the cross-environment read the dev/prd
separation exists to rule out (docs/design/dev-prd-environment-separation.md).

Each entrypoint is stopped at its first scan: the location it was about to read
is all these tests need, so no storage, catalog or DuckDB is touched.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable
from typing import Any
from unittest.mock import MagicMock

import pytest


class _StopAtScan(Exception):
    pass


SDA_COMPANY_KEYS = ("chugoku", "shikoku", "tohoku")

ENTRYPOINTS = [
    (
        "pipeline.jepx.bronze_to_silver_jepx_spot_price",
        "run_bronze_to_silver_jepx_spot_price",
    ),
    (
        "pipeline.jma.bronze_to_silver_jma_forecast",
        "run_bronze_to_silver_jma_forecast",
    ),
    (
        "pipeline.occto.bronze_to_silver_occto_unit_generation_actuals",
        "run_bronze_to_silver_occto_unit_generation_actuals",
    ),
    (
        "pipeline.jepx.silver_to_gold_jepx_spot_price",
        "run_silver_to_gold_jepx_spot_price",
    ),
    ("pipeline.jepx.quality_jepx_spot_price", "run_jepx_gold_quality_check"),
]
# One implementation serves every company; each company is its own case.
COMPANY_ENTRYPOINTS = [
    (
        "pipeline.supply_demand_actuals.bronze_to_silver_supply_demand_actuals",
        "run_bronze_to_silver_supply_demand_actuals",
        {"company": key},
    )
    for key in SDA_COMPANY_KEYS
]
ALL_ENTRYPOINTS = [(m, e, {}) for m, e in ENTRYPOINTS] + COMPANY_ENTRYPOINTS


def _first_scanned_location(
    monkeypatch: pytest.MonkeyPatch, module_name: str, entrypoint: str, **kwargs: Any
) -> str:
    module = importlib.import_module(module_name)
    scanned: list[str] = []

    def stop_at_scan(location: str) -> str:
        scanned.append(location)
        raise _StopAtScan

    monkeypatch.setattr(module, "iceberg_scan_relation", stop_at_scan)
    for name in ("get_catalog", "create_duckdb_connection"):
        if hasattr(module, name):
            monkeypatch.setattr(module, name, MagicMock())

    run: Callable[..., object] = getattr(module, entrypoint)
    with pytest.raises(_StopAtScan):
        run(**kwargs)
    return scanned[0]


@pytest.fixture
def _endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    # table_location() resolves the warehouse through the full catalog
    # properties, which require an endpoint; nothing connects to it here.
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://127.0.0.1:9")


@pytest.mark.usefixtures("_endpoint")
@pytest.mark.parametrize(("module_name", "entrypoint", "extra"), ALL_ENTRYPOINTS)
def test_an_explicit_sandbox_catalog_reads_the_sandbox_bucket(
    monkeypatch: pytest.MonkeyPatch,
    module_name: str,
    entrypoint: str,
    extra: dict[str, Any],
) -> None:
    # VOLTLAKE_CATALOG is unset (tests/conftest.py), i.e. it names production.
    location = _first_scanned_location(
        monkeypatch, module_name, entrypoint, catalog_name="dlh_sandbox", **extra
    )

    assert location.startswith("s3://jp-power-grid-sandbox/")


@pytest.mark.usefixtures("_endpoint")
@pytest.mark.parametrize(("module_name", "entrypoint", "extra"), ALL_ENTRYPOINTS)
def test_with_no_catalog_given_the_target_catalog_decides(
    monkeypatch: pytest.MonkeyPatch,
    module_name: str,
    entrypoint: str,
    extra: dict[str, Any],
) -> None:
    monkeypatch.setenv("VOLTLAKE_CATALOG", "dlh_sandbox")

    location = _first_scanned_location(monkeypatch, module_name, entrypoint, **extra)

    assert location.startswith("s3://jp-power-grid-sandbox/")


def test_an_unset_target_reads_production(monkeypatch: pytest.MonkeyPatch) -> None:
    # Production is Basin, which has to be asked where the table is.
    module = importlib.import_module("pipeline.jepx.bronze_to_silver_jepx_spot_price")
    asked: list[str] = []

    def record(catalog_name: str, *_args: object) -> str:
        asked.append(catalog_name)
        return "s3://bucket/bronze/table"

    monkeypatch.setattr(module, "table_location", record)
    _first_scanned_location(
        monkeypatch, module.__name__, "run_bronze_to_silver_jepx_spot_price"
    )

    assert asked == ["dlh_basin"]
