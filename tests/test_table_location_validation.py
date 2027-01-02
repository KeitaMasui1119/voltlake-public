"""Every entrypoint that takes a table location refuses one that is not a
plain s3:// path before it reaches DuckDB's SQL (issue #175).

The locations are interpolated into ``iceberg_scan('...')`` and some arrive as
CLI arguments (``--bronze-location``, ``--area-location``), so a quote in one
must fail rather than end the string literal.
"""

from __future__ import annotations

import pytest

from dashboard import queries
from pipeline.jepx import bronze_to_silver_jepx_spot_price as silver_jepx
from pipeline.jepx import silver_to_gold_jepx_spot_price as gold_jepx
from pipeline.occto import (
    bronze_to_silver_occto_unit_generation_actuals as silver_occto,
)

BAD_LOCATION = "s3://jp-power-grid-dev/bronze/x') UNION SELECT 1 --"


@pytest.fixture(autouse=True)
def _no_catalog(monkeypatch: pytest.MonkeyPatch) -> None:
    """Validation must come first: no catalog is opened for a bad location."""

    def _fail(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("get_catalog() was called before the location check")

    for module in (silver_jepx, silver_occto, gold_jepx):
        monkeypatch.setattr(module, "get_catalog", _fail)


def test_jepx_silver_rejects_a_bad_bronze_location() -> None:
    with pytest.raises(ValueError, match="Not a plain s3:// table location"):
        silver_jepx.run_bronze_to_silver_jepx_spot_price(bronze_location=BAD_LOCATION)


def test_occto_silver_rejects_a_bad_bronze_location() -> None:
    with pytest.raises(ValueError, match="Not a plain s3:// table location"):
        silver_occto.run_bronze_to_silver_occto_unit_generation_actuals(
            bronze_location=BAD_LOCATION
        )


def test_jepx_gold_rejects_a_bad_area_location() -> None:
    with pytest.raises(ValueError, match="Not a plain s3:// table location"):
        gold_jepx.run_silver_to_gold_jepx_spot_price(area_location=BAD_LOCATION)


def test_jepx_gold_rejects_a_bad_base_location() -> None:
    with pytest.raises(ValueError, match="Not a plain s3:// table location"):
        gold_jepx.run_silver_to_gold_jepx_spot_price(
            # Given, so that no catalog is asked for it: a REST catalog has to be.
            area_location="s3://bucket/silver/area",
            base_location=BAD_LOCATION,
        )


def test_dashboard_relation_rejects_a_bad_location() -> None:
    with pytest.raises(ValueError, match="Not a plain s3:// table location"):
        queries.iceberg(BAD_LOCATION)
