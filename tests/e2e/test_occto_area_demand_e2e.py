"""OCCTO area demand actuals raw -> bronze -> silver on an in-process S3.

Only the HTTP session is replaced (by the 2026-12-15 seven-day file, byte for
byte); storage, the ingestion log, the Iceberg catalog, the bronze append and
the silver window write are the real ones, against moto and a catalog in
tmp_path (tests/e2e/conftest.py). Nothing here reaches R2 or OCCTO.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import polars as pl
import requests

from common.iceberg.catalog import get_catalog
from common.storage_client import ObjectStorageClient
from pipeline.bronze.source_to_bronze_occto_area_demand_actuals import (
    run_source_to_bronze_occto_area_demand_actuals,
)
from pipeline.raw.source_to_raw_occto_area_demand_actuals import (
    OcctoAreaDemandConfig,
    OcctoAreaDemandScraper,
    run_source_to_raw_occto_area_demand_actuals,
)
from pipeline.silver.bronze_to_silver_occto_area_demand_actuals import (
    run_bronze_to_silver_occto_area_demand_actuals,
)

WEEK = (
    Path(__file__).resolve().parents[1]
    / "fixtures"
    / "occto_area_demand_actuals"
    / "demand_actuals_daily_2026-12-07_2026-12-13.csv"
)
FROM, TO = date(2026, 12, 7), date(2026, 12, 13)


def _ajax(header: dict[str, str]) -> bytes:
    return json.dumps(
        {
            "root": {
                "returnCode": "0",
                "errMessage": None,
                "interceptorErr": None,
                "bizRoot": {"header": {k: {"value": v} for k, v in header.items()}},
            }
        }
    ).encode()


class _ScriptedSession:
    def __init__(self, csv: bytes) -> None:
        self._answers = [
            b"<html>menu</html>",
            b"<html>screen</html>",
            _ajax({"requestToken": "t1"}),
            _ajax({"requestToken": "t2", "downloadKey": "k"}),
            csv,
        ]

    def request(self, *, method: str, url: str, **_: Any) -> requests.Response:
        response = requests.Response()
        response.status_code = 200
        response._content = self._answers.pop(0)
        response.url = url
        return response

    def close(self) -> None:
        pass


def _scrape(bucket_name: str, ingested_at: datetime) -> str:
    scraper = OcctoAreaDemandScraper(
        config=OcctoAreaDemandConfig(request_interval_seconds=0),
        session=_ScriptedSession(WEEK.read_bytes()),  # type: ignore[arg-type]
    )
    return run_source_to_raw_occto_area_demand_actuals(
        ObjectStorageClient(),
        scraper,
        bucket_name,
        from_date=FROM,
        to_date=TO,
        clock=lambda: ingested_at,
    ).object_key


def test_raw_to_bronze_to_silver(
    isolated_s3: str, bucket_name: str, catalog_name: str
) -> None:
    storage = ObjectStorageClient()
    _scrape(bucket_name, datetime(2026, 12, 15, 20, 45, tzinfo=UTC))

    # bronze creates its table on first use and loads the whole week
    first = run_source_to_bronze_occto_area_demand_actuals(
        storage, bucket_name, catalog_name
    )
    assert first == 7 * 26

    # the next day's run brings the same values: nothing is appended
    _scrape(bucket_name, datetime(2026, 12, 16, 20, 45, tzinfo=UTC))
    assert (
        run_source_to_bronze_occto_area_demand_actuals(
            storage, bucket_name, catalog_name
        )
        == 0
    )

    result = run_bronze_to_silver_occto_area_demand_actuals(
        catalog_name=catalog_name, from_date=FROM, to_date=TO
    )
    assert result.write.rows_written == 7 * 24 * 10

    silver = pl.from_arrow(
        get_catalog(catalog_name)
        .load_table("silver.occto_area_demand_actuals")
        .scan()
        .to_arrow()
    )
    assert isinstance(silver, pl.DataFrame)
    assert silver.height == 7 * 24 * 10
    assert silver.schema["demand_mwh"] == pl.Float64
    kyushu = silver.filter(
        (pl.col("area") == "kyushu")
        & (pl.col("target_date") == date(2026, 12, 13))
        & (pl.col("hour_of_day") == 0)
    )
    assert kyushu["demand_mwh"].item() == 7817.0
    assert silver["status"].unique().to_list() == ["loaded"]
