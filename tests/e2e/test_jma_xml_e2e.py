"""JMA forecast XML feed -> raw -> bronze -> silver on a moto S3 server (issue #225).

The two real Tokyo reports (tests/fixtures/jma_forecast_xml) are served by a fake
feed, saved by the real raw step, flattened into bronze by the real bronze
step, and pivoted by the real silver step -- unchanged from the JSON path -- so
this checks that the XML rows are shaped as silver expects, not just that they
parse.
"""

from __future__ import annotations

import re
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest
from pyiceberg.catalog import Catalog

from common.raw_ingestion_log import load_ingestion_log
from common.storage_client import ObjectStorageClient
from pipeline.bronze.source_to_bronze_jma_forecast import (
    DEFAULT_TABLE,
    run_source_to_bronze_jma_forecast,
)
from pipeline.raw.source_to_raw_jma_xml import run_source_to_raw_jma_xml
from pipeline.silver.bronze_to_silver_jma_forecast import (
    DAILY_TABLE,
    POP_TABLE,
    TEMP_TABLE,
    run_bronze_to_silver_jma_forecast,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "jma_forecast_xml"
SHORT = "20261204111640_0_VPFD51_130000.xml"
WEEKLY = "20261204073828_0_VPFW50_130000.xml"
DATA_URL = "https://www.data.jma.go.jp/developer/xml/data/"
RUN_AT = datetime(2026, 12, 4, 20, 20, tzinfo=UTC)


class _FeedScraper:
    """Serves the fixtures (and any extra reports) as the feed and its files."""

    def __init__(
        self, extra: dict[str, bytes] | None = None, extra_first: bool = False
    ) -> None:
        self.extra = extra or {}
        self.names = [SHORT, WEEKLY]
        extra_names = list(self.extra)
        self.names = (
            [*extra_names, *self.names] if extra_first else [*self.names, *extra_names]
        )

    def fetch_feed(self, feed: str) -> bytes:
        entries = "".join(
            f"<entry><id>{DATA_URL}{name}</id></entry>" for name in self.names
        )
        return (f'<feed xmlns="http://www.w3.org/2005/Atom">{entries}</feed>').encode()

    def fetch_report(self, url: str) -> bytes:
        name = url.rsplit("/", 1)[-1]
        if name in self.extra:
            return self.extra[name]
        return (FIXTURES / name).read_bytes()


def _table(catalog: Catalog, identifier: str) -> pl.DataFrame:
    arrow = catalog.load_table(identifier).scan().to_arrow()
    return pl.from_arrow(arrow)  # type: ignore[return-value]


@pytest.fixture
def raw_xml(jma_catalog: Catalog, bucket_name: str) -> list[str]:
    results = run_source_to_raw_jma_xml(
        ObjectStorageClient(),
        _FeedScraper(),  # type: ignore[arg-type]
        bucket_name,
        sleep=lambda _s: None,
        clock=lambda: RUN_AT,
    )
    assert [r.status for r in results] == ["saved", "saved"]
    return [
        f"raw/jma/forecast_xml/office=130000/{SHORT}",
        f"raw/jma/forecast_xml/office=130000/{WEEKLY}",
    ]


def test_bronze_loads_the_xml_reports_and_marks_them_processed(
    raw_xml: list[str], jma_catalog: Catalog, bucket_name: str
) -> None:
    client = ObjectStorageClient()

    rows = run_source_to_bronze_jma_forecast(client, bucket_name)

    bronze = _table(jma_catalog, DEFAULT_TABLE)
    assert bronze.height == rows > 0
    assert set(bronze["source_data"]) == set(raw_xml)
    assert set(bronze["block_index"]) == {"0", "1"}
    log = load_ingestion_log(client, bucket_name)
    assert set(log["bronze_status"]) == {"processed"}


def test_a_second_bronze_run_loads_nothing(
    raw_xml: list[str], jma_catalog: Catalog, bucket_name: str
) -> None:
    client = ObjectStorageClient()
    first = run_source_to_bronze_jma_forecast(client, bucket_name)

    second = run_source_to_bronze_jma_forecast(client, bucket_name)

    assert second == 0
    assert _table(jma_catalog, DEFAULT_TABLE).height == first


@pytest.fixture
def silver(
    raw_xml: list[str], jma_catalog: Catalog, bucket_name: str, catalog_name: str
) -> Catalog:
    run_source_to_bronze_jma_forecast(ObjectStorageClient(), bucket_name)
    run_bronze_to_silver_jma_forecast(
        catalog_name=catalog_name,
        bronze_location=f"s3://{bucket_name}/bronze/jma_forecast",
    )
    return jma_catalog


def test_silver_short_term_daily_comes_from_the_xml(silver: Catalog) -> None:
    daily = _table(silver, DAILY_TABLE).filter(
        (pl.col("source_kind") == "short") & (pl.col("area_name") == "tokyo")
    )

    by_date = {row["forecast_date"]: row for row in daily.to_dicts()}
    assert by_date[date(2026, 12, 6)]["weather_code"] == "202"
    assert by_date[date(2026, 12, 5)]["weather_code"] == "100"
    assert {row["class10_code"] for row in by_date.values()} == {"130010"}
    # the report time is the XML's own (20:00 JST), not the fetch time
    assert {row["report_datetime"] for row in by_date.values()} == {
        datetime(2026, 12, 4, 11, 0, tzinfo=UTC)
    }


def test_silver_pop_is_six_hourly_from_the_xml(silver: Catalog) -> None:
    pops = _table(silver, POP_TABLE).filter(pl.col("area_name") == "tokyo")

    by_start = {row["valid_from"]: row["pop_pct"] for row in pops.to_dicts()}
    assert by_start[datetime(2026, 12, 5, 9, 0, tzinfo=UTC)] == 10  # 12/05 18:00 JST
    assert len(by_start) == 5


def test_silver_temperatures_take_min_and_max_from_the_xml(silver: Catalog) -> None:
    temps = _table(silver, TEMP_TABLE).filter(pl.col("area_name") == "tokyo")

    short = temps.filter(pl.col("source_kind") == "short")
    day = short.filter(pl.col("forecast_date") == date(2026, 12, 5)).to_dicts()
    assert len(day) == 1
    assert day[0]["temp_min_c"] == 7.0
    assert day[0]["temp_max_c"] == 17.0

    weekly = temps.filter(
        (pl.col("source_kind") == "weekly")
        & (pl.col("forecast_date") == date(2026, 12, 6))
    ).to_dicts()
    assert len(weekly) == 1
    assert weekly[0]["temp_min_c"] == 9.0
    assert weekly[0]["temp_min_upper_c"] == 10.0
    assert weekly[0]["temp_min_lower_c"] == 8.0


def test_silver_weekly_daily_has_reliability_from_the_xml(silver: Catalog) -> None:
    weekly = _table(silver, DAILY_TABLE).filter(
        (pl.col("source_kind") == "weekly") & (pl.col("area_name") == "tokyo")
    )

    assert weekly.height == 7
    assert set(weekly["reliability"].drop_nulls()) <= {"A", "B", "C"}
    assert weekly.filter(pl.col("forecast_date") == date(2026, 12, 6))[
        "pop_pct"
    ].to_list() == [50]


# --- a correction (訂正) shares its ReportDateTime with the original ----------

CORRECTION = "20261204111700_0_VPFD51_130000.xml"  # later than SHORT


def _correction_of_short() -> bytes:
    """The Tokyo short-term report again, as a 訂正 with tomorrow's minimum 7 -> 8."""
    text = (FIXTURES / SHORT).read_text("utf-8")
    fixed, count = re.subn(
        r'(type="朝の最低気温"[^>]*>)7(<)', r"\g<1>8\g<2>", text, count=1
    )
    assert count == 1, "the fixture no longer has the minimum 7 this test corrects"
    assert "<InfoType>発表</InfoType>" in fixed
    return fixed.replace(
        "<InfoType>発表</InfoType>", "<InfoType>訂正</InfoType>"
    ).encode()


@pytest.mark.parametrize("correction_first", [True, False])
def test_a_correction_loaded_with_its_original_wins_in_silver(
    correction_first: bool,
    jma_catalog: Catalog,
    bucket_name: str,
    catalog_name: str,
) -> None:
    """Both files are read in one bronze run, so they share an ingestion_time:
    the later file must win whatever order the feed lists them in."""
    run_source_to_raw_jma_xml(
        ObjectStorageClient(),
        _FeedScraper(
            {CORRECTION: _correction_of_short()}, extra_first=correction_first
        ),  # type: ignore[arg-type]
        bucket_name,
        sleep=lambda _s: None,
        clock=lambda: RUN_AT,
    )
    run_source_to_bronze_jma_forecast(ObjectStorageClient(), bucket_name)

    run_bronze_to_silver_jma_forecast(
        catalog_name=catalog_name,
        bronze_location=f"s3://{bucket_name}/bronze/jma_forecast",
    )

    temps = _table(jma_catalog, TEMP_TABLE).filter(
        (pl.col("area_name") == "tokyo")
        & (pl.col("source_kind") == "short")
        & (pl.col("forecast_date") == date(2026, 12, 5))
    )
    assert temps["temp_min_c"].to_list() == [8.0]
