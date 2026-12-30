"""Both HJKS lists, source -> raw -> bronze -> silver on an in-process S3.

Only the HTTP session is replaced; it answers the page and then the CSV its form
posts back, with invented rows in the publisher's layout. Everything after the
download is the real orchestrator, against moto and a catalog in tmp_path
(tests/e2e/conftest.py). Nothing here reaches R2 or HJKS.

``test_hjks_outages_e2e.py`` covers what silver makes of a changed outage list.
"""

from __future__ import annotations

import csv
import io
from typing import Any

import polars as pl
import pytest
import requests
from pyiceberg.catalog import Catalog

from orchestration import pl_hjks as pipeline
from orchestration.pipeline_result import PipelineStepResult
from pipeline.hjks import hjks_raw_common
from pipeline.hjks.hjks_common import ENCODING, SOURCE_COLUMNS, UNIT_SOURCE_COLUMNS
from pipeline.hjks.source_to_raw_hjks_outages import HjksOutagesScraper
from pipeline.hjks.source_to_raw_hjks_units import HjksUnitsScraper

PAGE = (
    '<form method="post" action="list;jsessionid=ABC">'
    '<input type="hidden" name="_csrf" value="token-1" /></form>'
)
PLANT = ["東京", "テスト発電株式会社", "99999", "テスト発電所", "水力"]
OUTAGE = [
    *PLANT,
    *("1号機", "300000", "計画停止", "停止・その他", "", "2026/12/31 22:00"),
    *("あり", "2027/01/05", "点検", "2026/12/28 10:00"),
]


def _unit(name: str, output: int, updated: str) -> list[str]:
    period = ["2020/04/01", "9999/12/31"]
    return [*PLANT, name, str(output), "", "", *period, updated]


def _csv(columns: tuple[str, ...], *rows: list[str]) -> bytes:
    text = io.StringIO()
    writer = csv.writer(text)
    writer.writerow(columns)
    writer.writerows([[*row, ""] for row in rows])
    return text.getvalue().encode(ENCODING)


class _Site:
    """Answers GET with the page and a POST carrying its token with the CSV."""

    def __init__(self, body: bytes) -> None:
        self._body = body
        self.cookies: dict[str, str] = {}

    def get(self, url: str, **_: Any) -> requests.Response:
        return self._response(url, PAGE.encode())

    def request(
        self, *, method: str, url: str, data: dict[str, str], **_: Any
    ) -> requests.Response:
        accepted = (
            method == "POST"
            and url.endswith(";jsessionid=ABC")
            and data["csv"] == "csv"
            and data["_csrf"] == "token-1"
        )
        assert accepted, f"the site would refuse {method} {url} {data}"
        return self._response(url, self._body)

    @staticmethod
    def _response(url: str, body: bytes) -> requests.Response:
        response = requests.Response()
        response.status_code = 200
        response.url = url
        response._content = body
        return response

    def close(self) -> None:
        pass


@pytest.fixture
def run(
    monkeypatch: pytest.MonkeyPatch,
    advance_clock_of,
    provisioned_catalog: Catalog,
    bucket_name: str,
    catalog_name: str,
):
    """Run one list's pipeline and return its steps' statuses by name."""
    advance_clock_of(hjks_raw_common)

    def _run(hjks_list: str, body: bytes) -> dict[str, str]:
        name, scraper = {
            "outages": ("HjksOutagesScraper", HjksOutagesScraper),
            "units": ("HjksUnitsScraper", HjksUnitsScraper),
        }[hjks_list]
        monkeypatch.setattr(
            pipeline,
            name,
            lambda: scraper(session=_Site(body)),  # type: ignore[arg-type]
        )
        steps: list[PipelineStepResult] = pipeline.run_hjks_orchestrated_pipeline(
            hjks_list=hjks_list, bucket_name=bucket_name, catalog_name=catalog_name
        )
        return {step.name: step.status for step in steps}

    return _run


def _rows(catalog: Catalog, table: str) -> pl.DataFrame:
    frame = pl.from_arrow(catalog.load_table(table).scan().to_arrow())
    assert isinstance(frame, pl.DataFrame)
    return frame


def _units(catalog: Catalog) -> list[tuple[str, int, int, bool]]:
    return (
        _rows(catalog, "silver.hjks_units")
        .select("unit_name", "version_no", "authorized_output_kw", "is_latest_version")
        .sort("unit_name", "version_no")
        .rows()
    )


LOADED = {
    "source_to_raw": "success",
    "raw_to_bronze": "success",
    "bronze_to_silver": "success",
}


def test_a_new_rating_in_the_unit_list_becomes_the_latest_version(
    run, provisioned_catalog: Catalog
) -> None:
    first = _unit("1号機", 300000, "2026/12/01 10:00")
    other = _unit("2号機", 100000, "2026/12/01 10:00")
    listed = _csv(UNIT_SOURCE_COLUMNS, first, other)

    assert run("units", listed) == LOADED
    before = [("1号機", 1, 300000, True), ("2号機", 1, 100000, True)]
    assert _units(provisioned_catalog) == before

    # the same file again: nothing to save, nothing to load, silver as it was
    assert run("units", listed) == {
        "source_to_raw": "skipped",
        "raw_to_bronze": "skipped",
        "bronze_to_silver": "success",
    }
    assert _units(provisioned_catalog) == before

    uprated = _unit("1号機", 320000, "2027/01/01 00:00")
    assert run("units", _csv(UNIT_SOURCE_COLUMNS, uprated, other)) == LOADED
    assert _rows(provisioned_catalog, "bronze.hjks_units").height == 3
    assert _units(provisioned_catalog) == [
        ("1号機", 1, 300000, False),
        ("1号機", 2, 320000, True),
        ("2号機", 1, 100000, True),
    ]


def test_an_outage_goes_from_the_download_to_silver(
    run, provisioned_catalog: Catalog
) -> None:
    assert run("outages", _csv(SOURCE_COLUMNS, OUTAGE)) == LOADED

    row = _rows(provisioned_catalog, "silver.hjks_outages").row(0, named=True)
    assert (row["plant_code"], row["unit_name"]) == ("99999", "1号機")
    assert row["is_latest_version"]
    assert row["is_in_latest_snapshot"]
    # one run id, from the download to the row in silver
    log = _rows(provisioned_catalog, "metadata.pipeline_run_log")
    assert log["run_id"].unique().to_list() == [row["execution_id"]]
