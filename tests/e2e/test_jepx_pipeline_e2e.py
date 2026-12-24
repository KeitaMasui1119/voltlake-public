"""The JEPX pipeline end to end on a moto S3 server (issue #120).

Source -> raw -> bronze -> silver -> gold, through the real orchestrator and
gold builder, the real catalog, PyIceberg writes and DuckDB reads. Only the
HTTP download is replaced, by a canned JEPX CSV. The R2 integration tests check
the storage path; this checks the pipeline built on it, which no other test
runs, so a green PR CI now says the pipeline still ingests.

The CSV is two weekdays of 48 half-hour slots in cp932 with the column names
read from the bronze schema file, so the test follows the schema rather than
repeating it.
"""

from __future__ import annotations

import csv
import io
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from pyiceberg.catalog import Catalog

from common.duckdb_utils import create_duckdb_connection
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from orchestration import pl_jepx_spot_price as jepx_pipeline
from pipeline.jepx.source_to_raw_jepx_spot_price import JEPXSpotSummaryScraper

BRONZE_SCHEMA = (
    ICEBERG_SCHEMA_ROOT / "bronze" / "jepx_spot_price" / "jepx_spot_price.csv"
)
SILVER_SCHEMA_DIR = ICEBERG_SCHEMA_ROOT / "silver" / "jepx_spot_price"
GOLD_SCHEMA_DIR = ICEBERG_SCHEMA_ROOT / "gold" / "jepx_spot_price"
DAYS = (date(2026, 4, 1), date(2026, 4, 2))  # Wed, Thu: weekdays, no holiday
SLOTS = 48
AREAS = 9
# Two consecutive slots of the second day price at a spike: one SPIKE event
# per area, so the events table is exercised with rows and not only empty.
SPIKE_DAY = DAYS[1]
SPIKE_SLOTS = (20, 21)
SPIKE_PRICE = "60.00"
FISCAL_YEAR = 2026
TARGET_AT = datetime(2026, 5, 1, tzinfo=UTC)


def _source_columns() -> list[str]:
    with BRONZE_SCHEMA.open(encoding="utf-8", newline="") as handle:
        return [row["source_name"] for row in csv.DictReader(handle)]


def _jepx_csv() -> bytes:
    """Two days of spot summary rows, header and encoding as JEPX serves them."""
    columns = _source_columns()
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\r\n")
    writer.writerow(columns)
    for day in DAYS:
        for slot in range(1, SLOTS + 1):
            price = f"{10 + slot / 10:.2f}"
            if day == SPIKE_DAY and slot in SPIKE_SLOTS:
                price = SPIKE_PRICE
            writer.writerow(
                [day.strftime("%Y/%m/%d"), slot, "1000", "900", "800", price]
                + [price] * AREAS
                + ["0"] * (len(columns) - 6 - AREAS)
            )
    return buffer.getvalue().encode("cp932")


class _FakeResponse:
    status_code = 200

    def __init__(self, content: bytes) -> None:
        self.content = content
        self.headers = {
            "ETag": '"e2e"',
            "Last-Modified": "Wed, 01 Apr 2026 00:00:00 GMT",
        }

    def raise_for_status(self) -> None:
        return None


class _FakeSession:
    """Stands in for requests.Session: every request returns the canned CSV."""

    def __init__(self, content: bytes) -> None:
        self.content = content
        self.requests: list[str] = []

    def request(self, **kwargs: object) -> _FakeResponse:
        self.requests.append(str(kwargs["url"]))
        return _FakeResponse(self.content)

    def close(self) -> None:
        return None


@pytest.fixture
def fake_session(monkeypatch: pytest.MonkeyPatch) -> _FakeSession:
    session = _FakeSession(_jepx_csv())
    monkeypatch.setattr(
        jepx_pipeline,
        "JEPXSpotSummaryScraper",
        lambda: JEPXSpotSummaryScraper(session=session),
    )
    return session


def _run_orchestrator(tmp_path: Path, bucket_name: str, catalog_name: str):
    return jepx_pipeline.run_jepx_orchestrated_pipeline(
        bucket_name=bucket_name,
        timestamp_ms=int(TARGET_AT.timestamp() * 1000),
        catalog_name=catalog_name,
        bronze_table_identifier="bronze.jepx_spot_price",
        bronze_schema_path=str(BRONZE_SCHEMA),
        allow_duplicate_source=False,
        bronze_location=f"s3://{bucket_name}/bronze/jepx_spot_price",
        silver_schema_dir=str(SILVER_SCHEMA_DIR),
        silver_fiscal_year=None,
        silver_all_fiscal_years=False,
        gold_schema_dir=str(GOLD_SCHEMA_DIR),
        run_gold_step=True,
        silver_area_location=f"s3://{bucket_name}/silver/jepx_spot_price_area",
        silver_base_location=f"s3://{bucket_name}/silver/jepx_spot_price_base",
    )


def _count(bucket_name: str, table: str) -> int:
    conn = create_duckdb_connection()
    row = conn.execute(
        f"select count(*) from iceberg_scan('s3://{bucket_name}/{table}')"
    ).fetchone()
    assert row is not None
    return row[0]


def test_jepx_pipeline_runs_from_source_to_gold(
    provisioned_catalog: Catalog,
    fake_session: _FakeSession,
    tmp_path: Path,
    bucket_name: str,
    catalog_name: str,
) -> None:
    results = _run_orchestrator(tmp_path, bucket_name, catalog_name)

    assert [(r.name, r.status) for r in results] == [
        ("source_to_raw", "success"),
        ("raw_to_bronze", "success"),
        ("bronze_to_silver", "success"),
        ("silver_to_gold", "success"),
    ]
    assert len(fake_session.requests) == 1

    slots = len(DAYS) * SLOTS
    assert _count(bucket_name, "bronze/jepx_spot_price") == slots
    assert _count(bucket_name, "silver/jepx_spot_price_base") == slots
    assert _count(bucket_name, "silver/jepx_spot_price_block") == slots
    assert _count(bucket_name, "silver/jepx_spot_price_area") == slots * AREAS
    assert _count(bucket_name, "gold/jepx_spot_price_daily") == len(DAYS) * AREAS
    assert _count(bucket_name, "gold/jepx_spot_price_area_spread") == slots * AREAS
    assert _count(bucket_name, "gold/jepx_spot_price_period_profile") == AREAS * SLOTS
    # One month, and one spike event per area (two consecutive slots).
    assert _count(bucket_name, "gold/jepx_spot_price_monthly") == AREAS
    assert _count(bucket_name, "gold/jepx_spot_price_events") == AREAS


def test_silver_has_no_duplicate_intervals_and_the_run_is_logged(
    provisioned_catalog: Catalog,
    fake_session: _FakeSession,
    tmp_path: Path,
    bucket_name: str,
    catalog_name: str,
) -> None:
    _run_orchestrator(tmp_path, bucket_name, catalog_name)

    conn = create_duckdb_connection()
    base = f"iceberg_scan('s3://{bucket_name}/silver/jepx_spot_price_base')"
    row = conn.execute(
        f"select count(*) - count(distinct delivery_datetime) from {base}"
    ).fetchone()
    assert row is not None and row[0] == 0

    log = provisioned_catalog.load_table("metadata.pipeline_run_log").scan()
    steps = sorted(log.to_arrow().to_pylist(), key=lambda r: r["step_seq"])
    assert [r["step_name"] for r in steps] == [
        "source_to_raw",
        "raw_to_bronze",
        "bronze_to_silver",
        "silver_to_gold",
    ]
    assert len({r["run_id"] for r in steps}) == 1


def test_running_again_with_the_same_source_changes_nothing(
    provisioned_catalog: Catalog,
    fake_session: _FakeSession,
    tmp_path: Path,
    bucket_name: str,
    catalog_name: str,
) -> None:
    _run_orchestrator(tmp_path, bucket_name, catalog_name)
    first = {
        t: _count(bucket_name, t)
        for t in ("bronze/jepx_spot_price", "silver/jepx_spot_price_area")
    }

    _run_orchestrator(tmp_path, bucket_name, catalog_name)

    assert {t: _count(bucket_name, t) for t in first} == first


def test_a_republished_file_appends_only_new_and_corrected_rows(
    provisioned_catalog: Catalog,
    fake_session: _FakeSession,
    tmp_path: Path,
    bucket_name: str,
    catalog_name: str,
) -> None:
    _run_orchestrator(tmp_path, bucket_name, catalog_name)
    before = _count(bucket_name, "bronze/jepx_spot_price")

    # JEPX republishes the year: one price corrected, one new delivery day.
    columns = _source_columns()
    rows = list(csv.reader(io.StringIO(_jepx_csv().decode("cp932"))))
    rows[1][5] = "77.00"  # system price column
    new_day = DAYS[-1] + timedelta(days=1)
    for slot in range(1, SLOTS + 1):
        rows.append(
            [new_day.strftime("%Y/%m/%d"), str(slot), "1000", "900", "800", "5.00"]
            + ["5.00"] * AREAS
            + ["0"] * (len(columns) - 6 - AREAS)
        )
    buffer = io.StringIO()
    csv.writer(buffer, lineterminator="\r\n").writerows(rows)
    fake_session.content = buffer.getvalue().encode("cp932")

    _run_orchestrator(tmp_path, bucket_name, catalog_name)

    assert _count(bucket_name, "bronze/jepx_spot_price") == before + 1 + SLOTS
