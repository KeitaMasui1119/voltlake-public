"""OCCTO area demand actuals raw-to-bronze: reading the file, keeping changes.

The fixtures are the files the site served on 2026-12-15 (one day, 2026-12-13,
and seven days, 2026-12-07..13), byte for byte, so what is pinned here is what
OCCTO actually publishes. The catalog is a fake table that holds one Arrow
table.
"""

from __future__ import annotations

import io
from pathlib import Path
from typing import ClassVar
from unittest.mock import patch

import polars as pl
import pyarrow as pa
import pytest
from _storage_doubles import SingleWriterConditionalPut

from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    build_empty_ingestion_log,
)
from pipeline.bronze.source_to_bronze_occto_area_demand_actuals import (
    parse_demand_csv,
    run_source_to_bronze_occto_area_demand_actuals,
)
from pipeline.occto_area_demand_common import (
    KEY_COLUMNS,
    VALUE_COLUMN_NAMES,
    decode_csv,
    normalize_text,
)

FIXTURES = (
    Path(__file__).resolve().parents[2] / "fixtures" / "occto_area_demand_actuals"
)
ONE_DAY = FIXTURES / "demand_actuals_daily_2026-12-13.csv"
SEVEN_DAYS = FIXTURES / "demand_actuals_daily_2026-12-07_2026-12-13.csv"
BUCKET = "test-bucket"
HEADER = (
    "年月日,時間帯,北海道,東北,東京,中部,北陸,関西,中国,四国,九州,沖縄,１０エリア計"
)


def _parse(path: Path) -> pl.DataFrame:
    return parse_demand_csv(decode_csv(path.read_bytes()))


# --- reading the file -----------------------------------------------------


def test_one_day_is_24_hourly_rows_and_the_two_daily_summaries() -> None:
    frame = _parse(ONE_DAY)

    assert frame.columns == [*KEY_COLUMNS, *VALUE_COLUMN_NAMES]
    assert frame.height == 26
    assert frame["target_date"].unique().to_list() == ["2026-12-13"]
    slots = frame["time_slot"].to_list()
    assert slots[0] == "00:00~01:00"
    assert slots[23] == "23:00~24:00"
    assert slots[24:] == ["日電力量(MWh)", "日最大電力(MW)"]


def test_values_stay_strings_as_published_under_the_area_codes() -> None:
    first = _parse(ONE_DAY).row(0, named=True)

    assert first["hokkaido"] == "3738"
    assert first["hokuriku"] == "2501.5"
    assert first["kansai"] == "12136.489"
    assert first["kyushu"] == "7817"
    assert first["okinawa"] == "737.5"
    assert first["ten_area_total"] == "79175.358"  # header was １０エリア計


def test_seven_days_come_in_one_file() -> None:
    frame = _parse(SEVEN_DAYS)

    assert frame.height == 7 * 26
    assert frame["target_date"].unique().sort().to_list() == [
        f"2026-12-{day:02d}" for day in range(7, 14)
    ]


def test_a_missing_area_column_fails_rather_than_loading_nulls() -> None:
    text = HEADER.replace(",九州", "") + "\n2026/12/13,00:00～01:00" + ",1" * 10 + "\n"

    with pytest.raises(ValueError, match="九州"):
        parse_demand_csv(text)


def test_an_unknown_column_is_ignored_with_a_warning(caplog) -> None:
    text = HEADER + ",新エリア\n2026/12/13,00:00～01:00" + ",1" * 12 + "\n"

    frame = parse_demand_csv(text)

    assert "新エリア" not in frame.columns
    assert "新エリア" in caplog.text


@pytest.mark.parametrize("slot", ["00:30～01:00", "24:00～25:00", "日平均電力(MW)"])
def test_a_time_slot_of_unknown_form_fails(slot: str) -> None:
    text = HEADER + f"\n2026/12/13,{slot}" + ",1" * 11 + "\n"

    with pytest.raises(ValueError, match="time slot"):
        parse_demand_csv(text)


def test_a_blank_value_is_null() -> None:
    text = HEADER + "\n2026/12/13,00:00～01:00,,1,1,1,1,1,1,1,1,1,1\n"

    assert parse_demand_csv(text).row(0, named=True)["hokkaido"] is None


def test_the_wave_dash_is_one_spelling_whichever_codec_decoded_it() -> None:
    assert normalize_text("00:00～01:00") == normalize_text("00:00〜01:00")


# --- the run --------------------------------------------------------------


class _ArrowSchema:
    def __init__(self, arrow: pa.Schema) -> None:
        self._arrow = arrow

    def as_arrow(self) -> pa.Schema:
        return self._arrow


class _Scan:
    def __init__(self, table: pa.Table) -> None:
        self._table = table

    def to_arrow(self) -> pa.Table:
        return self._table


class FakeTable:
    """A bronze table that is one Arrow table."""

    # Already set, as bronze's first retry_read_then_write() leaves it
    # (Basin migration P2b): nothing to commit for it here.
    properties: ClassVar[dict[str, str]] = {"commit.retry.num-retries": "0"}

    def __init__(self) -> None:
        text = pa.string()
        self._schema = pa.schema(
            [
                *((name, text) for name in (*KEY_COLUMNS, *VALUE_COLUMN_NAMES)),
                ("source_data", text),
                ("status", text),
                ("ingestion_time", pa.timestamp("us", tz="UTC")),
                ("ingestion_date", pa.date32()),
                ("execution_id", text),
            ]
        )
        self.data = self._schema.empty_table()

    def schema(self) -> _ArrowSchema:
        return _ArrowSchema(self._schema)

    def scan(self, row_filter: str, selected_fields: tuple[str, ...]) -> _Scan:
        low, high = (part.split("'")[1] for part in row_filter.split(" AND "))
        dates = self.data.column("target_date").to_pylist()
        keep = pa.array([low <= d <= high for d in dates], pa.bool_())
        return _Scan(self.data.select(list(selected_fields)).filter(keep))

    def append(self, table: pa.Table) -> None:
        self.data = pa.concat_tables([self.data, table])


def _parquet(frame: pl.DataFrame) -> bytes:
    buffer = io.BytesIO()
    frame.write_parquet(buffer)
    return buffer.getvalue()


class FakeStorage(SingleWriterConditionalPut):
    def __init__(self, snapshots: dict[str, bytes]) -> None:
        self.snapshots = snapshots
        rows = [
            {
                "dataset": "occto_area_demand_actuals",
                "fiscal_year": None,
                "snapshot_date": "2026-12-16",
                "ingested_at": f"2026-12-15T2{i}:00:00+00:00",
                "file_hash": "h",
                "file_path": key,
                "content_length": 1,
                "etag": None,
                "last_modified": None,
                "is_latest": True,
                "bronze_status": "pending",
                "bronze_processed_at": None,
                "execution_id": "raw-run",
            }
            for i, key in enumerate(snapshots)
        ]
        schema = build_empty_ingestion_log().schema
        self.objects = {
            DEFAULT_INGESTION_LOG_KEY: _parquet(pl.DataFrame(rows, schema=schema))
        }

    def get_object_or_none(self, bucket_name: str, object_name: str) -> bytes | None:
        return self.objects.get(object_name)

    def get_object(self, bucket_name: str, object_name: str) -> bytes:
        return self.snapshots[object_name]

    def upload_bytes(
        self, *, bucket_name: str, object_name: str, body: bytes, content_type: str
    ) -> None:
        self.objects[object_name] = body

    def log(self) -> pl.DataFrame:
        return pl.read_parquet(io.BytesIO(self.objects[DEFAULT_INGESTION_LOG_KEY]))


MODULE = "pipeline.bronze.source_to_bronze_occto_area_demand_actuals"
KEY_WEEK = (
    "raw/occto/area_demand_actuals/target_range=2026-12-07_2026-12-13/"
    "ingested_at=20261215T204500/demand_actuals_daily_2026-12-07_2026-12-13.csv"
)
KEY_DAY = (
    "raw/occto/area_demand_actuals/target_range=2026-12-13_2026-12-13/"
    "ingested_at=20261215T214500/demand_actuals_daily_2026-12-13_2026-12-13.csv"
)


PROVISIONED: list[str] = []


def _run(storage: FakeStorage, table: FakeTable, **kwargs) -> int:
    with (
        patch(f"{MODULE}.get_catalog") as get_catalog,
        patch(f"{MODULE}.provision_table") as provision_table,
    ):
        get_catalog.return_value.load_table.return_value = table
        provision_table.side_effect = lambda _c, identifier, _p: PROVISIONED.append(
            identifier
        )
        return run_source_to_bronze_occto_area_demand_actuals(
            storage,  # type: ignore[arg-type]
            BUCKET,
            "test_catalog",
            execution_id="bronze-run",
            **kwargs,
        )


def test_the_first_snapshot_is_loaded_whole_and_marked_processed() -> None:
    table = FakeTable()
    storage = FakeStorage({KEY_WEEK: SEVEN_DAYS.read_bytes()})

    PROVISIONED.clear()
    appended = _run(storage, table)

    # the table is created on first use, no hand-run manage_iceberg needed
    assert PROVISIONED == ["bronze.occto_area_demand_actuals"]
    assert appended == 182
    row = table.data.to_pylist()[0]
    assert row["source_data"] == KEY_WEEK
    assert row["status"] == "new"
    assert row["execution_id"] == "bronze-run"
    assert storage.log()["bronze_status"].to_list() == ["processed"]


def test_a_later_snapshot_adds_only_corrected_rows() -> None:
    corrected = SEVEN_DAYS.read_bytes().replace(
        b"2026/12/13,00:00\x81`01:00,3738,", b"2026/12/13,00:00\x81`01:00,3799,"
    )
    one_day = b"\n".join(
        line
        for line in corrected.split(b"\n")
        if line.startswith(b"2026/12/13") or not line[:1].isdigit()
    )
    table = FakeTable()
    storage = FakeStorage({KEY_WEEK: SEVEN_DAYS.read_bytes(), KEY_DAY: one_day})

    appended = _run(storage, table)

    assert appended == 182 + 1
    revisions = [
        (r["source_data"], r["hokkaido"])
        for r in table.data.to_pylist()
        if r["target_date"] == "2026-12-13" and r["time_slot"] == "00:00~01:00"
    ]
    assert revisions == [(KEY_WEEK, "3738"), (KEY_DAY, "3799")]


def test_running_again_adds_nothing() -> None:
    table = FakeTable()
    storage = FakeStorage({KEY_DAY: ONE_DAY.read_bytes()})
    _run(storage, table)

    assert _run(storage, table) == 0
    assert _run(storage, table, object_key=KEY_DAY) == 0
    assert table.data.num_rows == 26


def test_a_snapshot_that_cannot_be_read_names_its_key_and_is_not_marked() -> None:
    table = FakeTable()
    storage = FakeStorage({KEY_DAY: "見出しなし,x\n1,2\n".encode("cp932")})

    with pytest.raises(ValueError, match=KEY_DAY):
        _run(storage, table)

    assert storage.log()["bronze_status"].to_list() == ["pending"]


def test_a_header_only_file_adds_nothing_and_is_marked_processed() -> None:
    table = FakeTable()
    storage = FakeStorage({KEY_DAY: (HEADER + "\n").encode("cp932")})

    assert _run(storage, table) == 0
    assert storage.log()["bronze_status"].to_list() == ["processed"]
