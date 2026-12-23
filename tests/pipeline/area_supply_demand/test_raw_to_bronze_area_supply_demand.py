"""Area supply-demand (eria_jukyu) raw-to-bronze: reading the files, keeping changes.

The fixtures copy the layout of real files fetched on 2026-11-28 (Tokyo with a
UTF-8 BOM, Kansai with full-width parentheses, Hokkaido and Chubu with the two
columns added in 2026), so what is pinned here is the shape the companies
actually publish. The numbers are invented: the companies' terms allow no
reproduction of their figures beyond private use. The catalog is a fake table
that holds one Arrow table.
"""

from __future__ import annotations

import io
from datetime import UTC, datetime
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
from pipeline.area_supply_demand.area_supply_demand_common import (
    KEY_COLUMNS,
    VALUE_COLUMN_NAMES,
    decode_csv,
)
from pipeline.area_supply_demand.raw_to_bronze_area_supply_demand import (
    changed_rows,
    parse_month_csv,
    run_raw_to_bronze_area_supply_demand,
)

BUCKET = "test-bucket"
HEADER_20 = (
    "DATE,TIME,エリア需要,原子力,火力(LNG),火力(石炭),火力(石油),火力(その他),水力,地熱,"
    "バイオマス,太陽光発電実績,太陽光出力制御量,風力発電実績,風力出力制御量,揚水,蓄電池,連系線,その他,合計"
)
HEADER_22 = HEADER_20.replace("火力(その他),", "火力(その他),火力出力制御量,").replace(
    "バイオマス,", "バイオマス,バイオマス出力制御量,"
)

TOKYO_BOM = (
    "単位[MW平均],,,供給力\r\n"
    + HEADER_20
    + "\r\n2024/2/1,0:00,30100,1,11000,6000,300,1500,1100,2,600,3,4,50,5,7,9,"
    "5000,120,30101\r\n"
    "2024/2/1,0:30,29000,1,11100,6100,301,1501,1101,2,601,3,4,51,5,-500,9,"
    "4400,140,28999\r\n"
).encode("utf-8-sig")
KANSAI_FULL_WIDTH = (
    "単位[MW平均],,,,\n"
    + HEADER_20.replace("(", "（").replace(")", "）")
    + "\n2024/10/1,0:00,14000,6100,2500,3300,2,400,500,1,310,3,4,5,6,70,7,"
    "-1000,90,14001\n"
).encode("cp932")
HOKKAIDO_PADDED_22 = (
    "単位[MW平均],,,供給力\n"
    + HEADER_22
    + "\n2026/11/01,00:00,3000,1,350,1100,40,250,0,190,17,240,3,4,5,600,6,7,"
    "-8,-300,9,3001\n"
).encode("cp932")


def _values(**values: str | None) -> dict[str, str | None]:
    base: dict[str, str | None] = dict.fromkeys(VALUE_COLUMN_NAMES)
    base.update(values)
    return base


def _frame(*rows: dict[str, str | None]) -> pl.DataFrame:
    return pl.DataFrame(
        list(rows),
        schema=dict.fromkeys((*KEY_COLUMNS, *VALUE_COLUMN_NAMES), pl.Utf8),
    )


def _row(
    target_date: str, target_time: str, **values: str | None
) -> dict[str, str | None]:
    return {"target_date": target_date, "target_time": target_time, **_values(**values)}


# --- reading a file -------------------------------------------------------


def test_reads_a_utf8_bom_file_and_normalizes_the_unpadded_date_and_time() -> None:
    frame = parse_month_csv(decode_csv(TOKYO_BOM))

    assert frame.height == 2
    assert frame.columns == [*KEY_COLUMNS, *VALUE_COLUMN_NAMES]
    first = frame.row(0, named=True)
    assert (first["target_date"], first["target_time"]) == ("2024-02-01", "00:00")
    assert first["demand_mw"] == "30100"
    assert first["total_mw"] == "30101"
    assert frame["pumped_storage_mw"].to_list() == ["7", "-500"]


def test_reads_full_width_parentheses_to_the_same_columns() -> None:
    frame = parse_month_csv(decode_csv(KANSAI_FULL_WIDTH))

    row = frame.row(0, named=True)
    assert row["thermal_lng_mw"] == "2500"
    assert row["thermal_coal_mw"] == "3300"
    assert row["nuclear_mw"] == "6100"


def test_a_file_without_the_2026_columns_has_them_null() -> None:
    frame = parse_month_csv(decode_csv(TOKYO_BOM))

    assert frame["thermal_curtailment_mw"].null_count() == frame.height
    assert frame["biomass_curtailment_mw"].null_count() == frame.height


def test_a_file_with_the_2026_columns_reads_them_by_name() -> None:
    frame = parse_month_csv(decode_csv(HOKKAIDO_PADDED_22))

    row = frame.row(0, named=True)
    assert (row["target_date"], row["target_time"]) == ("2026-11-01", "00:00")
    assert row["thermal_curtailment_mw"] == "0"
    assert row["hydro_mw"] == "190"  # not shifted by the two extra columns
    assert row["geothermal_mw"] == "17"
    assert row["biomass_mw"] == "240"


def test_a_column_bronze_has_no_place_for_is_ignored_with_a_warning(caplog) -> None:
    text = decode_csv(TOKYO_BOM).replace("合計", "合計,新しい列")
    text = text.replace("24613\r", "24613,9\r").replace("23583\r", "23583,9\r")

    with caplog.at_level("WARNING"):
        frame = parse_month_csv(text)

    assert "新しい列" in caplog.text
    assert frame.columns == [*KEY_COLUMNS, *VALUE_COLUMN_NAMES]


def test_blank_cells_are_null() -> None:
    text = decode_csv(TOKYO_BOM).replace(
        "2024/2/1,0:00,30100,1,", "2024/2/1,0:00,30100, ,"
    )

    frame = parse_month_csv(text)

    assert frame["nuclear_mw"][0] is None


def test_a_file_without_a_column_name_row_is_an_error() -> None:
    with pytest.raises(ValueError, match="DATE"):
        parse_month_csv("not,a,real,file\n1,2,3,4\n")


# --- keeping what changed --------------------------------------------------


def _existing(*rows: tuple[str, str, str, dict[str, str | None]]) -> pl.DataFrame:
    """Bronze rows as (target_date, target_time, ingestion_time, values)."""
    return pl.DataFrame(
        [
            {
                "target_date": d,
                "target_time": t,
                **_values(**values),
                "ingestion_time": datetime.fromisoformat(ingested).replace(tzinfo=UTC),
            }
            for d, t, ingested, values in rows
        ]
    )


def test_everything_is_new_when_bronze_has_nothing() -> None:
    new = _frame(_row("2024-10-01", "00:00", demand_mw="1"))

    assert changed_rows(new, pl.DataFrame()).height == 1


def test_a_row_equal_to_the_latest_revision_is_dropped() -> None:
    existing = _existing(
        ("2024-10-01", "00:00", "2026-11-01T00:00", {"demand_mw": "1"})
    )
    new = _frame(_row("2024-10-01", "00:00", demand_mw="1"))

    assert changed_rows(new, existing).is_empty()


def test_a_row_with_a_corrected_value_is_kept() -> None:
    existing = _existing(
        ("2024-10-01", "00:00", "2026-11-01T00:00", {"demand_mw": "1"})
    )

    kept = changed_rows(_frame(_row("2024-10-01", "00:00", demand_mw="2")), existing)

    assert kept["demand_mw"].to_list() == ["2"]


def test_a_row_for_a_new_slot_is_kept_and_an_old_one_is_not_repeated() -> None:
    existing = _existing(
        ("2024-10-01", "00:00", "2026-11-01T00:00", {"demand_mw": "1"})
    )
    new = _frame(
        _row("2024-10-01", "00:00", demand_mw="1"),
        _row("2024-10-01", "00:30", demand_mw="5"),
    )

    kept = changed_rows(new, existing)

    assert kept["target_time"].to_list() == ["00:30"]


def test_the_comparison_is_against_the_latest_revision_not_the_first() -> None:
    existing = _existing(
        ("2024-10-01", "00:00", "2026-11-01T00:00", {"demand_mw": "1"}),
        ("2024-10-01", "00:00", "2026-11-02T00:00", {"demand_mw": "2"}),
    )

    # Back to the first value: that is a change from the latest, and is kept
    back = _frame(_row("2024-10-01", "00:00", demand_mw="1"))
    same = _frame(_row("2024-10-01", "00:00", demand_mw="2"))
    assert changed_rows(back, existing).height == 1
    assert changed_rows(same, existing).is_empty()


def test_a_value_turning_null_is_a_change() -> None:
    existing = _existing(
        ("2024-10-01", "00:00", "2026-11-01T00:00", {"demand_mw": "1"})
    )

    gone = _frame(_row("2024-10-01", "00:00", demand_mw=None))

    assert changed_rows(gone, existing).height == 1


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
    def __init__(self, snapshots: dict[str, bytes], dataset: str) -> None:
        self.snapshots = snapshots
        rows = [
            {
                "dataset": dataset,
                "fiscal_year": None,
                "snapshot_date": "2026-11-28",
                "ingested_at": f"2026-11-28T0{i}:00:00+00:00",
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


def _month_csv(*rows: str) -> bytes:
    return ("単位[MW平均]\n" + HEADER_20 + "\n" + "\n".join(rows) + "\n").encode(
        "cp932"
    )


def _line(date: str, time: str, demand: int) -> str:
    return f"{date},{time},{demand}" + ",0" * 17


def _run(storage: FakeStorage, table: FakeTable, **kwargs) -> int:
    with patch(
        "pipeline.area_supply_demand.raw_to_bronze_area_supply_demand.get_catalog"
    ) as get_catalog:
        get_catalog.return_value.load_table.return_value = table
        return run_raw_to_bronze_area_supply_demand(
            storage,  # type: ignore[arg-type]
            BUCKET,
            "tokyo",
            "test_catalog",
            execution_id="bronze-run",
            **kwargs,
        )


SNAPSHOT = (
    "raw/area_supply_demand/tokyo/month=202410/ingested_at=%s/eria_jukyu_202410_03.csv"
)
KEY_1 = SNAPSHOT % "20261101T000000"
KEY_2 = SNAPSHOT % "20261102T000000"


def test_the_first_snapshot_is_loaded_whole_and_marked_processed() -> None:
    table = FakeTable()
    storage = FakeStorage(
        {
            KEY_1: _month_csv(
                _line("2024/10/1", "0:00", 10), _line("2024/10/1", "0:30", 11)
            )
        },
        "area_supply_demand_tokyo",
    )

    appended = _run(storage, table)

    assert appended == 2
    assert table.data.num_rows == 2
    row = table.data.to_pylist()[0]
    assert row["source_data"] == KEY_1
    assert row["status"] == "new"
    assert row["execution_id"] == "bronze-run"
    assert storage.log()["bronze_status"].to_list() == ["processed"]


def test_a_later_snapshot_adds_only_new_and_corrected_rows() -> None:
    table = FakeTable()
    storage = FakeStorage(
        {
            KEY_1: _month_csv(
                _line("2024/10/1", "0:00", 10), _line("2024/10/1", "0:30", 11)
            ),
            KEY_2: _month_csv(
                _line("2024/10/1", "0:00", 10),  # unchanged
                _line("2024/10/1", "0:30", 99),  # corrected
                _line("2024/10/1", "1:00", 12),  # new
            ),
        },
        "area_supply_demand_tokyo",
    )

    appended = _run(storage, table)

    assert (
        appended == 4
    )  # two from the first snapshot, then the correction and a new slot
    demands = {
        (r["target_time"], r["source_data"]): r["demand_mw"]
        for r in table.data.to_pylist()
    }
    assert demands[("00:30", KEY_1)] == "11"  # the old value stays as history
    assert demands[("00:30", KEY_2)] == "99"
    assert ("00:00", KEY_2) not in demands


def test_running_again_adds_nothing() -> None:
    table = FakeTable()
    storage = FakeStorage(
        {KEY_1: _month_csv(_line("2024/10/1", "0:00", 10))},
        "area_supply_demand_tokyo",
    )
    _run(storage, table)

    # The snapshot is already processed, so nothing is pending...
    assert _run(storage, table) == 0
    # ...and loading it by key anyway finds every row already there
    assert _run(storage, table, object_key=KEY_1) == 0
    assert table.data.num_rows == 1


def test_a_snapshot_that_cannot_be_read_names_its_key_and_is_not_marked() -> None:
    table = FakeTable()
    storage = FakeStorage({KEY_1: b"<<not a data file>>"}, "area_supply_demand_tokyo")

    with pytest.raises(ValueError, match=KEY_1):
        _run(storage, table)

    assert storage.log()["bronze_status"].to_list() == ["pending"]
