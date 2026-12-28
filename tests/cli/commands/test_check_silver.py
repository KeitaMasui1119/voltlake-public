"""check-silver against a real catalog on local disk (no object storage)."""

from __future__ import annotations

import argparse
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from cli.commands import ALL_COMMANDS, data_checks
from cli.registry import build_parser
from common.repo_paths import ICEBERG_SCHEMA_ROOT

TABLE = "silver.area_supply_demand_tokyo"


@pytest.fixture
def parser() -> argparse.ArgumentParser:
    return build_parser(ALL_COMMANDS)


@pytest.fixture
def catalog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SqlCatalog:
    catalog = SqlCatalog(
        "test", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}/w"
    )
    catalog.create_namespace("silver")
    monkeypatch.setattr(data_checks, "get_catalog", lambda _name: catalog)
    # 09:13 JST on 2026-12-28.
    now = datetime(2026, 12, 28, 0, 13, tzinfo=UTC)
    monkeypatch.setattr(data_checks, "get_now_utc", lambda: now)
    return catalog


def _load(catalog: SqlCatalog, last: date) -> None:
    """Twenty days of 48 slots ending on ``last``."""
    frame = pl.DataFrame(
        [
            (last - timedelta(days=n), slot, 100, 100)
            for n in range(20)
            for slot in range(48)
        ],
        schema={
            "target_date": pl.Date,
            "slot_of_day": pl.Int64,
            "demand_mw": pl.Int64,
            "total_mw": pl.Int64,
        },
        orient="row",
    ).to_arrow()
    catalog.create_table(TABLE, schema=frame.schema).append(frame)


def _run(parser: argparse.ArgumentParser, *argv: str) -> None:
    args = parser.parse_args(["check-silver", *argv])
    data_checks._handle(args, parser)


def test_one_run_prints_all_five_items(parser, catalog, capsys) -> None:
    _load(catalog, date(2026, 12, 27))

    _run(parser, "--dataset", "area_supply_demand", "--area", "tokyo")

    lines = capsys.readouterr().out.splitlines()
    start = lines.index(TABLE)
    labels = [line.split(":")[0].split(maxsplit=1) for line in lines[start + 1 :][:5]]
    assert labels == [["OK", label] for label in data_checks.LABELS.values()]
    assert "1 テーブル中 NG 0、注意 0" in lines


def test_a_failure_exits_nonzero_and_names_the_table(parser, catalog, capsys) -> None:
    _load(catalog, date(2026, 12, 20))

    with pytest.raises(SystemExit) as error:
        _run(parser, "--dataset", "area_supply_demand", "--area", "tokyo")

    assert error.value.code == 1
    assert f"  NG   {TABLE}" in capsys.readouterr().out


def test_a_missing_table_does_not_stop_the_others(parser, catalog, capsys) -> None:
    _load(catalog, date(2026, 12, 27))

    with pytest.raises(SystemExit):
        _run(parser, "--dataset", "area_supply_demand")

    out = capsys.readouterr().out
    assert "8 テーブル中 NG 7、注意 0" in out
    assert f"NG   {TABLE}\n" not in out


@pytest.mark.parametrize(
    "argv", [("--area", "tokyo"), ("--dataset", "power_usage", "--area", "kyushu")]
)
def test_a_wrong_area_is_a_usage_error(parser, catalog, argv) -> None:
    with pytest.raises(SystemExit) as error:
        _run(parser, *argv)

    assert error.value.code == 2


def test_check_silver_only_reads_so_it_does_not_back_up_the_catalog() -> None:
    (spec,) = [s for s in ALL_COMMANDS if s.name == "check-silver"]

    assert not spec.backs_up_catalog


@pytest.mark.parametrize(
    ("name", "area"),
    [(n, a) for n, d in data_checks.DATASETS.items() for a in d.default_areas],
)
def test_every_registered_column_is_in_the_silver_schema(name: str, area: str) -> None:
    schemas = {p.stem: p for p in (ICEBERG_SCHEMA_ROOT / "silver").glob("*/*.csv")}

    for spec in data_checks.DATASETS[name].specs(area):
        schema = pl.read_csv(schemas[spec.table.removeprefix("silver.")])
        assert set(spec.columns) <= set(schema["name"])
        # The key the checks use is the one the table declares.
        keys = schema.filter(
            pl.col("is_identifier").cast(pl.String).str.to_lowercase() == "true"
        )
        assert set(spec.key_columns) == set(keys["name"])
