"""The report writes every chart, and export only reads the catalog."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pyarrow as pa
import pytest
from _jepx_synthetic import prices

from analysis.jepx import __main__ as entry
from analysis.jepx import load
from analysis.jepx.periods import as_date
from analysis.jepx.report import CHARTS, run_report


def test_report_writes_every_chart(tmp_path: Path) -> None:
    text = run_report(
        prices(date(2022, 4, 1), date(2024, 5, 31)),
        tmp_path,
        first_test_year=2024,
        train_start=date(2022, 6, 1),
        params={"max_iter": 5, "min_samples_leaf": 20},
    )

    assert sorted(path.name for path in tmp_path.glob("*.png")) == sorted(CHARTS)
    assert "mae_model" in text
    assert "by kind of day" in text


class _Scan:
    def __init__(self, table: pa.Table) -> None:
        self._table = table

    def to_arrow(self) -> pa.Table:
        return self._table


class _Table:
    def __init__(self, table: pa.Table) -> None:
        self._table = table

    def scan(self, **_: object) -> _Scan:
        return _Scan(self._table)


class _Catalog:
    def __init__(self, table: pa.Table) -> None:
        self._table = table
        self.loaded: list[str] = []

    def load_table(self, identifier: str) -> _Table:
        self.loaded.append(identifier)
        return _Table(self._table)


def test_export_reads_the_gold_table_into_parquet(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = prices(date(2025, 4, 1), date(2025, 4, 1))
    catalog = _Catalog(source.to_arrow())
    monkeypatch.setattr(load, "get_catalog", lambda _name: catalog)
    path = tmp_path / "nested" / "prices.parquet"

    entry.main(["export", "--catalog", "some_catalog", "--data", str(path)])

    assert catalog.loaded == [load.SOURCE_TABLE]
    assert load.read_prices(path).height == source.height


def test_report_command_passes_until_through(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    path = tmp_path / "prices.parquet"
    prices(date(2025, 4, 1), date(2025, 4, 3)).write_parquet(path)
    seen: list[date] = []

    def fake_report(frame, out_dir):
        seen.append(frame["delivery_date"].max())
        return "tables"

    monkeypatch.setattr(entry, "run_report", fake_report)

    entry.main(["report", "--data", str(path), "--until", "2025-04-02"])

    assert seen == [date(2025, 4, 2)]
    assert "tables" in capsys.readouterr().out


def test_export_weather_leads_command_keeps_its_parts_beside_the_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seen: list[tuple[object, ...]] = []

    def fake_export(*args: object) -> int:
        seen.append(args)
        return 7

    monkeypatch.setattr(entry, "export_weather_leads", fake_export)
    path = tmp_path / "leads.parquet"

    entry.main(["export-weather-leads", "--leads", str(path), "--until", "2025-04-02"])

    assert seen == [(path, tmp_path / "leads", date(2024, 2, 1), date(2025, 4, 2))]
    assert "wrote 7 rows" in capsys.readouterr().out


def test_forecast_weather_command_passes_until_through(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data, leads = tmp_path / "prices.parquet", tmp_path / "leads.parquet"
    prices(date(2025, 4, 1), date(2025, 4, 3)).write_parquet(data)
    pl.DataFrame({"lead": [2]}).write_parquet(leads)
    seen: list[tuple[date, int]] = []

    def fake_run(frame: pl.DataFrame, weather: pl.DataFrame) -> str:
        seen.append((as_date(frame["delivery_date"].max()), weather.height))
        return "tables"

    monkeypatch.setattr(entry, "run_forecast_weather", fake_run)

    entry.main(
        [
            "forecast-weather",
            *("--data", str(data), "--leads", str(leads)),
            *("--until", "2025-04-02"),
        ]
    )

    assert seen == [(date(2025, 4, 2), 1)]
    assert "tables" in capsys.readouterr().out
