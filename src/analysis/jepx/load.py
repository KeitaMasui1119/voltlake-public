"""Read the tables the analysis needs, and the Parquet copies of them."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl

from common.iceberg.catalog import get_catalog

SOURCE_TABLE = "gold.jepx_spot_price_area_spread"
COLUMNS = ("delivery_date", "time_code", "area_name", "area_price", "system_price")
# Every area row carries the system price. Tokyo's rows have a gap, so the series
# is taken from Kansai's.
SYSTEM_PRICE_AREA = "kansai"
SUPPLY_AREAS = ("hokkaido", "tokyo", "chubu", "kansai")
SUPPLY_COLUMNS = (
    "target_date",
    "slot_of_day",
    "demand_mw",
    "solar_mw",
    "wind_mw",
)
OUTAGE_TABLE = "gold.hjks_outage_daily"
OUTAGE_COLUMNS = (
    "target_date",
    "area_name",
    "fuel_type",
    "outage_mw",
    "unplanned_outage_mw",
)


def export_prices(catalog_name: str, path: Path) -> int:
    """Copy the gold rows to ``path``. Reads the catalog and storage only."""
    return _export(catalog_name, SOURCE_TABLE, COLUMNS, path)


def export_outages(catalog_name: str, path: Path) -> int:
    """Copy the daily outages to ``path``. Reads the catalog and storage only."""
    return _export(catalog_name, OUTAGE_TABLE, OUTAGE_COLUMNS, path)


def _export(catalog_name: str, name: str, columns: tuple[str, ...], path: Path) -> int:
    table = get_catalog(catalog_name).load_table(name)
    frame = pl.from_arrow(table.scan(selected_fields=columns).to_arrow())
    if not isinstance(frame, pl.DataFrame):
        raise TypeError(f"{name} did not read as a table")
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(path)
    return frame.height


def read_prices(path: Path, until: date | None = None) -> pl.DataFrame:
    """The exported rows, with float prices, cut after ``until``."""
    frame = pl.read_parquet(path).with_columns(
        pl.col("area_price").cast(pl.Float64),
        pl.col("system_price").cast(pl.Float64),
    )
    if until is None:
        return frame
    return frame.filter(pl.col("delivery_date") <= until)


def system_prices(prices: pl.DataFrame) -> pl.DataFrame:
    """One row per delivery day and slot, in order."""
    return (
        prices.filter(pl.col("area_name") == SYSTEM_PRICE_AREA)
        .select("delivery_date", "time_code", "system_price")
        .sort("delivery_date", "time_code")
    )


def export_supply(catalog_name: str, path: Path) -> int:
    """Copy the four areas' silver supply and demand rows to ``path``.

    Reads the catalog and storage only.
    """
    catalog = get_catalog(catalog_name)
    frames = []
    for area in SUPPLY_AREAS:
        table = catalog.load_table(f"silver.area_supply_demand_{area}")
        frame = pl.from_arrow(table.scan(selected_fields=SUPPLY_COLUMNS).to_arrow())
        if not isinstance(frame, pl.DataFrame):
            raise TypeError(f"silver.area_supply_demand_{area} did not read as a table")
        frames.append(frame.with_columns(pl.lit(area).alias("area_name")))
    combined = pl.concat(frames)
    path.parent.mkdir(parents=True, exist_ok=True)
    combined.write_parquet(path)
    return combined.height


def read_supply(path: Path, until: date | None = None) -> pl.DataFrame:
    """The exported supply rows, cut after ``until``."""
    frame = pl.read_parquet(path)
    if until is None:
        return frame
    return frame.filter(pl.col("target_date") <= until)
