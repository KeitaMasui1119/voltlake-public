"""``gold.jepx_price_forecast``: what it is made from, and how it is kept.

One row per origin day, slot of the seven days after it, and model version. The
origin day T is the last delivery day with a price. A forecast is written once
and never replaced, and only before 10:00 JST of T: the prices of T+1 come out
around noon, and a forecast made after them would be no forecast.

Nothing here compares a forecast with a price (docs/design/
jepx-forecast-daily.md, 決めたこと 5).
"""

from __future__ import annotations

from datetime import date, datetime, time

import polars as pl
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import And, EqualTo
from pyiceberg.table import Table

from analysis.jepx.load import SYSTEM_PRICE_AREA
from analysis.jepx.weather_leads import LEAD_VARIABLES
from common.iceberg.catalog import provision_table
from common.iceberg.commit_retry import retry_read_then_write
from common.iceberg_window_write import (
    STATUS_LOADED,
    column_bound,
    ensure_unique_keys,
)
from common.polars_utils import add_metadata
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.timezones import JST
from common.utils import get_now_utc

TABLE_IDENTIFIER = "gold.jepx_price_forecast"
SCHEMA_PATH = str(
    ICEBERG_SCHEMA_ROOT / "gold" / "jepx_price_forecast" / "jepx_price_forecast.csv"
)
PRICE_TABLE = "gold.jepx_spot_price_area_spread"
LEADS_TABLE = "bronze.open_meteo_forecast_leads"
# Raise it whenever the model or what goes into it changes.
MODEL_VERSION = "stage4b-daily-1"
KEY_COLUMNS = ("origin_date", "target_date", "time_code", "model_version")
ROWS_PER_ORIGIN = 7 * 48
DEADLINE = time(10)


class TooLateError(RuntimeError):
    """The prices being forecast may be out already."""


def _frame(table: Table, **scan: object) -> pl.DataFrame:
    frame = pl.from_arrow(table.scan(**scan).to_arrow())  # type: ignore[arg-type]
    if not isinstance(frame, pl.DataFrame):
        raise TypeError(f"{table.name()} did not read as a table")
    return frame


def read_system_prices(catalog: Catalog) -> pl.DataFrame:
    """The system price of every delivery day and slot, in order."""
    return (
        _frame(
            catalog.load_table(PRICE_TABLE),
            row_filter=column_bound("area_name", EqualTo, SYSTEM_PRICE_AREA),
            selected_fields=("delivery_date", "time_code", "system_price"),
        )
        .with_columns(pl.col("system_price").cast(pl.Float64))
        .sort("delivery_date", "time_code")
    )


def read_leads(catalog: Catalog) -> pl.DataFrame:
    """The history of forecasts as the model reads it: hours in JST."""
    return _frame(
        catalog.load_table(LEADS_TABLE),
        selected_fields=("area_name", "lead_days", "target_datetime", *LEAD_VARIABLES),
    ).select(
        "area_name",
        pl.col("lead_days").cast(pl.Int32).alias("lead"),
        pl.col("target_datetime").str.to_datetime("%Y-%m-%dT%H:%M").alias("time"),
        pl.col(LEAD_VARIABLES).cast(pl.Float64),
    )


def check_in_time(origin: date) -> datetime:
    """The time now; refuses an origin day whose 10:00 JST has passed."""
    now = get_now_utc()
    if now >= datetime.combine(origin, DEADLINE, tzinfo=JST):
        raise TooLateError(
            f"the last prices are for {origin} and it is {now.astimezone(JST):%F %R}"
            " JST: a forecast from that day is taken only until its 10:00. Are the"
            " next day's prices in yet?"
        )
    return now


def _is_kept(table: Table, origin: date, model_version: str) -> bool:
    rows = _frame(
        table,
        row_filter=And(
            left=column_bound("origin_date", EqualTo, origin),
            right=column_bound("model_version", EqualTo, model_version),
        ),
        selected_fields=("time_code",),
    )
    return not rows.is_empty()


def is_kept(catalog: Catalog, origin: date, model_version: str = MODEL_VERSION) -> bool:
    """Whether this model's forecast from ``origin`` is in the table already."""
    provision_table(catalog, TABLE_IDENTIFIER, SCHEMA_PATH)
    return _is_kept(catalog.load_table(TABLE_IDENTIFIER), origin, model_version)


def _check_rows(rows: pl.DataFrame) -> None:
    prices = [name for name in rows.columns if name.endswith("_price")]
    # A null is neither finite nor not, so it is counted as missing on purpose.
    whole = pl.all_horizontal(pl.col(prices).is_finite().fill_null(False))
    incomplete = rows.filter(~whole)
    if rows.height != ROWS_PER_ORIGIN or not incomplete.is_empty():
        raise ValueError(
            f"a forecast is {ROWS_PER_ORIGIN} whole rows; got {rows.height},"
            f" {incomplete.height} of them with a missing price"
        )


def keep_forecast(
    catalog: Catalog,
    forecast: pl.DataFrame,
    *,
    weather_fetched_at: datetime,
    source_data: str,
    execution_id: str,
    model_version: str = MODEL_VERSION,
) -> int:
    """Append one origin day's forecast; 0 when the table has it already."""
    _check_rows(forecast)
    origin = forecast["origin_date"].unique().item()
    rows = forecast.with_columns(pl.lit(model_version).alias("model_version"))
    ensure_unique_keys(rows, key_cols=KEY_COLUMNS, table_identifier=TABLE_IDENTIFIER)

    def append(table: Table) -> int:
        # Both checks sit beside the write: a retry after a lost race looks again.
        if _is_kept(table, origin, model_version):
            return 0
        issued_at = check_in_time(origin)
        frame = add_metadata(
            rows.with_columns(
                pl.lit(issued_at).alias("issued_at"),
                pl.lit(weather_fetched_at).alias("weather_fetched_at"),
                pl.lit(source_data).alias("source_data"),
                pl.lit(STATUS_LOADED).alias("status"),
            ),
            execution_id=execution_id,
        )
        target = table.schema().as_arrow()
        table.append(frame.select(target.names).to_arrow().cast(target))
        return rows.height

    return retry_read_then_write(catalog, TABLE_IDENTIFIER, append)
