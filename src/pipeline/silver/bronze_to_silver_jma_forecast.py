"""Transform the JMA forecast from bronze (long, all-string) into silver.

Bronze holds one row per value. Silver pivots it into three fact tables, one
per grain that the JSON mixes (trap 1 in docs/plan_jma_weather_forecast.md),
plus the static area mapping:

- jma_forecast_daily -- daily weather, short-term and weekly side by side
- jma_forecast_pop   -- six-hourly probability of precipitation (short-term)
- jma_forecast_temp  -- daily min/max temperature, keyed by AMeDAS station
- jma_area_mapping   -- JMA_OFFICES, the one source of the area codes

Only each area's representative forecast area / station is kept: the key is
the power area. Rows are picked by block and element name, never by series
position. Every issuance is kept (report_datetime is in each key); the same
issuance seen in several snapshots -- the weekly block rides along in the
05:00 and 11:00 snapshots -- collapses to its newest bronze row.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import date
from typing import cast

import duckdb
import polars as pl
from pyiceberg.expressions import (
    AlwaysTrue,
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    LessThanOrEqual,
)

from common.duckdb_utils import create_duckdb_connection, iceberg_scan_relation
from common.iceberg.catalog import get_catalog, table_location
from common.iceberg_window_write import (
    WindowWriteResult,
    column_bound,
    write_window_replace,
)
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.target_env import target_catalog
from common.utils import gen_uuid
from pipeline.raw.source_to_raw_jma_forecast import JMA_OFFICES

logger = logging.getLogger(__name__)


DEFAULT_SCHEMA_DIR = str(ICEBERG_SCHEMA_ROOT / "silver" / "jma_forecast")

DAILY_TABLE = "silver.jma_forecast_daily"
POP_TABLE = "silver.jma_forecast_pop"
TEMP_TABLE = "silver.jma_forecast_temp"
AREA_MAPPING_TABLE = "silver.jma_area_mapping"

DAILY_KEY_COLUMNS = ("area_name", "forecast_date", "source_kind", "report_datetime")
POP_KEY_COLUMNS = ("area_name", "valid_from", "report_datetime")
TEMP_KEY_COLUMNS = DAILY_KEY_COLUMNS
AREA_MAPPING_KEY_COLUMNS = ("area_name",)

FORECAST_DATE_COLUMN = "forecast_date"
OFFICES_RELATION = "jma_offices"

# Bronze's block_index: the short-term (3-day) and weekly (7-day) forecasts.
SHORT_BLOCK = "0"
WEEKLY_BLOCK = "1"


def _register_offices(conn: duckdb.DuckDBPyConnection) -> None:
    conn.register(OFFICES_RELATION, build_area_mapping_frame())


def build_area_mapping_frame() -> pl.DataFrame:
    """JMA_OFFICES as rows: the area mapping table, and the join every pivot uses."""
    return pl.DataFrame(
        [
            {
                "area_name": office.area_name,
                "office_code": office.office_code,
                "office_name": office.office_name,
                "class10_code": office.class10_code,
                "amedas_code": office.amedas_code,
                "city_name": office.city_name,
                "has_jepx_area_price": office.has_jepx_area_price,
            }
            for office in JMA_OFFICES
        ]
    )


def _base_cte(source_relation: str) -> str:
    """Bronze rows joined to their office, with the date and issuance typed.

    forecast_date is the JST date written in time_define and report_date the
    one in reportDatetime -- both read from the string, so neither depends on
    the session time zone.
    """
    return f"""
        base AS (
            SELECT
                b.source_data,
                b.ingestion_time,
                b.office_code,
                b.block_index,
                b.area_code,
                b.area_name AS bronze_area_name,
                b.element_name,
                b.time_define,
                b.value,
                o.area_name,
                o.class10_code AS rep_class10,
                o.amedas_code AS rep_amedas,
                CAST(left(b.time_define, 10) AS DATE) AS forecast_date,
                CAST(left(b.report_datetime, 10) AS DATE) AS report_date,
                CAST(b.report_datetime AS TIMESTAMPTZ) AS report_datetime
            FROM {source_relation} AS b
            JOIN {OFFICES_RELATION} AS o USING (office_code)
            WHERE b.time_define IS NOT NULL
        )"""


def _date_filter(from_date: date | None, to_date: date | None) -> str:
    conditions = ["TRUE"]
    if from_date is not None:
        conditions.append(f"forecast_date >= DATE '{from_date.isoformat()}'")
    if to_date is not None:
        conditions.append(f"forecast_date <= DATE '{to_date.isoformat()}'")
    return " AND ".join(conditions)


# Two reports of the same forecast can be read in one bronze run (one
# ingestion_time): a 発表 and the 訂正 that follows it, or the JSON API's snapshot
# and the XML report. A tie is broken by, in order:
#   1. the XML over the JSON. Observed over 355 shared reports in a week
#      (2026-11-27..12-04, 30,262 JSON-vs-XML comparisons): one JSON snapshot,
#      fetched 71 s after a correction, still held the old value, and none was
#      ahead of the XML. An observation, not a guarantee: if the XML scrape
#      lapses, a newer JSON version can lose to an older XML one on a tie
#      (docs/design/jma-xml-feed.md);
#   2. the later time in the file's own key: ``ingested_at=`` (fetch time) of a
#      JSON snapshot, the leading 14 digits (generation time, UTC) of an XML file;
#   3. the key itself.
_IS_XML = "contains(source_data, '/forecast_xml/')"
_SOURCE_TIME = (
    "CASE WHEN contains(source_data, 'ingested_at=') "
    "THEN replace(regexp_extract(source_data, 'ingested_at=([0-9]{8}T[0-9]{6})', 1), "
    "'T', '') "
    "ELSE regexp_extract(source_data, '/([0-9]{14})_', 1) END"
)


def _latest_per_key(key_columns: tuple[str, ...]) -> str:
    """Keep the newest row per key.

    ingestion_time is one value per bronze run, so files read together tie;
    see the comment above for how a tie is broken. Without it DuckDB picked
    either one, and on real data 3 of 5 corrected values kept the old one.
    """
    return (
        f"QUALIFY ROW_NUMBER() OVER (PARTITION BY {', '.join(key_columns)} "
        f"ORDER BY ingestion_time DESC NULLS LAST, {_IS_XML} DESC, "
        f"{_SOURCE_TIME} DESC, source_data DESC) = 1"
    )


def _value(element_name: str, cast: str | None = None) -> str:
    """One element's value within a group; "" becomes null."""
    picked = f"nullif(max(value) FILTER (WHERE element_name = '{element_name}'), '')"
    return f"TRY_CAST({picked} AS {cast})" if cast else picked


def extract_daily_frame(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_relation: str,
    from_date: date | None = None,
    to_date: date | None = None,
) -> pl.DataFrame:
    """Daily weather: short-term texts, weekly pop and reliability.

    The weekly forecast is published at office level for most offices (trap
    3), and Chugoku switches between the two from one report to the next, so
    each weekly report uses the representative class10 when it has one and
    the office code otherwise.
    """
    _register_offices(conn)
    return conn.execute(f"""
        WITH {_base_cte(source_relation)},
        short AS (
            SELECT
                area_name, forecast_date, 'short' AS source_kind, report_datetime,
                office_code, area_code AS class10_code,
                {_value("weatherCodes")} AS weather_code,
                {_value("weathers")} AS weather_text,
                {_value("winds")} AS wind_text,
                {_value("waves")} AS wave_text,
                CAST(NULL AS INTEGER) AS pop_pct,
                CAST(NULL AS VARCHAR) AS reliability,
                max(ingestion_time) AS ingestion_time,
                source_data
            FROM base
            WHERE block_index = '{SHORT_BLOCK}'
              AND area_code = rep_class10
              AND element_name IN ('weatherCodes', 'weathers', 'winds', 'waves')
            GROUP BY source_data, area_name, forecast_date, report_datetime,
                     office_code, area_code
        ),
        weekly_rows AS (
            SELECT * FROM base
            WHERE block_index = '{WEEKLY_BLOCK}'
              AND area_code IN (rep_class10, office_code)
              AND element_name IN ('weatherCodes', 'pops', 'reliabilities')
        ),
        weekly_area AS (
            SELECT
                source_data, report_datetime, office_code,
                CASE WHEN bool_or(area_code = rep_class10) THEN any_value(rep_class10)
                     ELSE office_code END AS chosen_code
            FROM weekly_rows
            GROUP BY source_data, report_datetime, office_code
        ),
        weekly AS (
            SELECT
                r.area_name, r.forecast_date, 'weekly' AS source_kind,
                r.report_datetime, r.office_code, r.area_code AS class10_code,
                {_value("weatherCodes")} AS weather_code,
                CAST(NULL AS VARCHAR) AS weather_text,
                CAST(NULL AS VARCHAR) AS wind_text,
                CAST(NULL AS VARCHAR) AS wave_text,
                {_value("pops", "INTEGER")} AS pop_pct,
                {_value("reliabilities")} AS reliability,
                max(r.ingestion_time) AS ingestion_time,
                r.source_data
            FROM weekly_rows AS r
            JOIN weekly_area AS a
              ON r.source_data = a.source_data
             AND r.report_datetime = a.report_datetime
             AND r.office_code = a.office_code
             AND r.area_code = a.chosen_code
            GROUP BY r.source_data, r.area_name, r.forecast_date, r.report_datetime,
                     r.office_code, r.area_code
        ),
        latest AS (
            SELECT * FROM (SELECT * FROM short UNION ALL BY NAME SELECT * FROM weekly)
            WHERE {_date_filter(from_date, to_date)}
            {_latest_per_key(DAILY_KEY_COLUMNS)}
        )
        SELECT * EXCLUDE (ingestion_time, source_data) FROM latest
    """).pl()


def extract_pop_frame(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_relation: str,
    from_date: date | None = None,
    to_date: date | None = None,
) -> pl.DataFrame:
    """Six-hourly probability of precipitation of the short-term forecast."""
    _register_offices(conn)
    return conn.execute(f"""
        WITH {_base_cte(source_relation)},
        latest AS (
            SELECT
                area_name,
                CAST(time_define AS TIMESTAMPTZ) AS valid_from,
                report_datetime,
                forecast_date,
                area_code AS class10_code,
                TRY_CAST(nullif(value, '') AS INTEGER) AS pop_pct,
                ingestion_time,
                source_data
            FROM base
            WHERE block_index = '{SHORT_BLOCK}'
              AND element_name = 'pops'
              AND area_code = rep_class10
              AND {_date_filter(from_date, to_date)}
            {_latest_per_key(POP_KEY_COLUMNS)}
        )
        SELECT * EXCLUDE (ingestion_time, source_data) FROM latest
    """).pl()


def extract_temp_frame(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_relation: str,
    from_date: date | None = None,
    to_date: date | None = None,
) -> pl.DataFrame:
    """Daily min/max temperature at the representative AMeDAS station.

    Short-term temps are two values a day, read by their hour rather than
    their position (the 05:00 issuance lists today's 09:00 before today's
    00:00): 00:00 is the minimum, 09:00 the maximum. For the report's own
    date the 00:00 value only repeats the maximum -- that night has passed
    at every issuance hour -- so the minimum is null there. Weekly rows with
    no temperature at all (the weekly first day) are dropped.
    """
    _register_offices(conn)
    temperature = "DOUBLE"
    return conn.execute(f"""
        WITH {_base_cte(source_relation)},
        short AS (
            SELECT
                area_name, forecast_date, 'short' AS source_kind, report_datetime,
                area_code AS amedas_code,
                any_value(bronze_area_name) AS amedas_name,
                CASE WHEN forecast_date = report_date THEN NULL ELSE
                    TRY_CAST(nullif(max(value) FILTER (
                        WHERE substr(time_define, 12, 5) = '00:00'), '') AS DOUBLE)
                END AS temp_min_c,
                TRY_CAST(nullif(max(value) FILTER (
                    WHERE substr(time_define, 12, 5) = '09:00'), '') AS DOUBLE)
                    AS temp_max_c,
                max(ingestion_time) AS ingestion_time,
                source_data
            FROM base
            WHERE block_index = '{SHORT_BLOCK}'
              AND element_name = 'temps'
              AND area_code = rep_amedas
            GROUP BY source_data, area_name, forecast_date, report_date,
                     report_datetime, area_code
        ),
        weekly AS (
            SELECT
                area_name, forecast_date, 'weekly' AS source_kind, report_datetime,
                area_code AS amedas_code,
                any_value(bronze_area_name) AS amedas_name,
                {_value("tempsMin", temperature)} AS temp_min_c,
                {_value("tempsMax", temperature)} AS temp_max_c,
                {_value("tempsMinLower", temperature)} AS temp_min_lower_c,
                {_value("tempsMinUpper", temperature)} AS temp_min_upper_c,
                {_value("tempsMaxLower", temperature)} AS temp_max_lower_c,
                {_value("tempsMaxUpper", temperature)} AS temp_max_upper_c,
                max(ingestion_time) AS ingestion_time,
                source_data
            FROM base
            WHERE block_index = '{WEEKLY_BLOCK}'
              AND area_code = rep_amedas
              AND element_name LIKE 'temps%'
            GROUP BY source_data, area_name, forecast_date, report_datetime, area_code
        ),
        latest AS (
            SELECT * FROM (SELECT * FROM short UNION ALL BY NAME SELECT * FROM weekly)
            WHERE {_date_filter(from_date, to_date)}
              AND NOT (temp_min_c IS NULL AND temp_max_c IS NULL
                       AND temp_min_lower_c IS NULL AND temp_min_upper_c IS NULL
                       AND temp_max_lower_c IS NULL AND temp_max_upper_c IS NULL)
            {_latest_per_key(TEMP_KEY_COLUMNS)}
        )
        SELECT * EXCLUDE (ingestion_time, source_data) FROM latest
    """).pl()


def build_forecast_date_window(
    frame: pl.DataFrame, *, from_date: date | None, to_date: date | None
) -> BooleanExpression | None:
    """The forecast_date range a write replaces.

    An explicit --from-date (or --target-date) wins; otherwise the range the
    frame staged. None when nothing is staged, so nothing is replaced.
    """
    if from_date is not None:
        lower, upper = from_date, to_date or from_date
    elif frame.is_empty():
        return None
    else:
        dates = frame[FORECAST_DATE_COLUMN]
        lower, upper = cast(date, dates.min()), cast(date, dates.max())
    return And(
        left=column_bound(FORECAST_DATE_COLUMN, GreaterThanOrEqual, lower),
        right=column_bound(FORECAST_DATE_COLUMN, LessThanOrEqual, upper),
    )


@dataclass(frozen=True)
class JMAForecastBronzeToSilverResult:
    execution_id: str
    writes: tuple[WindowWriteResult, ...]


def run_bronze_to_silver_jma_forecast(
    *,
    catalog_name: str | None = None,
    bronze_location: str | None = None,
    schema_dir: str = DEFAULT_SCHEMA_DIR,
    from_date: date | None = None,
    to_date: date | None = None,
    execution_id: str | None = None,
) -> JMAForecastBronzeToSilverResult:
    """Rebuild the forecast tables' forecast_date window and the area mapping.

    Without dates the window is every forecast_date bronze holds, which is
    cheap at this dataset's size (~1.45M bronze rows a year).
    """
    catalog_name = catalog_name or target_catalog()
    run_execution_id = execution_id or gen_uuid()
    catalog = get_catalog(catalog_name)
    source_relation = iceberg_scan_relation(
        bronze_location
        or table_location(catalog_name, "bronze", "jma_forecast", os.environ)
    )
    extracts = (
        (DAILY_TABLE, extract_daily_frame, DAILY_KEY_COLUMNS),
        (POP_TABLE, extract_pop_frame, POP_KEY_COLUMNS),
        (TEMP_TABLE, extract_temp_frame, TEMP_KEY_COLUMNS),
    )

    writes: list[WindowWriteResult] = []
    conn = create_duckdb_connection()
    try:
        for table_identifier, extract, key_columns in extracts:
            frame = extract(
                conn,
                source_relation=source_relation,
                from_date=from_date,
                to_date=to_date,
            )
            writes.append(
                write_window_replace(
                    catalog,
                    table_identifier=table_identifier,
                    schema_path=_schema_path(schema_dir, table_identifier),
                    frame=frame,
                    key_cols=key_columns,
                    overwrite_filter=build_forecast_date_window(
                        frame, from_date=from_date, to_date=to_date
                    ),
                    execution_id=run_execution_id,
                )
            )
    finally:
        conn.close()

    writes.append(
        write_window_replace(
            catalog,
            table_identifier=AREA_MAPPING_TABLE,
            schema_path=_schema_path(schema_dir, AREA_MAPPING_TABLE),
            frame=build_area_mapping_frame(),
            key_cols=AREA_MAPPING_KEY_COLUMNS,
            overwrite_filter=AlwaysTrue(),
            execution_id=run_execution_id,
        )
    )
    return JMAForecastBronzeToSilverResult(
        execution_id=run_execution_id, writes=tuple(writes)
    )


def _schema_path(schema_dir: str, table_identifier: str) -> str:
    """configuration/.../silver/jma_forecast/<table>.csv for silver.<table>."""
    return f"{schema_dir}/{table_identifier.split('.', 1)[1]}.csv"
