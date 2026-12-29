"""Transform one company's power_usage from its 3 bronze tables into 3 silver tables.

Every company in ``power_usage_common.AREAS`` has the same three tables
(``<namespace>.power_usage_<area>_{daily_summary,hourly,interval5}``), so the
transform takes the area and derives every name from it.

PyIceberg reads the requested target_date window of each bronze table, DuckDB
casts/deduplicates those rows (one row per target_date, latest file_updated_at
wins), and PyIceberg replaces the same window in each silver table. The bronze
tables are not scanned with DuckDB's iceberg_scan: they are up to 583 columns
wide, and with a date filter it fetched each matching file from object storage
one request per column (docs/design/power-usage-silver-read.md).

daily_summary needs no unpivot (bronze is already 1 row per target_date).
hourly and interval5 unpivot their wide per-slot columns into one row per
slot, the same idea as OCCTO's 48-timeslot unpivot — except each slot here
holds multiple metrics (not one), so each metric family is unpivoted
separately and the results are joined back together on (target_date, slot).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date

import duckdb
import polars as pl
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import (
    AlwaysTrue,
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    LessThanOrEqual,
)

from common.duckdb_utils import create_duckdb_connection
from common.iceberg.catalog import get_catalog
from common.iceberg_window_write import (
    WindowWriteResult,
    column_bound,
    date_window,
    write_window_replace,
)
from common.utils import gen_uuid
from pipeline.power_usage.power_usage_common import AREAS

logger = logging.getLogger(__name__)

TARGET_DATE_COLUMN = "target_date"
DELIVERY_TIMEZONE = "Asia/Tokyo"

BRONZE_NAMESPACE = "bronze"
SILVER_NAMESPACE = "silver"


def default_silver_schema_dir(area: str) -> str:
    return AREAS[area].schema_dir("silver")


HOURLY_METRICS = (
    "actual_demand",
    "forecasted_demand",
    "usage_rate_pct",
    "supply_capacity",
)
HOURLY_ROW_COUNT = 24
HOURLY_KEY_COLUMNS = ("target_date", "hour_of_day")

INTERVAL5_METRICS = ("actual_demand", "solar_generation_actual")
INTERVAL5_ROW_COUNT = 288
INTERVAL5_STEP_MINUTES = 5
INTERVAL5_KEY_COLUMNS = ("target_date", "slot_index")

DAILY_SUMMARY_KEY_COLUMNS = ("target_date",)

# The tables that hold actual demand, and how many rows a day has in each.
SLOTS_PER_DAY = {"hourly": HOURLY_ROW_COUNT, "interval5": INTERVAL5_ROW_COUNT}

# Bronze daily_summary field-name suffix -> silver cast rule (mirrors
# configuration/iceberg/schema/silver/power_usage_<area>/
# power_usage_<area>_daily_summary.csv generation logic; see the schema CSV
# as the single source of truth for the actual column list and types).
DAILY_SUMMARY_PASSTHROUGH_STRING_SUFFIXES = (
    "_time_range",
    "_updated_date",
    "_updated_time",
)


def _hourly_column(hour: int, metric: str) -> str:
    return f"hourly_{hour:02d}_00_{metric}"


def _interval5_column(slot_index: int, metric: str) -> str:
    total_minutes = slot_index * INTERVAL5_STEP_MINUTES
    hour, minute = divmod(total_minutes, 60)
    return f"interval5_{hour:02d}_{minute:02d}_{metric}"


def _dedup_latest_revision_cte(source_relation: str, non_key_select: str) -> str:
    """Cast target_date/file_updated_at and keep the latest revision per date.

    Bronze may hold multiple revisions of the same target_date (re-ingested
    snapshots); the newest file_updated_at wins, with ingestion_time as a
    tiebreak for identical content re-ingested at different times.
    """
    return f"""
    typed AS (
        SELECT
            try_strptime(target_date, '%Y-%m-%d') AS target_date_d,
            (try_strptime(
                regexp_replace(file_updated_at, ' UPDATE$', ''), '%Y/%m/%d %H:%M'
            ) AT TIME ZONE '{DELIVERY_TIMEZONE}') AS file_updated_at_ts,
            ingestion_time,
            {non_key_select}
        FROM {source_relation}
    ),
    deduplicated AS (
        SELECT * FROM typed
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY target_date_d
            ORDER BY file_updated_at_ts DESC NULLS LAST, ingestion_time DESC NULLS LAST
        ) = 1
    )
    """


def _slot_case_expression(
    column_var: str, row_count: int, column_for: Callable[[int], str]
) -> str:
    cases = "\n            ".join(
        f"WHEN '{column_for(i)}' THEN {i}" for i in range(row_count)
    )
    return f"CASE {column_var}\n            {cases}\n        END"


def _build_target_date_filter(from_date: date | None, to_date: date | None) -> str:
    conditions = []
    if from_date is not None:
        conditions.append(f"target_date_d >= DATE '{from_date.isoformat()}'")
    if to_date is not None:
        conditions.append(f"target_date_d <= DATE '{to_date.isoformat()}'")
    if not conditions:
        return ""
    return "WHERE " + " AND ".join(conditions)


def extract_daily_summary_frame(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_relation: str,
    silver_columns: list[str],
    from_date: date | None = None,
    to_date: date | None = None,
) -> pl.DataFrame:
    """Cast bronze daily_summary rows 1:1 into silver (no unpivot needed)."""
    non_key_columns = [
        c for c in silver_columns if c not in ("target_date", "file_updated_at")
    ]

    def _cast_expr(name: str) -> str:
        if name.endswith("_capacity") or name.endswith("_demand"):
            return f"TRY_CAST({name} AS BIGINT) AS {name}"
        if name.endswith("_pct"):
            return f"TRY_CAST({name} AS DOUBLE) AS {name}"
        if name.endswith(DAILY_SUMMARY_PASSTHROUGH_STRING_SUFFIXES):
            return name
        raise ValueError(f"No cast rule for daily_summary column: {name}")

    non_key_select = ",\n            ".join(_cast_expr(c) for c in non_key_columns)
    dedup_cte = _dedup_latest_revision_cte(source_relation, non_key_select)
    filter_clause = _build_target_date_filter(from_date, to_date)

    return conn.sql(f"""
        WITH {dedup_cte}
        SELECT
            CAST(target_date_d AS DATE) AS target_date,
            file_updated_at_ts AS file_updated_at,
            {",\n            ".join(non_key_columns)}
        FROM deduplicated
        {filter_clause}
    """).pl()


def extract_hourly_frame(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_relation: str,
    from_date: date | None = None,
    to_date: date | None = None,
) -> pl.DataFrame:
    """Unpivot the 96 hourly bronze columns (24 hours x 4 metrics) into 24 rows."""
    all_columns = [
        _hourly_column(h, m) for m in HOURLY_METRICS for h in range(HOURLY_ROW_COUNT)
    ]
    non_key_select = ",\n            ".join(
        f"TRY_CAST({c} AS BIGINT) AS {c}"
        if not c.endswith("_usage_rate_pct")
        else f"TRY_CAST({c} AS DOUBLE) AS {c}"
        for c in all_columns
    )
    dedup_cte = _dedup_latest_revision_cte(source_relation, non_key_select)
    filter_clause = _build_target_date_filter(from_date, to_date)

    metric_ctes = []
    for metric in HOURLY_METRICS:
        columns = ", ".join(_hourly_column(h, metric) for h in range(HOURLY_ROW_COUNT))
        case_expr = _slot_case_expression(
            "hour_col", HOURLY_ROW_COUNT, lambda h, m=metric: _hourly_column(h, m)
        )
        metric_ctes.append(f"""
        {metric}_long AS (
            SELECT target_date_d, {case_expr} AS hour_of_day, {metric}
            FROM (
                SELECT target_date_d, {columns} FROM deduplicated {filter_clause}
            )
            UNPIVOT INCLUDE NULLS ({metric} FOR hour_col IN ({columns}))
        )""")

    joins = "\n        ".join(
        f"JOIN {metric}_long USING (target_date_d, hour_of_day)"
        for metric in HOURLY_METRICS[1:]
    )

    return conn.sql(f"""
        WITH {dedup_cte},
        {",".join(metric_ctes)}
        SELECT
            CAST({HOURLY_METRICS[0]}_long.target_date_d AS DATE) AS target_date,
            {HOURLY_METRICS[0]}_long.hour_of_day,
            (target_date_d + (hour_of_day * INTERVAL 1 HOUR))
                AT TIME ZONE '{DELIVERY_TIMEZONE}' AS delivery_datetime,
            {", ".join(HOURLY_METRICS)}
        FROM {HOURLY_METRICS[0]}_long
        {joins}
    """).pl()


def extract_interval5_frame(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_relation: str,
    from_date: date | None = None,
    to_date: date | None = None,
) -> pl.DataFrame:
    """Unpivot the 576 interval5 bronze columns (288 slots, 2 metrics) into 288 rows."""
    all_columns = [
        _interval5_column(s, m)
        for m in INTERVAL5_METRICS
        for s in range(INTERVAL5_ROW_COUNT)
    ]
    non_key_select = ",\n            ".join(
        f"TRY_CAST({c} AS BIGINT) AS {c}" for c in all_columns
    )
    dedup_cte = _dedup_latest_revision_cte(source_relation, non_key_select)
    filter_clause = _build_target_date_filter(from_date, to_date)

    metric_ctes = []
    for metric in INTERVAL5_METRICS:
        columns = ", ".join(
            _interval5_column(s, metric) for s in range(INTERVAL5_ROW_COUNT)
        )
        case_expr = _slot_case_expression(
            "slot_col", INTERVAL5_ROW_COUNT, lambda s, m=metric: _interval5_column(s, m)
        )
        metric_ctes.append(f"""
        {metric}_long AS (
            SELECT target_date_d, {case_expr} AS slot_index, {metric}
            FROM (
                SELECT target_date_d, {columns} FROM deduplicated {filter_clause}
            )
            UNPIVOT INCLUDE NULLS ({metric} FOR slot_col IN ({columns}))
        )""")

    joins = "\n        ".join(
        f"JOIN {metric}_long USING (target_date_d, slot_index)"
        for metric in INTERVAL5_METRICS[1:]
    )

    return conn.sql(f"""
        WITH {dedup_cte},
        {",".join(metric_ctes)}
        SELECT
            CAST({INTERVAL5_METRICS[0]}_long.target_date_d AS DATE) AS target_date,
            {INTERVAL5_METRICS[0]}_long.slot_index,
            (target_date_d + (slot_index * INTERVAL {INTERVAL5_STEP_MINUTES} MINUTE))
                AT TIME ZONE '{DELIVERY_TIMEZONE}' AS delivery_datetime,
            {", ".join(INTERVAL5_METRICS)}
        FROM {INTERVAL5_METRICS[0]}_long
        {joins}
    """).pl()


def build_bronze_row_filter(
    from_date: date | None, to_date: date | None
) -> BooleanExpression:
    """The window of ``_build_target_date_filter`` as a bronze scan filter.

    Bronze keeps target_date as an ISO ``YYYY-MM-DD`` string, so string order is
    date order. It lets PyIceberg skip the files outside the window.
    """
    bounds = [
        column_bound(TARGET_DATE_COLUMN, predicate, boundary.isoformat())
        for predicate, boundary in (
            (GreaterThanOrEqual, from_date),
            (LessThanOrEqual, to_date),
        )
        if boundary is not None
    ]
    if not bounds:
        return AlwaysTrue()
    if len(bounds) == 1:
        return bounds[0]
    return And(bounds[0], bounds[1])


def _drop_rejected_loads(
    bronze: pl.DataFrame, rejected_loads: tuple[str, ...]
) -> pl.DataFrame:
    """Leave out the rows of the loads the company table rejects.

    ``source_data`` is the raw object key, which carries the load's ingested_at.
    """
    source = pl.col("source_data").fill_null("")
    for load in rejected_loads:
        rejected = source.str.contains(f"/ingested_at={load}", literal=True)
        bronze = bronze.filter(~rejected)
    return bronze


def _register_bronze_window(
    conn: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    identifier: str,
    row_filter: BooleanExpression,
    rejected_loads: tuple[str, ...],
) -> str:
    """Load one bronze table's window into ``conn`` and return its relation name."""
    relation = identifier.replace(".", "_")
    bronze = catalog.load_table(identifier).scan(row_filter=row_filter).to_polars()
    conn.register(relation, _drop_rejected_loads(bronze, rejected_loads))
    return relation


def count_demand_values(frame: pl.DataFrame) -> dict[date, int]:
    """How many slots of each day hold a real demand value (0 when none does).

    The unpivot writes every slot of a day whether or not the file filled it
    in, so rows say nothing about values. An area's demand is never zero, so a
    zero counts as blank too.
    """
    counts = frame.group_by(TARGET_DATE_COLUMN).agg(
        (pl.col("actual_demand") > 0).sum().alias("filled")
    )
    return dict(counts.select(TARGET_DATE_COLUMN, "filled").iter_rows())


@dataclass(frozen=True)
class PowerUsageBronzeToSilverResult:
    execution_id: str
    writes: dict[str, WindowWriteResult]
    # The target dates each table received, keyed like ``writes``.
    written_dates: dict[str, frozenset[date]]
    # Slots with a demand value per day, for the tables of SLOTS_PER_DAY.
    demand_counts: dict[str, dict[date, int]]


def run_bronze_to_silver_power_usage(
    *,
    area: str,
    catalog_name: str,
    schema_dir: str | None = None,
    from_date: date | None = None,
    to_date: date | None = None,
    execution_id: str | None = None,
) -> PowerUsageBronzeToSilverResult:
    """Run the bronze-to-silver transform for all 3 power_usage tables of ``area``.

    `catalog_name` has no default on purpose: the bronze tables are the ones the
    catalog currently points at, so the same code reads dev's bronze with the dev
    catalog and prd's with prd's.
    """
    config = AREAS[area]
    run_execution_id = execution_id or gen_uuid()
    catalog = get_catalog(catalog_name)
    schema_dir = schema_dir or config.schema_dir("silver")

    daily_summary_silver_columns = [
        row["name"]
        for row in pl.read_csv(
            f"{schema_dir}/{config.dataset_name}_daily_summary.csv"
        ).iter_rows(named=True)
    ]
    row_filter = build_bronze_row_filter(from_date, to_date)

    writes: dict[str, WindowWriteResult] = {}
    written_dates: dict[str, frozenset[date]] = {}
    demand_counts: dict[str, dict[date, int]] = {}
    conn = create_duckdb_connection(configure_s3=False)
    try:
        for name, extract in (
            (
                "daily_summary",
                lambda c, r: extract_daily_summary_frame(
                    c,
                    source_relation=r,
                    silver_columns=daily_summary_silver_columns,
                    from_date=from_date,
                    to_date=to_date,
                ),
            ),
            (
                "hourly",
                lambda c, r: extract_hourly_frame(
                    c, source_relation=r, from_date=from_date, to_date=to_date
                ),
            ),
            (
                "interval5",
                lambda c, r: extract_interval5_frame(
                    c, source_relation=r, from_date=from_date, to_date=to_date
                ),
            ),
        ):
            source_relation = _register_bronze_window(
                conn,
                catalog,
                config.table_identifier(BRONZE_NAMESPACE, name),
                row_filter,
                config.rejected_loads,
            )
            frame = extract(conn, source_relation)

            overwrite_filter = date_window(
                TARGET_DATE_COLUMN, frame, from_date=from_date, to_date=to_date
            )

            key_cols = {
                "daily_summary": DAILY_SUMMARY_KEY_COLUMNS,
                "hourly": HOURLY_KEY_COLUMNS,
                "interval5": INTERVAL5_KEY_COLUMNS,
            }[name]

            written_dates[name] = frozenset(
                frame[TARGET_DATE_COLUMN].unique().to_list()
            )
            if name in SLOTS_PER_DAY:
                demand_counts[name] = count_demand_values(frame)
            writes[name] = write_window_replace(
                catalog,
                table_identifier=config.table_identifier(SILVER_NAMESPACE, name),
                schema_path=f"{schema_dir}/{config.dataset_name}_{name}.csv",
                frame=frame,
                key_cols=key_cols,
                overwrite_filter=overwrite_filter,
                execution_id=run_execution_id,
            )
    finally:
        conn.close()

    return PowerUsageBronzeToSilverResult(
        execution_id=run_execution_id,
        writes=writes,
        written_dates=written_dates,
        demand_counts=demand_counts,
    )
