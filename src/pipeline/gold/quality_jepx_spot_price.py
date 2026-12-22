"""Data quality checks over the JEPX gold tables.

Silver has no quarantine, so a bad row that slips through bronze and silver is
only ever visible here. The checks read the gold relations and write
nothing; each returns a ``QualityCheckResult`` rather than raising, so one
run reports every problem instead of stopping at the first.

The invariants are the ones measured when the gold tables were built
(docs/tasks/tasks.md section 9): every day has 48 time codes, the three tables
agree with each other row for row, and the only missing (date, area) pairs are
the two exchange suspensions JEPX is known to have had.

``fail`` means the data is wrong; ``warn`` means it is unusual but can be real
(a price spike is a market event, not a pipeline fault).
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from zoneinfo import ZoneInfo

import duckdb

from common.duckdb_utils import (
    create_duckdb_connection,
    fetch_row,
    iceberg_scan_relation,
)
from common.iceberg.catalog import table_location
from common.target_env import target_catalog
from common.utils import get_now_utc
from orchestration.pipeline_result import (
    STATUS_FAILED,
    STATUS_SUCCESS,
    PipelineStepResult,
)
from pipeline.gold.jepx_gold_monthly_events import (
    EVENT_TYPE_FLOOR,
    EVENT_TYPE_SPIKE,
    EVENTS_TABLE_IDENTIFIER,
    MONTHLY_TABLE_IDENTIFIER,
)
from pipeline.gold.silver_to_gold_jepx_spot_price import (
    AREA_SPREAD_TABLE_IDENTIFIER,
    DAILY_TABLE_IDENTIFIER,
    EXPECTED_TIME_CODES_PER_DAY,
    PROFILE_TABLE_IDENTIFIER,
)

logger = logging.getLogger(__name__)

STATUS_PASS = "pass"  # noqa: S105 -- a check status, not a credential
STATUS_WARN = "warn"
STATUS_FAIL = "fail"

# JEPX stopped area trading twice; those (area, date) pairs have no silver
# rows, so their absence from gold is correct (tasks.md section 9).
KNOWN_SUSPENSIONS: dict[str, tuple[date, date]] = {
    # After the Great East Japan Earthquake.
    "tokyo": (date(2011, 3, 15), date(2011, 5, 31)),
    # After the Hokkaido Eastern Iburi earthquake blackout.
    "hokkaido": (date(2018, 9, 7), date(2018, 9, 26)),
}


JST = ZoneInfo("Asia/Tokyo")

# Day-ahead prices are published before the delivery date, so a newest date
# slightly in the future is normal; only a stale table is a problem.
DEFAULT_MAX_AGE_DAYS = 3

# A move this large in one day's average price is unusual enough to look at.
# 2021's winter spike moved daily averages by well over this.
DEFAULT_PRICE_JUMP_THRESHOLD = Decimal(50)


@dataclass(frozen=True)
class GoldRelations:
    """SQL relation names (or ``iceberg_scan(...)`` calls) of the gold tables."""

    daily: str
    profile: str
    area_spread: str
    # The monthly summary and the price events came later; a caller that does
    # not pass them keeps the original three-table checks.
    monthly: str | None = None
    events: str | None = None


@dataclass(frozen=True)
class QualityCheckResult:
    """Outcome of one quality check."""

    name: str
    status: str
    detail: str
    expected: int | None = None
    actual: int | None = None


def _scalar(conn: duckdb.DuckDBPyConnection, sql: str) -> int:
    row = fetch_row(conn, sql)
    return int(row[0]) if row and row[0] is not None else 0


def _equal(name: str, expected: int, actual: int, what: str) -> QualityCheckResult:
    status = STATUS_PASS if expected == actual else STATUS_FAIL
    return QualityCheckResult(
        name=name,
        status=status,
        detail=f"{what}: expected {expected}, found {actual}",
        expected=expected,
        actual=actual,
    )


def check_not_empty(
    conn: duckdb.DuckDBPyConnection, relations: GoldRelations
) -> QualityCheckResult:
    """Fail when any gold table has no rows: success with 0 rows is a failure."""
    counts = {
        "daily": _scalar(conn, f"SELECT count(*) FROM {relations.daily}"),
        "profile": _scalar(conn, f"SELECT count(*) FROM {relations.profile}"),
        "area_spread": _scalar(conn, f"SELECT count(*) FROM {relations.area_spread}"),
    }
    if relations.monthly is not None:
        counts["monthly"] = _scalar(conn, f"SELECT count(*) FROM {relations.monthly}")
    empty = sorted(name for name, count in counts.items() if count == 0)
    if empty:
        return QualityCheckResult(
            name="not_empty",
            status=STATUS_FAIL,
            detail=f"empty table(s): {', '.join(empty)}",
            actual=len(empty),
        )
    return QualityCheckResult(
        name="not_empty", status=STATUS_PASS, detail=f"row counts {counts}"
    )


def check_time_code_completeness(
    conn: duckdb.DuckDBPyConnection, relations: GoldRelations
) -> QualityCheckResult:
    """Fail when a daily row covers fewer or more than 48 half-hour slots."""
    incomplete = _scalar(
        conn,
        f"SELECT count(*) FROM {relations.daily} "
        f"WHERE time_code_count <> {EXPECTED_TIME_CODES_PER_DAY}",
    )
    return QualityCheckResult(
        name="time_code_completeness",
        status=STATUS_PASS if incomplete == 0 else STATUS_FAIL,
        detail=f"{incomplete} (date, area) rows without "
        f"{EXPECTED_TIME_CODES_PER_DAY} time codes",
        expected=0,
        actual=incomplete,
    )


def check_cross_table_consistency(
    conn: duckdb.DuckDBPyConnection, relations: GoldRelations
) -> list[QualityCheckResult]:
    """Check that the three gold tables describe the same set of intervals."""
    spread_rows = _scalar(conn, f"SELECT count(*) FROM {relations.area_spread}")
    spread_split = _scalar(
        conn, f"SELECT count(*) FROM {relations.area_spread} WHERE is_split"
    )
    daily_slots = _scalar(conn, f"SELECT sum(time_code_count) FROM {relations.daily}")
    daily_split = _scalar(
        conn, f"SELECT sum(split_time_code_count) FROM {relations.daily}"
    )
    profile_slots = _scalar(
        conn, f"SELECT sum(observation_count) FROM {relations.profile}"
    )
    profile_split = _scalar(
        conn, f"SELECT sum(split_observation_count) FROM {relations.profile}"
    )
    return [
        _equal(
            "spread_rows_match_daily_slots",
            daily_slots,
            spread_rows,
            f"{AREA_SPREAD_TABLE_IDENTIFIER} rows vs {DAILY_TABLE_IDENTIFIER} "
            "sum(time_code_count)",
        ),
        _equal(
            "profile_slots_match_spread_rows",
            spread_rows,
            profile_slots,
            f"{PROFILE_TABLE_IDENTIFIER} sum(observation_count) vs spread rows",
        ),
        _equal(
            "split_slots_match_daily_and_spread",
            daily_split,
            spread_split,
            "is_split rows vs daily sum(split_time_code_count)",
        ),
        _equal(
            "split_slots_match_profile_and_daily",
            daily_split,
            profile_split,
            "profile sum(split_observation_count) vs daily sum(split_time_code_count)",
        ),
    ]


def check_monthly_and_events_consistency(
    conn: duckdb.DuckDBPyConnection, relations: GoldRelations
) -> list[QualityCheckResult]:
    """Check the monthly summary and the events against the daily table.

    Every slot is counted once in daily and once in monthly, so their slot
    totals agree. An event is a run of spike or floor slots within one day, so
    the durations of each type add up to the daily counters. An empty events
    table is consistent when the daily counters are zero too: a quiet market is
    not a failure.
    """
    if relations.monthly is None or relations.events is None:
        return []
    daily_slots = _scalar(conn, f"SELECT sum(time_code_count) FROM {relations.daily}")
    monthly_slots = _scalar(
        conn, f"SELECT sum(time_code_count) FROM {relations.monthly}"
    )
    results = [
        _equal(
            "monthly_slots_match_daily",
            daily_slots,
            monthly_slots,
            f"{MONTHLY_TABLE_IDENTIFIER} sum(time_code_count) vs "
            f"{DAILY_TABLE_IDENTIFIER} sum(time_code_count)",
        )
    ]
    for name, event_type, daily_column in (
        ("event_spikes_match_daily", EVENT_TYPE_SPIKE, "spike_time_code_count"),
        ("event_floors_match_daily", EVENT_TYPE_FLOOR, "floor_time_code_count"),
    ):
        expected = _scalar(conn, f"SELECT sum({daily_column}) FROM {relations.daily}")
        actual = _scalar(
            conn,
            f"SELECT sum(duration_time_codes) FROM {relations.events} "
            f"WHERE event_type = '{event_type}'",
        )
        results.append(
            _equal(
                name,
                expected,
                actual,
                f"{EVENTS_TABLE_IDENTIFIER} {event_type} sum(duration_time_codes) "
                f"vs {DAILY_TABLE_IDENTIFIER} sum({daily_column})",
            )
        )
    return results


def _suspension_filter() -> str:
    """SQL predicate that is true for a (date, area) pair inside a known suspension."""
    clauses = [
        f"(area_name = '{area}' AND delivery_date BETWEEN "
        f"DATE '{start.isoformat()}' AND DATE '{end.isoformat()}')"
        for area, (start, end) in KNOWN_SUSPENSIONS.items()
    ]
    return " OR ".join(clauses)


def check_area_day_gaps(
    conn: duckdb.DuckDBPyConnection, relations: GoldRelations
) -> QualityCheckResult:
    """Fail on any missing (date, area) pair that no known suspension explains.

    The expected grid is every calendar date from the oldest to the newest
    delivery date, times every area that has any row. Dates are generated
    rather than read from the table, so a day missing for every area is found
    too.
    """
    gaps = _scalar(
        conn,
        f"""
        SELECT count(*) FROM (
            SELECT d.delivery_date, a.area_name
            FROM (
                SELECT CAST(unnest(generate_series(
                    min(delivery_date), max(delivery_date), INTERVAL 1 DAY
                )) AS DATE) AS delivery_date
                FROM {relations.daily}
            ) d
            CROSS JOIN (SELECT DISTINCT area_name FROM {relations.daily}) a
            ANTI JOIN {relations.daily} x
              ON x.delivery_date = d.delivery_date AND x.area_name = a.area_name
        ) WHERE NOT ({_suspension_filter()})
        """,
    )
    return QualityCheckResult(
        name="area_day_gaps",
        status=STATUS_PASS if gaps == 0 else STATUS_FAIL,
        detail=f"{gaps} (date, area) pairs missing outside the known suspensions",
        expected=0,
        actual=gaps,
    )


def check_freshness(
    conn: duckdb.DuckDBPyConnection,
    relations: GoldRelations,
    *,
    today: date,
    max_age_days: int = DEFAULT_MAX_AGE_DAYS,
) -> QualityCheckResult:
    """Fail when the newest delivery date is more than ``max_age_days`` old."""
    row = fetch_row(conn, f"SELECT max(delivery_date) FROM {relations.daily}")
    newest = row[0] if row else None
    if newest is None:
        return QualityCheckResult(
            name="freshness", status=STATUS_FAIL, detail="no delivery dates"
        )
    age = (today - newest).days
    return QualityCheckResult(
        name="freshness",
        status=STATUS_PASS if age <= max_age_days else STATUS_FAIL,
        detail=f"newest delivery date {newest} is {age} day(s) old "
        f"(limit {max_age_days})",
        expected=max_age_days,
        actual=age,
    )


def check_price_jumps(
    conn: duckdb.DuckDBPyConnection,
    relations: GoldRelations,
    *,
    threshold: Decimal = DEFAULT_PRICE_JUMP_THRESHOLD,
) -> QualityCheckResult:
    """Warn when an area's daily average moves more than ``threshold`` in a day."""
    jumps = _scalar(
        conn,
        f"""
        SELECT count(*) FROM (
            SELECT abs(avg_price - lag(avg_price) OVER (
                PARTITION BY area_name ORDER BY delivery_date
            )) AS move
            FROM {relations.daily}
        ) WHERE move > {Decimal(threshold)}
        """,
    )
    return QualityCheckResult(
        name="price_jumps",
        status=STATUS_PASS if jumps == 0 else STATUS_WARN,
        detail=f"{jumps} day-over-day average price moves above {threshold}",
        expected=0,
        actual=jumps,
    )


def run_gold_quality_checks(
    conn: duckdb.DuckDBPyConnection,
    relations: GoldRelations,
    *,
    today: date,
    max_age_days: int = DEFAULT_MAX_AGE_DAYS,
    price_jump_threshold: Decimal = DEFAULT_PRICE_JUMP_THRESHOLD,
) -> list[QualityCheckResult]:
    """Run every check and return all results, failures included."""
    empty = check_not_empty(conn, relations)
    if empty.status == STATUS_FAIL:
        # Every other check would pass or fail vacuously on no rows.
        return [empty]
    return [
        empty,
        check_time_code_completeness(conn, relations),
        *check_cross_table_consistency(conn, relations),
        *check_monthly_and_events_consistency(conn, relations),
        check_area_day_gaps(conn, relations),
        check_freshness(conn, relations, today=today, max_age_days=max_age_days),
        check_price_jumps(conn, relations, threshold=price_jump_threshold),
    ]


def has_failures(results: list[QualityCheckResult]) -> bool:
    """Whether any result is a ``fail`` (warnings do not count)."""
    return any(result.status == STATUS_FAIL for result in results)


def to_step_result(results: list[QualityCheckResult]) -> PipelineStepResult:
    """Summarize the checks as one orchestrator step."""
    failed = [r for r in results if r.status == STATUS_FAIL]
    warned = [r for r in results if r.status == STATUS_WARN]
    detail = (
        f"{len(results)} checks, {len(failed)} failed, {len(warned)} warned"
        + "".join(f"; {r.name}: {r.detail}" for r in failed)
    )
    return PipelineStepResult(
        name="gold_quality_check",
        status=STATUS_FAILED if failed else STATUS_SUCCESS,
        detail=detail,
    )


def run_jepx_gold_quality_check(
    *,
    catalog_name: str | None = None,
    daily_location: str | None = None,
    profile_location: str | None = None,
    area_spread_location: str | None = None,
    monthly_location: str | None = None,
    events_location: str | None = None,
    max_age_days: int = DEFAULT_MAX_AGE_DAYS,
) -> list[QualityCheckResult]:
    """Scan the gold tables on storage and run every check (read-only).

    A location left unset is the table's place in `catalog_name`'s warehouse
    (VOLTLAKE_CATALOG when that is unset too), so the check reads the same
    environment the pipeline wrote.
    """
    catalog_name = catalog_name or target_catalog()
    relations = GoldRelations(
        daily=iceberg_scan_relation(
            daily_location
            or table_location(catalog_name, "gold", "jepx_spot_price_daily", os.environ)
        ),
        profile=iceberg_scan_relation(
            profile_location
            or table_location(
                catalog_name, "gold", "jepx_spot_price_period_profile", os.environ
            )
        ),
        area_spread=iceberg_scan_relation(
            area_spread_location
            or table_location(
                catalog_name, "gold", "jepx_spot_price_area_spread", os.environ
            )
        ),
        monthly=iceberg_scan_relation(
            monthly_location
            or table_location(
                catalog_name, "gold", "jepx_spot_price_monthly", os.environ
            )
        ),
        events=iceberg_scan_relation(
            events_location
            or table_location(
                catalog_name, "gold", "jepx_spot_price_events", os.environ
            )
        ),
    )
    conn = create_duckdb_connection()
    try:
        return run_gold_quality_checks(
            conn,
            relations,
            today=get_now_utc().astimezone(JST).date(),
            max_age_days=max_age_days,
        )
    finally:
        conn.close()
