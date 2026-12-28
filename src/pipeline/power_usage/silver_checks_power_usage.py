"""What the five basic data checks look for in power_usage silver.

Run with ``check-silver --dataset power_usage``.
"""

from __future__ import annotations

import polars as pl

from common.data_checks import CustomCheck, TableCheckSpec
from pipeline.power_usage.bronze_to_silver_power_usage import (
    DAILY_SUMMARY_KEY_COLUMNS,
    HOURLY_KEY_COLUMNS,
    INTERVAL5_KEY_COLUMNS,
    SILVER_NAMESPACE,
    SLOTS_PER_DAY,
    TARGET_DATE_COLUMN,
)
from pipeline.power_usage.power_usage_common import AREAS

# Loaded by hand, so its newest day says nothing about the pipeline's health.
MANUAL_AREAS = ("okinawa",)
DEFAULT_CHECK_AREAS = tuple(area for area in AREAS if area not in MANUAL_AREAS)

# The daily run takes up to yesterday. Before it has run (it starts hours
# late), the newest day is two days old; 3 lets one run be missed.
MAX_AGE_DAYS = 3


def silver_check_specs(area: str) -> tuple[TableCheckSpec, ...]:
    """The checks for one company's three tables."""
    config = AREAS[area]
    return (
        TableCheckSpec(
            table=config.table_identifier(SILVER_NAMESPACE, "daily_summary"),
            date_column=TARGET_DATE_COLUMN,
            key_columns=DAILY_SUMMARY_KEY_COLUMNS,
            rows_per_day=1,
            max_age_days=MAX_AGE_DAYS,
        ),
        TableCheckSpec(
            table=config.table_identifier(SILVER_NAMESPACE, "hourly"),
            date_column=TARGET_DATE_COLUMN,
            key_columns=HOURLY_KEY_COLUMNS,
            rows_per_day=SLOTS_PER_DAY["hourly"],
            max_age_days=MAX_AGE_DAYS,
            value_columns=("actual_demand",),
            zero_is_missing=True,
            custom=(
                CustomCheck(
                    "需要の実績が供給力を超えている",
                    pl.col("actual_demand") > pl.col("supply_capacity"),
                ),
            ),
        ),
        TableCheckSpec(
            table=config.table_identifier(SILVER_NAMESPACE, "interval5"),
            date_column=TARGET_DATE_COLUMN,
            key_columns=INTERVAL5_KEY_COLUMNS,
            rows_per_day=SLOTS_PER_DAY["interval5"],
            max_age_days=MAX_AGE_DAYS,
            value_columns=("actual_demand",),
            zero_is_missing=True,
            custom=(
                CustomCheck(
                    "太陽光の実績がマイナス", pl.col("solar_generation_actual") < 0
                ),
            ),
        ),
    )
