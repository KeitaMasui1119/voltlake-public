"""What the five basic data checks look for in area_supply_demand silver.

Run with ``check-silver --dataset area_supply_demand``.
"""

from __future__ import annotations

import polars as pl

from common.data_checks import CustomCheck, TableCheckSpec
from pipeline.area_supply_demand.area_supply_demand_common import AREAS
from pipeline.area_supply_demand.bronze_to_silver_area_supply_demand import (
    SILVER_KEY_COLUMNS,
    SILVER_NAMESPACE,
    SLOT_MINUTES,
    TARGET_DATE_COLUMN,
)

DEFAULT_CHECK_AREAS = tuple(AREAS)

# Demand and the supply total are rounded separately, so they may differ a
# little; more than this share means a column was read wrong.
MAX_TOTAL_GAP = 0.01


def silver_check_specs(area: str) -> tuple[TableCheckSpec, ...]:
    """The checks for one company's table."""
    config = AREAS[area]
    return (
        TableCheckSpec(
            table=f"{SILVER_NAMESPACE}.{config.dataset_name}",
            date_column=TARGET_DATE_COLUMN,
            key_columns=SILVER_KEY_COLUMNS,
            rows_per_day=24 * 60 // SLOT_MINUTES,
            max_age_days=config.max_age_days,
            value_columns=("demand_mw",),
            zero_is_missing=True,
            # The files are updated during the day, so until the next morning's
            # run yesterday holds only what had been published by then.
            settled_after_days=2,
            custom=(
                CustomCheck(
                    "需要と供給の合計が 1% より大きくずれている",
                    (pl.col("total_mw") - pl.col("demand_mw")).abs()
                    > pl.col("demand_mw") * MAX_TOTAL_GAP,
                ),
            ),
        ),
    )
