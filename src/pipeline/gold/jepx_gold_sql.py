"""SQL fragments the JEPX gold builders share.

The daily, profile, area-spread, monthly and event tables are all cut from the
same join of an area price with its system price, and they apply the same
thresholds. Keeping the join, the price statistics, the counters and the
thresholds here means each is defined in exactly one place, and lets the
builders live in separate modules without importing each other.

See docs/tasks/plan_jepx_gold.md and docs/design/jepx-gold-monthly-events.md.
"""

from __future__ import annotations

from pipeline.silver.bronze_to_silver_jepx_spot_price import FISCAL_YEAR_START_MONTH

# Prices carry two decimal places, so one tick is the smallest real difference.
# Market splitting is "the area cleared at a different price from the system",
# which is any non-zero gap -- comparing against a tick avoids depending on
# exact decimal equality.
SPLIT_THRESHOLD = "0.01"

# A fixed spike threshold rather than a sigma rule: 2021's standard deviation
# was 23.1 against 3-5 in a normal year, so a sigma rule raises the bar in
# exactly the years worth detecting. See docs/tasks/plan_jepx_gold.md section 7.
SPIKE_THRESHOLD = "50.0"

# JEPX's price floor. It appears from 2020 onward as solar output grows.
FLOOR_THRESHOLD = "0.01"

PRICE_TYPE = "DECIMAL(32, 3)"


def build_fiscal_year_filter(fiscal_year: int | None, *, alias: str) -> str:
    """Build the WHERE clause that narrows a run to one fiscal year."""
    if fiscal_year is None:
        return ""
    year = int(fiscal_year)
    return (
        f"WHERE {alias}.delivery_date >= "
        f"DATE '{year}-{FISCAL_YEAR_START_MONTH:02d}-01' "
        f"AND {alias}.delivery_date < "
        f"DATE '{year + 1}-{FISCAL_YEAR_START_MONTH:02d}-01'"
    )


def joined_cte(
    *, area_relation: str, base_relation: str, fiscal_year: int | None
) -> str:
    """Build the CTE that pairs each area price with its system price.

    The join is inner: a delivery key missing from either silver table cannot
    be aggregated, and the row counts surface the gap rather than hide it.
    """
    return f"""
SELECT
    a.delivery_date,
    a.time_code,
    a.area_name,
    a.delivery_datetime,
    a.area_price,
    b.system_price,
    a.area_price - b.system_price AS spread
FROM {area_relation} a
JOIN {base_relation} b
  ON a.delivery_date = b.delivery_date AND a.time_code = b.time_code
{build_fiscal_year_filter(fiscal_year, alias="a")}
"""


def _percentile(fraction: float) -> str:
    """The exact percentile of ``area_price``, cut to three decimal places.

    ``quantile_cont`` interpolates through a float, so on the column's own
    scale an exact 9.930 came out as 9.929 (DuckDB 2.0.1, and less often
    1.4.5). It is taken on a wider scale, rounded to six places to drop that
    error, and only then cut. Prices are never negative, so ``floor`` cuts.
    """
    wide = f"quantile_cont(CAST(area_price AS DECIMAL(32, 9)), {fraction})"
    return f"CAST(floor(CAST({wide} AS DECIMAL(32, 6)) * 1000) / 1000 AS {PRICE_TYPE})"


def price_aggregates() -> str:
    """Build the price statistics both roll-ups share."""
    return f"""
    CAST(avg(area_price) AS {PRICE_TYPE}) AS avg_price,
    CAST(median(area_price) AS {PRICE_TYPE}) AS median_price,
    {_percentile(0.05)} AS p05_price,
    {_percentile(0.95)} AS p95_price,
    CAST(avg(system_price) AS {PRICE_TYPE}) AS avg_system_price,
    CAST(avg(spread) AS {PRICE_TYPE}) AS avg_spread"""


def event_counts(count_alias_suffix: str) -> str:
    """Build the split/spike/floor counters both roll-ups share."""
    return f"""
    CAST(count(*) FILTER (
        WHERE abs(spread) >= {SPLIT_THRESHOLD}
    ) AS INTEGER) AS split_{count_alias_suffix},
    CAST(count(*) FILTER (
        WHERE area_price >= {SPIKE_THRESHOLD}
    ) AS INTEGER) AS spike_{count_alias_suffix},
    CAST(count(*) FILTER (
        WHERE area_price <= {FLOOR_THRESHOLD}
    ) AS INTEGER) AS floor_{count_alias_suffix}"""
