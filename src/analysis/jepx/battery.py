"""Stage 7: what a battery would have earned by trading the spot price.

A plan is made from expected prices and settled at the real ones, so a price
forecast can be judged in yen. The battery buys at most 1 MWh a day, sells what
the losses leave, and is empty at midnight, which makes every day its own
problem. See docs/design/jepx-battery-value.md, whose rules were fixed before
the forecasts' earnings were known.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

import numpy as np
import polars as pl

from analysis.jepx.periods import SLOTS, fiscal_year_expr

CHARGE, IDLE, DISCHARGE = 1, 0, -1
CEILING = "ceiling"
PERSISTENCE = "persistence"
DAILY_KWH = 1000
SLOTS_PER_HOUR = 2
# Below this many yen two plans are the same, so rounding cannot pick the slot.
SAME = 1e-9


@dataclass(frozen=True)
class Battery:
    """One charge of ``DAILY_KWH`` a day, bought and sold over ``hours`` each."""

    hours: int = 2
    efficiency: float = 0.85
    fee: float = 0.03

    @property
    def slots(self) -> int:
        return self.hours * SLOTS_PER_HOUR

    @property
    def label(self) -> str:
        return f"{self.hours} h, {self.efficiency:.0%}"


def _slot_values(prices: np.ndarray, battery: Battery) -> tuple[np.ndarray, np.ndarray]:
    """Yen per kWh bought: what buying costs, and what selling it later brings."""
    return prices + battery.fee, battery.efficiency * (prices - battery.fee)


def schedule(prices: np.ndarray, battery: Battery) -> np.ndarray:
    """The best plan for each day of ``prices``, shaped (days, 48) like them.

    Dynamic programming backwards over the slots; the state is how many slots'
    worth is in the battery and how many more may still be bought. Of equal
    plans it takes the one that waits, whatever the prices came from.
    """
    days, full = len(prices), battery.slots
    cost, income = _slot_values(prices, battery)
    value = np.full((days, full + 1, full + 1), -np.inf)
    value[:, 0, :] = 0.0
    choices = np.zeros((SLOTS, *value.shape), dtype=np.int8)
    for slot in reversed(range(SLOTS)):
        buy = np.full_like(value, -np.inf)
        buy[:, :-1, 1:] = value[:, 1:, :-1] - cost[:, slot, None, None]
        sell = np.full_like(value, -np.inf)
        sell[:, 1:, :] = value[:, :-1, :] + income[:, slot, None, None]
        best = value
        for action, candidate in ((CHARGE, buy), (DISCHARGE, sell)):
            better = candidate > best + SAME
            choices[slot][better] = action
            best = np.where(better, candidate, best)
        value = best
    return _follow(choices, full)


def _follow(choices: np.ndarray, full: int) -> np.ndarray:
    """Walk the chosen actions forward from an empty battery."""
    days = choices.shape[1]
    row, level, left = np.arange(days), np.zeros(days, int), np.full(days, full)
    actions = np.zeros((days, SLOTS), dtype=np.int8)
    for slot in range(SLOTS):
        action = choices[slot][row, level, left]
        actions[:, slot] = action
        level = level + action
        left = left - (action == CHARGE)
    return actions


def earnings(prices: np.ndarray, actions: np.ndarray, battery: Battery) -> np.ndarray:
    """Yen per day of ``actions`` settled at ``prices``."""
    cost, income = _slot_values(prices, battery)
    per_kwh = np.where(actions == CHARGE, -cost, 0.0) + np.where(
        actions == DISCHARGE, income, 0.0
    )
    return per_kwh.sum(axis=1) * DAILY_KWH / battery.slots


def day_grids(
    frame: pl.DataFrame, columns: Sequence[str]
) -> tuple[list[date], dict[str, np.ndarray]]:
    """Each column shaped (days, 48), over the days that are whole in all of them."""
    known = pl.all_horizontal(pl.col(name).is_finite() for name in columns)
    whole = frame.filter(
        (pl.len().over("day") == SLOTS) & known.fill_null(False).all().over("day")
    ).sort("day", "slot")
    days = whole["day"].unique(maintain_order=True).to_list()
    return days, {name: whole[name].to_numpy().reshape(-1, SLOTS) for name in columns}


def daily_earnings(
    frame: pl.DataFrame, methods: Sequence[str], battery: Battery
) -> pl.DataFrame:
    """Per day, what the plan of each method earned, next to the ceiling.

    ``frame`` has a row per day and slot: the real price in ``actual`` and each
    method's expected price. The ceiling plans with the real prices themselves.
    """
    days, grids = day_grids(frame, ["actual", *methods])
    actual = grids["actual"]
    earned = {
        name: earnings(actual, schedule(plan, battery), battery)
        for name, plan in {
            CEILING: actual,
            **{name: grids[name] for name in methods},
        }.items()
    }
    # Named, because an empty list of days would leave the column without a type.
    return pl.DataFrame(
        {"day": days, **earned}, schema_overrides={"day": pl.Date}
    ).with_columns(fiscal_year_expr("day"))


def past_earnings(prices: pl.DataFrame, start: date, battery: Battery) -> pl.DataFrame:
    """The ceiling and yesterday's hours for every area from ``start`` on."""
    frames = []
    for (area,), part in prices.group_by("area_name", maintain_order=True):
        slots = part.select(day="delivery_date", slot="time_code", actual="area_price")
        before = slots.select(
            pl.col("day").dt.offset_by("1d"),
            "slot",
            pl.col("actual").alias(PERSISTENCE),
        )
        known = slots.filter(pl.col("day") >= start).join(
            before, on=["day", "slot"], how="left"
        )
        frames.append(
            daily_earnings(known, [PERSISTENCE], battery).with_columns(
                pl.lit(area).alias("series")
            )
        )
    return pl.concat(frames)
