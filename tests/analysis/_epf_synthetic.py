"""A made-up market in the shape of the open benchmark."""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np

from analysis.epf.data import Market

FIRST_DAY = date(2013, 1, 1)


def market(days: int = 420, published_days: int = 140) -> Market:
    """Prices that follow the first driver, dip below zero, and repeat weekly."""
    rng = np.random.default_rng(0)
    hours = np.arange(24)
    load = 100 + 10 * np.sin(2 * np.pi * hours / 24) + rng.normal(0, 5, (days, 1))
    wind = 20 + rng.normal(0, 5, (days, 24))
    weekday = np.array(
        [(FIRST_DAY + timedelta(index)).weekday() for index in range(days)]
    )
    prices = 30 + 2 * (load - 100) - 5.0 * (weekday >= 5)[:, None]
    prices = prices + rng.normal(0, 0.5, (days, 24))
    prices[::50, 3] = -40.0
    last = prices[-published_days:]
    return Market(
        name="NP",
        country="SE",
        days=tuple(FIRST_DAY + timedelta(index) for index in range(days)),
        prices=prices,
        drivers=np.stack([load, wind], axis=2),
        published={"lear": last + 1.0, "dnn": last - 0.5},
    )
