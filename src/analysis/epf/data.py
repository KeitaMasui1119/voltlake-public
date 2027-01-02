"""The open benchmark of Lago et al. (2021): five day-ahead markets, by the hour.

Each market has six years of 364 days: the price, and two forecasts that were
known the day before. The authors also published what their two models forecast
for the last two years. The files are downloaded once and never committed.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import requests

logger = logging.getLogger(__name__)

HOURS = 24
YEAR = 364
PRICES_URL = "https://zenodo.org/api/records/4624805/files/{market}.csv/content"
FORECASTS_URL = (
    "https://raw.githubusercontent.com/jeslago/epftoolbox/"
    "47d6e0629f65ebd19d3c12cb5689dbad0c2ea078/forecasts/"
    "Forecasts_{market}_DNN_LEAR_ensembles.csv"
)
TIMEOUT_SECONDS = 60
LEAR, DNN = "lear", "dnn"
PUBLISHED = {LEAR: "LEAR Ensemble", DNN: "DNN Ensemble"}
REAL_PRICE = "Real price"
Get = Callable[[str], bytes]


@dataclass(frozen=True)
class Source:
    """Whose holidays a market follows, and the sha256 of its two files."""

    country: str
    prices: str
    forecasts: str


MARKETS: Mapping[str, Source] = {
    "NP": Source(
        "SE",
        "a077763129e9b01dc0f9d27ef4376db4c6bbbe3e16d3bb7df47a10b20d0fdee7",
        "683fd04acca5b0593eaf5afeb06b6d9bfae1f9efb8d4ac7555c1182382674849",
    ),
    "PJM": Source(
        "US",
        "8596cff7a87cf47f9ee2215bd2af9fc8d6950d57339de9e06c87bad2efd407c6",
        "35c4ce9426dfd43857c8067e86f746c22ad3ab3e45b88a691fbf4cb49b13e998",
    ),
    "BE": Source(
        "BE",
        "e05ce0b1d869bff23d81faac4737c623bfeedc65c1965d792c8b509e20c65a20",
        "112c5e17774151784bb4aa5f031e3633c9d3595b18baae7945fb64878970c28d",
    ),
    "FR": Source(
        "FR",
        "ee8b07cbf9204de8a222954936695fb36fb5d344a7ab4a4a9e27d4107d633a5d",
        "671d65842180fd7fc0f603eca6281f4ddc581983cbfb4991e97e291d5d88ab08",
    ),
    "DE": Source(
        "DE",
        "e421cf4eb160cecfec6c7c8222e7168b3c751d0dd6771ba21401784f3f2a4565",
        "1577f8ae0851fb536e654b69608c94840a9813aa5776d04691dd5ec1a2a3ea13",
    ),
}


@dataclass(frozen=True)
class Market:
    """Consecutive days; the published forecasts cover the last of them."""

    name: str
    country: str
    days: tuple[date, ...]
    prices: np.ndarray  # (days, 24)
    drivers: np.ndarray  # (days, 24, 2): forecasts made the day before
    published: Mapping[str, np.ndarray]  # per model, (last days, 24)


def http_get(url: str) -> bytes:
    response = requests.get(url, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    return response.content


def _paths(folder: Path, name: str) -> tuple[Path, Path]:
    return folder / f"{name}.csv", folder / f"{name}_forecasts.csv"


def _is_named(content: bytes, expected: str) -> bool:
    return hashlib.sha256(content).hexdigest() == expected


def _saved(path: Path, expected: str) -> bytes:
    """A downloaded file's bytes, refused when they changed since."""
    if not path.exists():
        raise FileNotFoundError(f"no {path}; run `python -m analysis.epf download`")
    content = path.read_bytes()
    if not _is_named(content, expected):
        raise ValueError(
            f"{path} is not the file the design names; delete it and download it again"
        )
    return content


def download(folder: Path, get: Get = http_get) -> None:
    """Fetch what is not there yet. A file that changed at its source is refused."""
    folder.mkdir(parents=True, exist_ok=True)
    for name, source in MARKETS.items():
        prices, forecasts = _paths(folder, name)
        for path, url, expected in (
            (prices, PRICES_URL, source.prices),
            (forecasts, FORECASTS_URL, source.forecasts),
        ):
            if path.exists():
                _saved(path, expected)
                continue
            content = get(url.format(market=name))
            if not _is_named(content, expected):
                raise ValueError(f"{path.name} is not the file the design names")
            path.write_bytes(content)
            logger.info("saved %s", path)


def _read_hours(path: Path, expected_sha256: str) -> pl.DataFrame:
    """The file with its first column as ``time``; every hour of whole days."""
    frame = pl.read_csv(_saved(path, expected_sha256), infer_schema_length=None)
    frame = frame.rename({name: name.strip() for name in frame.columns})
    time, *values = frame.columns
    frame = frame.select(
        pl.col(time).str.to_datetime().alias("time"),
        *(pl.col(name).cast(pl.Float64) for name in values),
    )
    if frame.null_count().sum_horizontal().item():
        raise ValueError(f"{path.name} has empty values")
    first = frame["time"][0]
    expected = pl.datetime_range(
        first, first + timedelta(hours=frame.height - 1), "1h", eager=True
    )
    whole_days = first.hour == 0 and frame.height % HOURS == 0
    if not whole_days or not (frame["time"] == expected).all():
        raise ValueError(f"{path.name} does not hold every hour of whole days")
    return frame


def _by_day(frame: pl.DataFrame, column: str) -> np.ndarray:
    return frame[column].to_numpy().reshape(-1, HOURS)


def read_market(folder: Path, name: str) -> Market:
    prices_path, forecasts_path = _paths(folder, name)
    source = MARKETS[name]
    frame = _read_hours(prices_path, source.prices)
    forecasts = _read_hours(forecasts_path, source.forecasts)
    price, *drivers = frame.columns[1:]
    prices = _by_day(frame, price)
    real = _by_day(forecasts, REAL_PRICE)
    same_end = frame["time"][-1] == forecasts["time"][-1]
    if not same_end or not np.allclose(real, prices[-len(real) :], atol=1e-6):
        raise ValueError(f"{forecasts_path.name} forecasts other prices")
    return Market(
        name=name,
        country=source.country,
        days=tuple(frame["time"].dt.date()[::HOURS].to_list()),
        prices=prices,
        drivers=np.stack([_by_day(frame, driver) for driver in drivers], axis=2),
        published={
            model: _by_day(forecasts, column) for model, column in PUBLISHED.items()
        },
    )
