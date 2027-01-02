"""Stage 9: the open benchmark is downloaded once, checked, and read whole."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pytest

from analysis.epf import data
from analysis.epf.data import MARKETS, Source, download, read_market

DAYS = 800
START = datetime(2013, 1, 1)


def _prices_csv(hours: int = DAYS * 24, header: str = "Date, Price, Load, Wind") -> str:
    lines = [
        f"{START + timedelta(hours=hour)},{hour % 24 - 3.5},{1000 + hour},{hour % 7}"
        for hour in range(hours)
    ]
    return "\n".join([header, *lines]) + "\n"


def _forecasts_csv(shift: float = 0.0) -> str:
    header = ",Real price,DNN 1,DNN Ensemble,LEAR 56,LEAR Ensemble"
    lines = [
        f"{START + timedelta(hours=hour)},{hour % 24 - 3.5 + shift},0,1.5,0,2.5"
        for hour in range((DAYS - 728) * 24, DAYS * 24)
    ]
    return "\n".join([header, *lines]) + "\n"


@pytest.fixture
def folder(tmp_path: Path) -> Path:
    (tmp_path / "NP.csv").write_text(_prices_csv())
    (tmp_path / "NP_forecasts.csv").write_text(_forecasts_csv())
    return tmp_path


def test_a_market_is_read_by_day_and_hour(folder: Path) -> None:
    market = read_market(folder, "NP")

    assert (market.name, market.country) == ("NP", "SE")
    assert (market.days[0], len(market.days)) == (date(2013, 1, 1), DAYS)
    np.testing.assert_array_equal(market.prices[5], np.arange(24) - 3.5)
    np.testing.assert_array_equal(market.drivers[1, :, 0], 1024 + np.arange(24))
    assert market.drivers.shape == (DAYS, 24, 2)
    assert {name: values.shape for name, values in market.published.items()} == {
        "lear": (728, 24),
        "dnn": (728, 24),
    }
    assert market.published["lear"][0, 0] == 2.5


def test_a_missing_hour_is_refused(folder: Path) -> None:
    lines = _prices_csv().splitlines()
    (folder / "NP.csv").write_text("\n".join(lines[:100] + lines[101:]))

    with pytest.raises(ValueError, match="every hour"):
        read_market(folder, "NP")


def test_an_empty_value_is_refused(folder: Path) -> None:
    text = _prices_csv().replace(
        f"{START + timedelta(hours=30)},2.5", f"{START + timedelta(hours=30)},"
    )
    (folder / "NP.csv").write_text(text)

    with pytest.raises(ValueError, match="empty"):
        read_market(folder, "NP")


def test_forecasts_of_other_prices_are_refused(folder: Path) -> None:
    (folder / "NP_forecasts.csv").write_text(_forecasts_csv(shift=0.1))

    with pytest.raises(ValueError, match="other prices"):
        read_market(folder, "NP")


def test_a_market_not_downloaded_says_how_to_get_it(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match=r"analysis\.epf download"):
        read_market(tmp_path, "NP")


@pytest.fixture
def one_market(monkeypatch: pytest.MonkeyPatch) -> Callable[[str], bytes]:
    """NP alone, whose files hold their own address."""

    def content(url: str) -> bytes:
        return url.encode()

    def digest(url: str) -> str:
        return hashlib.sha256(content(url)).hexdigest()

    source = Source(
        "SE",
        digest(data.PRICES_URL.format(market="NP")),
        digest(data.FORECASTS_URL.format(market="NP")),
    )
    monkeypatch.setattr(data, "MARKETS", {"NP": source})
    return content


def test_the_files_are_saved_once(
    tmp_path: Path, one_market: Callable[[str], bytes]
) -> None:
    asked: list[str] = []

    def get(url: str) -> bytes:
        asked.append(url)
        return one_market(url)

    download(tmp_path, get)
    download(tmp_path, get)

    assert len(asked) == 2
    assert sorted(path.name for path in tmp_path.iterdir()) == [
        "NP.csv",
        "NP_forecasts.csv",
    ]


def test_a_changed_file_is_not_saved(
    tmp_path: Path, one_market: Callable[[str], bytes]
) -> None:
    with pytest.raises(ValueError, match=r"NP\.csv"):
        download(tmp_path, lambda url: one_market(url) + b"x")

    assert list(tmp_path.iterdir()) == []


def test_the_five_markets_are_the_ones_the_design_names() -> None:
    assert {name: source.country for name, source in MARKETS.items()} == {
        "NP": "SE",
        "PJM": "US",
        "BE": "BE",
        "FR": "FR",
        "DE": "DE",
    }
