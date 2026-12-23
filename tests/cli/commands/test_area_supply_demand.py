"""The exit code of scrape-area-supply-demand.

A month the site has not published yet is reported but is not a failure; a
failed month is, and has to reach the shell as a non-zero exit code.
"""

from __future__ import annotations

import pytest

import main as main_module
from cli.commands import area_supply_demand as commands
from pipeline.area_supply_demand.source_to_raw_area_supply_demand import MonthResult

SCRAPE_ARGV = [
    "main.py",
    "scrape-area-supply-demand",
    "--area",
    "tohoku",
    "--from-month",
    "202611",
    "--to-month",
    "202612",
]


class _NoScraper:
    def close(self) -> None:
        pass


def _answer(monkeypatch: pytest.MonkeyPatch, results: list[MonthResult]) -> None:
    monkeypatch.setattr(commands, "ObjectStorageClient", lambda: object())
    monkeypatch.setattr(commands, "AreaSupplyDemandScraper", _NoScraper)
    monkeypatch.setattr(
        commands, "run_source_to_raw_area_supply_demand", lambda **_: results
    )
    monkeypatch.setattr("sys.argv", SCRAPE_ARGV)


def test_only_months_not_published_yet_is_a_success(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    _answer(
        monkeypatch,
        [
            MonthResult("tohoku", "202611", "not_published", error="404"),
            MonthResult("tohoku", "202612", "not_published", error="404"),
        ],
    )

    # Act
    with caplog.at_level("INFO"):
        main_module.main()

    # Assert
    assert "not published yet: 202611, 202612" in caplog.text


def test_a_failed_month_exits_nonzero(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    _answer(
        monkeypatch,
        [
            MonthResult("tohoku", "202611", "failed", error="gap"),
            MonthResult("tohoku", "202612", "saved"),
        ],
    )

    # Act / Assert
    with pytest.raises(SystemExit) as exit_info:
        main_module.main()

    assert exit_info.value.code == 1
