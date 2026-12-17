"""parse_optional_date_range: a --to-date with no --from-date must not be ignored."""

from __future__ import annotations

import argparse
from datetime import date

import pytest

from cli.args import add_date_range_args
from cli.dates import parse_optional_date_range


def _parse(argv: list[str]) -> tuple[date | None, date | None]:
    parser = argparse.ArgumentParser()
    add_date_range_args(parser)
    return parse_optional_date_range(parser, parser.parse_args(argv))


def test_no_dates_means_the_full_staged_range() -> None:
    assert _parse([]) == (None, None)


def test_target_date_alone_is_a_single_day() -> None:
    assert _parse(["--target-date", "2026-12-01"]) == (
        date(2026, 12, 1),
        date(2026, 12, 1),
    )


def test_from_date_alone_is_a_single_day() -> None:
    assert _parse(["--from-date", "2026-12-01"]) == (
        date(2026, 12, 1),
        date(2026, 12, 1),
    )


def test_from_and_to_date_make_a_range() -> None:
    assert _parse(["--from-date", "2026-12-01", "--to-date", "2026-12-03"]) == (
        date(2026, 12, 1),
        date(2026, 12, 3),
    )


def test_to_date_alone_is_a_usage_error_not_silently_ignored(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as excinfo:
        _parse(["--to-date", "2026-12-03"])

    assert excinfo.value.code == 2
    assert "--to-date needs --from-date" in capsys.readouterr().err


def test_to_date_with_only_target_date_is_a_usage_error() -> None:
    with pytest.raises(SystemExit):
        _parse(["--target-date", "2026-12-01", "--to-date", "2026-12-03"])


def test_an_invalid_to_date_without_from_date_is_still_a_usage_error() -> None:
    with pytest.raises(SystemExit):
        _parse(["--to-date", "not-a-date"])
