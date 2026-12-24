"""CLI wiring of the power_usage / supply_demand_actuals orchestrators."""

from __future__ import annotations

import argparse
from datetime import date
from typing import Any

import pytest

from cli.commands import power_usage, supply_demand
from cli.dates import parse_silver_window
from orchestration.pipeline_result import PipelineStepResult
from pipeline.power_usage.power_usage_common import AREAS
from pipeline.supply_demand_actuals.supply_demand_actuals_common import SDA_COMPANIES


def _parser(configure) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    configure(parser)
    return parser


def _ok() -> list[PipelineStepResult]:
    return [PipelineStepResult("bronze_to_silver", "success", "ok")]


def test_power_usage_area_choices_match_the_area_table() -> None:
    parser = _parser(power_usage._configure_orchestrator)
    action = next(a for a in parser._actions if a.dest == "area")

    assert set(action.choices or ()) == set(AREAS)


def test_supply_demand_company_choices_match_the_company_table() -> None:
    parser = _parser(supply_demand._configure_orchestrator)
    action = next(a for a in parser._actions if a.dest == "company")

    assert set(action.choices or ()) == {c.key for c in SDA_COMPANIES}


def test_power_usage_handler_passes_parsed_arguments_through(monkeypatch) -> None:
    captured: dict[str, Any] = {}
    monkeypatch.setattr(
        power_usage,
        "run_power_usage_orchestrated_pipeline",
        lambda **kw: captured.update(kw) or _ok(),
    )
    parser = _parser(power_usage._configure_orchestrator)
    args = parser.parse_args(
        [
            "--area",
            "chubu",
            "--target-date",
            "2026-12-01",
            "--to-date",
            "2026-12-03",
            "--silver-all-dates",
        ]
    )

    power_usage._handle_orchestrator(args, parser)

    assert captured["area"] == "chubu"
    assert captured["from_date"] == date(2026, 12, 1)
    assert captured["to_date"] == date(2026, 12, 3)
    assert captured["silver_all_dates"] is True


def test_supply_demand_handler_passes_parsed_arguments_through(monkeypatch) -> None:
    captured: dict[str, Any] = {}
    monkeypatch.setattr(
        supply_demand,
        "run_supply_demand_actuals_orchestrated_pipeline",
        lambda **kw: captured.update(kw) or _ok(),
    )
    parser = _parser(supply_demand._configure_orchestrator)
    args = parser.parse_args(["--company", "shikoku"])

    supply_demand._handle_orchestrator(args, parser)

    assert captured["company"] == "shikoku"
    assert captured["from_date"] is None
    assert captured["silver_all_dates"] is False


def test_a_failed_step_makes_the_command_exit_non_zero(monkeypatch) -> None:
    monkeypatch.setattr(
        power_usage,
        "run_power_usage_orchestrated_pipeline",
        lambda **_: [PipelineStepResult("bronze_to_silver", "failed", "boom")],
    )
    parser = _parser(power_usage._configure_orchestrator)
    args = parser.parse_args(["--area", "hokuriku"])

    with pytest.raises(SystemExit) as exit_info:
        power_usage._handle_orchestrator(args, parser)

    assert exit_info.value.code == 1


def test_silver_all_dates_conflicts_with_an_explicit_silver_range() -> None:
    parser = _parser(power_usage._configure_orchestrator)
    args = parser.parse_args(
        ["--area", "okinawa", "--silver-all-dates", "--silver-from-date", "2026-01-01"]
    )

    with pytest.raises(SystemExit):
        parse_silver_window(parser, args)


def test_an_invalid_date_is_a_usage_error_not_a_traceback() -> None:
    parser = _parser(supply_demand._configure_orchestrator)
    args = parser.parse_args(["--company", "tohoku", "--silver-from-date", "nope"])

    with pytest.raises(SystemExit):
        parse_silver_window(parser, args)


def test_silver_to_date_alone_is_a_usage_error_not_silently_ignored() -> None:
    parser = _parser(power_usage._configure_orchestrator)
    args = parser.parse_args(["--area", "chubu", "--silver-to-date", "2026-12-01"])

    with pytest.raises(SystemExit):
        parse_silver_window(parser, args)


def test_a_silver_range_with_both_ends_is_accepted() -> None:
    parser = _parser(power_usage._configure_orchestrator)
    args = parser.parse_args(
        [
            "--area",
            "chubu",
            "--silver-from-date",
            "2026-11-01",
            "--silver-to-date",
            "2026-11-30",
        ]
    )

    assert parse_silver_window(parser, args) == (date(2026, 11, 1), date(2026, 11, 30))
