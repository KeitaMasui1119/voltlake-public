"""The three orchestrator commands added for HJKS, area supply-demand and OCCTO
area demand: arguments reach the orchestrator, and a failed step exits 1."""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

import main as main_module
from cli.commands import area_supply_demand as area_commands
from cli.commands import hjks as hjks_commands
from cli.commands import occto_area_demand as occto_commands
from orchestration.pipeline_result import PipelineStepResult


@pytest.fixture(autouse=True)
def no_catalog_backup(monkeypatch: pytest.MonkeyPatch) -> None:
    """The commands take --catalog, so dispatch() would back the catalog up."""
    monkeypatch.setattr(
        "cli.catalog_backup_hook.try_backup_catalog", lambda *a, **kw: None
    )


def _ok(name: str = "bronze_to_silver") -> list[PipelineStepResult]:
    return [PipelineStepResult(name=name, status="success", detail="")]


def _failed() -> list[PipelineStepResult]:
    return [PipelineStepResult(name="source_to_raw", status="failed", detail="x")]


def test_hjks_list_reaches_the_orchestrator(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}
    monkeypatch.setattr(
        hjks_commands,
        "run_hjks_orchestrated_pipeline",
        lambda **kw: seen.update(kw) or _ok(),
    )
    monkeypatch.setattr(
        "sys.argv",
        [
            "main.py",
            "run-hjks-orchestrator",
            "--list",
            "units",
            "--catalog",
            "dlh_sandbox",
        ],
    )

    main_module.main()

    assert seen == {
        "hjks_list": "units",
        "bucket_name": "jp-power-grid-dev",
        "catalog_name": "dlh_sandbox",
    }


def test_a_failed_hjks_step_exits_nonzero(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        hjks_commands, "run_hjks_orchestrated_pipeline", lambda **kw: _failed()
    )
    monkeypatch.setattr(
        "sys.argv", ["main.py", "run-hjks-orchestrator", "--list", "outages"]
    )

    with pytest.raises(SystemExit) as exit_info:
        main_module.main()

    assert exit_info.value.code == 1


def test_area_months_are_resolved_before_the_orchestrator_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, Any] = {}
    monkeypatch.setattr(
        area_commands,
        "run_area_supply_demand_orchestrated_pipeline",
        lambda **kw: seen.update(kw) or _ok(),
    )
    monkeypatch.setattr(
        "sys.argv",
        [
            "main.py",
            "run-area-supply-demand-orchestrator",
            "--area",
            "tokyo",
            "--from-month",
            "202610",
            "--to-month",
            "202612",
        ],
    )

    main_module.main()

    assert seen["area"] == "tokyo"
    assert seen["months"] == ["202610", "202611", "202612"]


def test_an_invalid_area_month_is_an_argument_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "sys.argv",
        [
            "main.py",
            "run-area-supply-demand-orchestrator",
            "--area",
            "tokyo",
            "--from-month",
            "2026-10",
        ],
    )

    with pytest.raises(SystemExit) as exit_info:
        main_module.main()

    assert exit_info.value.code == 2


def test_a_failed_area_month_exits_nonzero(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        area_commands,
        "run_area_supply_demand_orchestrated_pipeline",
        lambda **kw: _failed(),
    )
    monkeypatch.setattr(
        "sys.argv",
        ["main.py", "run-area-supply-demand-orchestrator", "--area", "tokyo"],
    )

    with pytest.raises(SystemExit) as exit_info:
        main_module.main()

    assert exit_info.value.code == 1


def test_occto_area_demand_dates_reach_the_orchestrator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, Any] = {}
    monkeypatch.setattr(
        occto_commands,
        "run_occto_area_demand_orchestrated_pipeline",
        lambda **kw: seen.update(kw) or _ok(),
    )
    monkeypatch.setattr(
        "sys.argv",
        [
            "main.py",
            "run-occto-area-demand-actuals-orchestrator",
            "--from-date",
            "2026-12-20",
            "--to-date",
            "2026-12-26",
        ],
    )

    main_module.main()

    assert seen["from_date"] == date(2026, 12, 20)
    assert seen["to_date"] == date(2026, 12, 26)


def test_occto_area_demand_over_31_days_is_an_argument_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "sys.argv",
        [
            "main.py",
            "run-occto-area-demand-actuals-orchestrator",
            "--from-date",
            "2026-10-01",
            "--to-date",
            "2026-12-26",
        ],
    )

    with pytest.raises(SystemExit) as exit_info:
        main_module.main()

    assert exit_info.value.code == 2
