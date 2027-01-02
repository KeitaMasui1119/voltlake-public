"""``weather_only``: load the weather of the JEPX forecast without forecasting.

A kept forecast is never replaced, so a run meant for the weather alone must not
make one (docs/design/jepx-forecast-daily.md).
"""

from __future__ import annotations

from typing import Any

import yaml

from cli.commands import ALL_COMMANDS
from common.repo_paths import REPO_ROOT

WORKFLOW = REPO_ROOT / ".github" / "workflows" / "jepx-forecast.yml"
WEATHER = "ingest-open-meteo-forecast-leads-raw-to-bronze"
FORECAST = "run-jepx-price-forecast-orchestrator"


def _workflow() -> dict[Any, Any]:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def _catalog_step() -> dict[str, Any]:
    steps = _workflow()["jobs"]["price-forecast"]["steps"]
    (step,) = [step for step in steps if "src/main.py" in step.get("run", "")]
    return step


def test_the_weather_alone_is_asked_for_and_not_the_default() -> None:
    # YAML 1.1 reads the key ``on`` as true.
    asked = _workflow()[True]["workflow_dispatch"]["inputs"]["weather_only"]

    assert asked["type"] == "boolean"
    assert asked["default"] is False


def test_the_input_picks_the_command_that_writes_no_forecast() -> None:
    step = _catalog_step()

    assert step["env"]["COMMAND"] == (
        f"${{{{ inputs.weather_only && '{WEATHER}' || '{FORECAST}' }}}}"
    )
    assert '"$COMMAND" --catalog "$VOLTLAKE_CATALOG"' in step["run"]
    # No forecast is named outside that choice.
    assert FORECAST not in step["run"]
    assert {WEATHER, FORECAST} <= {command.name for command in ALL_COMMANDS}
